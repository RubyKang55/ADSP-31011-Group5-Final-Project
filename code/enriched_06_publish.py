"""Step 6F v3: publish ONE provisional quarterly metric row per company/fiscal period/metric.

Historical reference (not a runtime dependency): quarterly_silver_enriched_publish_v1.py.
Input Delta: reconciled_candidates_v1. Read-only preflight by default. All results are
PROVISIONAL; this script NEVER provides accounting approval or Gold approval.

Policy:
  - Prefer instant for balance-sheet metrics; direct 3-month facts for flows;
    use YTD differences as fallback. The selected method is explicit.
  - Within the preferred method, first prefer candidates without flagged
    source/calculation/reconciliation quality issues, then latest filing.
  - Do NOT resolve different XBRL tags, fiscal period ends, or conflicting numeric
    values by silently declaring them canonical. Taxonomy-version-only variation
    with equal tag/value/end is separately marked PROVISIONAL, not approved.
  - Preserve a proposed candidate value and its traceability. Publish
    metric_value ONLY for rows without hard-review issues; all rows provisional.
  - Create exactly one output row per (CIK,FY,FQ,metric), including review rows.

Usage (read-only): bash code/submit_batch.sh enriched_06_publish.py
Write new Delta: bash code/submit_batch.sh enriched_06_publish.py \
    --write-published --confirm-scope=full_2009__2026q3
"""
import argparse
import re
from functools import reduce
from pyspark.sql import SparkSession, Window, functions as F

SCOPE = 'full_2009__2026q3'
GROUP = ['cik_normalized', 'cal_fiscal_year_candidate',
         'cal_fiscal_quarter_candidate', 'metric']
REQUIRED = GROUP + [
    'tag', 'version', 'uom', 'period_end_date', 'calculation_method',
    'quarterly_candidate_value', 'calculation_quality', 'reconciliation_status',
    'reconciliation_quality', 'metric_cross_tag_status',
    'current_filing', 'current_filing_form', 'current_filing_date',
    'current_accepted_at', 'current_selection_rule', 'gold_approved',
]
BALANCE_METRICS = ['total_assets', 'total_liabilities', 'stockholders_equity']
METHODS = ['instant_balance', 'direct_quarter', 'ytd_difference']


def count_if(condition):
    return F.sum(F.when(condition, F.lit(1)).otherwise(F.lit(0))).cast('long')


def path_exists(spark, uri):
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def input_qa(df):
    return df.agg(F.count('*').alias('rows'),
                  count_if(F.col('gold_approved') == True).alias('approved'),
                  count_if(F.col('quarterly_candidate_value').isNull()).alias('null_values')).first().asDict()


def output_qa(df):
    return df.agg(
        F.count('*').alias('rows'),
        count_if(F.col('metric_value').isNotNull()).alias('non_null_metric_values'),
        count_if(F.col('metric_value').isNull()).alias('withheld_metric_values'),
        count_if(F.col('proposed_candidate_value').isNull()).alias('missing_proposals'),
        count_if(F.col('silver_quality_status').startswith('review_')).alias('review_rows'),
        count_if(F.col('gold_approved') == True).alias('gold_approved_rows'),
    ).first().asDict()


def build(src):
    # Avoid creating a metric for a year/quarter that does not have a plausible
    # fiscal calendar. Values remain available in upstream Delta history.
    scoped = src.where(
        F.col('cal_fiscal_year_candidate').between(2009, 2026) &
        F.col('cal_fiscal_quarter_candidate').between(1, 4) &
        F.col('uom').eqNullSafe(F.lit('USD')) &
        F.col('calculation_method').isin(*METHODS)
    )
    # Only candidates with a numeric value can compete to become a metric.
    # NULL YTD calculation rows remain preserved in 6D/6E.
    valid = scoped.where(F.col('quarterly_candidate_value').isNotNull())
    if valid.limit(1).count() == 0:
        raise RuntimeError('No non-null quarterly candidates')

    is_balance = F.col('metric').isin(*BALANCE_METRICS)
    valid = valid.withColumn('method_priority',
        F.when(is_balance & (F.col('calculation_method') == 'instant_balance'), F.lit(0))
         .when(~is_balance & (F.col('calculation_method') == 'direct_quarter'), F.lit(0))
         .when(~is_balance & (F.col('calculation_method') == 'ytd_difference'), F.lit(1))
         .otherwise(F.lit(9)))
    valid = valid.where(F.col('method_priority') < 9)

    # Detect numeric and semantic ambiguities across ALL candidate records of
    # the preferred calculation method, before selecting a winning source row.
    minimum = valid.groupBy(*GROUP).agg(F.min('method_priority').alias('best_method_priority'))
    preferred = valid.join(minimum, GROUP, 'inner').where(
        F.col('method_priority') == F.col('best_method_priority'))
    diagnostics = preferred.groupBy(*GROUP).agg(
        F.count('*').alias('preferred_method_candidates'),
        F.countDistinct('tag').alias('preferred_distinct_tags'),
        F.countDistinct('version').alias('preferred_distinct_taxonomy_versions'),
        F.countDistinct('period_end_date').alias('preferred_distinct_end_dates'),
        F.countDistinct('quarterly_candidate_value').alias('preferred_distinct_values'),
        F.countDistinct('current_filing').alias('preferred_distinct_filings'),
        F.max(F.when(F.col('reconciliation_status') == 'review_direct_ytd_mismatch', 1)
              .otherwise(0)).alias('any_direct_ytd_mismatch'),
        F.max(F.when(F.col('calculation_quality').startswith('review_'), 1)
              .otherwise(0)).alias('any_calculation_review'),
        F.max(F.when(F.col('reconciliation_quality').startswith('review_'), 1)
              .otherwise(0)).alias('any_reconciliation_review'),
    )

    # Stable ranking. It selects a TRACEABLE proposed candidate; it does NOT
    # grant accounting approval to other tags/filings or resolve conflicts.
    preference = Window.partitionBy(*GROUP).orderBy(
        F.when(F.col('calculation_quality').startswith('review_'), 1).otherwise(0).asc(),
        F.when(F.col('reconciliation_quality').startswith('review_'), 1).otherwise(0).asc(),
        F.col('current_accepted_at').desc_nulls_last(),
        F.col('current_filing_date').desc_nulls_last(),
        F.col('current_filing').desc_nulls_last(),
        F.col('period_end_date').desc_nulls_last(),
        F.col('tag').asc(), F.col('version').asc(),
        F.col('quarterly_candidate_value').desc_nulls_last(),
    )
    winners = (preferred.withColumn('_rank', F.row_number().over(preference))
               .where(F.col('_rank') == 1).drop('_rank'))
    out = winners.join(diagnostics, GROUP, 'inner')

    # Distinct taxonomy versions alone do not imply distinct amounts. Only
    # downgrade version-only variation after checking values, tags, period ends
    # and selected/source quality. This remains PROVISIONAL and unapproved.
    out = out.withColumn('taxonomy_version_variation',
        F.col('preferred_distinct_taxonomy_versions') > 1)
    out = out.withColumn('silver_quality_status',
        F.when(F.col('preferred_distinct_end_dates') > 1, 'review_multiple_period_ends')
         .when(F.col('preferred_distinct_values') > 1, 'review_conflicting_preferred_values')
         .when(F.col('preferred_distinct_tags') > 1, 'review_multiple_xbrl_tags')
         .when(F.col('calculation_quality').startswith('review_'), 'review_selected_calculation_quality')
         .when(F.col('reconciliation_status') == 'review_direct_ytd_mismatch',
               'review_direct_ytd_mismatch')
         # No direct fact is not itself evidence that a well-formed YTD
         # difference is incorrect. Still require all checks in 6D to pass,
         # a periodic source and a matching un-reconciled status in 6E.
         # This is ONLY a provisional candidate; period/context are unverified.
         .when((F.col('calculation_method') == 'ytd_difference') &
               (F.col('calculation_quality') == 'provisional_ytd_arithmetic') &
               (F.col('reconciliation_status') == 'review_missing_direct') &
               (F.col('reconciliation_quality') == 'review_ytd_unreconciled') &
               (F.col('current_selection_rule') == 'latest_periodic'),
               'provisional_ytd_without_direct')
         .when(F.col('reconciliation_quality').startswith('review_'),
               'review_selected_reconciliation_quality')
         .when(F.col('current_selection_rule') == 'latest_other_fallback',
               'review_other_form_fallback')
         .when(F.col('taxonomy_version_variation'), 'provisional_taxonomy_version_variation')
         .when(F.col('calculation_method') == 'ytd_difference', 'provisional_ytd_only')
         .when(F.col('calculation_method') == 'instant_balance', 'provisional_instant')
         .otherwise('provisional_direct'))

    # Review rows keep the proposed value for diagnostics, but have no
    # published metric_value. This prevents downstream consumers from
    # unknowingly treating accounting conflicts as confirmed amounts.
    out = out.withColumn('proposed_candidate_value', F.col('quarterly_candidate_value'))
    out = out.withColumn('metric_value',
        F.when(~F.col('silver_quality_status').startswith('review_'),
               F.col('proposed_candidate_value')))
    out = out.withColumn('gold_approved', F.lit(False))
    out = out.withColumn('accounting_basis_verified', F.lit(False))
    out = out.withColumn('asof_consistency_verified', F.lit(False))
    out = out.withColumn('silver_schema_version', F.lit('1.2-provisional-ytd-no-direct-policy'))
    out = out.withColumn('fiscal_year', F.col('cal_fiscal_year_candidate'))
    out = out.withColumn('fiscal_quarter', F.col('cal_fiscal_quarter_candidate'))
    out = out.withColumn('selected_tag', F.col('tag'))
    out = out.withColumn('selected_taxonomy', F.col('version'))
    out = out.withColumn('selected_calculation_method', F.col('calculation_method'))
    out = out.withColumn('source_accession_number', F.col('current_filing'))
    out = out.withColumn('source_filing_form', F.col('current_filing_form'))
    out = out.withColumn('source_filing_date', F.col('current_filing_date'))
    # Preserve detail fields and diagnostics from Step 6E for full traceability.
    return out.drop('best_method_priority', 'method_priority')


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--bucket', required=True)
    ap.add_argument('--write-published', action='store_true')
    ap.add_argument('--confirm-scope')
    args = ap.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket):
        ap.error('invalid bucket')
    if args.write_published and args.confirm_scope != SCOPE:
        ap.error('write requires --confirm-scope=' + SCOPE)
    if not args.write_published and args.confirm_scope:
        ap.error('--confirm-scope requires --write-published')

    spark = SparkSession.builder.appName('step6f_v3_publish_silver_enriched').getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    base = f'gs://{args.bucket}/lakehouse/silver_enriched'
    source = base + '/reconciled_candidates_v1'
    target = base + '/quarterly_silver_enriched_v3'
    print('STEP 6F v3 — SILVER ENRICHED PUBLISH; ' +
          ('WRITE NEW DELTA' if args.write_published else 'READ ONLY PREFLIGHT / NO WRITES'),
          flush=True)
    print('SOURCE:', source, 'TARGET:', target, flush=True)
    if not path_exists(spark, source + '/_delta_log/00000000000000000000.json'):
        raise RuntimeError('Source Delta log v0 does not exist')
    if args.write_published and path_exists(spark, target):
        raise RuntimeError('Target exists. Refusing to overwrite.')
    src = spark.read.format('delta').load(source)
    missing = sorted(set(REQUIRED) - set(src.columns))
    if missing:
        raise RuntimeError('Missing source columns: ' + str(missing))
    bad_keys = src.where(reduce(lambda a, b: a | b,
                        [F.col(k).isNull() for k in GROUP])).limit(1).count()
    if bad_keys:
        raise RuntimeError('NULL source canonical group keys')
    before = input_qa(src)
    print('INPUT QA:', before, flush=True)
    if before['rows'] <= 0 or before['approved'] != 0:
        raise RuntimeError('Invalid source QA')

    published = build(src)
    qa = output_qa(published)
    print('PREWRITE PUBLISH QA:', qa, flush=True)
    published.groupBy('silver_quality_status').count().orderBy(F.desc('count')).show(30, False)
    print('METHOD x QUALITY — SELECTED ROWS (KEY DIAGNOSTIC):', flush=True)
    published.groupBy('selected_calculation_method', 'silver_quality_status').count().orderBy('selected_calculation_method', F.desc('count')).show(100, False)
    print('VERSION-ONLY CANDIDATES (VALUE/TAG/END UNAMBIGUOUS):', flush=True)
    published.where(F.col('taxonomy_version_variation')).agg(
        F.count('*').alias('multiple_taxonomy_groups'),
        count_if(F.col('preferred_distinct_values') == 1).alias('same_value'),
        count_if(F.col('preferred_distinct_tags') == 1).alias('same_tag'),
        count_if(F.col('preferred_distinct_end_dates') == 1).alias('same_end_date'),
        count_if(F.col('metric_value').isNotNull()).alias('non_null_metric_values')
    ).show(truncate=False)
    print('PUBLISHABLE VALUE COUNTS BY METHOD:', flush=True)
    published.groupBy('selected_calculation_method').agg(
        F.count('*').alias('groups'),
        count_if(F.col('metric_value').isNotNull()).alias('provisional_non_null'),
        count_if(F.col('metric_value').isNull()).alias('review_null')
    ).orderBy('selected_calculation_method').show(10, False)
    duplicate_key = published.groupBy(*GROUP).count().where(F.col('count') > 1).limit(1).count()
    bad = published.where(
        F.col('proposed_candidate_value').isNull() |
        (F.col('metric_value').isNotNull() & F.col('silver_quality_status').startswith('review_')) |
        (F.col('metric_value').isNull() & ~F.col('silver_quality_status').startswith('review_')) |
        F.col('gold_approved') |
        F.col('accounting_basis_verified') |
        F.col('asof_consistency_verified') |
        ~F.col('fiscal_quarter').between(1, 4)
    ).limit(1).count()
    unsafe_ytd = published.where(
        (F.col('selected_calculation_method') == 'ytd_difference') &
        F.col('metric_value').isNotNull() &
        ((F.col('calculation_quality') != 'provisional_ytd_arithmetic') |
         (F.col('reconciliation_status') != 'review_missing_direct') |
         (F.col('reconciliation_quality') != 'review_ytd_unreconciled') |
         (F.col('current_selection_rule') != 'latest_periodic'))
    ).limit(1).count()
    if (qa['rows'] <= 0 or qa['rows'] > before['rows'] or qa['gold_approved_rows'] or
        qa['missing_proposals'] or duplicate_key or bad or unsafe_ytd):
        raise RuntimeError('Publish QA FAILED; no write')
    print('NOTE: Taxonomy-version-only differences are provisional, NOT accounting-approved.', flush=True)
    print('NOTE: metric_value is only a PROVISIONAL candidate, never Gold-approved.', flush=True)
    print('NOTE: Review rows retain proposed_candidate_value but metric_value is NULL.', flush=True)
    if not args.write_published:
        print('PASS: STEP 6F v3 SILVER ENRICHED PUBLISH PREFLIGHT; NO WRITES.', flush=True)
    else:
        if path_exists(spark, target):
            raise RuntimeError('Destination appeared during calculation; refusing overwrite')
        print('WRITING NEW DELTA:', target, flush=True)
        published.repartition(64, 'metric', 'fiscal_year').write.format('delta').mode('errorifexists').save(target)
        saved = spark.read.format('delta').load(target)
        post = output_qa(saved)
        print('POSTWRITE PUBLISH QA:', post, flush=True)
        dup = saved.groupBy(*GROUP).count().where(F.col('count') > 1).limit(1).count()
        if post != qa or dup:
            raise RuntimeError('Postwrite QA FAILED')
        print('PASS: STEP 6F v3 SILVER ENRICHED PUBLISHED; ALL VALUES PROVISIONAL.', flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
