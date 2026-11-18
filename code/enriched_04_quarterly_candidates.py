"""Step 6D: direct/instant and adjacent-YTD quarterly candidate build.

Historical references (not runtime dependencies): quarterly_v4_direct_instant_build_v1.py
and quarterly_v4_ytd_build_v1.py. Input Delta: observation_selection_v1.
This creates PROVISIONAL candidates, NOT approved financial metrics.
Default: preflight only. Write needs --write-candidates --confirm-scope=full_2009__2026q3.
Never overwrites existing tables.  Source and historical experiments are untouched.

Usage (read-only): bash code/submit_batch.sh enriched_04_quarterly_candidates.py
Write new Delta: bash code/submit_batch.sh enriched_04_quarterly_candidates.py \
    --write-candidates --confirm-scope=full_2009__2026q3
"""
import argparse
import re
from pyspark.sql import SparkSession, functions as F, Window

SCOPE = 'full_2009__2026q3'
INPUT_COLS = [
    'cik_normalized', 'metric', 'tag', 'version', 'uom', 'period_type',
    'fact_date', 'duration_quarters', 'cal_fiscal_year_candidate',
    'cal_fiscal_quarter_candidate', 'representative_value',
    'representative_filing', 'representative_filing_form',
    'representative_filing_date', 'representative_accepted_at',
    'representative_selection_rule', 'representative_quality_status',
    'chosen_pool_distinct_values', 'gold_approved'
]
GROUP = ['cik_normalized', 'metric', 'tag', 'version', 'uom',
         'cal_fiscal_year_candidate', 'cal_fiscal_quarter_candidate']
YEAR_GROUP = GROUP[:-1]


def path_exists(spark, uri):
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def cnt(condition):
    return F.sum(F.when(condition, 1).otherwise(0))


def build_direct_instant(src):
    """One candidate per strict selected observation for direct Q / instant balance."""
    use = src.where(
        ((F.col('period_type') == 'instant') & (F.col('duration_quarters') == 0)) |
        ((F.col('period_type') == 'duration') & (F.col('duration_quarters') == 1))
    )
    return (use.select(
        *GROUP,
        F.when(F.col('period_type') == 'instant', 'instant_balance')
         .otherwise('direct_quarter').alias('calculation_method'),
        F.col('fact_date').alias('period_end_date'),
        F.col('duration_quarters').alias('source_duration_quarters'),
        F.col('representative_value').alias('quarterly_candidate_value'),
        F.lit(None).cast('decimal(38, 12)').alias('previous_ytd_value'),
        F.col('representative_value').alias('current_source_value'),
        F.col('representative_filing').alias('current_filing'),
        F.col('representative_filing_form').alias('current_filing_form'),
        F.col('representative_filing_date').alias('current_filing_date'),
        F.col('representative_accepted_at').alias('current_accepted_at'),
        F.lit(None).cast('string').alias('previous_filing'),
        F.lit(None).cast('date').alias('previous_fact_date'),
        F.col('representative_selection_rule').alias('current_selection_rule'),
        F.col('representative_quality_status').alias('current_selection_quality'),
        F.lit(None).cast('string').alias('previous_selection_quality'),
        F.col('chosen_pool_distinct_values').alias('current_pool_distinct_values'),
        F.lit(None).cast('long').alias('previous_pool_distinct_values'),
        F.lit(1).cast('long').alias('current_period_candidates'),
        F.lit(None).cast('long').alias('previous_period_candidates'),
        F.when(F.col('representative_quality_status') == 'needs_review_multiple_values',
               'review_source_value_conflict')
         .when(F.col('representative_selection_rule') == 'latest_other_fallback',
               'review_other_form_fallback')
         .otherwise('provisional_direct_or_instant').alias('calculation_quality'),
        F.lit(False).alias('gold_approved')
    ))


def build_ytd(src):
    """Adapt old YTD pairing, preserving ambiguity rather than hiding it."""
    ytd = src.where(
        (F.col('period_type') == 'duration') &
        F.col('duration_quarters').between(1, 4) &
        (F.col('duration_quarters') == F.col('cal_fiscal_quarter_candidate'))
    )
    # Distinct end dates for the same company/tag/taxonomy/fiscal period are
    # NOT necessarily equivalent. Retain their number as a review flag.
    part = Window.partitionBy(*GROUP)
    ordered = part.orderBy(
        F.col('representative_accepted_at').desc_nulls_last(),
        F.col('representative_filing_date').desc_nulls_last(),
        F.col('fact_date').desc_nulls_last(),
        F.col('representative_filing').desc_nulls_last())
    ranked = (ytd.withColumn('period_date_candidates', F.count('*').over(part))
              .withColumn('period_rank', F.row_number().over(ordered)))
    chosen = ranked.where(F.col('period_rank') == 1).select(
        *GROUP, 'fact_date', 'representative_value', 'representative_filing',
        'representative_filing_form', 'representative_filing_date',
        'representative_accepted_at', 'representative_selection_rule',
        'representative_quality_status', 'chosen_pool_distinct_values',
        'period_date_candidates')
    current = chosen.where(F.col('cal_fiscal_quarter_candidate').between(2, 4)).alias('c')
    prev = chosen.alias('p')
    cond = (F.col('c.cal_fiscal_quarter_candidate') ==
            F.col('p.cal_fiscal_quarter_candidate') + F.lit(1))
    for k in YEAR_GROUP:
        cond = cond & (F.col('c.' + k) == F.col('p.' + k))
    paired = current.join(prev, cond, 'left')
    result = paired.select(
        *[F.col('c.' + k).alias(k) for k in GROUP],
        F.lit('ytd_difference').alias('calculation_method'),
        F.col('c.fact_date').alias('period_end_date'),
        F.col('c.cal_fiscal_quarter_candidate').alias('source_duration_quarters'),
        (F.col('c.representative_value') - F.col('p.representative_value'))
            .alias('quarterly_candidate_value'),
        F.col('p.representative_value').alias('previous_ytd_value'),
        F.col('c.representative_value').alias('current_source_value'),
        F.col('c.representative_filing').alias('current_filing'),
        F.col('c.representative_filing_form').alias('current_filing_form'),
        F.col('c.representative_filing_date').alias('current_filing_date'),
        F.col('c.representative_accepted_at').alias('current_accepted_at'),
        F.col('p.representative_filing').alias('previous_filing'),
        F.col('p.fact_date').alias('previous_fact_date'),
        F.col('c.representative_selection_rule').alias('current_selection_rule'),
        F.col('c.representative_quality_status').alias('current_selection_quality'),
        F.col('p.representative_quality_status').alias('previous_selection_quality'),
        F.col('c.chosen_pool_distinct_values').alias('current_pool_distinct_values'),
        F.col('p.chosen_pool_distinct_values').alias('previous_pool_distinct_values'),
        F.col('c.period_date_candidates').alias('current_period_candidates'),
        F.col('p.period_date_candidates').alias('previous_period_candidates'),
        F.when(F.col('p.representative_value').isNull(), 'review_missing_previous_ytd')
         .when((F.col('c.period_date_candidates') > 1) |
               (F.col('p.period_date_candidates') > 1), 'review_multiple_fact_dates')
         .when((F.col('c.representative_quality_status') == 'needs_review_multiple_values') |
               (F.col('p.representative_quality_status') == 'needs_review_multiple_values'),
               'review_source_value_conflict')
         .when((F.col('c.representative_selection_rule') == 'latest_other_fallback') |
               (F.col('p.representative_selection_rule') == 'latest_other_fallback'),
               'review_other_form_fallback')
         .when(F.col('p.representative_filing_date') > F.col('c.representative_filing_date'),
               'review_nonmonotonic_filing_dates')
         .when((F.col('c.cal_fiscal_quarter_candidate') == 4) &
               (~F.col('c.representative_filing_form').isin('10-K', '10-K/A')),
               'review_annual_source_form')
         .otherwise('provisional_ytd_arithmetic').alias('calculation_quality'),
        F.lit(False).alias('gold_approved')
    )
    return result


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--bucket', required=True)
    ap.add_argument('--write-candidates', action='store_true')
    ap.add_argument('--confirm-scope')
    args = ap.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket):
        ap.error('invalid bucket name')
    if args.write_candidates and args.confirm_scope != SCOPE:
        ap.error('write requires --confirm-scope=' + SCOPE)
    if not args.write_candidates and args.confirm_scope:
        ap.error('--confirm-scope requires --write-candidates')

    spark = SparkSession.builder.appName('step6d_quarterly_candidates').getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    base = f'gs://{args.bucket}/lakehouse/silver_enriched'
    source_path = base + '/observation_selection_v1'
    target_path = base + '/quarterly_candidates_v1'
    print('STEP 6D — DIRECT/INSTANT + YTD; ' +
          ('WRITE NEW CANDIDATES' if args.write_candidates else 'READ ONLY / NO WRITES'), flush=True)
    print('SOURCE:', source_path, 'TARGET:', target_path, flush=True)
    if not path_exists(spark, source_path + '/_delta_log/00000000000000000000.json'):
        raise RuntimeError('Source Delta log missing')
    if args.write_candidates and path_exists(spark, target_path):
        raise RuntimeError('Target already exists; never overwrite')
    src = spark.read.format('delta').load(source_path)
    missing = sorted(set(INPUT_COLS) - set(src.columns))
    if missing:
        raise RuntimeError('Missing required Step 6C columns: ' + str(missing))
    initial = src.agg(F.count('*').alias('rows'),
                      cnt(F.col('gold_approved') == True).alias('approved'),
                      cnt(F.col('representative_value').isNull()).alias('missing_values')).first().asDict()
    print('INPUT QA:', initial, flush=True)
    if initial['rows'] <= 0 or initial['approved'] != 0 or initial['missing_values'] != 0:
        raise RuntimeError('Unexpected input QA')

    direct = build_direct_instant(src)
    ytd = build_ytd(src)
    # Union by name, matching schemas and preserving both calculation methods.
    candidates = direct.unionByName(ytd)
    qa = candidates.agg(
        F.count('*').alias('candidate_rows'),
        cnt(F.col('calculation_method') == 'direct_quarter').alias('direct_rows'),
        cnt(F.col('calculation_method') == 'instant_balance').alias('instant_rows'),
        cnt(F.col('calculation_method') == 'ytd_difference').alias('ytd_rows'),
        cnt(F.col('quarterly_candidate_value').isNull()).alias('null_calculated_values'),
        cnt((F.col('calculation_quality') == 'provisional_ytd_arithmetic') &
            F.col('quarterly_candidate_value').isNull()).alias('bad_provisional_ytd'),
        cnt(F.col('gold_approved') == True).alias('gold_approved_rows')
    ).first().asDict()
    print('PREWRITE CANDIDATE QA:', qa, flush=True)
    candidates.groupBy('calculation_method', 'calculation_quality').count().orderBy(
        'calculation_method', 'calculation_quality').show(40, False)
    if (qa['candidate_rows'] <= 0 or
        qa['direct_rows'] + qa['instant_rows'] + qa['ytd_rows'] != qa['candidate_rows'] or
        qa['bad_provisional_ytd'] != 0 or qa['gold_approved_rows'] != 0):
        raise RuntimeError('Candidate QA failed; refusing write')
    print('WARNING: period start, taxonomy/context compatibility and cross-tag selection '
          'remain provisional. YTD subtraction is NOT accounting approval.', flush=True)
    if not args.write_candidates:
        print('PASS: STEP 6D QUARTERLY CANDIDATE PREFLIGHT; NO WRITES.', flush=True)
    else:
        if path_exists(spark, target_path):
            raise RuntimeError('Target appeared during processing; refusing overwrite')
        print('WRITING NEW DELTA:', target_path, flush=True)
        candidates.repartition(64, 'metric', 'cal_fiscal_year_candidate').write.format('delta').mode(
            'errorifexists').save(target_path)
        persisted = spark.read.format('delta').load(target_path)
        after = persisted.agg(
            F.count('*').alias('candidate_rows'),
            cnt(F.col('calculation_method') == 'direct_quarter').alias('direct_rows'),
            cnt(F.col('calculation_method') == 'instant_balance').alias('instant_rows'),
            cnt(F.col('calculation_method') == 'ytd_difference').alias('ytd_rows'),
            cnt(F.col('quarterly_candidate_value').isNull()).alias('null_calculated_values'),
            cnt(F.col('gold_approved') == True).alias('gold_approved_rows')
        ).first().asDict()
        print('POSTWRITE CANDIDATE QA:', after, flush=True)
        for k in after:
            if after[k] != qa[k]:
                raise RuntimeError('Postwrite QA mismatch on ' + k)
        print('PASS: STEP 6D QUARTERLY CANDIDATES PERSISTED; NOT GOLD-APPROVED.', flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
