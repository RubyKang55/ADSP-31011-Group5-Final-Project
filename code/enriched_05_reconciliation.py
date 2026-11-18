"""Step 6E: reconcile provisional quarterly candidates, preserve all source rows.

Historical reference (not a runtime dependency): quarterly_v4_reconciliation_build_v1.py.
Input Delta: quarterly_candidates_v1.
Read-only preflight by default; writes once only with explicit confirmation.
Never silently selects a different XBRL tag, or Gold approves a number.

Usage (read-only): bash code/submit_batch.sh enriched_05_reconciliation.py
Write new Delta: bash code/submit_batch.sh enriched_05_reconciliation.py \
    --write-reconciled --confirm-scope=full_2009__2026q3
"""
import argparse
import re
from functools import reduce
from pyspark.sql import SparkSession, functions as F

SCOPE = 'full_2009__2026q3'
IDENTITY = [
    'cik_normalized', 'metric', 'tag', 'version', 'uom',
    'cal_fiscal_year_candidate', 'cal_fiscal_quarter_candidate',
    'period_end_date',
]
# A separate *diagnostic* grouping across tags, never used as a financial key.
METRIC_PERIOD = [
    'cik_normalized', 'metric', 'uom',
    'cal_fiscal_year_candidate', 'cal_fiscal_quarter_candidate',
    'period_end_date', 'calculation_method',
]
REQUIRED = IDENTITY + [
    'calculation_method', 'quarterly_candidate_value',
    'calculation_quality', 'current_filing', 'current_filing_date',
    'current_selection_rule', 'gold_approved',
]
METHODS = ('direct_quarter', 'instant_balance', 'ytd_difference')


def cnt(predicate):
    return F.sum(F.when(predicate, F.lit(1)).otherwise(F.lit(0))).cast('long')


def path_exists(spark, uri):
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def summarize(df):
    return df.agg(
        F.count('*').alias('rows'),
        cnt(F.col('calculation_method') == 'direct_quarter').alias('direct'),
        cnt(F.col('calculation_method') == 'instant_balance').alias('instant'),
        cnt(F.col('calculation_method') == 'ytd_difference').alias('ytd'),
        cnt(F.col('quarterly_candidate_value').isNull()).alias('null_values'),
        cnt(F.col('gold_approved') == True).alias('approved'),
    ).first().asDict()


def build(src):
    # Each (tag, taxonomy, period-end, method) must be unique before comparisons.
    # No first()/last() on ambiguous groups: that would silently choose a value.
    ambiguous = (src.groupBy(*(IDENTITY + ['calculation_method']))
                 .count().where(F.col('count') > 1).limit(1).count())
    if ambiguous:
        raise RuntimeError('Duplicate strict method keys; cannot safely reconcile')

    # The old pipeline compared YTD and direct on EXACT end dates and taxonomy.
    # Aggregation creates a 1:1 lookup, NOT a many-to-many join.
    flow = src.where(F.col('calculation_method').isin('direct_quarter', 'ytd_difference'))
    pair = flow.groupBy(*IDENTITY).agg(
        cnt(F.col('calculation_method') == 'direct_quarter').alias('direct_count'),
        cnt(F.col('calculation_method') == 'ytd_difference').alias('ytd_count'),
        F.max(F.when(F.col('calculation_method') == 'direct_quarter',
                     F.col('quarterly_candidate_value'))).alias('direct_value'),
        F.max(F.when(F.col('calculation_method') == 'ytd_difference',
                     F.col('quarterly_candidate_value'))).alias('ytd_value'),
        F.max(F.when(F.col('calculation_method') == 'direct_quarter',
                     F.col('calculation_quality'))).alias('direct_quality'),
        F.max(F.when(F.col('calculation_method') == 'ytd_difference',
                     F.col('calculation_quality'))).alias('ytd_quality'),
    )
    merged = src.join(pair, IDENTITY, 'left')
    merged = merged.withColumn(
        'direct_minus_ytd',
        F.when(F.col('direct_value').isNotNull() & F.col('ytd_value').isNotNull(),
               F.col('direct_value') - F.col('ytd_value'))
    ).withColumn('absolute_difference', F.abs('direct_minus_ytd'))
    merged = merged.withColumn(
        'reconciliation_status',
        F.when(F.col('calculation_method') == 'instant_balance',
               'not_applicable_instant')
         .when(F.col('direct_count').isNull() | (F.col('direct_count') == 0),
               'review_missing_direct')
         .when(F.col('ytd_count').isNull() | (F.col('ytd_count') == 0),
               'review_missing_ytd_candidate')
         .when(F.col('ytd_value').isNull(), 'review_missing_ytd_calculation')
         .when(F.col('direct_value').isNull(), 'review_missing_direct_value')
         .when(F.col('direct_minus_ytd') == 0, 'arithmetic_match')
         .otherwise('review_direct_ytd_mismatch')
    )
    # A metric can have different XBRL tags. Check their numeric disagreement,
    # but never collapse tags into a single canonical revenue number here.
    cross_tag = (src.where(F.col('quarterly_candidate_value').isNotNull())
                 .groupBy(*METRIC_PERIOD)
                 .agg(F.countDistinct('tag').alias('metric_tag_count'),
                      F.countDistinct('quarterly_candidate_value')
                       .alias('metric_distinct_value_count')))
    merged = merged.join(cross_tag, METRIC_PERIOD, 'left')
    merged = merged.withColumn(
        'metric_cross_tag_status',
        F.when(F.col('metric_tag_count') > 1,
               F.when(F.col('metric_distinct_value_count') > 1,
                      'review_cross_tag_different_values')
                .otherwise('review_cross_tag_same_values'))
         .otherwise('single_tag_or_unavailable')
    )
    merged = merged.withColumn(
        'reconciliation_quality',
        F.when(F.col('calculation_quality').startswith('review_'),
               'review_input_calculation_quality')
         .when(F.col('metric_cross_tag_status') == 'review_cross_tag_different_values',
               'review_cross_tag_different_values')
         .when(F.col('metric_cross_tag_status') == 'review_cross_tag_same_values',
               'review_multiple_tags')
         .when(F.col('reconciliation_status') == 'review_direct_ytd_mismatch',
               'review_direct_ytd_mismatch')
         .when((F.col('calculation_method') == 'ytd_difference') &
               (F.col('reconciliation_status') != 'arithmetic_match'),
               'review_ytd_unreconciled')
         .when((F.col('reconciliation_status') == 'arithmetic_match') &
               (F.col('direct_quality') == 'provisional_direct_or_instant') &
               (F.col('ytd_quality') == 'provisional_ytd_arithmetic'),
               'provisional_arithmetic_match')
         .when(F.col('calculation_method') == 'instant_balance',
               'provisional_instant_unreconciled')
         .when(F.col('calculation_method') == 'direct_quarter',
               'provisional_direct_unreconciled')
         .otherwise('review_source_pair_quality')
    )
    return merged


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--bucket', required=True)
    ap.add_argument('--write-reconciled', action='store_true')
    ap.add_argument('--confirm-scope')
    args = ap.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket):
        ap.error('invalid bucket')
    if args.write_reconciled and args.confirm_scope != SCOPE:
        ap.error('write requires --confirm-scope=' + SCOPE)
    if not args.write_reconciled and args.confirm_scope:
        ap.error('--confirm-scope requires --write-reconciled')
    spark = SparkSession.builder.appName('step6e_reconciled_candidates').getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    base = f'gs://{args.bucket}/lakehouse/silver_enriched'
    source = base + '/quarterly_candidates_v1'
    target = base + '/reconciled_candidates_v1'
    print('STEP 6E — QUARTERLY RECONCILIATION; ' +
          ('WRITE NEW CANDIDATES' if args.write_reconciled else 'READ ONLY / NO WRITES'), flush=True)
    print('SOURCE:', source, 'TARGET:', target, flush=True)
    if not path_exists(spark, source + '/_delta_log/00000000000000000000.json'):
        raise RuntimeError('Input Delta log v0 not found')
    if args.write_reconciled and path_exists(spark, target):
        raise RuntimeError('Target already exists; refusing overwrite')
    src = spark.read.format('delta').load(source)
    missing = sorted(set(REQUIRED) - set(src.columns))
    if missing:
        raise RuntimeError('Missing required input columns: ' + str(missing))
    missing_keys = src.where(
        reduce(lambda a, b: a | b, [F.col(k).isNull() for k in IDENTITY])
    ).limit(1).count()
    if missing_keys:
        raise RuntimeError('NULL strict keys; refusing unsafe joins')
    before = summarize(src)
    print('SOURCE QA:', before, flush=True)
    if before['rows'] <= 0 or before['approved'] != 0 or before['direct'] + before['instant'] + before['ytd'] != before['rows']:
        raise RuntimeError('Unexpected source QA')
    result = build(src)
    after = summarize(result)
    print('PREWRITE RECONCILIATION QA:', after, flush=True)
    if after != before:
        raise RuntimeError('Reconciliation unexpectedly changed candidate counts')
    result.groupBy('calculation_method', 'reconciliation_status').count().orderBy(
        'calculation_method', 'reconciliation_status').show(30, False)
    result.groupBy('reconciliation_quality').count().orderBy(
        F.desc('count')).show(25, False)
    result.where(F.col('metric') == 'revenue').groupBy(
        'metric_cross_tag_status').count().show(15, False)
    bad = result.where(
        ((F.col('reconciliation_status') == 'arithmetic_match') &
         (F.col('direct_minus_ytd') != 0)) |
        ((F.col('reconciliation_status') == 'review_direct_ytd_mismatch') &
         ((F.col('direct_minus_ytd') == 0) | F.col('direct_minus_ytd').isNull())) |
        (F.col('gold_approved') == True)
    ).limit(1).count()
    if bad:
        raise RuntimeError('Invalid reconciliation classification')
    print('NOTE: Arithmetic match is provisional; exact period start / XBRL context, '+
          'taxonomies and metric-wide tag preference remain unverified.', flush=True)
    if not args.write_reconciled:
        print('PASS: STEP 6E RECONCILIATION PREFLIGHT; NO WRITES.', flush=True)
    else:
        if path_exists(spark, target):
            raise RuntimeError('Target appeared during calculation; refusing overwrite')
        print('WRITING NEW DELTA:', target, flush=True)
        result.repartition(64, 'metric', 'cal_fiscal_year_candidate').write.format(
            'delta').mode('errorifexists').save(target)
        persisted = spark.read.format('delta').load(target)
        saved = summarize(persisted)
        print('POSTWRITE RECONCILIATION QA:', saved, flush=True)
        if saved != before:
            raise RuntimeError('Postwrite counts differ from source')
        print('PASS: STEP 6E RECONCILED CANDIDATES WRITTEN; NOT GOLD-APPROVED.', flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
