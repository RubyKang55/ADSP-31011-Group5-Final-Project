#!/usr/bin/env python3
"""Step 6H-3: lossless EDGAR Company Facts source-observation validation.

DEFAULT: read-only bounded preflight (2,000 deterministic business-key observations).
FULL:    --full performs validation for ALL 2,368,173 Silver Enriched v3 rows.
PUBLISH: --full --write-validation --confirm-scope=20261111 writes NEW Delta path
         silver_enriched/companyfacts_validation_v2, refusing existing paths.

Validation is evidence about the selected FSDS SOURCE observation, not proof that
quarterly metric_value (especially YTD differences) is correct. This script NEVER
changes the source Enriched v3, never fills NULL metric_value, never approves Gold.

The CF snapshot is huge. Full preflight/write uses distributed Spark shuffles and
may incur substantial cloud compute cost. Test bounded preflight first.
"""
import argparse
import re
from pyspark.sql import SparkSession, functions as F

SCOPE = '20261111'
EXPECTED_ROWS = 2_368_173
EXPECTED_NONNULL = 2_064_441


def check(ok, message):
    if not ok:
        raise RuntimeError('6H-3 FAILED: ' + message)


def counted(predicate):
    return F.coalesce(F.sum(F.when(predicate, F.lit(1)).otherwise(F.lit(0))), F.lit(0)).cast('long')


def normalize_cik(col):
    value = F.trim(col.cast('string'))
    return F.when(value.rlike(r'^\d{1,10}$'), F.lpad(value, 10, '0'))


def exists(spark, uri):
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bucket', required=True)
    parser.add_argument('--sample-max', type=int, default=2000)
    parser.add_argument('--full', action='store_true')
    parser.add_argument('--write-validation', action='store_true')
    parser.add_argument('--confirm-scope', default=None)
    args = parser.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket):
        parser.error('Invalid bucket')
    if not 100 <= args.sample_max <= 5000:
        parser.error('--sample-max must be between 100 and 5000')
    if args.write_validation and (not args.full or args.confirm_scope != SCOPE):
        parser.error('Writing requires --full --write-validation --confirm-scope=20261111')
    if not args.write_validation and args.confirm_scope is not None:
        parser.error('--confirm-scope is only permitted for publishing')

    spark = SparkSession.builder.appName('step6h3_companyfacts_validation').getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    spark.conf.set('spark.sql.ansi.enabled', 'false')
    spark.conf.set('spark.sql.shuffle.partitions', '256' if args.full else '128')
    root = f'gs://{args.bucket}/lakehouse'
    source_path = root + '/silver_enriched/quarterly_silver_enriched_v3'
    cf_path = root + f'/silver/edgar/companyfacts/{SCOPE}/fact'
    dest_path = root + '/silver_enriched/companyfacts_validation_v2'
    print('STEP 6H-3 — EDGAR COMPANY FACTS SOURCE OBSERVATION VALIDATION', flush=True)
    print('MODE:', ('FULL PUBLISH' if args.write_validation else 'FULL READ-ONLY' if args.full
                    else f'SAMPLE {args.sample_max} READ-ONLY'), flush=True)
    for path in (source_path, cf_path):
        check(exists(spark, path + '/_delta_log/00000000000000000000.json'),
              'Missing source Delta log: ' + path)
        print('READ:', path, flush=True)
    if args.write_validation:
        check(not exists(spark, dest_path), 'Refusing to overwrite: ' + dest_path)

    eraw = spark.read.format('delta').load(source_path)
    craw = spark.read.format('delta').load(cf_path)
    req_e = {'cik_normalized', 'fiscal_year', 'fiscal_quarter', 'metric', 'uom',
             'source_accession_number', 'selected_taxonomy', 'selected_tag',
             'period_end_date', 'current_source_value', 'source_duration_quarters',
             'selected_calculation_method', 'metric_value', 'gold_approved',
             'silver_quality_status'}
    req_c = {'cik', 'accession_number', 'taxonomy', 'tag', 'unit',
             'start_date_raw', 'end_date_raw', 'value_text'}
    check(req_e.issubset(eraw.columns), 'Missing enriched fields: ' + repr(sorted(req_e-set(eraw.columns))))
    check(req_c.issubset(craw.columns), 'Missing CF fields: ' + repr(sorted(req_c-set(craw.columns))))
    baseline = eraw.agg(F.count('*').alias('rows'),
                        counted(F.col('metric_value').isNotNull()).alias('nonnull'),
                        counted(F.col('gold_approved') == True).alias('approved')).first().asDict()
    print('SOURCE BASELINE:', baseline, flush=True)
    check(baseline == {'rows': EXPECTED_ROWS, 'nonnull': EXPECTED_NONNULL, 'approved': 0},
          'Published Enriched v3 baseline drift')

    src = eraw.select(*sorted(req_e))
    # The full business key is one company + fiscal year + quarter + metric.
    # sha2 is an identifier only; its uniqueness is explicitly checked below.
    key_cols = ['cik_normalized', 'fiscal_year', 'fiscal_quarter', 'metric']
    src = src.withColumn('validation_id', F.sha2(F.to_json(F.struct(*[F.col(c) for c in key_cols])), 256))
    if not args.full:
        # The hash-based ordering is deterministic across executions; no unordered limit.
        src = src.orderBy('validation_id').limit(args.sample_max)
    src = (src.withColumn('source_end', F.to_date('period_end_date'))
              .withColumn('source_value', F.col('current_source_value').cast('decimal(38,12)'))
              .withColumn('taxonomy_family', F.lower(F.regexp_extract('selected_taxonomy', r'^([A-Za-z_-]+)/', 1)))
              .cache())
    n_source = src.count()
    distinct_keys = src.select('validation_id').distinct().count()
    check(n_source == distinct_keys, f'Business-key duplicates/hash collision: {n_source} != {distinct_keys}')
    print('INPUT ROWS:', n_source, flush=True)
    check(n_source == (EXPECTED_ROWS if args.full else min(args.sample_max, EXPECTED_ROWS)),
          'Unexpected source row count')

    # Only a handful of US-GAAP tags are in the selected v3 metrics. Prune CF tags
    # before scanning candidate accession keys; do not read 126M facts into driver.
    tags = [r['selected_tag'] for r in (src.where(F.col('selected_tag').isNotNull())
                                        .select('selected_tag').distinct().collect())]
    check(len(tags) <= 100, 'Unexpectedly many selected tags; inspect mapping')
    print('SELECTED TAGS:', len(tags), flush=True)
    filing_keys = (src.select('cik_normalized',
                              F.col('source_accession_number').alias('accession_number'))
                   .where(F.col('accession_number').isNotNull())
                   .distinct())
    cf_base = craw.select(
        normalize_cik(F.col('cik')).alias('cik_normalized'),
        F.col('accession_number'),
        F.lower(F.trim('taxonomy')).alias('cf_taxonomy'),
        F.col('tag').alias('cf_tag'),
        F.col('unit').alias('cf_unit'),
        F.to_date('start_date_raw').alias('cf_start'),
        F.to_date('end_date_raw').alias('cf_end'),
        F.col('value_text').cast('decimal(38,12)').alias('cf_value'),
    )
    # Snapshot filing presence and tag-level alignment are different questions.
    cf_filings = cf_base.select('cik_normalized', 'accession_number').join(
        filing_keys, ['cik_normalized', 'accession_number'], 'left_semi').distinct()
    cf_selected = (cf_base.where((F.col('cf_taxonomy') == 'us-gaap') & F.col('cf_tag').isin(tags))
                   .join(filing_keys, ['cik_normalized', 'accession_number'], 'left_semi')
                   .dropDuplicates(['cik_normalized', 'accession_number', 'cf_taxonomy',
                                    'cf_tag', 'cf_unit', 'cf_start', 'cf_end', 'cf_value']))

    # Limit join to exact company + accession + US-GAAP tag + unit; different
    # end dates remain eligible diagnostics (but never automatically approved).
    pairs = (src.alias('s').join(
        cf_selected.alias('c'),
        (F.col('s.cik_normalized') == F.col('c.cik_normalized')) &
        (F.col('s.source_accession_number') == F.col('c.accession_number')) &
        (F.col('s.selected_tag') == F.col('c.cf_tag')) &
        (F.col('s.uom') == F.col('c.cf_unit')) &
        (F.col('s.taxonomy_family') == F.col('c.cf_taxonomy')),
        'left'
    ).select(
        F.col('s.validation_id').alias('validation_id'),
        F.col('s.source_end').alias('source_end'),
        F.col('s.source_value').alias('source_value'),
        F.col('s.selected_calculation_method').alias('method'),
        F.col('s.source_duration_quarters').alias('source_quarters'),
        F.col('c.cf_end').alias('cf_end'),
        F.col('c.cf_start').alias('cf_start'),
        F.col('c.cf_value').alias('cf_value'),
        F.col('c.cf_tag').alias('cf_tag')
    ))
    exact_end = F.col('cf_end') == F.col('source_end')
    equal_value = F.col('cf_value').eqNullSafe(F.col('source_value')) & F.col('cf_value').isNotNull()
    day_gap = F.abs(F.datediff(F.col('cf_end'), F.col('source_end')))
    near = (day_gap <= F.lit(7)) & (day_gap > F.lit(0))
    duration_days = F.datediff(F.col('cf_end'), F.col('cf_start')) + F.lit(1)
    quarter = F.col('source_quarters')
    plausible = (((quarter == 1) & duration_days.between(60, 120)) |
                 ((quarter == 2) & duration_days.between(145, 215)) |
                 ((quarter == 3) & duration_days.between(235, 305)) |
                 ((quarter == 4) & duration_days.between(330, 390)))
    is_instant = F.col('method') == 'instant_balance'
    matched_exact = exact_end & equal_value
    matched_near = near & equal_value
    # Record candidate semantics but never grant accounting or Gold approval.
    agg = pairs.groupBy('validation_id').agg(
        counted(F.col('cf_tag').isNotNull()).alias('same_tag_unit_cf_rows'),
        counted(exact_end).alias('exact_end_cf_rows'),
        counted(matched_exact).alias('exact_value_rows'),
        counted(matched_near).alias('near_value_rows'),
        F.countDistinct(F.when(matched_exact, F.col('cf_start'))).alias('exact_distinct_starts'),
        F.countDistinct(F.when(matched_near, F.col('cf_start'))).alias('near_distinct_starts'),
        F.countDistinct(F.when(exact_end, F.col('cf_value'))).alias('exact_distinct_values'),
        counted(matched_exact & (is_instant & F.col('cf_start').isNull() |
                                  ~is_instant & plausible)).alias('exact_plausible_rows'),
        counted(matched_near & (is_instant & F.col('cf_start').isNull() |
                                 ~is_instant & plausible)).alias('near_plausible_rows'),
        counted(matched_exact & ~is_instant & F.col('cf_start').isNull()).alias('exact_missing_start_rows'),
        F.min(F.when(matched_near, day_gap)).alias('nearest_matching_value_day_gap'),
        F.min(F.when(matched_exact | matched_near, F.col('cf_start'))).alias('matching_min_start'),
        F.max(F.when(matched_exact | matched_near, F.col('cf_start'))).alias('matching_max_start'),
        F.min(F.when(matched_exact | matched_near, duration_days)).alias('matching_min_duration_days'),
        F.max(F.when(matched_exact | matched_near, duration_days)).alias('matching_max_duration_days'),
    )
    # Every source observation must remain exactly one row after aggregation.
    out = (src.alias('s').join(agg.alias('a'),
            F.col('s.validation_id') == F.col('a.validation_id'), 'left')
           .select(*[F.col('s.' + x).alias(x) for x in src.columns],
                   *[F.col('a.' + x).alias(x) for x in agg.columns if x != 'validation_id']))
    out = (out.alias('s').join(cf_filings.alias('f'),
           (F.col('s.cik_normalized') == F.col('f.cik_normalized')) &
           (F.col('s.source_accession_number') == F.col('f.accession_number')), 'left')
           .select(*[F.col('s.' + x).alias(x) for x in out.columns],
                   F.col('f.accession_number').isNotNull().alias('cf_filing_present')))
    for n in ('same_tag_unit_cf_rows', 'exact_end_cf_rows', 'exact_value_rows',
              'near_value_rows', 'exact_distinct_starts', 'near_distinct_starts',
              'exact_distinct_values', 'exact_plausible_rows', 'near_plausible_rows',
              'exact_missing_start_rows'):
        out = out.withColumn(n, F.coalesce(F.col(n), F.lit(0)).cast('long'))
    eligible = (F.col('source_accession_number').isNotNull() &
                F.col('cik_normalized').isNotNull() &
                F.col('selected_tag').isNotNull() &
                F.col('uom').isNotNull() &
                F.col('source_end').isNotNull() &
                F.col('source_value').isNotNull() &
                (F.col('taxonomy_family') == 'us-gaap'))
    out = out.withColumn('source_match_status',
        F.when(~eligible, F.lit('not_eligible_source_observation'))
         .when(~F.col('cf_filing_present'), F.lit('cf_filing_not_in_snapshot'))
         .when(F.col('exact_value_rows') > 0, F.lit('exact_source_value_found'))
         .when(F.col('near_value_rows') > 0, F.lit('near_date_source_value_candidate'))
         .when(F.col('same_tag_unit_cf_rows') == 0, F.lit('cf_tag_unit_key_not_found'))
         .when(F.col('exact_end_cf_rows') > 0, F.lit('exact_end_value_mismatch'))
         .otherwise(F.lit('cf_end_date_not_found')))
    out = out.withColumn('period_diagnostic',
        F.when(F.col('exact_value_rows') > 0,
            F.when(F.col('exact_plausible_rows') > 0, 'exact_match_duration_plausible_not_verified')
             .otherwise('exact_match_period_review'))
         .when(F.col('near_value_rows') > 0,
            F.when(F.col('near_plausible_rows') > 0, 'near_match_duration_plausible_not_verified')
             .otherwise('near_match_period_review'))
         .otherwise('not_applicable_no_value_match'))
    # Even exact value + rough duration is *not* a verified fiscal period.
    out = (out.withColumn('accounting_basis_verified', F.lit(False))
              .withColumn('quarterly_arithmetic_verified', F.lit(False))
              .withColumn('gold_approved', F.lit(False))
              .withColumn('validation_scope', F.lit(SCOPE))
              .withColumn('validation_version', F.lit('6h3_v1')))
    final_cols = key_cols + [
        'validation_id', 'source_accession_number', 'selected_tag', 'selected_taxonomy',
        'uom', 'period_end_date', 'current_source_value', 'selected_calculation_method',
        'source_duration_quarters', 'metric_value', 'silver_quality_status',
        'cf_filing_present', 'source_match_status', 'period_diagnostic',
        'same_tag_unit_cf_rows', 'exact_end_cf_rows', 'exact_value_rows',
        'near_value_rows', 'exact_distinct_starts', 'near_distinct_starts',
        'exact_distinct_values', 'exact_plausible_rows', 'near_plausible_rows',
        'exact_missing_start_rows', 'nearest_matching_value_day_gap',
        'matching_min_start', 'matching_max_start', 'matching_min_duration_days',
        'matching_max_duration_days', 'accounting_basis_verified',
        'quarterly_arithmetic_verified', 'gold_approved', 'validation_scope',
        'validation_version']
    # Data quality fix for Parquet WRITE_ANCIENT_DATETIME.
    # Preserve anomalous calendar dates as strings with explicit flags, and use
    # NULL in typed Date columns only for dates below the supported threshold.
    # Never silently substitute 0202-02-01 -> 2022-02-01 or mark as verified.
    # The raw CF Silver Delta table is unchanged.
    final = out.select(*final_cols)
    date_columns = ['period_end_date', 'matching_min_start', 'matching_max_start']
    for date_col in date_columns:
        bad = F.col(date_col).isNotNull() & (F.col(date_col) < F.lit('1582-10-15').cast('date'))
        final = (final.withColumn(date_col + '_ancient_raw',
                                  F.when(bad, F.date_format(F.col(date_col), 'yyyy-MM-dd')))
                      .withColumn(date_col + '_ancient_flag', bad)
                      .withColumn(date_col, F.when(bad, F.lit(None).cast('date'))
                                                  .otherwise(F.col(date_col))))
    final = final.withColumn('has_ancient_date',
        F.col('period_end_date_ancient_flag') |
        F.col('matching_min_start_ancient_flag') |
        F.col('matching_max_start_ancient_flag'))
    # The bad minimum is not evidence of a valid period even when some other
    # matched CF row has a plausible duration.
    final = final.withColumn('period_diagnostic',
        F.when(F.col('has_ancient_date'), F.lit('review_anomalous_source_date'))
         .otherwise(F.col('period_diagnostic')))
    final = final.withColumn('validation_version', F.lit('6h3_v2')).cache()
    bad_stats = final.agg(
        counted(F.col('period_end_date_ancient_flag')).alias('bad_period_end'),
        counted(F.col('matching_min_start_ancient_flag')).alias('bad_matching_min_start'),
        counted(F.col('matching_max_start_ancient_flag')).alias('bad_matching_max_start'),
        counted(F.col('has_ancient_date')).alias('bad_any')).first().asDict()
    print('ANCIENT DATE QUARANTINE QA:', bad_stats, flush=True)
    print('ANCIENT DATE EXAMPLES:', flush=True)
    final.where('has_ancient_date').select(
        *key_cols, 'source_accession_number', 'source_match_status',
        'matching_min_start_ancient_raw', 'matching_min_start',
        'matching_max_start', 'period_diagnostic').show(20, truncate=False)
    # Fail closed: all typed Date values to be persisted must meet the lower
    # boundary. This is checked on all rows when --full is set.
    remaining = final.agg(*[
        counted(F.col(c).isNotNull() & (F.col(c) < F.lit('1582-10-15').cast('date'))).alias(c)
        for c in date_columns]).first().asDict()
    print('REMAINING ANCIENT DATE QA:', remaining, flush=True)
    check(all(v == 0 for v in remaining.values()), 'Ancient typed date remains after quarantine')

    stats = final.agg(F.count('*').alias('rows'),
                      F.countDistinct('validation_id').alias('keys'),
                      counted(F.col('gold_approved') == True).alias('approved'),
                      counted(F.col('metric_value').isNotNull()).alias('nonnull'),
                      counted(F.col('source_match_status') == 'exact_source_value_found').alias('exact'),
                      counted(F.col('source_match_status') == 'near_date_source_value_candidate').alias('near')).first().asDict()
    print('VALIDATION QA:', stats, flush=True)
    if args.full:
        check(bad_stats == {'bad_period_end': 0, 'bad_matching_min_start': 1, 'bad_matching_max_start': 0, 'bad_any': 1}, 'Anomaly count changed; inspect source before writing')
    check(stats['rows'] == n_source and stats['keys'] == n_source, 'Validation cardinality/key mismatch')
    check(stats['approved'] == 0, 'Gold approval must remain zero')
    if args.full:
        check(stats['nonnull'] == EXPECTED_NONNULL, 'NULL metric_value baseline changed')
    print('STATUS BREAKDOWN:', flush=True)
    final.groupBy('source_match_status', 'selected_calculation_method').count().orderBy(
        'source_match_status', 'selected_calculation_method').show(100, truncate=False)
    print('PERIOD BREAKDOWN:', flush=True)
    final.groupBy('period_diagnostic').count().orderBy('period_diagnostic').show(20, truncate=False)
    print('MULTIPLE CANDIDATE COUNTS:', flush=True)
    final.agg(counted(F.col('exact_distinct_values') > 1).alias('exact_multi_values'),
              counted(F.col('exact_distinct_starts') > 1).alias('exact_multi_starts'),
              counted(F.col('near_distinct_starts') > 1).alias('near_multi_starts')).show(truncate=False)
    print('EXAMPLES REQUIRING REVIEW:', flush=True)
    final.where(~F.col('source_match_status').isin('exact_source_value_found')).select(
        *key_cols, 'source_accession_number', 'source_match_status',
        'period_diagnostic', 'nearest_matching_value_day_gap').limit(15).show(15, truncate=False)

    if args.write_validation:
        check(not exists(spark, dest_path), 'Destination appeared during validation; refusing overwrite')
        print('PUBLISH NEW DELTA TABLE:', dest_path, flush=True)
        final.write.format('delta').mode('errorifexists').save(dest_path)
        persisted = spark.read.format('delta').load(dest_path)
        persisted_stats = persisted.agg(F.count('*').alias('rows'),
                                        F.countDistinct('validation_id').alias('keys'),
                                        counted(F.col('gold_approved') == True).alias('approved'),
                                        counted(F.col('metric_value').isNotNull()).alias('nonnull'),
                                        counted(F.col('has_ancient_date')).alias('anomalies')).first().asDict()
        print('POST-WRITE QA:', persisted_stats, flush=True)
        check(persisted_stats == {'rows': EXPECTED_ROWS, 'keys': EXPECTED_ROWS, 'approved': 0, 'nonnull': EXPECTED_NONNULL, 'anomalies': 1},
              'Persisted validation does not reconcile to source baseline')
        print('PASS: STEP 6H-3 VALIDATION PUBLISHED; SOURCE TABLES UNCHANGED.', flush=True)
    else:
        print('PASS: STEP 6H-3 PREFLIGHT; READ ONLY / NO WRITES.', flush=True)
    final.unpersist()
    src.unpersist()
    spark.stop()


if __name__ == '__main__':
    main()
