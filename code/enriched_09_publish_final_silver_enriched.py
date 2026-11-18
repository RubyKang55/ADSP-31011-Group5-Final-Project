"""Step 6I-2: integrate four committed Silver Enriched Delta tables.

Default: full read-only preflight. Optional --publish writes a NEW Delta table,
never overwrites an existing path. All values remain provisional; Gold approval
is NEVER inferred from EDGAR source-value matching.

Run:
 bash code/submit_batch.sh enriched_09_publish_final_silver_enriched.py
 bash code/submit_batch.sh enriched_09_publish_final_silver_enriched.py --publish --confirm-scope=20261111
"""
import argparse
import re
from pyspark.sql import SparkSession, Window, functions as F

EXPECTED = 2368173
NONNULL = 2064441
KEY = ['cik_normalized', 'fiscal_year', 'fiscal_quarter', 'metric']


def require(condition, message):
    if not condition:
        raise RuntimeError('QA FAILED: ' + message)


def stats(df):
    return df.agg(F.count('*').alias('rows'),
                  F.countDistinct(*KEY).alias('keys'),
                  F.sum(F.when(F.col('metric_value').isNotNull(), 1).otherwise(0)).alias('nonnull'),
                  F.sum(F.when(F.col('gold_approved') == True, 1).otherwise(0)).alias('approved'),
                  F.sum(F.when(F.col('has_ancient_date') == True, 1).otherwise(0)).alias('ancient')).first().asDict()


def inspect_stats(df, label):
    s = stats(df)
    print(label, s, flush=True)
    require(s == dict(rows=EXPECTED, keys=EXPECTED, nonnull=NONNULL, approved=0, ancient=1),
            label + ' row count, keys, metric nulls, approval or anomaly changed')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bucket', required=True)
    parser.add_argument('--publish', action='store_true')
    parser.add_argument('--confirm-scope', default='')
    args = parser.parse_args()
    require(bool(re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket)), 'invalid bucket')
    if args.publish:
        require(args.confirm_scope == '20261111', 'publish requires --confirm-scope=20261111')

    spark = SparkSession.builder.appName('step6i2_final_silver_enriched_publish').getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    spark.conf.set('spark.sql.shuffle.partitions', '192')
    root = f'gs://{args.bucket}/lakehouse/silver_enriched'
    dst = root + '/final_silver_enriched_v1'
    print('STEP 6I-2 FINAL SILVER ENRICHED', flush=True)
    print('MODE:', 'PUBLISH NEW TABLE' if args.publish else 'READ ONLY PREFLIGHT', flush=True)
    source = {name: spark.read.format('delta').load(root + '/' + sub) for name, sub in {
        'metrics': 'quarterly_silver_enriched_v3',
        'validation': 'companyfacts_validation_v2',
        'links': 'company_filing_links_v1',
        'history': 'company_history_scd2_v1',
    }.items()}
    m, v, l, h = (source[x] for x in ['metrics', 'validation', 'links', 'history'])
    require(m.count() == EXPECTED and v.count() == EXPECTED, 'source row count changed')
    require(v.select(*KEY).distinct().count() == EXPECTED, 'validation duplicate keys')
    require(l.count() == 440233 and l.select('cik_normalized','accession_number').distinct().count() == 440233,
            'filing links changed or duplicated')
    require(h.count() == 28350, 'company history version count changed')

    # Validate history intervals before using an ASOF join.
    hw = Window.partitionBy('cik_normalized').orderBy('valid_from_observed')
    ordered = h.select('cik_normalized','valid_from_observed','valid_to_observed').withColumn(
        'prior_to', F.lag('valid_to_observed').over(hw))
    require(ordered.where((F.col('valid_to_observed').isNotNull() &
                           (F.col('valid_to_observed') <= F.col('valid_from_observed'))) |
                          (F.col('prior_to').isNotNull() &
                           (F.col('valid_from_observed') < F.col('prior_to')))).limit(1).count() == 0,
            'overlapping/invalid history intervals')
    require(h.select('cik_normalized','valid_from_observed').distinct().count() == 28350,
            'duplicate observed history start timestamps')

    # Preserve all original FSDS computed values and selection/provenance columns.
    validation_extras = [
        'validation_id', 'source_match_status', 'period_diagnostic',
        'has_ancient_date', 'matching_min_start', 'matching_max_start',
        'matching_min_start_ancient_raw', 'matching_min_start_ancient_flag',
        'matching_max_start_ancient_raw', 'matching_max_start_ancient_flag',
        'period_end_date_ancient_raw', 'period_end_date_ancient_flag',
        'validation_version', 'nearest_matching_value_day_gap',
    ]
    present_extras = [x for x in validation_extras if x in v.columns]
    require({'validation_id','source_match_status','period_diagnostic','has_ancient_date',
             'matching_min_start_ancient_raw'}.issubset(set(present_extras)),
            'required validation columns missing')
    vsel = v.select(*KEY, F.col('source_accession_number').alias('validation_accession'),
                    F.col('metric_value').alias('validation_metric_value'),
                    F.col('gold_approved').alias('validation_gold_approved'),
                    *[F.col(x).alias('cf_' + x) for x in present_extras])
    j1 = m.join(vsel, KEY, 'left')
    require(j1.count() == EXPECTED, 'validation join expanded/shrank rows')
    failure = j1.where(F.col('cf_validation_id').isNull() |
                       ~F.col('source_accession_number').eqNullSafe(F.col('validation_accession')) |
                       ~F.col('metric_value').eqNullSafe(F.col('validation_metric_value')) |
                       (F.col('validation_gold_approved') == True))
    require(failure.limit(1).count() == 0, 'validation join mismatch')
    j1 = j1.drop('validation_accession','validation_metric_value','validation_gold_approved')

    lsel = l.select(F.col('cik_normalized').alias('link_cik'),
                    F.col('accession_number').alias('link_accession'),
                    'filing_link_status', 'fsds_accepted_at')
    j2 = (j1.alias('m').join(lsel.alias('l'),
          (F.col('m.cik_normalized') == F.col('l.link_cik')) &
          (F.col('m.source_accession_number') == F.col('l.link_accession')), 'left')
          .drop('link_cik','link_accession')
          .withColumn('history_asof_at', F.coalesce('current_accepted_at', 'fsds_accepted_at')))
    require(j2.count() == EXPECTED, 'filing link join expanded/shrank rows')
    require(j2.where(F.col('history_asof_at').isNull()).limit(1).count() == 0,
            'missing history anchor timestamps')

    hs = h.select(F.col('cik_normalized').alias('hist_cik'),
                 F.col('company_name').alias('observed_company_name'),
                 F.col('sic').alias('observed_sic'),
                 F.col('fiscal_year_end').alias('observed_fiscal_year_end'),
                 'valid_from_observed', 'valid_to_observed',
                 'company_has_timestamp_conflict')
    join_cond = ((F.col('m.cik_normalized') == F.col('h.hist_cik')) &
                 (F.col('m.history_asof_at') >= F.col('h.valid_from_observed')) &
                 (F.col('h.valid_to_observed').isNull() |
                  (F.col('m.history_asof_at') < F.col('h.valid_to_observed'))))
    final = (j2.alias('m').join(F.broadcast(hs).alias('h'), join_cond, 'left')
             .drop('hist_cik')
             .withColumn('integration_version', F.lit('6i2_v1'))
             .withColumn('history_semantics', F.lit('first_observed_filing_not_legal_effective_date'))
             .withColumn('accounting_approval_status', F.lit('not_verified')))
    require(final.where(F.col('valid_from_observed').isNull()).limit(1).count() == 0,
            'missing ASOF history versions')
    # Do not change Gold approval; only carry through the original source status.
    final = final.withColumn('has_ancient_date', F.col('cf_has_ancient_date'))
    inspect_stats(final, 'FINAL INTEGRATION QA')
    review = final.agg(
        F.sum(F.when(F.col('filing_link_status') == 'missing_in_edgar_snapshot', 1).otherwise(0)).alias('missing_edgar_links'),
        F.sum(F.when(F.col('company_has_timestamp_conflict') == True, 1).otherwise(0)).alias('history_conflict_rows'),
        F.sum(F.when(F.col('cf_source_match_status') == 'exact_source_value_found', 1).otherwise(0)).alias('cf_exact'),
        F.sum(F.when(F.col('cf_source_match_status') == 'near_date_source_value_candidate', 1).otherwise(0)).alias('cf_near')).first().asDict()
    print('PROVENANCE QA:', review, flush=True)
    require(review == dict(missing_edgar_links=7, history_conflict_rows=570,
                           cf_exact=2187692, cf_near=175041), 'provenance QA changed')
    print('NOTE: CF source-value match is NOT accounting, YTD subtraction or Gold approval.', flush=True)

    if args.publish:
        # The prior failed companyfacts_validation_v1 directory is untouched.
        dest_obj = spark._jvm.org.apache.hadoop.fs.Path(dst)
        fs = dest_obj.getFileSystem(spark._jsc.hadoopConfiguration())
        require(not fs.exists(dest_obj),
                'destination exists; refusing overwrite: ' + dst)
        print('PUBLISH NEW DELTA:', dst, flush=True)
        final.write.format('delta').mode('errorifexists').save(dst)
        committed = spark.read.format('delta').load(dst)
        inspect_stats(committed, 'POST-WRITE QA')
        print('POST-WRITE PROVENANCE:', committed.agg(
            F.sum(F.when(F.col('filing_link_status') == 'missing_in_edgar_snapshot', 1).otherwise(0)).alias('missing_edgar_links'),
            F.sum(F.when(F.col('company_has_timestamp_conflict') == True, 1).otherwise(0)).alias('history_conflict_rows')).first().asDict(), flush=True)
        print('PASS: STEP 6I-2 FINAL SILVER ENRICHED DELTA PUBLISHED.', flush=True)
    else:
        print('PASS: STEP 6I-2 FULL PREFLIGHT; READ ONLY / NO WRITES.', flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
