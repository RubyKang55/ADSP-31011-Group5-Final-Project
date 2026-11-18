"""Step 6A: canonical FSDS Silver -> mapped, traceable metric-source candidates.

Read-only by default. The write flag creates ONE NEW Delta table; it never
modifies Silver or any legacy Silver-Enriched candidate directory.

Required wrapper usage:
  bash code/submit_batch.sh enriched_01_source_history.py
  bash code/submit_batch.sh enriched_01_source_history.py --write-enriched-candidates --confirm-scope=full_2009__2026q3

Precondition: upload config/metric_map.csv to
  gs://<bucket>/lakehouse/config/metric_map.csv
"""
import argparse
import re
from functools import reduce
from pyspark.sql import SparkSession, functions as F

SCOPE = 'full_2009__2026q3'
OUTPUT_NAME = 'source_history_v1'
EXPECTED_METRICS = 8
EXPECTED_TAGS = 10


def path_exists(spark, uri):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(path)


def check_required(df, columns, source):
    missing = sorted(set(columns) - set(df.columns))
    if missing:
        raise RuntimeError(f'{source}: missing required columns: {missing}')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bucket', required=True)
    p.add_argument('--write-enriched-candidates', action='store_true')
    p.add_argument('--confirm-scope')
    p.add_argument('--config-prefix', default=None,
                   help='Optional gs://.../lakehouse/config directory (must be in same bucket)')
    a = p.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', a.bucket):
        p.error('invalid bucket')
    if a.write_enriched_candidates and a.confirm_scope != SCOPE:
        p.error(f'write requires --confirm-scope={SCOPE}')
    if not a.write_enriched_candidates and a.confirm_scope:
        p.error('--confirm-scope is only for writing')
    base = f'gs://{a.bucket}/lakehouse'
    cfgdir = a.config_prefix or (base + '/config')
    if not cfgdir.startswith(f'gs://{a.bucket}/lakehouse/config'):
        p.error('config-prefix must remain under same bucket lakehouse/config')
    map_path = cfgdir.rstrip('/') + '/metric_map.csv'
    output = f'{base}/silver_enriched/{OUTPUT_NAME}'
    spark = (SparkSession.builder
             .appName('canonical_silver_enriched_source_history_v1').getOrCreate())
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    spark.conf.set('spark.sql.ansi.enabled', 'false')
    print('STEP 6A — SOURCE HISTORY; ' + ('WRITE NEW CANDIDATES' if a.write_enriched_candidates else 'READ ONLY / NO WRITES'), flush=True)
    print('MAP:', map_path, flush=True)
    print('OUTPUT:', output, flush=True)
    if a.write_enriched_candidates and path_exists(spark, output):
        raise RuntimeError('Output already exists; no overwrite permitted: ' + output)
    if not path_exists(spark, map_path):
        raise RuntimeError('Missing GCS metric map. Upload config/metric_map.csv first: ' + map_path)

    mapping = (spark.read.option('header', True).option('multiLine', True)
               .option('quote', '"').csv(map_path)
               .select('metric','tag','taxonomy','uom','period_type',
                       'mapping_status','approval_status', 'expected_duration_quarters')
               .cache())
    expected_cols = {'metric','tag','taxonomy','uom','period_type',
                     'mapping_status','approval_status','expected_duration_quarters'}
    check_required(mapping, expected_cols, 'metric_map.csv')
    map_stats = mapping.agg(
        F.count('*').alias('rows'),
        F.countDistinct('metric').alias('metrics'),
        F.countDistinct('tag').alias('tags'),
        F.countDistinct(F.struct('tag','uom')).alias('tag_unit_pairs'),
        F.sum(F.when(F.col('approval_status') != 'pending_validation',1).otherwise(0)).alias('approved_rows'),
        F.sum(F.when(F.col('taxonomy') != 'us-gaap',1).otherwise(0)).alias('non_gaap'),
        F.sum(F.when(~F.col('period_type').isin('instant','duration'),1).otherwise(0)).alias('bad_period')
    ).first().asDict()
    print('METRIC MAP QA:', map_stats, flush=True)
    if (map_stats['rows'] != EXPECTED_TAGS or map_stats['metrics'] != EXPECTED_METRICS
            or map_stats['tags'] != EXPECTED_TAGS
            or map_stats['tag_unit_pairs'] != EXPECTED_TAGS
            or map_stats['approved_rows'] != 0 or map_stats['non_gaap'] != 0
            or map_stats['bad_period'] != 0):
        raise RuntimeError('Metric map scope/status unexpected. Review config before building.')

    parts = []
    for year in range(2009, 2027):
        quarters = [f'{year}q{q}' for q in range(1, 4 if year == 2026 else 5)]
        scope = '__'.join(quarters)
        path = f'{base}/silver/fsds/{scope}/fact_reported'
        if not path_exists(spark, path + '/_delta_log/00000000000000000000.json'):
            raise RuntimeError('Missing committed canonical source: ' + path)
        df = spark.read.format('delta').load(path)
        columns = ['adsh','cik','tag','version','uom','fact_date','duration_quarters',
                   'numeric_value','form','filed_date','accepted_at','source_quarter',
                   'segments','coreg','value_raw','ddate_raw','qtrs_raw','_source_file']
        check_required(df, columns, path)
        projected = (df.select(*columns)
                     .withColumn('source_annual_scope', F.lit(scope))
                     .withColumn('source_publication_year', F.lit(year)))
        parts.append(projected)

    source = reduce(lambda x, y: x.unionByName(y), parts)
    # Only the approved *concept list* is consumed. No accounting metric has
    # approval_status=approved at this stage.
    mapped = (source.join(F.broadcast(mapping), ['tag', 'uom'], 'inner')
              .where(F.col('version').startswith('us-gaap/'))
              .withColumn('cik_normalized', F.lpad(F.col('cik').cast('string'),10,'0'))
              .withColumn('metric_context_status',
                  F.when(F.col('numeric_value').isNull(), 'review_missing_value')
                   .when(F.col('adsh').isNull() | F.col('filed_date').isNull(), 'review_missing_filing_identity')
                   .when(F.col('fact_date').isNull(), 'review_missing_period_end')
                   .when(F.col('period_type') == 'instant',
                       F.when(F.col('duration_quarters') == 0, 'provisional_instant_source')
                        .otherwise('review_wrong_instant_duration'))
                   .when(F.col('duration_quarters').between(1,4), 'provisional_duration_source')
                   .otherwise('review_nonstandard_duration'))
              .withColumn('observation_kind',
                  F.when(F.col('period_type') == 'instant','instant_balance')
                   .when(F.col('duration_quarters') == 1,'direct_quarter_candidate')
                   .when(F.col('duration_quarters').between(2,3),'cumulative_candidate')
                   .when(F.col('duration_quarters') == 4,'annual_candidate')
                   .otherwise('review_period'))
              .withColumn('fiscal_calendar_status',F.lit('not_yet_derived'))
              .withColumn('source_selection_status',F.lit('not_yet_selected'))
              .withColumn('metric_approval_status',F.lit('pending_validation'))
              .withColumn('gold_approved',F.lit(False)))

    # Entire join and mapping cardinality can be audited without inventing
    # expected metric row counts or relying on legacy experimental tables.
    stats = mapped.agg(F.count('*').alias('rows'),
        F.countDistinct('source_publication_year').alias('source_years'),
        F.countDistinct('metric').alias('metrics'),
        F.countDistinct('tag').alias('tags'),
        F.sum(F.when(F.col('gold_approved'),1).otherwise(0)).alias('gold_approved_rows'),
        F.sum(F.when(F.col('source_annual_scope').isNull(),1).otherwise(0)).alias('missing_scope'),
        F.sum(F.when(F.col('source_selection_status') != 'not_yet_selected',1).otherwise(0)).alias('selected_rows')
    ).first().asDict()
    print('PREWRITE SOURCE CANDIDATE QA:', stats, flush=True)
    mapped.groupBy('metric','metric_context_status').count().orderBy('metric','metric_context_status').show(80,truncate=False)
    if (stats['rows'] <= 0 or stats['source_years'] != 18 or stats['metrics'] != 8
            or stats['tags'] != 10 or stats['gold_approved_rows'] != 0
            or stats['missing_scope'] != 0 or stats['selected_rows'] != 0):
        raise RuntimeError('Source candidate prewrite validation failed')
    if not a.write_enriched_candidates:
        print('PASS: STEP 6A SOURCE CANDIDATE PREFLIGHT; NO WRITES.', flush=True)
        spark.stop(); return

    print('WRITING NEW DELTA:',output,flush=True)
    (mapped.repartition(72,'source_publication_year','metric')
      .write.format('delta').mode('errorifexists')
      .partitionBy('source_publication_year').save(output))
    saved = spark.read.format('delta').load(output)
    after = saved.agg(F.count('*').alias('rows'),
        F.countDistinct('source_publication_year').alias('source_years'),
        F.countDistinct('metric').alias('metrics'),
        F.countDistinct('tag').alias('tags'),
        F.sum(F.when(F.col('gold_approved'),1).otherwise(0)).alias('gold_approved_rows'),
        F.sum(F.when(F.col('source_annual_scope').isNull(),1).otherwise(0)).alias('missing_scope'),
        F.sum(F.when(F.col('source_selection_status') != 'not_yet_selected',1).otherwise(0)).alias('selected_rows')
    ).first().asDict()
    print('POSTWRITE SOURCE CANDIDATE QA:',after,flush=True)
    if after != stats:
        raise RuntimeError('Persisted source candidates differ from prewrite totals')
    print('PASS: STEP 6A SOURCE HISTORY WRITTEN AND COUNT VERIFIED; NOT FINAL SILVER ENRICHED.',flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
