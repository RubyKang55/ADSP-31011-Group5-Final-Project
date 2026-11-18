"""Step 6B: source_history_v1 -> provisional fiscal-calendar candidates.

READ ONLY by default. The optional write creates one NEW Delta table at
silver_enriched/fiscal_calendar_v1. No input or legacy table is modified.

Fiscal quarter candidates are anchored to a *unique* 10-K FY period end for
(CIK, fiscal_year), with a +/-15 day end-date tolerance. No quarter is
assigned when the mapping is missing or ambiguous. This is NOT final fiscal
calendar approval or quarterly metric selection.

Wrapper:
  bash code/submit_batch.sh enriched_02_fiscal_calendar.py
  bash code/submit_batch.sh enriched_02_fiscal_calendar.py --write-calendar --confirm-scope=full_2009__2026q3
"""
import argparse
import re
from functools import reduce
from pyspark.sql import SparkSession, functions as F

SCOPE = 'full_2009__2026q3'
OUT = 'fiscal_calendar_v1'
TOLERANCE_DAYS = 15


def exists(spark, uri):
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def require(df, cols, label):
    absent = sorted(set(cols) - set(df.columns))
    if absent:
        raise RuntimeError(f'{label}: missing columns {absent}')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bucket', required=True)
    p.add_argument('--write-calendar', action='store_true')
    p.add_argument('--confirm-scope')
    args = p.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket):
        p.error('invalid bucket')
    if args.write_calendar and args.confirm_scope != SCOPE:
        p.error(f'write requires --confirm-scope={SCOPE}')
    if not args.write_calendar and args.confirm_scope:
        p.error('--confirm-scope can only be used with --write-calendar')

    spark = (SparkSession.builder
             .appName('canonical_enriched_fiscal_calendar_v1').getOrCreate())
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    spark.conf.set('spark.sql.ansi.enabled', 'false')
    base = f'gs://{args.bucket}/lakehouse'
    source_path = base + '/silver_enriched/source_history_v1'
    destination = base + '/silver_enriched/' + OUT
    print('STEP 6B — FISCAL CALENDAR; ' +
          ('WRITE NEW CANDIDATES' if args.write_calendar else 'READ ONLY / NO WRITES'), flush=True)
    print('SOURCE:', source_path, flush=True)
    print('TARGET:', destination, flush=True)
    if args.write_calendar and exists(spark, destination):
        raise RuntimeError('Destination exists; refusing overwrite: ' + destination)
    if not exists(spark, source_path + '/_delta_log/00000000000000000000.json'):
        raise RuntimeError('Step 6A committed Delta source not found')

    source = spark.read.format('delta').load(source_path)
    require(source, ['cik_normalized','adsh','source_quarter','fact_date','metric',
                     'source_publication_year','gold_approved','fiscal_calendar_status',
                     'source_selection_status'], 'source_history_v1')
    source_rows = source.count()
    print('SOURCE HISTORY ROWS:', source_rows, flush=True)
    if source_rows <= 0:
        raise RuntimeError('No source candidate rows')

    parts = []
    for year in range(2009, 2027):
        quarters = [f'{year}q{q}' for q in range(1, 4 if year == 2026 else 5)]
        scope = '__'.join(quarters)
        fp = f'{base}/silver/fsds/{scope}/filing'
        if not exists(spark, fp + '/_delta_log/00000000000000000000.json'):
            raise RuntimeError('Missing committed canonical filing source: ' + fp)
        data = spark.read.format('delta').load(fp)
        require(data, ['adsh','cik','form','fiscal_year','fiscal_period',
                       'period_end','filed_date','source_quarter'], fp)
        parts.append(data.select('adsh','cik','form','fiscal_year','fiscal_period',
                                 'period_end','filed_date','source_quarter'))
    filing_all = reduce(lambda x, y: x.unionByName(y), parts)
    filing = (filing_all.select(
        'adsh', 'source_quarter',
        F.lpad(F.col('cik').cast('string'), 10, '0').alias('filing_cik_normalized'),
        F.col('form').alias('filing_form'),
        F.col('fiscal_year').cast('int').alias('filing_fiscal_year'),
        F.col('fiscal_period').alias('filing_fiscal_period'),
        F.col('period_end').alias('filing_period_end'),
        F.col('filed_date').alias('filing_filed_date')))

    filing_summary = filing.agg(
        F.count('*').alias('rows'),
        F.countDistinct(F.struct('adsh','source_quarter')).alias('distinct_join_keys'),
        F.sum(F.when(F.col('filing_cik_normalized').isNull(),1).otherwise(0)).alias('missing_cik')
    ).first().asDict()
    print('FILING INPUT QA:', filing_summary, flush=True)
    if filing_summary['rows'] != filing_summary['distinct_join_keys'] or filing_summary['missing_cik']:
        raise RuntimeError('Filing reference not unique on (adsh, source_quarter)')

    # Unique per-issuer fiscal-year annual anchors, from the filing metadata.
    annual_input = filing.where(
        (F.col('filing_form') == '10-K') &
        (F.col('filing_fiscal_period') == 'FY') &
        F.col('filing_fiscal_year').isNotNull() &
        F.col('filing_period_end').isNotNull() &
        F.col('filing_filed_date').isNotNull() &
        (F.col('filing_period_end') <= F.col('filing_filed_date'))
    )
    anchor_groups = annual_input.groupBy('filing_cik_normalized','filing_fiscal_year').agg(
        F.countDistinct('filing_period_end').alias('annual_end_count'),
        F.min('filing_period_end').alias('candidate_annual_end'),
        F.countDistinct('adsh').alias('annual_filing_count'))
    anchor_quality = anchor_groups.groupBy('annual_end_count').count().orderBy('annual_end_count')
    print('ANNUAL ANCHOR END-COUNT DISTRIBUTION:',flush=True)
    anchor_quality.show(15,truncate=False)

    annual = anchor_groups.where(F.col('annual_end_count') == 1).select(
        F.col('filing_cik_normalized').alias('anchor_cik'),
        F.col('filing_fiscal_year').alias('anchor_fy'),
        F.col('candidate_annual_end').alias('annual_end'))
    targets = (annual
        .withColumn('anchor_fq',F.explode(F.array(F.lit(1),F.lit(2),F.lit(3),F.lit(4))))
        .withColumn('expected_end', F.add_months(F.col('annual_end'), -3 * (4 - F.col('anchor_fq'))))
        .select('anchor_cik','anchor_fy','anchor_fq','expected_end')
        .distinct()
        .withColumn('match_year',F.explode(F.array(
            F.year('expected_end') - 1, F.year('expected_end'), F.year('expected_end') + 1))))

    dates = (source.select('cik_normalized','fact_date')
             .where(F.col('cik_normalized').isNotNull() & F.col('fact_date').isNotNull())
             .distinct()
             .withColumn('fact_year', F.year('fact_date')))
    joined = dates.alias('d').join(targets.alias('t'),
        (F.col('d.cik_normalized') == F.col('t.anchor_cik')) &
        (F.col('d.fact_year') == F.col('t.match_year')) &
        (F.abs(F.datediff(F.col('d.fact_date'),F.col('t.expected_end'))) <= TOLERANCE_DAYS),
        'left')
    mapping = (joined.groupBy(F.col('d.cik_normalized').alias('cal_cik'),
                              F.col('d.fact_date').alias('cal_fact_date'))
        .agg(F.countDistinct(F.when(F.col('t.anchor_fy').isNotNull(),
            F.struct(F.col('t.anchor_fy'),F.col('t.anchor_fq'),F.col('t.expected_end')))).alias('cal_anchor_count'),
             F.min(F.col('t.anchor_fy')).alias('cal_min_fiscal_year'),
             F.min(F.col('t.anchor_fq')).alias('cal_min_fiscal_quarter'),
             F.min(F.col('t.expected_end')).alias('cal_min_expected_end'))
        .withColumn('cal_mapping_status',
            F.when(F.col('cal_anchor_count') == 0,'review_no_annual_anchor')
             .when(F.col('cal_anchor_count') > 1,'review_multiple_fiscal_anchors')
             .otherwise('provisional_unique_annual_anchor'))
        .withColumn('cal_fiscal_year_candidate',
            F.when(F.col('cal_anchor_count') == 1,F.col('cal_min_fiscal_year')))
        .withColumn('cal_fiscal_quarter_candidate',
            F.when(F.col('cal_anchor_count') == 1,F.col('cal_min_fiscal_quarter')))
        .withColumn('cal_expected_period_end',
            F.when(F.col('cal_anchor_count') == 1,F.col('cal_min_expected_end')))
        .drop('cal_min_fiscal_year','cal_min_fiscal_quarter','cal_min_expected_end'))

    # Both mapping and filing are asserted one-to-one on their join keys.
    dupe_mapping = (mapping.groupBy('cal_cik','cal_fact_date').count()
                    .where(F.col('count')>1).limit(1).count())
    if dupe_mapping:
        raise RuntimeError('Calendar mapping duplicated (CIK, fact_date)')

    result = (source.alias('s')
        .join(mapping.alias('m'),
              (F.col('s.cik_normalized') == F.col('m.cal_cik')) &
              (F.col('s.fact_date') == F.col('m.cal_fact_date')), 'left')
        .drop('cal_cik','cal_fact_date')
        .join(filing.alias('f'), ['adsh','source_quarter'],'left')
        .withColumn('cal_filing_identity_status',
            F.when(F.col('filing_cik_normalized').isNull(),'review_filing_not_found')
             .when(F.col('cik_normalized') != F.col('filing_cik_normalized'),
                   'review_filing_cik_mismatch')
             .otherwise('matched'))
        .withColumn('cal_calendar_quality',
            F.when(F.col('cal_filing_identity_status') != 'matched',
                   'review_filing_identity')
             .when(F.col('cal_mapping_status') != 'provisional_unique_annual_anchor',
                   'review_fiscal_period_anchor')
             .otherwise('provisional_unique_anchor_and_filing_matched'))
        .withColumn('fiscal_calendar_status',F.col('cal_calendar_quality')))

    print('FISCAL MAPPING STATUS:',flush=True)
    result.groupBy('cal_mapping_status').count().orderBy('cal_mapping_status').show(20,False)
    print('FISCAL CALENDAR QUALITY:',flush=True)
    result.groupBy('cal_calendar_quality').count().orderBy('cal_calendar_quality').show(20,False)
    print('FILING LINK STATUS:',flush=True)
    result.groupBy('cal_filing_identity_status').count().show(20,False)
    print('QUALITY BY METRIC:',flush=True)
    result.groupBy('metric','cal_calendar_quality').count().orderBy('metric','cal_calendar_quality').show(40,False)

    qa = result.agg(
        F.count('*').alias('rows'),
        F.countDistinct('source_publication_year').alias('source_years'),
        F.countDistinct('metric').alias('metrics'),
        F.sum(F.when(F.col('gold_approved') == F.lit(True),1).otherwise(0)).alias('gold_approved_rows'),
        F.sum(F.when(F.col('source_selection_status') != 'not_yet_selected',1).otherwise(0)).alias('selected_rows'),
        F.sum(F.when((F.col('cal_calendar_quality') == 'provisional_unique_anchor_and_filing_matched') &
            (F.col('cal_anchor_count') != 1),1).otherwise(0)).alias('invalid_provisional_anchor'),
        F.sum(F.when((F.col('cal_calendar_quality') == 'provisional_unique_anchor_and_filing_matched') &
            (F.col('cal_fiscal_year_candidate').isNull() |
             ~F.col('cal_fiscal_quarter_candidate').between(1,4)),1).otherwise(0))
             .alias('invalid_provisional_period'),
        F.sum(F.when((F.col('cal_calendar_quality') == 'provisional_unique_anchor_and_filing_matched') &
            (F.col('cal_filing_identity_status') != 'matched'),1).otherwise(0)).alias('invalid_provisional_filing')
    ).first().asDict()
    print('PREWRITE CALENDAR QA:',qa,flush=True)
    if (qa['rows'] != source_rows or qa['source_years'] != 18 or qa['metrics'] != 8 or
        any(qa[k] != 0 for k in ['gold_approved_rows','selected_rows',
                                'invalid_provisional_anchor','invalid_provisional_period',
                                'invalid_provisional_filing'])):
        raise RuntimeError('6B QA failed; no writes performed')

    if not args.write_calendar:
        print('PASS: STEP 6B FISCAL CALENDAR PREFLIGHT; NO WRITES. ALL CALENDAR LABELS PROVISIONAL.',flush=True)
        spark.stop();return
    print('WRITING NEW DELTA:',destination,flush=True)
    (result.repartition(72,'source_publication_year','metric')
      .write.format('delta').mode('errorifexists')
      .partitionBy('source_publication_year').save(destination))
    saved = spark.read.format('delta').load(destination)
    post = saved.agg(
        F.count('*').alias('rows'),
        F.countDistinct('source_publication_year').alias('source_years'),
        F.countDistinct('metric').alias('metrics'),
        F.sum(F.when(F.col('gold_approved') == F.lit(True),1).otherwise(0)).alias('gold_approved_rows'),
        F.sum(F.when(F.col('source_selection_status') != 'not_yet_selected',1).otherwise(0)).alias('selected_rows'),
        F.sum(F.when((F.col('cal_calendar_quality') == 'provisional_unique_anchor_and_filing_matched') &
            (F.col('cal_anchor_count') != 1),1).otherwise(0)).alias('invalid_provisional_anchor'),
        F.sum(F.when((F.col('cal_calendar_quality') == 'provisional_unique_anchor_and_filing_matched') &
            (F.col('cal_fiscal_year_candidate').isNull() |
             ~F.col('cal_fiscal_quarter_candidate').between(1,4)),1).otherwise(0))
             .alias('invalid_provisional_period'),
        F.sum(F.when((F.col('cal_calendar_quality') == 'provisional_unique_anchor_and_filing_matched') &
            (F.col('cal_filing_identity_status') != 'matched'),1).otherwise(0)).alias('invalid_provisional_filing')
    ).first().asDict()
    print('POSTWRITE CALENDAR QA:',post,flush=True)
    if post != qa:
        raise RuntimeError('Step 6B persisted candidate counts/conditions differ')
    print('PASS: STEP 6B CALENDAR WRITTEN AND COUNT VERIFIED; NOT FINAL ACCOUNTING APPROVAL.',flush=True)
    spark.stop()

if __name__ == '__main__':
    main()
