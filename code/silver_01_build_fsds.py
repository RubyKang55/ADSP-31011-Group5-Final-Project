#!/usr/bin/env python3
"""Bronze FSDS SUB/NUM -> Silver FSDS Stage 1, one source-year chunk per run.

Read-only: bash code/submit_batch.sh silver_01_build_fsds.py --year=2025
Write new Delta only: bash code/submit_batch.sh silver_01_build_fsds.py --year=2025 --write-silver

The 2009..2026 source ZIP quarter is NOT the financial reporting quarter.
No global fact de-duplication or accounting approval is performed here.
"""
import argparse
import re
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DecimalType

DECIMAL = DecimalType(38, 12)
TABLES = ('filing', 'fact_reported', 'fact_missing_values',
          'fact_invalid_dates', 'fact_unmatched_filings', 'fact_segmented')


def count_if(condition):
    return F.coalesce(F.sum(F.when(condition, 1).otherwise(0)), F.lit(0)).cast('long')


def blank(name):
    return F.col(name).isNull() | (F.trim(F.col(name).cast('string')) == '')


def exists(spark, uri):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(path)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bucket', required=True)
    p.add_argument('--year', type=int, required=True, choices=range(2009, 2027))
    p.add_argument('--write-silver', action='store_true')
    p.add_argument('--resume', action='store_true', help='Resume an interrupted write; verify committed tables, never overwrite')
    a = p.parse_args()
    if a.resume and not a.write_silver:
        p.error('--resume requires --write-silver')
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', a.bucket):
        p.error('Invalid GCS bucket')
    quarters = [f'{a.year}q{i}' for i in range(1, 4 if a.year == 2026 else 5)]
    scope = '__'.join(quarters)
    spark = SparkSession.builder.appName(f'build_silver_fsds_{a.year}').getOrCreate()
    spark.conf.set('spark.sql.ansi.enabled', 'false')
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    root = f'gs://{a.bucket}/lakehouse'
    bronze = root + '/bronze'
    dest = root + '/silver/fsds/' + scope
    print('SOURCE QUARTERS:', quarters, flush=True)
    print('TARGET:', dest, flush=True)
    print('MODE:', ('RESUME NEW SILVER' if a.resume else 'WRITE NEW SILVER') if a.write_silver else 'READ ONLY', flush=True)

    # Existing scope is only permitted in explicit resume mode.
    if a.write_silver and exists(spark, dest) and not a.resume:
        raise RuntimeError(f'Target scope already exists; use --resume only after inspecting partial outputs: {dest}')
    if a.resume and not exists(spark, dest):
        raise RuntimeError(f'Resume scope does not exist: {dest}')

    sub = spark.read.format('delta').load(bronze + '/sub').where(F.col('_quarter').isin(quarters))
    num = spark.read.format('delta').load(bronze + '/num').where(F.col('_quarter').isin(quarters))

    filing = sub.select(
        'adsh', 'cik', F.col('name').alias('company_name'), 'sic', 'form',
        F.to_date('filed', 'yyyyMMdd').alias('filed_date'), F.col('filed').alias('filed_raw'),
        F.to_timestamp('accepted').alias('accepted_at'), F.col('accepted').alias('accepted_raw'),
        F.to_date('period', 'yyyyMMdd').alias('period_end'), F.col('period').alias('period_raw'),
        F.col('fy').cast('int').alias('fiscal_year'),
        F.col('fp').alias('fiscal_period'), F.col('fye').alias('fiscal_year_end'),
        F.col('prevrpt').cast('int').alias('prevrpt_flag'), F.col('prevrpt').alias('prevrpt_raw'),
        F.col('_quarter').alias('source_quarter'), '_source_file', '_ingested_at')

    filing_qc = filing.agg(
        F.count('*').alias('rows'),
        F.countDistinct('adsh').alias('distinct_adsh'),
        count_if(blank('adsh') | blank('cik')).alias('missing_filing_id'),
        count_if(~blank('filed_raw') & F.col('filed_date').isNull()).alias('bad_filed_date'),
        count_if(~blank('period_raw') & F.col('period_end').isNull()).alias('bad_period_end'),
        count_if(~blank('accepted_raw') & F.col('accepted_at').isNull()).alias('bad_accepted_at'),
    ).first().asDict()
    print('FILING QA:', filing_qc, flush=True)
    if filing_qc['rows'] == 0 or filing_qc['rows'] != filing_qc['distinct_adsh'] or any(
        filing_qc[k] for k in ('missing_filing_id', 'bad_filed_date', 'bad_period_end', 'bad_accepted_at')
    ):
        raise RuntimeError('Filing key/schema/typed-date QA failed')

    typed = num.select(
        'adsh', 'tag', 'version', 'uom', 'segments', 'coreg', 'footnote',
        F.to_date('ddate', 'yyyyMMdd').alias('fact_date'), F.col('ddate').alias('ddate_raw'),
        F.col('qtrs').cast('int').alias('duration_quarters'), F.col('qtrs').alias('qtrs_raw'),
        F.col('value').cast(DECIMAL).alias('numeric_value'), F.col('value').alias('value_raw'),
        F.col('_quarter').alias('source_quarter'), '_source_file', '_ingested_at')

    # CRITICAL: joining on adsh alone can multiply or misattribute source-quarter records.
    link = filing.select('adsh', 'source_quarter', 'cik', 'form', 'filed_date', 'accepted_at', 'prevrpt_flag')
    joined = typed.join(link, ['adsh', 'source_quarter'], 'left')
    qc = joined.agg(
        F.count('*').alias('num_joined_rows'),
        count_if(blank('cik')).alias('unmatched_filing_rows'),
        count_if(blank('tag') | blank('version') | blank('uom')).alias('invalid_fact_identifiers'),
        count_if(blank('ddate_raw') | F.col('fact_date').isNull()).alias('invalid_fact_dates'),
        count_if(blank('qtrs_raw') | F.col('duration_quarters').isNull()).alias('invalid_duration'),
        count_if(blank('value_raw')).alias('missing_source_values'),
        count_if(~blank('value_raw') & F.col('numeric_value').isNull()).alias('invalid_numeric'),
        count_if(F.col('value_raw').rlike(r'^-?\d+\.\d{13,}$')).alias('precision_over_12_decimals'),
    ).first().asDict()
    source_count = num.count()
    print('NUM QA:', qc, 'BRONZE NUM ROWS:', source_count, flush=True)
    if qc['num_joined_rows'] != source_count or qc['num_joined_rows'] == 0:
        raise RuntimeError('Source-to-joined row count mismatch')
    if any(qc[k] for k in ('invalid_fact_identifiers', 'invalid_fact_dates',
                           'invalid_duration', 'invalid_numeric', 'precision_over_12_decimals')):
        raise RuntimeError('Malformed NUM fields; refusing to write')

    invalid_date = F.col('fact_date') < F.lit('1900-01-01').cast('date')
    valid_date = ~F.coalesce(invalid_date, F.lit(True))
    missing_value = blank('value_raw')
    no_filing = blank('cik')
    # Overlapping QA views are intentional; one fact may have multiple defects.
    reported = joined.where(valid_date & ~no_filing & ~missing_value &
                            blank('segments') & blank('coreg') & F.col('numeric_value').isNotNull())
    # Preserve the exact original invalid date in ddate_raw, but never write an
    # ancient Spark Date into Parquet (Spark 3 datetime rebase guard).
    invalid = (joined.where(invalid_date)
               .withColumn('fact_date', F.lit(None).cast('date'))
               .withColumn('quality_issue', F.lit('fact_date_before_1900')))
    missing = joined.where(valid_date & missing_value).withColumn('quality_issue', F.lit('missing_source_value'))
    unmatched = joined.where(no_filing).withColumn('quality_issue', F.lit('no_matching_sub_filing'))
    summary = {
        'fact_reported': reported.count(),
        'fact_missing_values': missing.count(),
        'fact_invalid_dates': invalid.count(),
        'fact_unmatched_filings': unmatched.count(),
    }
    print('OUTPUT QA:', summary, flush=True)
    # Explicitly classify excluded segmented/coreg rows (remain in Bronze).
    segmented = joined.where(valid_date & ~no_filing & ~missing_value &
                             (~blank('segments') | ~blank('coreg')))
    summary['fact_segmented'] = segmented.count()
    print('SEGMENTED/COREG SOURCE ROWS (preserved in Silver):', summary['fact_segmented'], flush=True)
    early_dates = filing.where((F.col('filed_date') < F.lit('1900-01-01').cast('date')) |
                               (F.col('period_end') < F.lit('1900-01-01').cast('date'))).count()
    if early_dates:
        raise RuntimeError(f'Implausible filing dates: {early_dates}')
    if not a.write_silver:
        print('FSDS SILVER PREFLIGHT: PASS (NO WRITES)', flush=True)
        spark.stop()
        return

    for name, frame in [('filing', filing), ('fact_reported', reported),
                        ('fact_missing_values', missing), ('fact_invalid_dates', invalid),
                        ('fact_unmatched_filings', unmatched), ('fact_segmented', segmented)]:
        path = dest + '/' + name
        expected = filing_qc['rows'] if name == 'filing' else summary[name]
        if exists(spark, path):
            if not a.resume:
                raise RuntimeError(f'Table already exists: {path}; no overwrite')
            # An orphan Parquet directory without _delta_log/000...json is NOT a Delta table.
            if not exists(spark, path + '/_delta_log/00000000000000000000.json'):
                raise RuntimeError(
                    f'INCOMPLETE table path: {path}. Do not automatically remove data. '
                    'Inspect and clean ONLY the orphan path before resuming.')
            try:
                actual = spark.read.format('delta').load(path).count()
            except Exception as exc:
                raise RuntimeError(f'Cannot verify existing Delta table: {path}') from exc
            print('RESUME VERIFY:', name, actual, '/', expected, flush=True)
            if actual != expected:
                raise RuntimeError(f'Existing committed Delta row count mismatch: {path}: {actual} != {expected}')
            print('SKIP COMMITTED:', name, flush=True)
            continue
        print('WRITING:', name, 'EXPECTED ROWS:', expected, flush=True)
        frame.write.format('delta').mode('errorifexists').save(path)
    # All 6 independent Delta snapshots must exist and pass post-write counts.
    for name in TABLES:
        path = dest + '/' + name
        actual = spark.read.format('delta').load(path).count()
        expected = filing_qc['rows'] if name == 'filing' else summary[name]
        print('POSTWRITE:', name, actual, '/', expected, flush=True)
        if actual != expected:
            raise RuntimeError(f'Postwrite mismatch: {path}: {actual} != {expected}')
    print('FSDS SILVER STAGE1: PASS', flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
