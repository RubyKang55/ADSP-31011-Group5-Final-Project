"""Read-only post-write semantic validation of canonical EDGAR Company Facts Silver (20261111).

Run from repository root:
    bash code/submit_batch.sh silver_03_verify_companyfacts.py

This script writes no data and does not modify Delta tables.
"""
import argparse
import re

from pyspark.sql import SparkSession, functions as F

EXPECTED_FACTS = 126843581
SCOPE = '20261111'
VALUE_RE = r'^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$'
ACCESSION_RE = r'^\d{10}-\d{2}-\d{6}$'
DATE_RE = r'^\d{4}-\d{2}-\d{2}$'
CIK_RE = r'^\d{10}$'


def bad(condition):
    return F.sum(F.when(condition, F.lit(1)).otherwise(F.lit(0))).cast('long')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bucket', required=True)
    args = p.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket):
        p.error('Invalid GCS bucket name')

    spark = SparkSession.builder.appName('edgar_companyfacts_silver_postwrite_verify_read_only').getOrCreate()
    spark.conf.set('spark.sql.ansi.enabled', 'false')
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    path = (f'gs://{args.bucket}/lakehouse/silver/edgar/'
            'companyfacts/20261111/fact')
    print('COMPANY FACTS SILVER SEMANTIC QC — READ ONLY / NO WRITES', flush=True)
    print('READ:', path, flush=True)
    df = spark.read.format('delta').load(path)

    required = [
        'cik', 'taxonomy', 'tag', 'unit', 'fact_index', 'value_text',
        'value_type', 'start_date_raw', 'end_date_raw', 'accession_number',
        'form', 'filed_date_raw', 'has_start_date', 'embedded_cik_missing',
        'source_member', 'source_file', 'fetched_date',
    ]
    missing = sorted(set(required) - set(df.columns))
    if missing:
        raise RuntimeError(f'Missing expected columns: {missing}')

    numeric_bad = (
        F.col('value_text').isNull() |
        (~F.col('value_text').rlike(VALUE_RE))
    )
    date_end_bad = (
        F.col('end_date_raw').isNull() |
        (~F.col('end_date_raw').rlike(DATE_RE)) |
        F.to_date('end_date_raw', 'yyyy-MM-dd').isNull()
    )
    date_filed_bad = (
        F.col('filed_date_raw').isNull() |
        (~F.col('filed_date_raw').rlike(DATE_RE)) |
        F.to_date('filed_date_raw', 'yyyy-MM-dd').isNull()
    )
    start = F.col('start_date_raw')
    date_start_bad = (
        start.isNotNull() &
        ((~start.rlike(DATE_RE)) | F.to_date('start_date_raw', 'yyyy-MM-dd').isNull())
    )

    qc = df.agg(
        F.count('*').alias('rows'),
        bad(F.col('cik').isNull() | ~F.col('cik').rlike(CIK_RE)).alias('bad_cik'),
        bad(F.col('taxonomy').isNull() | (F.trim('taxonomy') == '')).alias('bad_taxonomy'),
        bad(F.col('tag').isNull() | (F.trim('tag') == '')).alias('bad_tag'),
        bad(F.col('unit').isNull() | (F.trim('unit') == '')).alias('bad_unit'),
        bad(F.col('fact_index').isNull() | (F.col('fact_index') < 0)).alias('bad_fact_index'),
        bad(numeric_bad).alias('bad_value_text'),
        bad(F.col('value_type').isNull() |
            ~F.col('value_type').isin('integer', 'decimal')).alias('bad_value_type'),
        bad(date_start_bad).alias('bad_start_date'),
        bad(date_end_bad).alias('bad_end_date'),
        bad(date_filed_bad).alias('bad_filed_date'),
        bad(F.col('accession_number').isNull() |
            ~F.col('accession_number').rlike(ACCESSION_RE)).alias('bad_accession'),
        bad(F.col('form').isNull() | (F.trim('form') == '')).alias('blank_form'),
        bad(F.col('has_start_date').isNull() |
            (F.col('has_start_date') != start.isNotNull())).alias('bad_start_flag'),
        bad(F.col('embedded_cik_missing').isNull()).alias('null_embedded_cik_flag'),
        bad(F.col('source_member').isNull() |
            (F.trim('source_member') == '') |
            ~F.col('source_member').rlike(r'^CIK\d{10}\.json$')).alias('bad_source_member'),
        bad(F.col('source_file').isNull() |
            (F.trim('source_file') == '')).alias('bad_source_file'),
        bad(F.col('fetched_date').isNull() |
            (F.col('fetched_date') != SCOPE)).alias('bad_fetched_date'),
        bad(F.col('embedded_cik_missing') == True).alias('fact_rows_from_missing_embedded_cik'),
        bad(start.isNotNull()).alias('with_start'),
        bad(start.isNull()).alias('without_start'),
    ).first().asDict()
    print('STORED SILVER QUALITY:', qc, flush=True)

    # The source-member identifier is the JSON file, and fact_index identifies
    # an entry within its taxonomy/tag/unit array. Test that no original entry
    # was duplicated during flattening or saving (full distributed shuffle).
    key_cols = ['source_member', 'taxonomy', 'tag', 'unit', 'fact_index']
    dup = (df.groupBy(*key_cols).count()
           .where(F.col('count') > 1)
           .agg(F.count('*').alias('duplicate_keys'),
                F.coalesce(F.sum(F.col('count') - 1), F.lit(0)).alias('excess_rows'))
           .first().asDict())
    print('SOURCE FACT KEY DUPLICATES:', dup, flush=True)

    error_fields = [k for k in qc if k.startswith('bad_') or k.startswith('blank_')
                    or k.startswith('null_')]
    errors = {k: qc[k] for k in error_fields if qc[k] != 0}
    if qc['rows'] != EXPECTED_FACTS:
        raise RuntimeError(f'Row count mismatch: {qc["rows"]} vs {EXPECTED_FACTS}')
    if qc['with_start'] != 75766785 or qc['without_start'] != 51076796:
        raise RuntimeError('Start-date coverage differs from Bronze quality audit')
    if errors or dup['duplicate_keys'] or dup['excess_rows']:
        raise RuntimeError(f'Semantic QC failed: bad_fields={errors}, duplicate_keys={dup}')
    print('PASS: EDGAR COMPANY FACTS SILVER SEMANTIC QC; NO WRITES.', flush=True)
    print('NOTE: Storage/key consistency only; not accounting reconciliation or FSDS fact matching.', flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
