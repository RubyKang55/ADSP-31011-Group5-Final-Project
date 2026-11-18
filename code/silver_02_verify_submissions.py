"""Read-only semantic verification of EDGAR Submissions Silver (20261111).

Run from project root after copying this script into code/:
    bash code/submit_batch.sh silver_02_verify_submissions.py

Reads the stored Silver Delta table only. No Delta writes, overwrite, or GCS changes.
Validates cardinality, unique filing keys, duplicate metadata, dates, and source traceability.
"""
import argparse
import re

from pyspark.sql import SparkSession, functions as F

EXPECTED_ROWS = 27_399_579
EXPECTED_DUPLICATE_KEYS = 26
SCOPE = '20261111'
POLICY = 'v1_main_first_then_stable_source'
ACCESSION_PATTERN = r'^\d{10}-\d{2}-\d{6}$'


def count_if(condition):
    return F.coalesce(F.sum(F.when(condition, 1).otherwise(0)), F.lit(0)).cast('long')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bucket', required=True)
    args = parser.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket):
        parser.error('Invalid bucket')

    spark = SparkSession.builder.appName('edgar_submissions_silver_semantic_qc_v1').getOrCreate()
    spark.conf.set('spark.sql.ansi.enabled', 'false')
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    path = (f'gs://{args.bucket}/lakehouse/silver/edgar/'
            f'submissions/{SCOPE}/filing')
    print('EDGAR SUBMISSIONS SILVER POST-WRITE QC — READ ONLY / NO WRITES', flush=True)
    print('READ:', path, flush=True)
    df = spark.read.format('delta').load(path)

    # Validate available columns to fail clearly on unexpected table versions.
    needed = {
        'cik', 'accession_number', 'form', 'filing_date_raw', 'filing_date',
        'report_date_raw', 'report_date', 'candidate_count', 'has_duplicate',
        'selection_policy', 'source_member', 'source_file', 'fetched_date',
        'is_overflow',
    }
    missing = sorted(needed.difference(df.columns))
    if missing:
        raise RuntimeError(f'Missing required columns: {missing}')

    summary = df.agg(
        F.count('*').alias('rows'),
        count_if(F.col('cik').isNull() | ~F.col('cik').rlike(r'^\d{10}$')).alias('bad_cik'),
        count_if(F.col('accession_number').isNull() |
                 ~F.col('accession_number').rlike(ACCESSION_PATTERN)).alias('bad_accession'),
        count_if(F.col('form').isNull() | (F.trim('form') == '')).alias('blank_form'),
        count_if(F.col('filing_date_raw').isNull() |
                 (F.trim('filing_date_raw') == '') |
                 F.col('filing_date').isNull()).alias('bad_filing_date'),
        count_if(F.col('report_date_raw').isNotNull() &
                 (F.trim('report_date_raw') != '') &
                 F.col('report_date').isNull()).alias('bad_report_date'),
        count_if(F.col('filing_date').isNotNull() &
                 (F.date_format('filing_date', 'yyyy-MM-dd') != F.col('filing_date_raw'))).alias('filed_date_mismatch'),
        count_if(F.col('report_date').isNotNull() &
                 (F.date_format('report_date', 'yyyy-MM-dd') != F.col('report_date_raw'))).alias('report_date_mismatch'),
        count_if(F.col('candidate_count').isNull() |
                 ~F.col('candidate_count').isin(1, 2)).alias('bad_candidate_count'),
        count_if(F.col('has_duplicate').isNull() |
                 (F.col('has_duplicate') != (F.col('candidate_count') > 1))).alias('bad_duplicate_flag'),
        count_if(F.col('candidate_count') > 1).alias('duplicate_keys'),
        count_if(F.col('candidate_count') == 2).alias('candidate_count_two_keys'),
        count_if(F.col('selection_policy').isNull() |
                 (F.col('selection_policy') != POLICY)).alias('bad_policy'),
        count_if(F.col('source_member').isNull() |
                 (F.trim('source_member') == '') |
                 F.col('source_file').isNull() |
                 (F.trim('source_file') == '') |
                 F.col('fetched_date').isNull() |
                 (F.col('fetched_date') != SCOPE)).alias('bad_source'),
        count_if(F.col('is_overflow').isNull() |
                 (F.col('is_overflow') != F.col('source_member').contains('-submissions-'))).alias('bad_overflow_flag'),
    ).first().asDict()
    print('SILVER FACT SUMMARY:', summary, flush=True)

    # Per-key uniqueness verification deliberately independent of the writer's row_number assumption.
    distinct_keys = df.select('cik', 'accession_number').distinct().count()
    print('DISTINCT FILING KEYS:', distinct_keys, flush=True)

    problems = {k: v for k, v in summary.items() if k.startswith('bad_') or k.endswith('_mismatch') or k == 'blank_form'}
    if (summary['rows'] != EXPECTED_ROWS or distinct_keys != EXPECTED_ROWS or
            summary['duplicate_keys'] != EXPECTED_DUPLICATE_KEYS or
            summary['candidate_count_two_keys'] != EXPECTED_DUPLICATE_KEYS or
            any(v != 0 for v in problems.values())):
        raise RuntimeError(f'EDGAR Silver Semantic QC FAILED: {problems}')

    print('PASS: EDGAR SUBMISSIONS SILVER POST-WRITE QC; NO WRITES.', flush=True)
    print('NOTE: This checks the stored Silver consistency, NOT cross-source FSDS matching.', flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
