"""EDGAR Submissions Silver table, full 2026-11-11 bulk snapshot.

Read-only preflight:
    bash code/submit_batch.sh silver_02_build_edgar_submissions.py
Isolated write (only AFTER read-only passes and target is confirmed absent):
    bash code/submit_batch.sh silver_02_build_edgar_submissions.py \
        --write-silver --confirm-scope=20261111

Input: Bronze Delta edgar_submissions (Main + overflow JSON).
Output (write mode ONLY): lakehouse/silver/edgar/submissions/20261111/filing
No changes to Bronze, existing FSDS Silver, or other EDGAR paths.
The source is a bulk snapshot, not a continuously updated latest-history table.
"""
import argparse
import json
import re

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import StructType, StructField, StringType, BooleanType, LongType

EXPECTED_JSON_ROWS = 997849
EXPECTED_ENTRIES = 27399605
EXPECTED_UNIQUE = 27399579
EXPECTED_DUPLICATE_KEYS = 26
EXPECTED_METADATA_CONFLICT_KEYS = 0
EXPECTED_MAIN_OVERFLOW_OVERLAP = 7
SCOPE = '20261111'
ACC_RE = r'^\d{10}-\d{2}-\d{6}$'

FIELDS = [
    ('cik', StringType(), False),
    ('accession_number', StringType(), True),
    ('form', StringType(), True),
    ('filing_date_raw', StringType(), True),
    ('report_date_raw', StringType(), True),
    ('acceptance_datetime_raw', StringType(), True),
    ('primary_document', StringType(), True),
    ('is_xbrl_raw', StringType(), True),
    ('is_inline_xbrl_raw', StringType(), True),
    ('source_member', StringType(), True),
    ('source_file', StringType(), True),
    ('fetched_date', StringType(), True),
    ('is_overflow', BooleanType(), False),
    ('_json_bytes', LongType(), True),
]
SCHEMA = StructType([StructField(n, t, nullable) for n, t, nullable in FIELDS])


def stringify(value):
    return None if value is None else str(value)


def expand_partition(records):
    for row in records:
        member = row['_member'] or ''
        overflow = '-submissions-' in member
        try:
            parsed = json.loads(row['_json'])
            obj = parsed if overflow else parsed['filings']['recent']
            acc = obj['accessionNumber']
            n = len(acc)
            required = ['form', 'filingDate', 'reportDate']
            if not isinstance(acc, list) or any(
                not isinstance(obj.get(k), list) or len(obj[k]) != n for k in required
            ):
                raise ValueError('required filing arrays missing or misaligned')
            optional = ['acceptanceDateTime', 'primaryDocument', 'isXBRL', 'isInlineXBRL']
            for key in optional:
                if key in obj and (not isinstance(obj[key], list) or len(obj[key]) != n):
                    raise ValueError(f'optional array {key} misaligned')
            def get(key, i):
                values = obj.get(key)
                return stringify(values[i]) if values is not None else None
            for i in range(n):
                yield (
                    row['cik'], stringify(acc[i]), get('form', i),
                    get('filingDate', i), get('reportDate', i),
                    get('acceptanceDateTime', i), get('primaryDocument', i),
                    get('isXBRL', i), get('isInlineXBRL', i),
                    member, row['_source_file'], row['_fetched_date'], overflow,
                    row['_json_bytes'],
                )
        except Exception as exc:
            raise ValueError(f'Cannot expand {member}: {exc}') from exc


def count_if(condition):
    return F.coalesce(F.sum(F.when(condition, 1).otherwise(0)), F.lit(0)).cast('long')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bucket', required=True)
    p.add_argument('--write-silver', action='store_true')
    p.add_argument('--confirm-scope', default=None)
    args = p.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket):
        p.error('invalid bucket')
    if args.write_silver and args.confirm_scope != SCOPE:
        p.error('write mode requires --confirm-scope=20261111')
    if not args.write_silver and args.confirm_scope:
        p.error('--confirm-scope is only used with --write-silver')

    spark = SparkSession.builder.appName('edgar_submissions_silver_candidate_v1').getOrCreate()
    spark.conf.set('spark.sql.ansi.enabled', 'false')
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    base = f'gs://{args.bucket}/lakehouse'
    src = base + '/bronze/edgar_submissions'
    dest = base + '/silver/edgar/submissions/20261111/filing'
    print('EDGAR SUBMISSIONS SILVER BUILD, 20261111', flush=True)
    print('MODE:', 'ISOLATED WRITE' if args.write_silver else 'READ ONLY', flush=True)
    print('SOURCE:', src, flush=True)
    print('DESTINATION (write only):', dest, flush=True)

    raw = (spark.read.format('delta').load(src)
           .where(F.col('_fetched_date') == SCOPE)
           .select('cik', '_member', '_json', '_source_file', '_fetched_date', '_json_bytes'))
    raw_rows = raw.count()
    print('BRONZE JSON ROWS:', raw_rows, flush=True)
    if raw_rows != EXPECTED_JSON_ROWS:
        raise RuntimeError(f'Bronze scope row count changed: {raw_rows} != {EXPECTED_JSON_ROWS}')

    records = spark.createDataFrame(raw.rdd.mapPartitions(expand_partition), SCHEMA)
    # The ingestion identifies each filing by (CIK, accession number); preserve issuer CIK from the filename.
    invalid = records.agg(
        F.count('*').alias('entries'),
        count_if(~F.col('cik').rlike(r'^\d{10}$')).alias('invalid_cik'),
        count_if(F.col('accession_number').isNull() | ~F.col('accession_number').rlike(ACC_RE)).alias('invalid_accession'),
        count_if(F.col('form').isNull() | (F.trim('form') == '')).alias('blank_form'),
        count_if(F.col('filing_date_raw').isNull() | (F.trim('filing_date_raw') == '')).alias('blank_filing_date'),
    ).first().asDict()
    print('FILING INPUT QUALITY:', invalid, flush=True)
    if invalid['entries'] != EXPECTED_ENTRIES or any(invalid[k] for k in
        ('invalid_cik', 'invalid_accession', 'blank_form', 'blank_filing_date')):
        raise RuntimeError('Unexpected filing entry count or invalid essential fields')

    grouped = records.groupBy('cik', 'accession_number').agg(
        F.count('*').alias('candidate_count'),
        F.min('form').alias('min_form'), F.max('form').alias('max_form'),
        F.min('filing_date_raw').alias('min_filed'), F.max('filing_date_raw').alias('max_filed'),
        F.min('report_date_raw').alias('min_report'), F.max('report_date_raw').alias('max_report'),
        F.count('report_date_raw').alias('nonnull_report'),
        count_if(F.col('is_overflow')).alias('overflow_count'),
    )
    conflict = ((F.col('min_form') != F.col('max_form')) |
                (F.col('min_filed') != F.col('max_filed')) |
                (F.col('min_report') != F.col('max_report')) |
                ((F.col('nonnull_report') > 0) &
                 (F.col('nonnull_report') < F.col('candidate_count'))))
    summary = grouped.agg(
        F.count('*').alias('unique_keys'),
        F.sum('candidate_count').alias('total_entries'),
        count_if(F.col('candidate_count') > 1).alias('duplicate_keys'),
        count_if(conflict).alias('metadata_conflict_keys'),
        count_if((F.col('overflow_count') > 0) &
                 (F.col('overflow_count') < F.col('candidate_count'))).alias('main_overflow_overlap_keys'),
    ).first().asDict()
    print('GLOBAL KEY AUDIT:', summary, flush=True)
    if (summary['unique_keys'] != EXPECTED_UNIQUE or
        summary['total_entries'] != EXPECTED_ENTRIES or
        summary['duplicate_keys'] != EXPECTED_DUPLICATE_KEYS or
        summary['metadata_conflict_keys'] != EXPECTED_METADATA_CONFLICT_KEYS or
        summary['main_overflow_overlap_keys'] != EXPECTED_MAIN_OVERFLOW_OVERLAP):
        raise RuntimeError('Previously verified EDGAR audit expectations differ; refusing writes')

    # Choose deterministically for the 26 duplicate keys; keep source and candidate count.
    # Preserve main over overflow when the checked metadata are identical, then stable tie-breakers.
    w = Window.partitionBy('cik', 'accession_number').orderBy(
        F.col('is_overflow').asc(),
        F.col('fetched_date').desc_nulls_last(),
        F.col('source_member').asc_nulls_last(),
        F.col('source_file').asc_nulls_last(),
        F.col('primary_document').asc_nulls_last(),
        F.col('acceptance_datetime_raw').asc_nulls_last(),
        F.col('is_xbrl_raw').asc_nulls_last(),
        F.col('is_inline_xbrl_raw').asc_nulls_last(),
    )
    # Join preserves every source record until exactly one is chosen per key.
    chosen = (records.join(grouped.select('cik', 'accession_number', 'candidate_count'),
                           ['cik', 'accession_number'], 'inner')
              .withColumn('_selection_rank', F.row_number().over(w))
              .where(F.col('_selection_rank') == 1)
              .drop('_selection_rank')
              .withColumn('filing_date', F.to_date('filing_date_raw', 'yyyy-MM-dd'))
              .withColumn('report_date', F.to_date('report_date_raw', 'yyyy-MM-dd'))
              .withColumn('has_duplicate', F.col('candidate_count') > 1)
              .withColumn('selection_policy', F.lit('v1_main_first_then_stable_source')))
    # No second costly distinct pass: each group contributes exactly one row due to row_number.
    chosen_quality = chosen.agg(
        F.count('*').alias('selected'),
        count_if(F.col('filing_date').isNull()).alias('invalid_filed_dates'),
        count_if(F.col('report_date_raw').isNotNull() & (F.trim('report_date_raw') != '') &
                 F.col('report_date').isNull()).alias('invalid_report_dates'),
        count_if(F.col('has_duplicate')).alias('selected_duplicate_keys'),
    ).first().asDict()
    print('SELECTION QC:', chosen_quality, flush=True)
    if (chosen_quality['selected'] != EXPECTED_UNIQUE or
        chosen_quality['selected_duplicate_keys'] != EXPECTED_DUPLICATE_KEYS or
        chosen_quality['invalid_filed_dates'] or chosen_quality['invalid_report_dates']):
        raise RuntimeError('Selection or typed date quality failed; refusing writes')

    if args.write_silver:
        print('WRITING ISOLATED DELTA:', dest, flush=True)
        # errorifexists ensures no rewrite of an existing dataset.
        chosen.write.format('delta').mode('errorifexists').save(dest)
        print('RESULT: EDGAR SUBMISSIONS CANDIDATE WRITE COMPLETE; VERIFY DELTA AND SEMANTICS', flush=True)
    else:
        print('RESULT: EDGAR SUBMISSIONS CANDIDATE READ-ONLY QC PASSED; NO WRITES', flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
