#!/usr/bin/env python3
"""Build and validate all-period SEC Notes Silver filings (read-only by default).

Exactly one prospective row per (normalized CIK, accession number) in Bronze
notes_sub. QA uses Bronze row counts, key uniqueness, EDGAR join cardinality,
and provenance checks; no historical pilot table is required.
The destination is strictly new-only, never overwritten. Default mode is read-only.
This historic build script refuses to run when the final filings table already exists.

Usage: bash code/submit_batch.sh silver_04_build_notes_filings.py
To publish a new table only after explicit approval:
  bash code/submit_batch.sh silver_04_build_notes_filings.py --write-new --confirm-destination=filings

GCS notice: submit_batch.sh uploads this .py into the bucket's code/ prefix,
and Dataproc writes its job staging/logs. Default execution does not create, modify, move, or delete lakehouse data.
The explicitly guarded --write-new mode creates only a new Delta destination.
"""
import argparse
import re
from pyspark.sql import SparkSession, functions as F

SNAPSHOT = '20261111'
FORMS = ('10-K', '10-Q', '10-K/A', '10-Q/A')
EXPECTED_TOTAL = 891713   # historical reference, printed as warning if changed


def require(cond, msg):
    if not cond:
        raise RuntimeError('NOTES FILINGS FULL PRE-FLIGHT FAILED: ' + msg)


def nonblank(col):
    s = F.trim(col.cast('string'))
    return F.when(F.length(s) > 0, s)


def cik10(col):
    s = nonblank(col)
    return F.when(s.rlike(r'^\d{1,10}$'), F.lpad(s, 10, '0'))


def ymd(name):
    # Using try_to_timestamp protects against ANSI exceptions on malformed dates.
    return F.expr(f"try_to_timestamp(trim(`{name}`), 'yyyyMMdd')").cast('date')


def path_exists(spark, uri):
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bucket', required=True, help='Passed by code/submit_batch.sh')
    parser.add_argument('--write-new', action='store_true', help='Create previously absent final Delta table')
    parser.add_argument('--confirm-destination', default=None, help='Must equal filings with --write-new')
    args = parser.parse_args()
    require((args.write_new and args.confirm_destination == 'filings') or
            (not args.write_new and args.confirm_destination is None),
            'write requires --write-new --confirm-destination=filings; read-only takes neither')
    require(bool(re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket)), 'invalid bucket')
    spark = SparkSession.builder.appName('silver_04_notes_filings_NEW_ONLY' if args.write_new else 'silver_04_notes_filings_READ_ONLY').getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    root = f'gs://{args.bucket}/lakehouse'
    bronze_path = root + '/bronze/notes_sub'
    edgar_path = root + f'/silver/edgar/submissions/{SNAPSHOT}/filing'
    final_path = root + '/silver/notes/filings/'
    print('=== NOTES FILINGS ALL-PERIOD BUILD: ' + ('WRITE NEW' if args.write_new else 'READ ONLY') + ' ===', flush=True)
    for label, path in [('BRONZE', bronze_path), ('EDGAR', edgar_path),
                        ('DESTINATION (NEW ONLY IF EXPLICITLY ENABLED)', final_path)]:
        print(f'{label}: {path}', flush=True)
    print(('NEW DELTA WRITE REQUESTED' if args.write_new else 'NO DELTA WRITES') + '; ±7 calendar days permits DATE ALIGNMENT ONLY, not fiscal-quarter approval.', flush=True)
    print('No dedup, date correction, FY/FQ inference, or Notes rows dropped.', flush=True)
    require(not path_exists(spark, final_path), 'Final destination already exists; inspect before proceeding')

    raw = spark.read.format('delta').load(bronze_path)
    needed = {'adsh', 'cik', 'name', 'sic', 'form', 'period', 'filed', 'accepted',
              'fy', 'fp', '_period', '_source_file'}
    require(needed <= set(raw.columns), 'missing Notes columns: ' + str(sorted(needed - set(raw.columns))))
    notes = raw.select(
        nonblank(F.col('adsh')).alias('accession_number'),
        cik10(F.col('cik')).alias('cik_normalized'),
        nonblank(F.col('name')).alias('company_name'),
        nonblank(F.col('sic')).alias('sic'),
        nonblank(F.col('form')).alias('form'),
        ymd('period').alias('notes_report_date'),
        ymd('filed').alias('notes_filing_date'),
        F.expr("try_to_timestamp(trim(`accepted`))").alias('notes_accepted_at'),
        F.expr("try_cast(trim(`fy`) as int)").alias('notes_fiscal_year_raw'),
        nonblank(F.col('fp')).alias('notes_fiscal_period_raw'),
        F.col('_period').alias('source_period'),
        F.col('_source_file').alias('source_file'),
    )
    source_count = notes.count()
    print('SOURCE NOTES ROWS:', source_count, flush=True)
    if source_count != EXPECTED_TOTAL:
        print('WARNING: source count differs from previously audited 891713; review new snapshot.', flush=True)
    require(source_count > 0, 'empty Notes SUB')
    invalid_keys = notes.where(F.col('accession_number').isNull() | F.col('cik_normalized').isNull()).count()
    require(invalid_keys == 0, f'invalid accession/CIK: {invalid_keys}')
    note_dupes = notes.groupBy('cik_normalized', 'accession_number').count().where('count > 1').count()
    require(note_dupes == 0, f'duplicate Notes filing keys: {note_dupes}')

    edgar_raw = spark.read.format('delta').load(edgar_path)
    needed_e = {'accession_number', 'cik', 'form', 'filing_date', 'report_date'}
    require(needed_e <= set(edgar_raw.columns), 'missing EDGAR columns: ' + str(sorted(needed_e - set(edgar_raw.columns))))
    e = edgar_raw.select(
        nonblank(F.col('accession_number')).alias('edgar_accession'),
        cik10(F.col('cik')).alias('edgar_cik'),
        nonblank(F.col('form')).alias('edgar_form'),
        F.col('filing_date').cast('date').alias('edgar_filing_date'),
        F.col('report_date').cast('date').alias('edgar_report_date'),
    )
    edgar_dupes = e.groupBy('edgar_cik', 'edgar_accession').count().where('count > 1').limit(1).count()
    require(edgar_dupes == 0, 'EDGAR CIK+accession not unique')

    joined = (notes.alias('n').join(e.alias('e'),
             (F.col('n.cik_normalized') == F.col('e.edgar_cik')) &
             (F.col('n.accession_number') == F.col('e.edgar_accession')), 'left')
        .select('n.*', 'e.edgar_accession', 'e.edgar_form', 'e.edgar_filing_date', 'e.edgar_report_date')
        .withColumn('edgar_link_status',
            F.when(F.col('edgar_accession').isNotNull(), 'matched_edgar_submissions')
             .otherwise('missing_in_edgar_snapshot'))
        .withColumn('filing_date', F.coalesce(F.col('notes_filing_date'), F.col('edgar_filing_date')))
        .withColumn('report_date', F.coalesce(F.col('notes_report_date'), F.col('edgar_report_date')))
        .withColumn('filing_date_source',
            F.when(F.col('notes_filing_date').isNotNull(), 'notes_sub')
             .when(F.col('edgar_filing_date').isNotNull(), 'edgar_submissions').otherwise('missing'))
        .withColumn('report_date_source',
            F.when(F.col('notes_report_date').isNotNull(), 'notes_sub')
             .when(F.col('edgar_report_date').isNotNull(), 'edgar_submissions').otherwise('missing'))
        .withColumn('form_alignment_status',
            F.when(F.col('edgar_accession').isNull(), 'unmatched_edgar_snapshot')
             .when(F.col('form') == F.col('edgar_form'), 'exact')
             .otherwise('form_mismatch'))
        .withColumn('report_date_difference_days',
                    F.datediff(F.col('notes_report_date'), F.col('edgar_report_date')))
        .withColumn('report_date_alignment_status',
            F.when(F.col('edgar_accession').isNull(), 'unmatched_edgar_snapshot')
             .when(~F.col('form').isin(*FORMS), 'nonperiodic_not_evaluated')
             .when(F.col('notes_report_date').isNull() | F.col('edgar_report_date').isNull(), 'missing_date')
             .when(F.col('report_date_difference_days') == 0, 'exact')
             .when(F.abs(F.col('report_date_difference_days')) <= 7, 'within_7_calendar_days')
             .otherwise('review_gt_7_calendar_days'))
        .drop('edgar_accession'))

    stats = joined.agg(
        F.count('*').alias('output_rows'),
        F.sum(F.when(F.col('edgar_link_status') == 'matched_edgar_submissions', 1).otherwise(0)).alias('matched_edgar'),
        F.sum(F.when(F.col('edgar_link_status') == 'missing_in_edgar_snapshot', 1).otherwise(0)).alias('unmatched_edgar'),
        F.sum(F.when(F.col('form_alignment_status') == 'form_mismatch', 1).otherwise(0)).alias('form_mismatch'),
        F.sum(F.when(F.col('report_date_alignment_status') == 'review_gt_7_calendar_days', 1).otherwise(0)).alias('date_review_gt7'),
        F.sum(F.when(F.col('filing_date').isNull(), 1).otherwise(0)).alias('missing_filing_date'),
        F.sum(F.when(F.col('report_date').isNull(), 1).otherwise(0)).alias('missing_report_date'),
        F.sum(F.when(F.col('source_file').isNull() | F.col('source_period').isNull(), 1).otherwise(0)).alias('missing_provenance'),
    ).first().asDict()
    print('FULL FILINGS BUILD PREVIEW QA:', stats, flush=True)
    require(stats['output_rows'] == source_count, 'JOIN lost or multiplied Notes rows')
    require(stats['missing_provenance'] == 0, 'missing original source provenance')
    print('\nREPORT DATE ALIGNMENT DISTRIBUTION:', flush=True)
    joined.groupBy('report_date_alignment_status').count().orderBy('report_date_alignment_status').show(20, truncate=False)
    print('FORM ALIGNMENT DISTRIBUTION:', flush=True)
    joined.groupBy('form_alignment_status').count().orderBy('form_alignment_status').show(10, truncate=False)
    print('FILING DATE SOURCE DISTRIBUTION:', flush=True)
    joined.groupBy('filing_date_source').count().show(10, truncate=False)

    # The final build is validated directly against its source and lookup tables.
    # Historical 2025q3 pilot Delta is intentionally NOT a runtime dependency.

    print('\nSAMPLE PLANNED OUTPUT:', flush=True)
    joined.select('source_period', 'company_name', 'accession_number', 'form',
                  'edgar_form', 'filing_date', 'notes_report_date', 'edgar_report_date',
                  'report_date_alignment_status', 'edgar_link_status').show(12, truncate=False)
    if args.write_new:
        # All quality gates above must pass before reaching this block.
        require(not path_exists(spark, final_path), 'Destination appeared during QA; refusing overwrite')
        print('WRITE AUTHORIZED BY CLI: creating NEW Delta table, no overwrite:', final_path, flush=True)
        (joined.write.format('delta').mode('errorifexists').save(final_path))
        actual = spark.read.format('delta').load(final_path)
        actual_count = actual.count()
        require(actual_count == source_count,
                f'postwrite count mismatch: expected {source_count}, got {actual_count}')
        readback = actual.agg(
            F.sum(F.when(F.col('edgar_link_status') == 'missing_in_edgar_snapshot', 1).otherwise(0)).alias('unmatched_edgar'),
            F.sum(F.when(F.col('form_alignment_status') == 'form_mismatch', 1).otherwise(0)).alias('form_mismatch'),
            F.sum(F.when(F.col('report_date_alignment_status') == 'review_gt_7_calendar_days', 1).otherwise(0)).alias('date_review_gt7'),
            F.sum(F.when(F.col('source_file').isNull() | F.col('source_period').isNull(), 1).otherwise(0)).alias('missing_provenance'),
        ).first().asDict()
        for k in ('unmatched_edgar', 'form_mismatch', 'date_review_gt7', 'missing_provenance'):
            require(readback[k] == stats[k], f'postwrite {k} mismatch: expected {stats[k]} got {readback[k]}')
        print('PASS: NEW FILINGS DELTA WRITTEN, READ-BACK ROW COUNT AND QA VERIFIED:', actual_count, final_path, flush=True)
    else:
        print('PASS: read-only full filings BUILD PREVIEW; no Silver table created.', flush=True)
        print('PLANNED NEW PATH (DO NOT CREATE YET):', final_path, flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
