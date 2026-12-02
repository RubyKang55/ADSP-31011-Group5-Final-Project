#!/usr/bin/env python3
"""Read-only inventory by default; guarded resume for SEC Notes numeric Delta,
with Spark 3+ CORRECTED calendar-safe Parquet write for ancient source dates.

DRY RUN:
  bash code/submit_batch.sh silver_07_build_notes_numeric.py

WRITE (only with explicit approval, separately from inventory):
  bash code/submit_batch.sh silver_07_build_notes_numeric.py --write-batch --confirm-target=numeric --allow-ancient-dates --max-periods=1

Uses the same transformation and numeric metrics as
silver_06_build_notes_numeric_init.py, with ancient-date preserve/write/read-back checks.
Only ONE writer/batch at a time. Each source ZIP is a separate Delta commit.
Any error or uncertain state: STOP, inspect Delta history; NEVER blind retry/delete.
No overwrites, deletes, MERGE, overwriteSchema, replaceWhere, or VACUUM.
GCS side effects: submit_batch.sh uploads script to GCS code/ and Dataproc
writes staging/logs EVEN IN DRY-RUN. In write mode, appends to an existing
Delta table in lakehouse/silver/notes/numeric/. It never creates the target.
The 79-period historical dataset is already complete; do not rerun write flags.
"""
import argparse
import re
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

ZERO_DIM = '0x00000000'
TARGET_REL = '/lakehouse/silver/notes/numeric/'
EXPECTED_TOTAL = 411097501
HIST_PERIODS = [f'{y}q{q}' for y in range(2009, 2026) for q in range(1, 5)
                if (y,q) >= (2009,2) and (y,q) <= (2025,3)]
MONTH_PERIODS = ['2025_10', '2025_11', '2025_12'] + [f'2026_{m:02d}' for m in range(1,11)]
ALL_PERIODS = sorted(HIST_PERIODS + MONTH_PERIODS)

def require(condition, message):
    if not condition:
        raise RuntimeError('NOTES NUMERIC PERIOD BUILD FAILED: ' + message)


def clean(field):
    s = F.trim(F.col(field).cast('string'))
    return F.when(F.length(s) > 0, s)


def exists(spark, uri):
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def metrics(df):
    def cnt(condition, name):
        return F.sum(F.when(condition, 1).otherwise(0)).cast('long').alias(name)
    return df.agg(
        F.count('*').alias('rows'),
        cnt(F.col('value_parse_status') == 'parsed', 'parsed'),
        cnt(F.col('value_parse_status') == 'missing_value', 'missing'),
        cnt(F.col('value_parse_status') == 'invalid_or_out_of_range', 'invalid'),
        cnt(F.col('filing_link_status') == 'filing_not_found', 'unmatched_filings'),
        cnt(F.col('tag_link_status') == 'tag_not_found', 'unmatched_tags'),
        cnt(F.col('dimension_link_status') == 'dimension_not_found', 'unmatched_dimension'),
        cnt(F.col('dimension_link_status') == 'ambiguous_dimension', 'ambiguous_dimension'),
        cnt(F.col('source_file').isNull(), 'missing_provenance'),
    ).first().asDict()


def build(num_raw, dim_raw, tag_raw, filing_raw):
    numbers = (num_raw.select(
        clean('adsh').alias('accession_number'),
        clean('tag').alias('tag'),
        clean('version').alias('version'),
        clean('ddate').alias('fact_date_raw'),
        clean('qtrs').alias('duration_quarters_raw'),
        clean('uom').alias('unit'),
        F.lower(clean('dimh')).alias('dimension_hash'),
        clean('dimn').alias('dimension_count_raw'),
        clean('coreg').alias('co_registrant'),
        F.col('value').alias('value_raw'),
        F.col('footnote').alias('footnote') if 'footnote' in num_raw.columns else F.lit(None).cast('string').alias('footnote'),
        clean('iprx').alias('iprx') if 'iprx' in num_raw.columns else F.lit(None).cast('string').alias('iprx'),
        F.col('_period').alias('source_period'),
        F.col('_source_file').alias('source_file'),
        F.col('_ingested_at').alias('source_ingested_at'),
    ).withColumn('fact_date', F.expr("try_to_timestamp(fact_date_raw, 'yyyyMMdd')").cast('date'))
     .withColumn('duration_quarters', F.expr('try_cast(duration_quarters_raw as int)'))
     .withColumn('dimension_count', F.expr('try_cast(dimension_count_raw as int)'))
     .withColumn('numeric_value', F.expr('try_cast(trim(value_raw) as decimal(38,12))'))
     .withColumn('value_parse_status',
         F.when(F.col('value_raw').isNull() | (F.length(F.trim('value_raw')) == 0), 'missing_value')
          .when(F.col('numeric_value').isNull(), 'invalid_or_out_of_range')
          .otherwise('parsed'))
     .withColumn('period_type',
         F.when(F.col('duration_quarters') == 0, 'instant')
          .when(F.col('duration_quarters') > 0, 'duration')
          .otherwise('unknown')))

    dim = (dim_raw.select(F.col('_period').alias('dim_source_period'),
                          F.lower(clean('dimhash')).alias('dim_key'),
                          clean('segments').alias('segments'),
                          clean('segt').alias('segment_type_raw'))
           .where(F.col('dim_key').isNotNull()))
    dim_keys = (dim.groupBy('dim_source_period', 'dim_key')
        .agg(F.count('*').alias('dim_rows_for_key'),
             F.countDistinct(F.coalesce('segments', F.lit('<NULL>'))).alias('segment_versions'),
             F.countDistinct(F.coalesce('segment_type_raw', F.lit('<NULL>'))).alias('segment_type_versions'),
             F.max('segments').alias('one_segments'),
             F.max('segment_type_raw').alias('one_segment_type'))
        .withColumn('dimension_ambiguous', (F.col('segment_versions') > 1) |
                    (F.col('segment_type_versions') > 1)))
    tag = (tag_raw.select(clean('tag').alias('meta_tag'), clean('version').alias('meta_version'),
                          clean('tlabel').alias('tag_label'), clean('doc').alias('tag_documentation'),
                          clean('datatype').alias('tag_datatype') if 'datatype' in tag_raw.columns else F.lit(None).cast('string').alias('tag_datatype'))
           .where(F.col('meta_tag').isNotNull() & F.col('meta_version').isNotNull()))
    window = Window.partitionBy('meta_tag', 'meta_version').orderBy(
        F.col('tag_label').asc_nulls_last(), F.col('tag_documentation').asc_nulls_last(),
        F.col('tag_datatype').asc_nulls_last())
    tag_unique = tag.withColumn('_rn', F.row_number().over(window)).where(F.col('_rn') == 1).drop('_rn')
    filings = filing_raw.select(F.col('accession_number').alias('filing_accession'),
                                'cik_normalized', 'company_name', 'form', 'filing_date', 'report_date', 'sic')
    output = (numbers.alias('n')
        .join(filings.alias('f'), F.col('n.accession_number') == F.col('f.filing_accession'), 'left')
        .join(dim_keys.alias('d'),
              (F.col('n.source_period') == F.col('d.dim_source_period')) &
              (F.col('n.dimension_hash') == F.col('d.dim_key')), 'left')
        .join(tag_unique.alias('t'),
              (F.col('n.tag') == F.col('t.meta_tag')) &
              (F.col('n.version') == F.col('t.meta_version')), 'left')
        .select('n.*', 'f.cik_normalized', 'f.company_name', 'f.form',
                'f.filing_date', 'f.report_date', 'f.sic',
                't.tag_label', 't.tag_documentation', 't.tag_datatype',
                F.when(F.col('f.filing_accession').isNotNull(), 'matched_filings')
                 .otherwise('filing_not_found').alias('filing_link_status'),
                F.when(F.col('t.meta_tag').isNotNull(), 'matched_tag')
                 .otherwise('tag_not_found').alias('tag_link_status'),
                F.when(F.col('n.dimension_hash').isNull(), 'missing_dimension_hash')
                 .when(F.col('n.dimension_hash') == ZERO_DIM, 'no_dimension')
                 .when(F.col('d.dim_key').isNull(), 'dimension_not_found')
                 .when(F.col('d.dimension_ambiguous'), 'ambiguous_dimension')
                 .otherwise('matched_dimension').alias('dimension_link_status'),
                F.when(F.col('d.dimension_ambiguous') == F.lit(False), F.col('d.one_segments')).alias('dimension_segments'),
                F.when(F.col('d.dimension_ambiguous') == F.lit(False), F.col('d.one_segment_type')).alias('dimension_segment_type'),
                'd.dim_rows_for_key')
        .withColumn('source_sec_filing_url',
            F.when(F.col('cik_normalized').isNotNull() & F.col('accession_number').isNotNull(),
                F.concat(F.lit('https://www.sec.gov/Archives/edgar/data/'),
                         F.regexp_replace('cik_normalized', r'^0+', ''), F.lit('/'),
                         F.regexp_replace('accession_number', '-', ''), F.lit('/')))))
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bucket', required=True, help='Provided by submit_batch.sh')
    parser.add_argument('--max-periods', type=int, default=4, help='Number of source periods to process, 1..6 (default 4)')
    parser.add_argument('--write-batch', action='store_true', help='Explicitly authorize appending the next batch of periods')
    parser.add_argument('--allow-ancient-dates', action='store_true', help='Explicitly acknowledge original anomalous dates will be preserved using CORRECTED Parquet encoding')
    parser.add_argument('--confirm-target', choices=['numeric'])
    args = parser.parse_args()
    require(bool(re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket)), 'invalid bucket')
    require(len(ALL_PERIODS) == 79 and len(set(ALL_PERIODS)) == 79, 'invalid period manifest')
    require(1 <= args.max_periods <= 6, 'max-periods must be 1..6')
    require((args.write_batch and args.confirm_target == 'numeric' and args.allow_ancient_dates) or
            (not args.write_batch and args.confirm_target is None and not args.allow_ancient_dates),
            'write requires --write-batch --confirm-target=numeric --allow-ancient-dates; dry-run must omit confirmations')

    spark = SparkSession.builder.appName('silver_07_notes_numeric_resume_' + ('WRITE' if args.write_batch else 'READ_ONLY')).getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    spark.conf.set('spark.sql.session.timeZone','UTC')
    # Spark 3+ Gregorian encoding: preserve original fact_date values, including years 0205/1011.
    # Never use LEGACY/rebase or silently replace dates with NULL. No schema change.
    if args.write_batch:
        require(int(spark.version.split('.')[0]) >= 3, 'CORRECTED calendar encoding requires Spark >= 3')
        spark.conf.set('spark.sql.parquet.datetimeRebaseModeInWrite', 'CORRECTED')
        spark.conf.set('spark.sql.parquet.int96RebaseModeInWrite', 'CORRECTED')
        require(spark.conf.get('spark.sql.parquet.datetimeRebaseModeInWrite') == 'CORRECTED', 'Parquet write rebase config not applied')
        require(spark.conf.get('spark.sql.parquet.int96RebaseModeInWrite') == 'CORRECTED', 'Parquet INT96 rebase config not applied')
    base = f'gs://{args.bucket}/lakehouse'
    target = f'gs://{args.bucket}' + TARGET_REL
    print('=== NOTES NUMERIC AUTOMATED RESUME:', 'WRITE' if args.write_batch else 'READ ONLY', '===', flush=True)
    print('TARGET:', target, flush=True)
    print('MAX NEW PERIODS THIS RUN:', args.max_periods, flush=True)
    print('PARQUET CALENDAR WRITE MODE:', spark.conf.get('spark.sql.parquet.datetimeRebaseModeInWrite') if args.write_batch else '(no writes)',flush=True)
    print('ANCIENT DATES WILL REMAIN UNCHANGED, NOT CLEANSED.',flush=True)
    print('NOTE: source_period is SEC ZIP, not a fiscal quarter.',flush=True)
    print('GCS WARNING: wrapper uploads code/ script, Dataproc creates staging/logs in both modes.',flush=True)
    require(exists(spark,target), 'target path does not exist; expected silver_06 initial 2009q2 commit; STOP')
    existing = spark.read.format('delta').load(target)
    require('source_period' in existing.columns, 'existing numeric Delta missing source_period')
    # Inspect Delta metadata via DESCRIBE DETAIL without modifying it.
    detail = spark.sql("DESCRIBE DETAIL delta.`" + target + "`").first().asDict()
    require(detail.get('format') == 'delta', 'target not Delta format')
    require(detail.get('partitionColumns') == ['source_period'],
            'target is not partitioned by source_period')
    existing_periods = sorted([r['source_period'] for r in existing.select('source_period').distinct().collect()])
    require(all(p is not None and p in ALL_PERIODS for p in existing_periods),
            'unknown/NULL source_period in existing Delta; inspect before continuing')
    require('2009q2' in existing_periods, 'initial verified period 2009q2 missing; STOP')
    remaining = [p for p in ALL_PERIODS if p not in set(existing_periods)]
    todo = remaining[:args.max_periods]
    print('COMMITTED SOURCE PERIODS:', len(existing_periods), '/',len(ALL_PERIODS),flush=True)
    print('COMMITTED PERIOD MANIFEST:',','.join(existing_periods),flush=True)
    print('REMAINING PERIODS:',len(remaining),flush=True)
    print('NEXT PERIODS:',','.join(todo) if todo else '(none)',flush=True)
    # Current metadata state is a listing of committed partition values, NOT
    # a full stored-row audit. A separate final audit must verify all 411M facts.
    if not args.write_batch:
        print('PASS: READ-ONLY MANIFEST; NO NOTES NUMERIC DELTA WRITES.',flush=True)
        print('To process these periods, use --write-batch --confirm-target=numeric --allow-ancient-dates --max-periods=N; explicitly approve GCS writes first.',flush=True)
        spark.stop()
        return
    if not todo:
        print('NO WRITE: 79/79 source periods already committed; separate final full-table audit still required.',flush=True)
        spark.stop()
        return
    print('AUTHORIZED: sequential Delta APPEND of up to',len(todo),'new source periods; NEVER parallelize this script.',flush=True)
    num_all = spark.read.format('delta').load(base+'/bronze/notes_num')
    dim_all = spark.read.format('delta').load(base+'/bronze/notes_dim')
    tag_all = spark.read.format('delta').load(base+'/bronze/notes_tag')
    filing_all = spark.read.format('delta').load(base+'/silver/notes/filings/')
    expected_columns = existing.columns
    expected_dtypes = existing.dtypes
    required = [
        ('num',num_all,{'adsh','tag','version','ddate','qtrs','uom','dimh','value','coreg','dimn','_period','_source_file','_ingested_at'}),
        ('dim',dim_all,{'dimhash','segments','segt','_period'}),
        ('tag',tag_all,{'tag','version','tlabel','doc'}),
        ('filings',filing_all,{'accession_number','cik_normalized','company_name','form','filing_date','report_date','sic'}),
    ]
    for name,frame,cols in required:
        require(not(cols-set(frame.columns)),name+' missing cols: '+str(sorted(cols-set(frame.columns))))
    committed_here = []
    for p in todo:
        print('\n===== START PERIOD:',p,'=====',flush=True)
        # Refresh on each period to avoid stale Delta snapshots after append.
        current = spark.read.format('delta').load(target)
        require(current.columns == expected_columns and current.dtypes == expected_dtypes,
                'target schema changed; STOP')
        if current.where(F.col('source_period') == p).limit(1).count() > 0:
            raise RuntimeError('TARGET PERIOD ALREADY COMMITTED: '+p+'; STOP, do not retry blindly')
        num = num_all.where(F.col('_period') == p)
        dim = dim_all.where(F.col('_period') == p)
        tag = tag_all.where(F.col('_period') == p)
        filing = filing_all.where(F.col('source_period') == p)
        source_rows = num.count()
        require(source_rows > 0, 'empty Bronze NUM source period: '+p)
        f_dups = filing.groupBy('accession_number').count().where('count > 1').limit(1).count()
        require(f_dups == 0, 'duplicate filing lookup in period: '+p)
        result = build(num,dim,tag,filing)
        before = metrics(result)
        print('PREWRITE SOURCE ROWS:',source_rows,'QA:',before,flush=True)
        require(before['rows'] == source_rows, 'JOIN changed row count: '+p)
        require(before['parsed']+before['missing']+before['invalid'] == source_rows,
                'numeric status classification mismatch: '+p)
        require(before['invalid'] == 0, 'unparseable numeric facts in '+p)
        require(before['unmatched_filings'] == 0, 'unmatched filing in '+p)
        require(before['unmatched_dimension'] == 0 and before['ambiguous_dimension'] == 0,
                'dimension error in '+p)
        require(before['missing_provenance'] == 0, 'missing provenance in '+p)
        original_date_audit = result.agg(
            F.sum(F.when(F.col('fact_date') < F.lit('1582-10-15').cast('date'),1).otherwise(0)).alias('ancient_date_rows'),
            F.sum(F.when(F.col('fact_date') > F.lit('2026-12-31').cast('date'),1).otherwise(0)).alias('post_2026_date_rows'),
        ).first().asDict()
        print('PREWRITE DATE AUDIT:',p,original_date_audit,flush=True)
        # Delta can move partition columns to the end of its physical schema.
        # Compare name/type mappings, then explicitly align to saved column order.
        require(dict(result.dtypes) == dict(expected_dtypes),
                'new output name/type schema differs from target: '+p)
        result = result.select(*expected_columns)
        # No retry inside this script. A successful Delta append is atomic, but an
        # uncertain driver failure must be investigated before any new invocation.
        print('APPEND DELTA COMMIT START:',p,flush=True)
        result.write.format('delta').mode('append').partitionBy('source_period').save(target)
        saved = metrics(spark.read.format('delta').load(target).where(F.col('source_period') == p))
        print('POSTWRITE READBACK:',p,saved,flush=True)
        require(saved == before, 'COMMIT EXISTS BUT READBACK MISMATCH IN '+p+'; STOP, inspect manually')
        saved_date_audit = spark.read.format('delta').load(target).where(F.col('source_period') == p).agg(
            F.sum(F.when(F.col('fact_date') < F.lit('1582-10-15').cast('date'),1).otherwise(0)).alias('ancient_date_rows'),
            F.sum(F.when(F.col('fact_date') > F.lit('2026-12-31').cast('date'),1).otherwise(0)).alias('post_2026_date_rows'),
        ).first().asDict()
        print('POSTWRITE DATE AUDIT:',p,saved_date_audit,flush=True)
        require(saved_date_audit == original_date_audit, 'DATE VALUES CHANGED DURING WRITE in '+p+'; STOP')
        committed_here.append((p,source_rows))
        print('PASS: PERIOD COMMITTED AND VERIFIED:',p,source_rows,flush=True)
    print('\nBATCH SUCCESS: committed source periods:',committed_here,flush=True)
    print('REMAINING PLANNED COUNT:',len(remaining)-len(committed_here),flush=True)
    print('NEXT RUN: repeat in READ-ONLY mode to inspect committed period manifest.',flush=True)
    print('FINAL DATASET NOT COMPLETE until all 79 periods and full 411097501-row QA are verified.',flush=True)
    spark.stop()

if __name__ == '__main__':
    main()
