#!/usr/bin/env python3
"""SEC Notes Numeric full-history builder, ONE source ZIP per Dataproc batch.

DEFAULT READ ONLY:
  bash code/submit_batch.sh silver_06_build_notes_numeric_init.py --period=2009q2

Only after reviewing the READ ONLY output and explicitly authorizing GCS write:
  bash code/submit_batch.sh silver_06_build_notes_numeric_init.py --period=2009q2 --write-period --confirm-period=2009q2

GCS side effects: submit_batch.sh always uploads this file to bucket/code and
Dataproc can write staging/log objects. With --write-period, this script also
creates or appends to lakehouse/silver/notes/numeric/ (a single Delta root).
Never overwrite, delete, merge, replaceWhere, vacuum or drop existing data.
Append retries after an uncertain failure MUST be preceded by read-only inspection.
Run only ONE writer at a time; concurrent writes are NOT supported by this guard.
A source ZIP period is NOT the company's fiscal quarter.
Initializes the numeric table; use silver_07_build_notes_numeric.py for later periods.
"""
import argparse
import re
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

ZERO_DIM = '0x00000000'
TARGET_REL = '/lakehouse/silver/notes/numeric/'
EXPECTED_TOTAL = 411097501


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
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--bucket', required=True)
    ap.add_argument('--period', required=True, help='source ZIP identifier, e.g. 2009q2 or 2026_10')
    ap.add_argument('--write-period', action='store_true')
    ap.add_argument('--confirm-period')
    args = ap.parse_args()
    require(bool(re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket)), 'invalid bucket')
    require(bool(re.fullmatch(r'(20\d{2}q[1-4]|20\d{2}_(0[1-9]|1[0-2]))', args.period)), 'invalid period')
    require((args.write_period and args.confirm_period == args.period) or
            (not args.write_period and args.confirm_period is None),
            'write needs --write-period --confirm-period=<same period>; no confirm flag in read-only')

    spark = SparkSession.builder.appName('silver_06_notes_numeric_init_' + args.period).getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    base = 'gs://' + args.bucket + '/lakehouse'
    target = 'gs://' + args.bucket + TARGET_REL
    print('=== NOTES NUMERIC ONE-PERIOD BUILDER:', 'WRITE' if args.write_period else 'READ ONLY', '===', flush=True)
    print('SOURCE PERIOD:', args.period, 'TARGET:', target, flush=True)
    print('Policy: preserve every observation; no dedup or zero-imputation; source_period is ZIP, not fiscal quarter',flush=True)
    print('WARNING: submit_batch.sh uploads the script to GCS code/ and Dataproc can write staging/log data',flush=True)
    num = spark.read.format('delta').load(base+'/bronze/notes_num').where(F.col('_period') == args.period)
    dim = spark.read.format('delta').load(base+'/bronze/notes_dim').where(F.col('_period') == args.period)
    tag = spark.read.format('delta').load(base+'/bronze/notes_tag').where(F.col('_period') == args.period)
    filing = spark.read.format('delta').load(base+'/silver/notes/filings/').where(F.col('source_period') == args.period)
    for name,frame,fields in [
        ('num',num,{'adsh','tag','version','ddate','qtrs','uom','dimh','value','coreg','dimn','_period','_source_file','_ingested_at'}),
        ('dim',dim,{'dimhash','segments','segt','_period'}),
        ('tag',tag,{'tag','version','tlabel','doc'}),
        ('filings',filing,{'accession_number','cik_normalized','company_name','form','filing_date','report_date','sic'})]:
        require(not (fields-set(frame.columns)), name+' missing columns '+str(fields-set(frame.columns)))

    target_exists = exists(spark, target)
    print('FINAL DELTA TARGET EXISTS:', target_exists, flush=True)
    if target_exists:
        # Spark Delta read validates _delta_log, avoiding inspection of uncommitted orphan files.
        existing = spark.read.format('delta').load(target)
        require('source_period' in existing.columns, 'target is not source_period partitioned schema')
        if existing.where(F.col('source_period') == args.period).limit(1).count() > 0:
            raise RuntimeError('TARGET PERIOD ALREADY COMMITTED: '+args.period+'; NEVER append duplicates or overwrite')
        require(args.write_period is False or 'source_period' in [f.name for f in existing.schema.fields],
                'invalid target schema')
    else:
        print('No final Delta exists; first write (if authorized) will CREATE it', flush=True)

    source_rows = num.count()
    require(source_rows > 0, 'no numeric source rows')
    f_dups = filing.groupBy('accession_number').count().where('count > 1').limit(1).count()
    require(f_dups == 0, 'duplicate filing accession lookup')
    output = build(num, dim, tag, filing)
    qa = metrics(output)
    print('SOURCE ROWS:',source_rows,'PREWRITE RESULT QA:',qa,flush=True)
    require(qa['rows'] == source_rows, 'JOIN altered row count')
    require(qa['parsed'] + qa['missing'] + qa['invalid'] == source_rows, 'numeric parse classification count differs')
    require(qa['invalid'] == 0, 'invalid numeric nonempty values')
    require(qa['unmatched_filings'] == 0, 'unmatched filing unexpectedly found')
    require(qa['unmatched_dimension'] == 0 and qa['ambiguous_dimension'] == 0, 'unmatched or ambiguous nonzero dimension')
    require(qa['missing_provenance'] == 0, 'missing source file')

    if not args.write_period:
        print('PASS: PERIOD BUILD READ ONLY, no lakehouse writes. Source', args.period, source_rows, flush=True)
        print('NEXT: examine QA before explicitly authorizing a NEW Delta commit.',flush=True)
        spark.stop()
        return

    print('WRITE AUTHORIZED. A NEW Delta commit will be made for source period:', args.period,flush=True)
    # Append is a single Delta transaction. Guard against pre-existing period prevents
    # duplicate writes after a confirmed commit. ONE WRITER AT A TIME is mandatory.
    if target_exists:
        existing = spark.read.format('delta').load(target)
        current_cols = existing.columns
        require(current_cols == output.columns, 'existing final table column order differs')
        require(existing.dtypes == output.dtypes, 'existing final table types differ')
        writer = output.write.format('delta').mode('append')
    else:
        # For new table, this refuses any unexpected target created after inspection.
        require(not exists(spark, target), 'target appeared since initial check')
        writer = output.write.format('delta').mode('errorifexists')
    writer.partitionBy('source_period').save(target)
    readback = spark.read.format('delta').load(target).where(F.col('source_period') == args.period)
    saved = metrics(readback)
    print('POSTWRITE READBACK QA:',saved,flush=True)
    require(saved == qa, 'postwrite QA mismatches; do not retry or delete; inspect existing Delta history')
    print('PASS: ONE NUMERIC SOURCE PERIOD DELTA COMMITTED AND VERIFIED:',args.period, source_rows, target,flush=True)
    print('TOTAL FINAL HISTORICAL TARGET (not yet completed):',EXPECTED_TOTAL,flush=True)
    spark.stop()

if __name__ == '__main__':
    main()
