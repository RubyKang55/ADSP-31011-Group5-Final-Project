#!/usr/bin/env python3
"""Full-preservation Notes Text Silver builder; read-only by default.

Preserves ALL Bronze notes_txt observations, including short, non-TextBlock,
empty and NULL values. Verifies row-preserving accession/tag JOINs against the
existing full-history Silver Notes filings and period-scoped Bronze tag metadata.
Audits the historical TextBlock/length selection directly from Bronze, but
does not read or require the earlier 2025q3 Text pilot Delta table.
Requires silver_04 Notes filings; refuses to run once final Notes text exists.

Run from project root:
    bash code/submit_batch.sh silver_05_build_notes_text.py

After read-only QA and explicit authorization, WRITE creates only the new
lakehouse/silver/notes/text/ Delta table (never overwrite):
    bash code/submit_batch.sh silver_05_build_notes_text.py --write-new --confirm-destination=text

submit_batch.sh ALWAYS uploads this Python file to the GCS code/ prefix and
Dataproc writes execution/staging files. A write run also creates the new
Delta data table, which is substantial (52,223,180 source rows).
"""
import argparse
import re
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

EXPECTED_BRONZE = 52223180
EXPECTED_OLD_SELECTION = 16855878


def require(ok, message):
    if not ok:
        raise RuntimeError('NOTES TEXT FULL-PRESERVATION PREFLIGHT FAILED: ' + message)


def trimmed(name):
    c = F.trim(F.col(name).cast('string'))
    return F.when(F.length(c) > 0, c)


def ymd(name):
    return F.expr(f"try_to_timestamp(trim(`{name}`), 'yyyyMMdd')").cast('date')


def exists(spark, uri):
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def old_predicate():
    return (F.lower(F.trim(F.col('tag'))).endswith('textblock') &
            F.col('value').isNotNull() & (F.length(F.trim(F.col('value'))) >= 100))


def tag_unique(tag):
    base = tag.select(
        F.col('_period').alias('meta_period'),
        trimmed('tag').alias('meta_tag'),
        trimmed('version').alias('meta_version'),
        trimmed('tlabel').alias('tag_label'),
        trimmed('doc').alias('tag_documentation'),
        trimmed('datatype').alias('tag_datatype'),
        trimmed('custom').alias('is_custom_raw'),
    ).where(F.col('meta_tag').isNotNull() & F.col('meta_version').isNotNull())
    # Deterministic metadata selection, preserving cardinality of source facts.
    w = Window.partitionBy('meta_period', 'meta_tag', 'meta_version').orderBy(
        F.when(F.col('tag_label').isNotNull(), 1).otherwise(0).desc(),
        F.when(F.col('tag_documentation').isNotNull(), 1).otherwise(0).desc(),
        F.col('tag_label').asc_nulls_last(),
        F.col('tag_documentation').asc_nulls_last(),
        F.col('tag_datatype').asc_nulls_last(),
        F.col('is_custom_raw').asc_nulls_last(),
    )
    return base.withColumn('_metadata_rank', F.row_number().over(w)) \
        .where(F.col('_metadata_rank') == 1).drop('_metadata_rank')


def text_output(txt, tag, filings):
    """Build full-preservation Text Silver rows without pilot dependencies.

    No TextBlock/length filter, row deduplication, or text cleaning.
    """
    text_len = F.length(F.col('value'))
    trimmed_len = F.length(F.trim(F.col('value')))
    value_status = (F.when(F.col('value').isNull(), 'null')
                    .when(trimmed_len == 0, 'empty_or_whitespace')
                    .otherwise('nonempty'))
    blocks = txt.select(
        trimmed('adsh').alias('accession_number'),
        trimmed('tag').alias('tag'),
        trimmed('version').alias('version'),
        ymd('ddate').alias('fact_date'),
        F.expr('try_cast(qtrs as int)').alias('duration_quarters'),
        trimmed('lang').alias('language'),
        trimmed('dimh').alias('dimension_hash'),
        trimmed('context').alias('context_id'),
        F.expr('try_cast(srclen as bigint)').alias('source_length_reported'),
        F.expr('try_cast(txtlen as bigint)').alias('normalized_length_reported'),
        F.col('value').alias('text_value'),
        text_len.alias('text_length'),
        F.col('_period').alias('source_period'),
        F.col('_source_file').alias('source_file'),
        F.col('_ingested_at').alias('source_ingested_at'),
        F.lower(F.trim(F.col('tag'))).endswith('textblock').alias('is_textblock'),
        trimmed_len.alias('trimmed_text_length'),
        value_status.alias('text_value_status'),
        old_predicate().alias('legacy_search_candidate'),
    )
    f = filings.select(F.col('accession_number').alias('filing_accession'),
                       'cik_normalized', 'company_name', 'form', 'filing_date',
                       'report_date', 'sic')
    t = tag_unique(tag)
    out = (blocks.alias('b')
        .join(f.alias('f'), F.col('b.accession_number') == F.col('f.filing_accession'), 'left')
        .join(t.alias('t'),
              (F.col('b.source_period') == F.col('t.meta_period')) &
              (F.col('b.tag') == F.col('t.meta_tag')) &
              (F.col('b.version') == F.col('t.meta_version')), 'left')
        .select('b.*', 'f.cik_normalized', 'f.company_name', 'f.form',
                'f.filing_date', 'f.report_date', 'f.sic',
                't.tag_label', 't.tag_documentation', 't.tag_datatype', 't.is_custom_raw',
                F.when(F.col('f.filing_accession').isNotNull(), 'matched_filings')
                 .otherwise('filing_not_found').alias('filing_link_status'),
                F.when(F.col('t.meta_tag').isNotNull(), 'matched_tag')
                 .otherwise('tag_not_found').alias('tag_link_status'))
        .withColumn('source_sec_filing_url',
                    F.concat(F.lit('https://www.sec.gov/Archives/edgar/data/'),
                             F.regexp_replace(F.col('cik_normalized'), r'^0+', ''),
                             F.lit('/'),
                             F.regexp_replace(F.col('accession_number'), '-', ''),
                             F.lit('/'))))
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bucket', required=True)
    p.add_argument('--write-new', action='store_true')
    p.add_argument('--confirm-destination')
    args = p.parse_args()
    require((args.write_new and args.confirm_destination == 'text') or
            (not args.write_new and args.confirm_destination is None),
            'write requires --write-new --confirm-destination=text; default is read-only')
    require(bool(re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket)), 'invalid bucket')
    spark = SparkSession.builder.appName('silver_05_notes_text_' + ('WRITE_NEW' if args.write_new else 'READ_ONLY')).getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    base = f'gs://{args.bucket}/lakehouse'
    txt_path = base + '/bronze/notes_txt'
    tag_path = base + '/bronze/notes_tag'
    filings_path = base + '/silver/notes/filings/'
    target = base + '/silver/notes/text/'
    print('=== NOTES TEXT FULL-PRESERVATION: ' + ('WRITE NEW' if args.write_new else 'READ ONLY') + ' ===', flush=True)
    for label, path in [('BRONZE TXT', txt_path), ('BRONZE TAG', tag_path),
                        ('FINAL FILINGS', filings_path),
                        ('NEW TARGET (WRITE ONLY WITH EXPLICIT FLAGS)', target)]:
        print(label + ': ' + path, flush=True)
    print('POLICY: preserve every Bronze TXT row incl. NULL, short and non-TextBlock;',
          'no dedup, no HTML cleaning, no chunking, no index.', flush=True)
    require(not exists(spark, target), 'final text target already exists; do not overwrite')
    for uri in (txt_path, tag_path, filings_path):
        require(exists(spark, uri), 'missing required path: ' + uri)
    txt = spark.read.format('delta').load(txt_path)
    tag = spark.read.format('delta').load(tag_path)
    filings = spark.read.format('delta').load(filings_path)
    requirements = {
        'bronze_txt': (txt, {'adsh', 'tag', 'version', 'ddate', 'qtrs', 'lang',
                             'dimh', 'context', 'srclen', 'txtlen', 'value',
                             '_period', '_source_file', '_ingested_at'}),
        'bronze_tag': (tag, {'tag', 'version', 'tlabel', 'doc', 'datatype', 'custom', '_period'}),
        'silver_filings': (filings, {'accession_number', 'cik_normalized', 'company_name',
                                    'form', 'filing_date', 'report_date', 'sic'}),
    }
    for title, (frame, cols) in requirements.items():
        missing = sorted(cols - set(frame.columns))
        require(not missing, f'{title} missing required columns: {missing}')
    print('SCHEMA REQUIRED-COLUMN CHECK: PASS', flush=True)

    # Count all original observations without filtering. Aggregate only narrow
    # metadata and expressions; never shuffle raw long text in full history QA.
    lengths = F.length(F.trim(F.col('value')))
    per_period = (txt.groupBy('_period').agg(
        F.count('*').alias('all_rows'),
        F.sum(F.when(F.col('value').isNull() | (lengths == 0), 1).otherwise(0)).alias('null_or_empty'),
        F.sum(F.when(old_predicate(), 1).otherwise(0)).alias('legacy_eligible'),
        F.sum(F.when(trimmed('adsh').isNull(), 1).otherwise(0)).alias('missing_accession'),
        F.sum(F.when(trimmed('tag').isNull(), 1).otherwise(0)).alias('missing_tag'),
        F.sum(F.when(trimmed('version').isNull(), 1).otherwise(0)).alias('missing_version'),
        F.sum(F.when(ymd('ddate').isNull(), 1).otherwise(0)).alias('missing_or_bad_fact_date'),
        F.sum(F.when(trimmed('lang').isNull(), 1).otherwise(0)).alias('missing_language'),
        F.sum(F.when(F.col('_source_file').isNull() |
                     (F.length(F.trim(F.col('_source_file'))) == 0), 1).otherwise(0)).alias('missing_source_file'),
    ))
    totals = per_period.agg(*[F.sum(x).alias(x) for x in
        ['all_rows', 'null_or_empty', 'legacy_eligible', 'missing_accession',
         'missing_tag', 'missing_version', 'missing_or_bad_fact_date',
         'missing_language', 'missing_source_file']]).first().asDict()
    print('FULL HISTORY SOURCE QA:', totals, flush=True)
    require(totals['all_rows'] == EXPECTED_BRONZE,
            f"source row count changed (expected {EXPECTED_BRONZE}, got {totals['all_rows']})")
    require(totals['legacy_eligible'] == EXPECTED_OLD_SELECTION,
            'legacy selection count changed; investigate Bronze snapshot')
    require(totals['null_or_empty'] == 87792, 'null/empty count differs from last selection audit')
    require(totals['missing_source_file'] == 0, 'missing source lineage')
    print('### PER-PERIOD QA EXCEPTIONS (nonzero only)', flush=True)
    per_period.where((F.col('missing_accession') > 0) |
                     (F.col('missing_tag') > 0) |
                     (F.col('missing_version') > 0) |
                     (F.col('missing_source_file') > 0)) \
        .orderBy('_period').show(90, truncate=False)

    # Narrow joins over all 52M: preserve unmatched rows, prohibit multiplication.
    source_keys = txt.select(F.col('_period').alias('source_period'),
                             trimmed('adsh').alias('accession_number'),
                             trimmed('tag').alias('tag'),
                             trimmed('version').alias('version'))
    fkeys = filings.select(F.col('accession_number').alias('filing_accession'))
    f_dups = fkeys.groupBy('filing_accession').count().where('count > 1').limit(1).count()
    require(f_dups == 0, 'filings accession not unique')
    tkeys = tag_unique(tag).select('meta_period', 'meta_tag', 'meta_version')
    joined = (source_keys.alias('b')
        .join(fkeys.alias('f'), F.col('b.accession_number') == F.col('f.filing_accession'), 'left')
        .join(tkeys.alias('t'),
              (F.col('b.source_period') == F.col('t.meta_period')) &
              (F.col('b.tag') == F.col('t.meta_tag')) &
              (F.col('b.version') == F.col('t.meta_version')), 'left')
        .select('b.source_period', 'f.filing_accession', 't.meta_tag'))
    joined_qa = joined.agg(
        F.count('*').alias('joined_rows'),
        F.sum(F.when(F.col('filing_accession').isNull(), 1).otherwise(0)).alias('unmatched_filings'),
        F.sum(F.when(F.col('meta_tag').isNull(), 1).otherwise(0)).alias('unmatched_tags'),
    ).first().asDict()
    print('FULL HISTORY NARROW JOIN QA:', joined_qa, flush=True)
    require(joined_qa['joined_rows'] == totals['all_rows'],
            'JOIN changed source row count; do not publish')
    print('### PERIODS WITH UNMATCHED METADATA', flush=True)
    (joined.groupBy('source_period').agg(
        F.sum(F.when(F.col('filing_accession').isNull(), 1).otherwise(0)).alias('missing_filing'),
        F.sum(F.when(F.col('meta_tag').isNull(), 1).otherwise(0)).alias('missing_tag'))
        .where((F.col('missing_filing') > 0) | (F.col('missing_tag') > 0))
        .orderBy('source_period').show(90, truncate=False))
    print('NOTICE: unmatched source facts must be retained with a link-status flag;',
          'they are not silently dropped.', flush=True)

    # Historical selection statistics are computed from Bronze for visibility;
    # neither pilot paths nor pilot schema/value regression are required.

    print('NEW OUTPUT CLASSIFICATION COLUMNS:',
          ['is_textblock', 'trimmed_text_length', 'text_value_status',
           'legacy_search_candidate'], flush=True)
    print('PREFLIGHT QA PASS: all 52,223,180 Bronze Text rows accounted for;',
          'all source text values including null/empty remain eligible for final Silver.', flush=True)

    if args.write_new:
        # Fail closed if the intended table is already present. This is a NEW
        # Delta destination, not a location for replacing prior data.
        require(not exists(spark, target), 'destination exists immediately before write; abort')
        require(joined_qa['unmatched_filings'] == 0, 'unmatched filings; abort')
        require(joined_qa['unmatched_tags'] == 13,
                'unmatched Tag count changed from approved 13; review before publishing')
        for k in ('missing_accession', 'missing_tag', 'missing_version',
                  'missing_or_bad_fact_date', 'missing_language', 'missing_source_file'):
            require(totals[k] == 0, 'source QA issue: ' + k)
        print('AUTHORIZED WRITE: New Delta path only, errorifexists, partitioned by source_period:',
              target, flush=True)
        # Do not sort, deduplicate, normalize, chunk, or truncate text.
        # The source ZIP partition remains distinct from fiscal periods.
        complete = text_output(txt, tag, filings)
        complete.write.format('delta').mode('errorifexists') \
            .partitionBy('source_period').save(target)

        saved = spark.read.format('delta').load(target)
        expected_periods = {r['_period']: r['all_rows'] for r in
                            per_period.select('_period', 'all_rows').collect()}
        actual_periods = {r['source_period']: r['count'] for r in
                          saved.groupBy('source_period').count().collect()}
        require(actual_periods == expected_periods,
                'post-write per-period row counts differ; target requires investigation')
        saved_qa = saved.agg(
            F.count('*').alias('saved_rows'),
            F.sum(F.when(F.col('text_value').isNull() |
                         (F.length(F.trim(F.col('text_value'))) == 0), 1)
                  .otherwise(0)).alias('saved_null_or_empty'),
            F.sum(F.when(F.col('legacy_search_candidate'), 1).otherwise(0))
             .alias('saved_legacy_eligible'),
            F.sum(F.when(F.col('filing_link_status') != 'matched_filings', 1)
                  .otherwise(0)).alias('unmatched_filings'),
            F.sum(F.when(F.col('tag_link_status') != 'matched_tag', 1)
                  .otherwise(0)).alias('unmatched_tags'),
            F.sum(F.when(F.col('source_file').isNull(), 1)
                  .otherwise(0)).alias('missing_source_file'),
        ).first().asDict()
        print('POSTWRITE READBACK QA:', saved_qa, flush=True)
        require(saved_qa['saved_rows'] == EXPECTED_BRONZE, 'postwrite row count differs')
        require(saved_qa['saved_null_or_empty'] == totals['null_or_empty'],
                'postwrite null/empty count differs')
        require(saved_qa['saved_legacy_eligible'] == EXPECTED_OLD_SELECTION,
                'postwrite legacy candidate count differs')
        require(saved_qa['unmatched_filings'] == 0, 'postwrite filing links differ')
        require(saved_qa['unmatched_tags'] == 13, 'postwrite missing Tags differ')
        require(saved_qa['missing_source_file'] == 0, 'postwrite source file missing')
        print('PASS: NEW ALL-ROWS NOTES TEXT DELTA WRITTEN; READBACK QA VERIFIED:',
              target, flush=True)
    else:
        print('PASS: READ ONLY. NO NOTES TEXT DELTA CREATED.', flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
