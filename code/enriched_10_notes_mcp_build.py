#!/usr/bin/env python3
"""Notes MCP Silver Enriched CREATE-ONLY build (Documents + Chunks).

Approved destination:
  gs://sec-fin-lakehouse-g5-lake/lakehouse/silver_enriched/notes/
Only eligible UNAMENDED 10-K/10-Q TextBlocks (trimmed >= 100, nonempty).
NULL filing_date is retained with MISSING_IN_SILVER_NOT_INFERRED status; no guessing.

DEFAULT IS READ-ONLY:
  bash code/submit_batch.sh enriched_10_notes_mcp_build.py

EXPLICIT WRITE (already approved by the user):
  bash code/submit_batch.sh enriched_10_notes_mcp_build.py --write-new --confirm-destination=notes

This script creates at most TWO new Delta paths:
  .../notes/documents/
  .../notes/chunks/
Never overwrites/deletes/renames. If notes/ already exists, aborts BEFORE writing.
Two Delta writes are NOT atomic. Failure after documents creation leaves a partial
notes/ subtree: do NOT re-run or delete automatically; inspect and agree on recovery.
The submit wrapper separately uploads code to GCS code/ and Dataproc writes logs,
staging and Spark temporary data. Does NOT launch an MCP server, embedding or index.

Safety policy: tables are unverified for numeric calculation; original 10-K/A and
10-Q/A amendments excluded from this approved build scope; no supersession asserted.
"""
import argparse
import hashlib
import json
import re
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.storagelevel import StorageLevel
from delta.tables import DeltaTable

BASE_BUCKET = 'sec-fin-lakehouse-g5-lake'
SOURCE = f'gs://{BASE_BUCKET}/lakehouse/silver/notes/text/'
DEST = f'gs://{BASE_BUCKET}/lakehouse/silver_enriched/notes/'
DOCUMENTS = DEST + 'documents/'
CHUNKS = DEST + 'chunks/'
LOGICAL_FIELDS = ('cik_normalized','accession_number','tag','version','fact_date',
                  'context_id','dimension_hash','language','source_period','source_file',
                  'duration_quarters')
VARIANT_FIELDS = ('source_length_reported','normalized_length_reported')
SOURCE_VERSION = 'notes-source-v1'
DOC_VERSION = 'notes-document-v1'
CHUNK_VERSION = 'notes-chunk-v1'
VARIANT_VERSION = 'notes-variant-v1'
MIN_CHARS, TARGET_CHARS = 750, 1000


def require(value, message):
    if not value:
        raise RuntimeError('BUILD CONTRACT FAILED: ' + message)


def h(data):
    return hashlib.sha256(data.encode('utf-8')).hexdigest()


def encode(version, vals):
    return h(json.dumps([version, *vals], ensure_ascii=False,
                        separators=(',', ':'), allow_nan=False))


def source_key(*vals):
    return encode(SOURCE_VERSION, list(vals))


def variant_key(*vals):
    return encode(VARIANT_VERSION, list(vals))


def document_key(logical):
    return encode(DOC_VERSION, [logical])


def chunk_key(docid, idx):
    return encode(CHUNK_VERSION, [docid, int(idx)])


def chunk_rows(text, is_table):
    """Exactly match previous preflight splitter, validate offsets/reassembly per document."""
    require(text is not None and len(text) >= 100, 'unexpected null/short text')
    if is_table:
        pieces = [(0, len(text), text, 'table_kept_whole')]
    else:
        pieces = []
        start = 0
        while start < len(text):
            end = min(start + TARGET_CHARS, len(text))
            kind = 'end' if end == len(text) else 'hard_cut'
            if end < len(text):
                low = min(start + MIN_CHARS, end)
                for marker, label in (('\n\n','paragraph'), ('\n','newline'),
                                      ('. ','sentence'), ('; ','semicolon'), (' ','word')):
                    k = text.rfind(marker, low, end)
                    if k >= low and k + len(marker) > start:
                        end, kind = k + len(marker), label
                        break
            require(end > start, 'non-progressing splitter')
            pieces.append((start, end, text[start:end], kind))
            start = end
    require(''.join(p[2] for p in pieces) == text, 'text reconstruction failed')
    return [(i, a, b, fragment, h(fragment), label, bool(is_table),
             bool(is_table and len(text) > TARGET_CHARS))
            for i, (a, b, fragment, label) in enumerate(pieces)]


CHUNK_STRUCT = T.ArrayType(T.StructType([
    T.StructField('chunk_index',T.IntegerType(),False),
    T.StructField('char_start',T.IntegerType(),False),
    T.StructField('char_end',T.IntegerType(),False),
    T.StructField('chunk_text',T.StringType(),False),
    T.StructField('chunk_sha256',T.StringType(),False),
    T.StructField('boundary_kind',T.StringType(),False),
    T.StructField('is_table',T.BooleanType(),False),
    T.StructField('oversized_table',T.BooleanType(),False),
]),containsNull=False)


def path_exists(spark, path):
    p = spark._jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--bucket',required=True, help='injected by submit_batch.sh')
    ap.add_argument('--write-new',action='store_true')
    ap.add_argument('--confirm-destination',default='')
    args = ap.parse_args()
    require(args.bucket == BASE_BUCKET, 'expected exact approved bucket '+BASE_BUCKET)
    if args.write_new:
        require(args.confirm_destination == 'notes', 'write requires --confirm-destination=notes')
    else:
        require(not args.confirm_destination, 'do not use confirmation without --write-new')
    print('=== NOTES SILVER ENRICHED BUILD — '+('CREATE NEW' if args.write_new else 'READ ONLY PLAN')+' ===',flush=True)
    print('SOURCE',SOURCE,'DEST',DEST,flush=True)
    print('WRITE PATHS',DOCUMENTS,CHUNKS,flush=True)
    print('SCOPE: forms 10-K/10-Q ONLY; is_textblock=True; trimmed_text_length>=100; nonempty',flush=True)
    print('NO OVERWRITE/DELETE/MOVE; NO AUTOMATIC RECOVERY OR TABLE ARITHMETIC',flush=True)
    spark = (SparkSession.builder.appName('notes_mcp_enriched_create_only')
             .config('spark.sql.session.timeZone','UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    try:
        require(not path_exists(spark, DEST), 'approved destination ALREADY EXISTS: '+DEST)
        require(not path_exists(spark, DOCUMENTS) and not path_exists(spark, CHUNKS),
                'document or chunk output already exists')
        print('PREFLIGHT: approved destination does not exist',flush=True)
        # Pin a single immutable Silver Delta version throughout the long build.
        source_version = int(DeltaTable.forPath(spark, SOURCE).history(1).select('version').first()['version'])
        silver = spark.read.format('delta').option('versionAsOf', source_version).load(SOURCE)
        print('PINNED SOURCE DELTA VERSION:', source_version, flush=True)
        required = set(LOGICAL_FIELDS+VARIANT_FIELDS+(
            'text_value','is_textblock','trimmed_text_length','text_value_status',
            'form','company_name','filing_date','report_date','tag_label','tag_datatype',
            'source_sec_filing_url',))
        require(required.issubset(silver.columns),'missing columns: '+str(sorted(required-set(silver.columns))))
        eligible = (silver.where(F.col('form').isin('10-K','10-Q'))
            .where((F.col('is_textblock') == F.lit(True)) &
                   (F.col('trimmed_text_length') >= F.lit(100)) &
                   (F.col('text_value_status') == 'nonempty') & F.col('text_value').isNotNull()))
        # Preflight required provenance and canonical SEC archive directory URL.
        # Full-history diagnostic (2026-12-01): exactly 237 eligible observations
        # have NULL filing_date; all other mandatory fields and computed SEC URLs
        # matched for the 14,199,112-row scope. Do not fabricate a filing date or
        # silently exclude those observations. Keep NULL and mark it explicitly.
        req_nonnull = ['cik_normalized','accession_number','tag','version','fact_date',
                       'source_period','source_file','report_date','source_sec_filing_url']
        missing = F.lit(False)
        for c in req_nonnull:
            missing = missing | F.col(c).isNull() | (F.trim(F.col(c).cast('string')) == '')
        bad_url = (F.col('source_sec_filing_url') != F.concat(
            F.lit('https://www.sec.gov/Archives/edgar/data/'),
            F.regexp_replace(F.col('cik_normalized'),r'^0+',''),F.lit('/'),
            F.regexp_replace(F.col('accession_number'),'-',''),F.lit('/')))
        bad = eligible.where(missing | bad_url | F.col('source_sec_filing_url').isNull()).limit(1).count()
        require(bad == 0,'missing mandatory provenance or SEC URL mismatch; NO OUTPUT WRITTEN')
        src_rows = eligible.count()
        require(src_rows > 0,'no eligible rows')
        missing_filing_date = eligible.where(F.col('filing_date').isNull()).count()
        print('ELIGIBLE SOURCE ROWS:',src_rows,flush=True)
        print('PROVENANCE POLICY: filing_date nullable, never inferred; '+
              'source SEC URL, accession_number, CIK, report_date mandatory',flush=True)
        print('MISSING filing_date SOURCE OBSERVATIONS:',missing_filing_date,flush=True)
        if not args.write_new:
            print('READ ONLY PLAN PASS. No lakehouse paths created. Re-run with --write-new --confirm-destination=notes to CREATE.',flush=True)
            return

        # IMPORTANT: Spark UDF values are always cast to string first to match
        # the prior Python pilot's scalar() and json.dumps() NULL encoding.
        hash_udf = F.udf(source_key,T.StringType())
        variant_udf = F.udf(variant_key,T.StringType())
        doc_udf = F.udf(document_key,T.StringType())
        chunk_id_udf = F.udf(chunk_key,T.StringType())
        chunks_udf = F.udf(chunk_rows,CHUNK_STRUCT)
        txt_hash = F.sha2(F.col('text_value'),256)
        keyed = (eligible.withColumn('_text_sha256',txt_hash)
           .withColumn('logical_source_id',hash_udf(
               *[F.col(c).cast('string') for c in LOGICAL_FIELDS],F.col('_text_sha256')))
           .withColumn('source_variant_id',variant_udf(
               *[F.col(c).cast('string') for c in VARIANT_FIELDS])))

        # Full row hash checks that a given (logical, variant) never maps to
        # different Silver rows; matches the snapshot composite component contract.
        all_fields = sorted(silver.columns)
        full_sig = F.sha2(F.to_json(F.struct(*[F.col(c) for c in all_fields]),
                                     options={'ignoreNullFields':'false'}),256)
        keyed = keyed.withColumn('_full_row_sha256',full_sig)
        # Create a single representative per composite key, recording multiplicity.
        payload_fields = ['cik_normalized','company_name','accession_number','form',
            'filing_date','report_date','fact_date','duration_quarters','context_id',
            'dimension_hash','tag','tag_label','tag_datatype','version','language',
            'source_period','source_file','source_sec_filing_url','_text_sha256','text_value']
        compact = (keyed.groupBy('logical_source_id','source_variant_id')
             .agg(F.count('*').alias('_variant_observation_count'),
                  F.min('_full_row_sha256').alias('_min_full_row'),
                  F.max('_full_row_sha256').alias('_max_full_row'),
                  F.min(F.struct(*[F.col(c) for c in payload_fields])).alias('_record')))
        require(compact.where(F.col('_min_full_row') != F.col('_max_full_row')).limit(1).count() == 0,
                'distinct stored rows share same composite ID; abort before write')
        # Verify all variants of one logical ID have the same descriptive payload
        # (source lengths are the only permitted differences).
        content_sig = F.sha2(F.to_json('_record',options={'ignoreNullFields':'false'}),256)
        compact = compact.withColumn('_payload_sig',content_sig)
        grouped = (compact.groupBy('logical_source_id')
            .agg(F.sum('_variant_observation_count').alias('source_observation_count'),
                 F.sort_array(F.collect_set('source_variant_id')).alias('source_variant_ids'),
                 F.min('_payload_sig').alias('_min_payload_sig'),
                 F.max('_payload_sig').alias('_max_payload_sig'),
                 F.min('_record').alias('_record')))
        require(grouped.where(F.col('_min_payload_sig') != F.col('_max_payload_sig')).limit(1).count() == 0,
                'different descriptive payloads under same logical id; abort before write')
        docs = grouped.select('logical_source_id','source_variant_ids','source_observation_count',
                               *[F.col('_record')[c].alias(c) for c in payload_fields])
        docs = (docs.withColumn('document_id',doc_udf('logical_source_id'))
            .withColumn('text_sha256',F.col('_text_sha256'))
            .withColumn('text_length',F.length('text_value'))
            .withColumn('is_table',F.lower(F.col('tag')).endswith('tabletextblock'))
            .withColumn('amendment_relationship_status',F.lit('original_or_unamended_NOT_superseded'))
            .withColumn('evidence_precedence_status',F.lit('unresolved_no_auto_supersession'))
            .withColumn('identity_contract_version',F.lit(SOURCE_VERSION))
            .withColumn('source_delta_version',F.lit(source_version))
            .withColumn('filing_date_provenance_status',
                F.when(F.col('filing_date').isNull(),F.lit('MISSING_IN_SILVER_NOT_INFERRED'))
                 .otherwise(F.lit('PRESENT_IN_SILVER')))
            .withColumn('numeric_semantics_status',F.when(F.col('is_table'),F.lit('UNVERIFIED_NO_TABLE_ARITHMETIC'))
                                                .otherwise(F.lit('NOT_APPLICABLE')))
            .drop('_text_sha256'))
        docs = docs.persist(StorageLevel.DISK_ONLY)
        document_count = docs.count()
        accounted = docs.agg(F.sum('source_observation_count').alias('n')).first()['n']
        require(accounted == src_rows,'source multiplicity accounting mismatch')
        require(docs.where(F.col('document_id').isNull()).limit(1).count()==0,'null document id')
        missing_date_docs = docs.where(
            F.col('filing_date_provenance_status')=='MISSING_IN_SILVER_NOT_INFERRED').count()
        missing_date_obs_accounted = docs.where(F.col('filing_date').isNull()).agg(
            F.coalesce(F.sum('source_observation_count'),F.lit(0)).alias('n')).first()['n']
        require(missing_date_obs_accounted == missing_filing_date,
                'missing filing date observation reconciliation failed')
        print('PRE-WRITE QA:',{'source_rows':src_rows,'documents':document_count,
              'logical_variant_key_components':'checked','source_row_accounting':accounted,
              'missing_filing_date_source_rows':missing_filing_date,
              'missing_filing_date_documents':missing_date_docs},flush=True)
        # Check again after expensive read+compute. Do not write if another job created it.
        require(not path_exists(spark,DEST),'destination appeared concurrently before write')
        print('WRITE 1/2: CREATE ONLY',DOCUMENTS,flush=True)
        docs.write.format('delta').mode('errorifexists').save(DOCUMENTS)
        docs.unpersist()
        print('WRITE 1/2 COMPLETE: documents Delta created',flush=True)

        # Generate the second dataset exclusively from persisted documents,
        # preserving exact text slices, code-point character offsets and parent IDs.
        saved = spark.read.format('delta').load(DOCUMENTS)
        parts = (saved.withColumn('_parts',chunks_udf('text_value','is_table'))
                 .withColumn('chunk_count',F.size('_parts'))
                 .select('document_id','logical_source_id','chunk_count','cik_normalized',
                         'accession_number','tag','source_sec_filing_url',
                         'amendment_relationship_status','evidence_precedence_status',
                         F.explode('_parts').alias('_chunk')))
        chunks = (parts.select('*',F.col('_chunk.*')).drop('_chunk')
                  .withColumn('chunk_id',chunk_id_udf('document_id','chunk_index')))
        print('WRITE 2/2: CREATE ONLY',CHUNKS,flush=True)
        chunks.write.format('delta').mode('errorifexists').save(CHUNKS)
        print('WRITE 2/2 COMPLETE: chunks Delta created',flush=True)

        # Post-write QA: errors result in INCOMPLETE BUILD, not silent success.
        doc_saved = spark.read.format('delta').load(DOCUMENTS)
        chk_saved = spark.read.format('delta').load(CHUNKS)
        d_count = doc_saved.count()
        c_count = chk_saved.count()
        orphan = chk_saved.select('document_id').distinct().join(
            doc_saved.select('document_id'),'document_id','left_anti').limit(1).count()
        no_chunks = doc_saved.select('document_id').join(
            chk_saved.select('document_id').distinct(),'document_id','left_anti').limit(1).count()
        mismatch = (chk_saved.groupBy('document_id')
            .agg(F.count('*').alias('actual'),F.max('chunk_count').alias('expected'),
                 F.min('chunk_index').alias('lowest'),F.max('chunk_index').alias('highest'))
            .where((F.col('actual')!=F.col('expected')) | (F.col('lowest')!=0) |
                   (F.col('highest')!=F.col('expected')-1)).limit(1).count())
        duplicate_chunk_id = chk_saved.groupBy('chunk_id').count().where('count>1').limit(1).count()
        sha_mismatch = chk_saved.where(F.sha2('chunk_text',256)!=F.col('chunk_sha256')).limit(1).count()
        offset_mismatch = chk_saved.where((F.length('chunk_text') !=
                          F.col('char_end')-F.col('char_start')) | (F.col('char_start')<0)).limit(1).count()
        table_splits = chk_saved.where(F.col('is_table') & (F.col('chunk_count')!=1)).limit(1).count()
        checks = {'documents_match_prewrite':d_count==document_count,
            'every_doc_has_chunks':no_chunks==0,'no_orphan_chunks':orphan==0,
            'chunk_indexes_contiguous':mismatch==0,'unique_chunk_id':duplicate_chunk_id==0,
            'chunk_sha256_valid':sha_mismatch==0,'chunk_offsets_valid':offset_mismatch==0,
            'tables_kept_whole':table_splits==0,'chunks_nonempty':c_count>0,
            'filing_date_null_status_consistent':doc_saved.where(
                (F.col('filing_date').isNull() &
                 (F.col('filing_date_provenance_status')!='MISSING_IN_SILVER_NOT_INFERRED')) |
                (F.col('filing_date').isNotNull() &
                 (F.col('filing_date_provenance_status')!='PRESENT_IN_SILVER'))
                ).limit(1).count()==0,
            'no_amendment_supersession':doc_saved.where(
                F.col('evidence_precedence_status')!='unresolved_no_auto_supersession').limit(1).count()==0}
        print('POST-WRITE QA:',{'documents':d_count,'chunks':c_count,'checks':checks},flush=True)
        require(all(checks.values()),'POST-WRITE QA FAILURE: INCOMPLETE BUILD; do not delete/re-run automatically')
        print('PASS: NOTES SILVER ENRICHED DOCUMENTS+CHUNKS CREATE-ONLY BUILD AND QA COMPLETED.',flush=True)
        print('SAFE MODE: no table arithmetic, no SEC cell anchors, no amendment supersession, no embeddings.',flush=True)
    finally:
        spark.stop()


if __name__=='__main__':
    main()
