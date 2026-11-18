"""Step 6G-3: build OBSERVED company history and FSDS-to-EDGAR filing links.

Reads canonical Silver FSDS filing tables (2009 Q1 through 2026 Q3) and
EDGAR Submissions snapshot 20261111. Does not modify source Delta tables.

Default: comprehensive READ-ONLY preflight (NO output writes).
Write:   --write-enriched --confirm-scope=20261111 (new paths only).

WARNING: SCD2 intervals reflect the FIRST OBSERVED filing acceptance timestamp,
NOT verified effective dates of changes in legal name or industry classification.
A representative filing chosen for a conflicting timestamp is NOT verified truth.
"""
import argparse
import re
from functools import reduce
from pyspark.sql import SparkSession, Window, functions as F

EDGAR_SCOPE = '20261111'
REGULAR_FORMS = ('10-K','10-Q','10-K/A','10-Q/A','10-KT','10-KT/A',
                 '20-F','20-F/A','40-F','40-F/A')


def nonblank(c):
    v = F.trim(c.cast('string'))
    return F.when(F.length(v) > 0, v)


def normalize_cik(c):
    v = F.trim(c.cast('string'))
    return F.when(v.rlike(r'^\d{1,10}$'), F.lpad(v, 10, '0'))


def count_if(condition):
    return F.coalesce(F.sum(F.when(condition, 1).otherwise(0)), F.lit(0)).cast('long')


def fs_exists(spark, uri):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(path)


def check(condition, message):
    if not condition:
        raise RuntimeError('QUALITY CHECK FAILED: ' + message)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bucket', required=True)
    p.add_argument('--write-enriched', action='store_true', help='Publish NEW Delta paths after all preflight checks.')
    p.add_argument('--confirm-scope', default=None, help='Must be 20261111 to authorize writes.')
    a = p.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', a.bucket):
        p.error('Invalid bucket')
    if a.write_enriched and a.confirm_scope != EDGAR_SCOPE:
        p.error('--write-enriched REQUIRES --confirm-scope=20261111')
    if not a.write_enriched and a.confirm_scope is not None:
        p.error('--confirm-scope is only used with --write-enriched')

    spark = SparkSession.builder.appName('step6g3_company_history_filing_links').getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    spark.conf.set('spark.sql.shuffle.partitions', '128')
    root = f'gs://{a.bucket}/lakehouse'
    dest_history = root + '/silver_enriched/company_history_scd2_v1'
    dest_links = root + '/silver_enriched/company_filing_links_v1'
    print('STEP 6G-3 — OBSERVED COMPANY HISTORY + FILING LINKS', flush=True)
    print('MODE:', 'PUBLISH NEW OUTPUTS' if a.write_enriched else 'READ ONLY / NO WRITES', flush=True)
    print('TARGETS:', dest_history, dest_links, flush=True)

    # Refuse if either output already exists; never overwrite or accidentally
    # leave a misleading "successful" publication over someone else's result.
    if a.write_enriched:
        check(not fs_exists(spark, dest_history), 'History destination already exists: ' + dest_history)
        check(not fs_exists(spark, dest_links), 'Links destination already exists: ' + dest_links)

    required = {'adsh','cik','company_name','sic','fiscal_year_end','form',
                'accepted_at','filed_date','period_end','source_quarter'}
    frames = []
    for year in range(2009, 2027):
        scope = '__'.join(f'{year}q{q}' for q in range(1, 4 if year == 2026 else 5))
        path = f'{root}/silver/fsds/{scope}/filing'
        current = spark.read.format('delta').load(path)
        check(required.issubset(current.columns), f'{path} lacks {sorted(required-set(current.columns))}')
        frames.append(current.select(*sorted(required)))
    fsds = reduce(lambda x,y: x.unionByName(y), frames)
    fsds = (fsds
        .withColumn('cik_norm', normalize_cik(F.col('cik')))
        .withColumn('company_name_norm', F.upper(nonblank(F.regexp_replace(F.col('company_name'), r'\s+', ' '))))
        .withColumn('sic_norm', nonblank(F.col('sic')))
        .withColumn('fye_norm', nonblank(F.col('fiscal_year_end'))))

    source_stats = fsds.agg(F.count('*').alias('rows'),
                            F.countDistinct('cik_norm').alias('companies'),
                            count_if(F.col('cik_norm').isNull()).alias('bad_cik'),
                            count_if(F.col('adsh').isNull()).alias('null_adsh'),
                            count_if(F.col('accepted_at').isNull()).alias('null_accepted_at'),
                            count_if(F.col('company_name_norm').isNull()).alias('null_company_name')).first().asDict()
    print('FSDS SOURCE:', source_stats, flush=True)
    check(source_stats['rows'] > 0 and source_stats['bad_cik'] == 0 and
          source_stats['null_adsh'] == 0 and source_stats['null_accepted_at'] == 0 and
          source_stats['null_company_name'] == 0, 'FSDS identification fields invalid')

    # Distinct filing keys are the grain of company_filing_links_v1.
    # Deterministic in the presence of multiple source-quarter copies.
    key_window = Window.partitionBy('cik_norm','adsh').orderBy(
        F.col('accepted_at').desc_nulls_last(),
        F.col('source_quarter').desc_nulls_last(),
        F.col('form').asc_nulls_last(), F.col('company_name_norm').asc_nulls_last())
    fsds_filing = (fsds.withColumn('_r', F.row_number().over(key_window))
                   .where(F.col('_r') == 1).drop('_r'))
    fsds_key_count = fsds.select('cik_norm','adsh').distinct().count()

    # Company SCD2: identical logic to validated 6G-1; include company-level
    # collision flag even if a timestamp conflict doesn't create a new version.
    observations = (fsds.dropDuplicates(['cik_norm','adsh','source_quarter'])
                    .withColumn('_sig', F.to_json(F.struct(
                        'company_name_norm','sic_norm','fye_norm'))))
    timestamp_stats = observations.groupBy('cik_norm','accepted_at').agg(
        F.countDistinct('_sig').alias('attribute_sets'),
        F.count('*').alias('filings_at_timestamp'))
    company_conflicts = (timestamp_stats.groupBy('cik_norm')
                         .agg(count_if(F.col('attribute_sets')>1).alias('company_conflict_timestamps')))
    order_at_ts = Window.partitionBy('cik_norm','accepted_at').orderBy(
        F.when(F.col('form').isin(*REGULAR_FORMS), 0).otherwise(1).asc(),
        F.col('period_end').desc_nulls_last(),
        F.col('filed_date').desc_nulls_last(),
        F.col('adsh').asc(), F.col('source_quarter').asc())
    selected = (observations.withColumn('_rn',F.row_number().over(order_at_ts))
                .where(F.col('_rn') == 1).drop('_rn')
                .join(timestamp_stats, ['cik_norm','accepted_at'], 'inner')
                .join(company_conflicts, ['cik_norm'], 'inner'))
    past = (Window.partitionBy('cik_norm').orderBy('accepted_at')
            .rowsBetween(Window.unboundedPreceding,Window.currentRow))
    selected = (selected
        .withColumn('sic_observed_or_carried',F.last('sic_norm',ignorenulls=True).over(past))
        .withColumn('fye_observed_or_carried',F.last('fye_norm',ignorenulls=True).over(past))
        .withColumn('sic_carried_forward',F.col('sic_norm').isNull() &
                    F.col('sic_observed_or_carried').isNotNull())
        .withColumn('fye_carried_forward',F.col('fye_norm').isNull() &
                    F.col('fye_observed_or_carried').isNotNull())
        .withColumn('_effective_sig',F.to_json(F.struct(
            'company_name_norm','sic_observed_or_carried','fye_observed_or_carried'))))
    chronological = Window.partitionBy('cik_norm').orderBy('accepted_at')
    changes = (selected.withColumn('_previous_sig',F.lag('_effective_sig').over(chronological))
               .where(F.col('_previous_sig').isNull() |
                      (F.col('_effective_sig') != F.col('_previous_sig'))))
    history = (changes
        .withColumn('valid_from_observed', F.col('accepted_at'))
        .withColumn('valid_to_observed', F.lead('accepted_at').over(chronological))
        .withColumn('is_current_observed', F.col('valid_to_observed').isNull())
        .select(
            F.col('cik_norm').alias('cik_normalized'),
            F.col('company_name_norm').alias('company_name'),
            F.col('sic_observed_or_carried').alias('sic'),
            F.col('fye_observed_or_carried').alias('fiscal_year_end'),
            'valid_from_observed','valid_to_observed','is_current_observed',
            F.col('adsh').alias('source_accession_number'),
            F.col('source_quarter').alias('source_quarter'),
            (F.col('attribute_sets') > 1).alias('selected_timestamp_attribute_conflict'),
            (F.col('company_conflict_timestamps') > 0).alias('company_has_timestamp_conflict'),
            'company_conflict_timestamps','sic_carried_forward','fye_carried_forward',
            F.lit('filing_acceptance_observed_not_legal_effective_date').alias('history_time_semantics'),
            F.lit(EDGAR_SCOPE).alias('edgar_snapshot_scope')))

    history_stats = history.agg(
        F.count('*').alias('versions'), F.countDistinct('cik_normalized').alias('companies'),
        count_if(F.col('is_current_observed')).alias('current_versions'),
        count_if(F.col('sic').isNull()).alias('null_sic_versions'),
        count_if(F.col('company_has_timestamp_conflict')).alias('versions_in_conflict_companies')).first().asDict()
    bad_intervals = history.where(F.col('valid_to_observed').isNotNull() &
        (F.col('valid_to_observed') <= F.col('valid_from_observed'))).limit(1).count()
    duplicate_current = (history.where('is_current_observed')
        .groupBy('cik_normalized').count().where('count != 1').limit(1).count())
    conflict_companies = history.where('company_has_timestamp_conflict').select('cik_normalized').distinct().count()
    check(history_stats['companies'] == source_stats['companies'] and
          history_stats['current_versions'] == source_stats['companies'] and
          bad_intervals == 0 and duplicate_current == 0,
          'SCD2 company coverage, current version count or interval integrity')
    print('COMPANY HISTORY QA:', history_stats, flush=True)
    print('COMPANIES WITH SAME-TIMESTAMP CONFLICT:', conflict_companies, flush=True)

    edgar_path = f'{root}/silver/edgar/submissions/{EDGAR_SCOPE}/filing'
    edgar = spark.read.format('delta').load(edgar_path)
    edgar_need = {'cik','accession_number','form','filing_date','report_date'}
    check(edgar_need.issubset(edgar.columns),
          'EDGAR Submissions missing ' + str(sorted(edgar_need-set(edgar.columns))))
    edgar_keys = (edgar.select(
        normalize_cik(F.col('cik')).alias('cik_normalized'),
        F.col('accession_number').alias('accession_number'),
        F.col('form').alias('edgar_form'),
        F.col('filing_date').alias('edgar_filing_date'),
        F.col('report_date').alias('edgar_report_date')))
    edgar_duplicate = (edgar_keys.groupBy('cik_normalized','accession_number')
                       .count().where('count > 1').limit(1).count())
    check(edgar_duplicate == 0,'EDGAR accession key duplicates')
    links = (fsds_filing.alias('f').join(edgar_keys.alias('e'),
        (F.col('f.cik_norm')==F.col('e.cik_normalized')) &
        (F.col('f.adsh')==F.col('e.accession_number')), 'left')
        .select(
            F.col('f.cik_norm').alias('cik_normalized'),
            F.col('f.adsh').alias('accession_number'),
            F.col('f.company_name').alias('fsds_company_name'),
            F.col('f.sic_norm').alias('fsds_sic'),
            F.col('f.form').alias('fsds_form'),
            F.col('f.accepted_at').alias('fsds_accepted_at'),
            F.col('f.filed_date').alias('fsds_filed_date'),
            F.col('f.period_end').alias('fsds_period_end'),
            F.col('f.source_quarter').alias('fsds_source_quarter'),
            'e.edgar_form','e.edgar_filing_date','e.edgar_report_date',
            F.when(F.col('e.accession_number').isNotNull(),
                   F.lit('matched_edgar_submissions'))
             .otherwise(F.lit('missing_in_edgar_snapshot')).alias('filing_link_status'),
            F.lit(EDGAR_SCOPE).alias('edgar_snapshot_scope')))
    link_stats = links.agg(F.count('*').alias('rows'),
        count_if(F.col('filing_link_status')=='matched_edgar_submissions').alias('matched'),
        count_if(F.col('filing_link_status')=='missing_in_edgar_snapshot').alias('missing')).first().asDict()
    duplicate_links = (links.groupBy('cik_normalized','accession_number')
                       .count().where('count > 1').limit(1).count())
    check(link_stats['rows']==fsds_key_count and
          link_stats['rows']==link_stats['matched']+link_stats['missing'] and
          duplicate_links==0, 'Filing links row conservation or unique key')
    print('FILING LINKS QA:', link_stats, flush=True)
    if link_stats['missing']:
        print('UNMATCHED FSDS FILINGS:',flush=True)
        (links.where("filing_link_status = 'missing_in_edgar_snapshot'")
         .select('cik_normalized','accession_number','fsds_company_name','fsds_form')
         .orderBy('cik_normalized','accession_number').show(100,truncate=False))
    print('HISTORY CAUTION: first OBSERVED filing acceptance timestamp, not legal effective date.',flush=True)
    print('LINK CAUTION: missing snapshot does not imply invalid FSDS filing.',flush=True)

    # The only data-changing operations are in this explicitly gated branch.
    if not a.write_enriched:
        print('PASS: STEP 6G-3 PREFLIGHT; READ ONLY / NO WRITES.', flush=True)
    else:
        # Recheck both names immediately before writing, to avoid accidental overwrite.
        check(not fs_exists(spark, dest_history) and not fs_exists(spark, dest_links),
              'One or both destination paths already exist')
        print('PUBLISHING new company history Delta table...',flush=True)
        history.write.format('delta').mode('errorifexists').save(dest_history)
        print('PUBLISHING new filing links Delta table...',flush=True)
        links.write.format('delta').mode('errorifexists').save(dest_links)
        actual_history = spark.read.format('delta').load(dest_history).count()
        actual_links = spark.read.format('delta').load(dest_links).count()
        check(actual_history == history_stats['versions'] and actual_links == link_stats['rows'],
              'Post-write counts differ from preflight; investigate before consuming outputs')
        print('POST-WRITE QA:', {'history_rows':actual_history,'filing_link_rows':actual_links},flush=True)
        print('PASS: STEP 6G-3 PUBLISHED; NEW DELTA OUTPUTS ONLY.',flush=True)
    spark.stop()

if __name__ == '__main__':
    main()
