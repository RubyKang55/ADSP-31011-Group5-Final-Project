"""Step 6C-4 v2: periodic-first, latest-other-fallback observation candidates.

Reads canonical Step 6B Delta, uses the verified Step 6C strict comparison key,
and preserves all eligible filing forms for provenance/diagnostics.

Selection rule PER STRICT OBSERVATION KEY (not per final metric-quarter):
  * If any 10-K, 10-Q, 10-K/A or 10-Q/A exists, choose the latest among those.
  * Otherwise, choose the latest observation from other filing forms.
The selected row is a PROVISIONAL candidate only; differences in values,
missing exact period starts, differing contexts, and metric-tag collisions
are NOT reconciled. Never Gold-approve or drop original history.

Default mode: read-only preflight.
Write mode: --write-selection --confirm-scope=full_2009__2026q3.
Existing destinations are never overwritten.

Usage (read-only): bash code/submit_batch.sh enriched_03_observation_selection.py
Write new Delta: bash code/submit_batch.sh enriched_03_observation_selection.py \
    --write-selection --confirm-scope=full_2009__2026q3
"""
import argparse
import re
from pyspark.sql import SparkSession, functions as F

SCOPE = 'full_2009__2026q3'
KEY = ['cik_normalized', 'metric', 'tag', 'version', 'uom', 'period_type',
       'fact_date', 'duration_quarters', 'cal_fiscal_year_candidate',
       'cal_fiscal_quarter_candidate']
PERIODIC = ('10-K', '10-Q', '10-K/A', '10-Q/A')
ORIGINAL_PERIODIC = ('10-K', '10-Q')
AMENDED_PERIODIC = ('10-K/A', '10-Q/A')
ANCHOR_OK = 'provisional_unique_anchor_and_filing_matched'


def path_exists(spark, location):
    path = spark._jvm.org.apache.hadoop.fs.Path(location)
    return path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(path)


def require_columns(df, names):
    missing = sorted(set(names) - set(df.columns))
    if missing:
        raise RuntimeError('Missing Step 6B columns: ' + str(missing))


def count_if(condition):
    return F.sum(F.when(condition, F.lit(1)).otherwise(F.lit(0)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bucket', required=True)
    parser.add_argument('--write-selection', action='store_true')
    parser.add_argument('--confirm-scope')
    args = parser.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket):
        parser.error('invalid bucket name')
    if args.write_selection and args.confirm_scope != SCOPE:
        parser.error(f'write requires --confirm-scope={SCOPE}')
    if not args.write_selection and args.confirm_scope:
        parser.error('--confirm-scope requires --write-selection')

    spark = SparkSession.builder.appName('step6c4_v2_periodic_first_fallback').getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    root = f'gs://{args.bucket}/lakehouse/silver_enriched'
    source_path = root + '/fiscal_calendar_v1'
    target_path = root + '/observation_selection_v1'
    print('STEP 6C-4 v2 — PERIODIC-FIRST / LATEST-OTHER FALLBACK; ' +
          ('WRITE NEW CANDIDATES' if args.write_selection else 'READ ONLY / NO WRITES'), flush=True)
    print('SOURCE:', source_path, 'TARGET:', target_path, flush=True)
    if not path_exists(spark, source_path + '/_delta_log/00000000000000000000.json'):
        raise RuntimeError('Source Delta v0 log not found')
    if args.write_selection and path_exists(spark, target_path):
        raise RuntimeError('Target already exists; no overwrite: ' + target_path)

    source = spark.read.format('delta').load(source_path)
    require_columns(source, KEY + ['adsh', 'source_quarter', 'numeric_value',
        'filed_date', 'accepted_at', 'filing_form', 'cal_calendar_quality',
        'gold_approved', 'source_selection_status'])
    input_qa = source.agg(
        F.count('*').alias('source_rows'),
        count_if(F.col('gold_approved') == True).alias('gold_approved_rows'),
        count_if(F.col('source_selection_status') != 'not_yet_selected').alias('already_selected')
    ).first().asDict()
    print('SOURCE QA:', input_qa, flush=True)
    if (input_qa['source_rows'] <= 0 or input_qa['gold_approved_rows'] != 0
            or input_qa['already_selected'] != 0):
        raise RuntimeError('Unexpected Source QA; refusing selection')

    necessary = (F.col('cik_normalized').isNotNull() & F.col('adsh').isNotNull() &
        F.col('metric').isNotNull() & F.col('tag').isNotNull() &
        F.col('version').isNotNull() & F.col('uom').isNotNull() &
        F.col('fact_date').isNotNull() & F.col('numeric_value').isNotNull() &
        F.col('filed_date').isNotNull() &
        F.col('cal_fiscal_year_candidate').isNotNull() &
        F.col('cal_fiscal_quarter_candidate').between(1, 4))
    standard_period = (
        ((F.col('period_type') == 'instant') & (F.col('duration_quarters') == 0)) |
        ((F.col('period_type') == 'duration') & F.col('duration_quarters').between(1, 4)))
    eligible = (source.where((F.col('cal_calendar_quality') == ANCHOR_OK) &
                              necessary & standard_period)
        .select(*KEY, 'adsh', 'source_quarter', 'numeric_value',
                'filed_date', 'accepted_at', 'filing_form'))
    # NULL form is an OTHER-form fallback candidate, never periodic.
    periodic = F.coalesce(F.col('filing_form').isin(*PERIODIC), F.lit(False))
    original_periodic = F.coalesce(F.col('filing_form').isin(*ORIGINAL_PERIODIC), F.lit(False))
    amended_periodic = F.coalesce(F.col('filing_form').isin(*AMENDED_PERIODIC), F.lit(False))

    # Sort strictly by disclosure time; tie-break on date, accession, source,
    # form and value for deterministic candidates. No inference of restatement.
    observed_at = F.coalesce(F.col('accepted_at').cast('timestamp'),
                             F.col('filed_date').cast('timestamp'))
    observation = F.struct(
        observed_at.alias('event_timestamp'),
        F.col('filed_date').alias('filing_date'),
        F.col('adsh').alias('accession_number'),
        F.col('source_quarter').alias('source_quarter'),
        F.coalesce(F.col('filing_form'), F.lit('')).alias('filing_form'),
        F.col('numeric_value').alias('value'))

    groups = (eligible.groupBy(*KEY).agg(
        F.count('*').alias('source_observations'),
        F.countDistinct('adsh').alias('source_filings'),
        F.countDistinct('numeric_value').alias('all_form_distinct_values'),
        count_if(periodic).alias('periodic_observations'),
        count_if(~periodic).alias('other_observations'),
        count_if(amended_periodic).alias('amended_observations'),
        F.countDistinct(F.when(periodic, F.col('numeric_value')))
            .alias('periodic_distinct_values'),
        F.countDistinct(F.when(~periodic, F.col('numeric_value')))
            .alias('other_distinct_values'),
        F.min(observation).alias('earliest_any_form_observation'),
        F.max(observation).alias('latest_any_form_observation'),
        F.min(F.when(periodic, observation)).alias('earliest_periodic_observation'),
        F.max(F.when(periodic, observation)).alias('latest_periodic_observation'),
        F.min(F.when(original_periodic, observation))
            .alias('earliest_original_periodic_observation'),
        F.max(F.when(original_periodic, observation))
            .alias('latest_original_periodic_observation'),
        F.max(F.when(~periodic, observation)).alias('latest_other_observation'))
        .withColumn('representative_selection_rule',
            F.when(F.col('periodic_observations') > 0, 'latest_periodic')
             .otherwise('latest_other_fallback'))
        .withColumn('representative_observation',
            F.when(F.col('periodic_observations') > 0,
                   F.col('latest_periodic_observation'))
             .otherwise(F.col('latest_other_observation')))
        .withColumn('representative_value', F.col('representative_observation.value'))
        .withColumn('representative_filing', F.col('representative_observation.accession_number'))
        .withColumn('representative_filing_form', F.col('representative_observation.filing_form'))
        .withColumn('representative_filing_date', F.col('representative_observation.filing_date'))
        .withColumn('representative_accepted_at', F.col('representative_observation.event_timestamp'))
        .withColumn('chosen_pool_distinct_values',
            F.when(F.col('periodic_observations') > 0, F.col('periodic_distinct_values'))
             .otherwise(F.col('other_distinct_values')))
        .withColumn('representative_quality_status',
            F.when(F.col('chosen_pool_distinct_values') > 1,
                   'needs_review_multiple_values')
             .when(F.col('periodic_observations') == 0,
                   'provisional_other_form_fallback')
             .when(F.col('periodic_observations') > 1,
                   'provisional_periodic_repeated_same_value')
             .otherwise('provisional_periodic_single_observation'))
        .withColumn('observation_status', F.lit('candidate_not_accounting_approved'))
        .withColumn('gold_approved', F.lit(False)))

    qa = groups.agg(
        F.count('*').alias('strict_groups'),
        F.sum('source_observations').alias('eligible_rows'),
        F.sum('periodic_observations').alias('periodic_rows'),
        F.sum('other_observations').alias('other_rows'),
        count_if(F.col('representative_selection_rule') == 'latest_periodic').alias('periodic_selected_groups'),
        count_if(F.col('representative_selection_rule') == 'latest_other_fallback').alias('fallback_groups'),
        count_if(F.col('representative_value').isNull() |
                 F.col('representative_filing').isNull()).alias('missing_representatives'),
        count_if((F.col('representative_selection_rule') == 'latest_periodic') &
                 ~F.col('representative_filing_form').isin(*PERIODIC)).alias('bad_periodic_choices'),
        count_if((F.col('representative_selection_rule') == 'latest_other_fallback') &
                 F.col('representative_filing_form').isin(*PERIODIC)).alias('bad_fallback_choices'),
        count_if(F.col('chosen_pool_distinct_values') > 1).alias('chosen_pool_conflicts'),
        count_if(F.col('gold_approved') == True).alias('gold_approved_rows')
    ).first().asDict()
    print('PREWRITE SELECTION QA:', qa, flush=True)
    groups.groupBy('representative_selection_rule', 'representative_quality_status')\
        .count().orderBy('representative_selection_rule', 'representative_quality_status').show(20, False)
    if (qa['eligible_rows'] <= 0 or
        qa['periodic_rows'] + qa['other_rows'] != qa['eligible_rows'] or
        qa['periodic_selected_groups'] + qa['fallback_groups'] != qa['strict_groups'] or
        qa['missing_representatives'] != 0 or qa['bad_periodic_choices'] != 0 or
        qa['bad_fallback_choices'] != 0 or qa['gold_approved_rows'] != 0):
        raise RuntimeError('Selection invariants failed: DO NOT WRITE')
    print('NOTES: selected candidates are provisional; exact period start/context and '
          'cross-tag metric resolution remain unverified.', flush=True)

    if not args.write_selection:
        print('PASS: STEP 6C-4 v2 PREFLIGHT; NO WRITES / NO ACCOUNTING APPROVAL.', flush=True)
    else:
        if path_exists(spark, target_path):
            raise RuntimeError('Target created during processing; refusing overwrite')
        print('WRITING NEW DELTA:', target_path, flush=True)
        (groups.repartition(64, 'metric', 'cal_fiscal_year_candidate')
            .write.format('delta').mode('errorifexists').save(target_path))
        written = spark.read.format('delta').load(target_path)
        post = written.agg(
            F.count('*').alias('strict_groups'),
            F.sum('source_observations').alias('eligible_rows'),
            F.sum('periodic_observations').alias('periodic_rows'),
            F.sum('other_observations').alias('other_rows'),
            count_if(F.col('representative_selection_rule') == 'latest_other_fallback')
                .alias('fallback_groups'),
            count_if(F.col('representative_value').isNull()).alias('missing_values'),
            count_if(F.col('gold_approved') == True).alias('gold_approved_rows')
        ).first().asDict()
        print('POSTWRITE SELECTION QA:', post, flush=True)
        expected = {k: qa[k] for k in (
            'strict_groups', 'eligible_rows', 'periodic_rows', 'other_rows', 'fallback_groups')}
        if any(post[k] != v for k, v in expected.items()) or post['missing_values'] != 0 or post['gold_approved_rows'] != 0:
            raise RuntimeError('Persisted selection QA mismatch')
        print('PASS: STEP 6C-4 v2 SELECTION CANDIDATES WRITTEN; NOT GOLD-APPROVED.', flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
