"""Serving step 1 (Misa): Platinum + Gold + Ruby's recent filings -> small Parquet files for the Streamlit dashboard.

The dashboard reads these files with DuckDB (only the rows and columns a page needs), so it runs on a laptop or on
Streamlit Community Cloud without Spark. Snowflake (marts + semantic view) reads Gold and Platinum directly and does
not use these files.

Reads:  gold/v1/dim_company, dim_industry
        platinum/v1/company_quarter_health, company_quarter_financials, industry_benchmark, metric_catalog
        silver_enriched/recent_filing_enriched   (Ruby's table, rebuilt every morning: event_category,
                                                  needs_attention, attention_recent; used as is)
        silver/edgar/recent_filing   (only if the enriched table is missing; then Ruby's rules are applied here)
        silver_enriched/recent_filing_summary   (optional, plain Parquet: Ruby's AI summaries of 8-Ks, joined onto
                                                  recent_filings by cik + accession_number)
        silver/edgar/submissions_extra/20261111/company   (optional: exchange and the other company-header fields
                                                           Ruby adds there: business city, state, region and
                                                           fiscal year end)
Writes: gs://<bucket>/lakehouse/serving/app_v1/<name>/  one Parquet file each:
        companies, health, financials, benchmarks, recent_filings, metric_catalog, _manifest
        (rebuilt completely on each run with --write, like Ruby's recent_filing; it is a cache, not a source of truth).
        Written to serving/_staging/app_v1 first and swapped in only after every table is written and re-read, so a
        failed morning run leaves yesterday's extract in place.

Daily: Ellena's workflow runs this every morning as the last step, after Ruby's bronze_live -> silver_live ->
silver_recent_filing, so the dashboard's "Recent SEC filings" stay one day fresh. Gold and Platinum are NOT part of the
daily run: they come from the historical FSDS snapshot and only change when Silver Enriched is republished.
companies also carries Ruby's last_filing_date and is_active (when recent_filing has them); _manifest records when
recent_filing was built, so the dashboard can show how fresh the filings are.

Recent filings: each company's 3 newest 10-K / 10-Q / 8-K filings. The event category and both flags come straight
from Ruby's silver_recent_filing_enriched.py (changed 2026-11-27; before, this script re-derived them with an older
copy of her rules and a 365-day window). The dashboard flags a filing only when attention_recent is true: a
"Financial problem" 8-K (items 1.03, 1.05, 3.01, 4.02) filed within Ruby's window (90 days by default). Since
2026-12-04 a buyout (3.01 with 2.01 or 5.01, and no 1.03 / 1.05 / 4.02) is "Acquisition completed" and not flagged.
If the enriched table is missing, the same rules (copied from Ruby's script) are applied here.

Checks: companies unique by cik; every health/financials cik is in companies; health rows = Platinum rows;
recent filings at most 3 per company with ranks 1..k; needs_attention true exactly for "Financial problem";
attention_recent never true without needs_attention; every file non-empty.

Run (after platinum_01 is published; exit code 0 = passed, 1 = a check failed):
  bash code/submit_batch.sh serving_01_app_extract.py --check-only   # checks only (also the default with no flag)
  bash code/submit_batch.sh serving_01_app_extract.py --write        # write the Parquet files
Then on a laptop:  gcloud storage cp -r gs://sec-fin-lakehouse-g5-lake/lakehouse/serving/app_v1 app/data/
Local test only: --root <folder> --format parquet
"""
import argparse
import re
import sys

from pyspark.sql import SparkSession, Window, functions as F

VERSION = 'app_v1'
# Fallback only: copied from Ruby's silver_recent_filing_enriched.py on 2026-11-27 (her table is the source of truth).
PROBLEM = ['1.03', '1.05', '3.01', '4.02']
# Buyout rule (Ellena found it, Ruby changed her script; emails of 2026-12-04): a bought-out company also files a
# delisting notice (3.01), so 3.01 together with 2.01 (acquisition completed) or 5.01 (change in control) is
# "Acquisition completed" and not flagged, unless the filing also lists 1.03, 1.05 or 4.02 (then still a problem).
SEVERE = ['1.03', '1.05', '4.02']
BUYOUT = ['2.01', '5.01']
RECENT_DAYS = 90
# Company-header fields from Ruby's company table (her email of 2026-11-28; any missing column is simply empty on the
# company page). business_city is upper case; business_region is a readable state, province or country ("United
# States" = state unknown); fiscal_year_end is MMDD. Website is not used: the SEC leaves it blank for every company.
HEADER_COLS = ['exchanges', 'business_city', 'business_state', 'business_region', 'fiscal_year_end', 'entity_type']
# Ruby's 8-K summary columns carried onto recent_filings (her email of 2026-11-29).
SUMMARY_COLS = ['summary_status', 'summary_text', 'summary_created_at', 'summary_model']
GROUPS = [('Financial problem', PROBLEM), ('Earnings results', ['2.02']), ('Leadership change', ['5.02']),
          ('Deals and agreements', ['1.01', '1.02', '2.01']),
          ('Financing and securities', ['2.03', '2.04', '3.02', '3.03']),
          ('Governance', ['4.01', '5.01', '5.03', '5.04', '5.05', '5.06', '5.07', '5.08']),
          ('Other disclosure', ['7.01', '8.01'])]
HEALTH_COLS = ['cik', 'cal_year', 'cal_quarter', 'cal_index', 'cal_label', 'fiscal_label', 'period_end_date',
               'sic_major_group', 'sic_division', 'peer_level', 'peer_group_code', 'peer_group_name', 'peer_count',
               'profitability_score', 'cash_generation_score', 'growth_score', 'solvency_score',
               'earnings_quality_score', 'pillars_available', 'health_score', 'health_band', 'health_change_1q',
               'health_change_4q', 'profitability_change_4q', 'cash_generation_change_4q', 'growth_change_4q',
               'solvency_change_4q', 'earnings_quality_change_4q', 'trend_label', 'main_driver', 'main_driver_change',
               'revenue_ttm', 'net_income_ttm', 'operating_cash_flow_ttm', 'free_cash_flow_ttm', 'total_assets',
               'total_liabilities', 'stockholders_equity', 'net_margin', 'operating_margin', 'roa', 'roe',
               'ocf_margin', 'fcf_margin', 'revenue_growth_yoy', 'liabilities_to_assets', 'ocf_to_liabilities',
               'accruals_ratio', 'equity_to_assets', 'net_margin_pctile', 'operating_margin_pctile', 'roa_pctile',
               'ocf_margin_pctile', 'fcf_margin_pctile', 'revenue_growth_yoy_pctile', 'liabilities_to_assets_pctile',
               'ocf_to_liabilities_pctile', 'accruals_ratio_pctile', 'metrics_ytd_derived', 'latest_source_accession']
FIN_COLS = ['cik', 'fiscal_year', 'fiscal_quarter', 'fiscal_label', 'fiscal_period_index', 'period_end_date',
            'cal_index', 'cal_label', 'revenue', 'operating_income', 'net_income', 'operating_cash_flow',
            'capital_expenditures', 'total_assets', 'total_liabilities', 'stockholders_equity', 'revenue_ttm',
            'operating_income_ttm', 'net_income_ttm', 'operating_cash_flow_ttm', 'capital_expenditures_ttm',
            'free_cash_flow_ttm', 'net_margin', 'operating_margin', 'revenue_growth_yoy', 'liabilities_to_assets',
            'metrics_reported', 'metrics_ytd_derived', 'latest_source_accession']


def path_exists(spark, uri):
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def event_category(form, description):
    """Same grouping as Ruby's silver_recent_filing_enriched.categorize(), written as Spark expressions."""
    items = F.expr("filter(regexp_extract_all(coalesce(%s, ''), 'Item (\\\\d{1,2}\\\\.\\\\d{2})', 1), x -> x IS NOT NULL)"
                   % description)
    expr = (F.when(form.isin('10-K', '10-K/A'), F.lit('Annual report'))
            .when(form.isin('10-Q', '10-Q/A'), F.lit('Quarterly report'))
            .when(F.size(items) == 0, F.lit('Details not available'))
            .when(F.arrays_overlap(items, F.array(*[F.lit(c) for c in SEVERE])), F.lit('Financial problem'))
            .when(F.array_contains(items, '3.01') & F.arrays_overlap(items, F.array(*[F.lit(c) for c in BUYOUT])),
                  F.lit('Acquisition completed')))
    for name, codes in GROUPS:
        expr = expr.when(F.arrays_overlap(items, F.array(*[F.lit(c) for c in codes])), F.lit(name))
    return (expr.when((F.size(items) == 1) & (items[0] == '9.01'), F.lit('Exhibits only'))
            .otherwise(F.lit('Other disclosure')))


def build(spark, root, fmt, tables=None):
    """tables: tests only, {relative path: DataFrame} used instead of reading files (no file system needed)."""
    if tables is None:
        load = lambda p: spark.read.format(fmt).load(root + p)  # noqa: E731
        load_parquet = lambda p: spark.read.parquet(root + p)  # noqa: E731
        exists = lambda p: path_exists(spark, root + p)  # noqa: E731
    else:
        load = load_parquet = lambda p: tables[p]  # noqa: E731
        exists = lambda p: p in tables  # noqa: E731
    dc, di = load('/gold/v1/dim_company'), load('/gold/v1/dim_industry')
    health = load('/platinum/v1/company_quarter_health')
    fin = load('/platinum/v1/company_quarter_financials')
    bench = load('/platinum/v1/industry_benchmark')
    catalog = load('/platinum/v1/metric_catalog')
    latest = (health.where('health_score IS NOT NULL')
              .withColumn('_r', F.row_number().over(Window.partitionBy('cik').orderBy(F.desc('cal_index'))))
              .where('_r = 1')
              .select('cik', F.col('cal_label').alias('latest_cal_label'), F.col('cal_index').alias('latest_cal_index'),
                      F.col('health_score').alias('latest_health_score'), F.col('health_band').alias('latest_band'),
                      F.col('trend_label').alias('latest_trend'), F.col('total_assets').alias('latest_total_assets'),
                      F.col('revenue_ttm').alias('latest_revenue_ttm')))
    ind = di.select(F.col('industry_sk').alias('current_industry_sk'), 'sic_description', 'sic_major_group',
                    'sic_major_group_name', 'sic_division', 'sic_division_name')
    companies = (dc.where('is_current')
                 .select('cik', 'display_name', 'ticker', F.col('current_sic_code').alias('sic_code'),
                         'current_industry_sk', 'fiscal_year_end_mmdd')
                 .join(F.broadcast(ind), 'current_industry_sk', 'left').drop('current_industry_sk')
                 .join(fin.groupBy('cik').agg(F.min('period_end_date').alias('first_period_end'),
                                              F.max('period_end_date').alias('last_period_end'),
                                              F.count('*').alias('quarters_with_data')), 'cik', 'inner')
                 .join(latest, 'cik', 'left'))
    info = {}
    # Company header (Ruby's company table from the EDGAR submissions files): exchange, business city, state, region
    # and fiscal year end. Every field is optional, so the extract works with or without them.
    hdr_path = '/silver/edgar/submissions_extra/20261111/company'
    if exists(hdr_path):
        hdr = load(hdr_path)
        cols = [c for c in HEADER_COLS if c in hdr.columns]
        if cols:
            blank = lambda c: F.when(F.trim(F.col(c).cast('string')) == '', None).otherwise(F.trim(F.col(c).cast('string')))
            companies = companies.join(hdr.select('cik', *[blank(c).alias(c) for c in cols]).dropDuplicates(['cik']),
                                       'cik', 'left')
        info['header_fields'] = ','.join(cols)
    else:
        print('OPTIONAL INPUT submissions_extra company: MISSING (no exchange / address on the company page)', flush=True)
    for c in HEADER_COLS:
        if c not in companies.columns:
            companies = companies.withColumn(c, F.lit(None).cast('string'))
    out = dict(companies=companies, health=health.select(*HEALTH_COLS), financials=fin.select(*FIN_COLS),
               benchmarks=bench, metric_catalog=catalog)
    rf_path = '/silver/edgar/recent_filing'
    enr_path = '/silver_enriched/recent_filing_enriched'
    rf = None
    if exists(enr_path):
        rf = load(enr_path)
        if 'attention_recent' not in rf.columns:   # an enriched table from before 2026-11-22
            rf = rf.withColumn('attention_recent', F.col('needs_attention') &
                               (F.col('filing_date') >= F.date_sub(F.current_date(), RECENT_DAYS)))
        info['filings_source'] = 'silver_enriched/recent_filing_enriched (Ruby)'
        if '_enriched_at' in rf.columns:
            info['filings_enriched_at'] = rf.agg(F.max('_enriched_at')).first()[0]
    elif exists(rf_path):
        print('OPTIONAL INPUT recent_filing_enriched: MISSING (applying the copied rules to recent_filing)', flush=True)
        rf = load(rf_path)
        rf = (rf.withColumn('event_category', event_category(F.col('form'), 'description'))
              .withColumn('needs_attention', F.col('event_category') == 'Financial problem')
              .withColumn('attention_recent', F.col('needs_attention') &
                          (F.col('filing_date') >= F.date_sub(F.current_date(), RECENT_DAYS))))
        info['filings_source'] = 'silver/edgar/recent_filing + copied rules (fallback)'
    if rf is not None:
        rf = rf.where(F.col('has_financial_data')) if 'has_financial_data' in rf.columns else rf
        out['recent_filings'] = (rf.join(companies.select('cik'), 'cik', 'inner')
                                 .select('cik', 'accession_number', 'form', 'filing_date', 'report_date', 'description',
                                         'filing_link', 'source', 'recent_rank', 'event_category', 'needs_attention',
                                         'attention_recent'))
        # Ruby's 8-K summaries (added 2026-11-30): a plain Parquet folder written by her Cloud Run job summarize-8k,
        # which Ellena's workflow runs before this step. One row per (cik, accession_number); summary_text is either
        # the AI summary (summary_status = 'summarized') or her fixed "No summary available..." reason. Filings without
        # a row (not summarized yet) keep NULLs, and the dashboard shows nothing for them.
        summ_path = '/silver_enriched/recent_filing_summary'
        if exists(summ_path):
            summ = load_parquet(summ_path)
            newest = Window.partitionBy('cik', 'accession_number').orderBy(F.desc('summary_created_at'))
            summ = (summ.withColumn('_r', F.row_number().over(newest)).where('_r = 1')
                    .select('cik', 'accession_number', *SUMMARY_COLS))
            out['recent_filings'] = out['recent_filings'].join(summ, ['cik', 'accession_number'], 'left')
            info['summaries_source'] = 'silver_enriched/recent_filing_summary (Ruby)'
        else:
            print('OPTIONAL INPUT recent_filing_summary: MISSING (no 8-K summaries on the dashboard)', flush=True)
        for c in SUMMARY_COLS:
            if c not in out['recent_filings'].columns:
                out['recent_filings'] = out['recent_filings'].withColumn(
                    c, F.lit(None).cast('timestamp' if c == 'summary_created_at' else 'string'))
        # Ruby's activity columns (added 2026-11-21): newest filing per company and an is_active flag. Optional, so
        # older copies of recent_filing still work.
        if {'company_last_filing_date', 'is_active'} <= set(rf.columns):
            act = rf.groupBy('cik').agg(F.max('company_last_filing_date').alias('last_filing_date'),
                                        F.max(F.col('is_active').cast('int')).cast('boolean').alias('is_active'))
            out['companies'] = out['companies'].join(act, 'cik', 'left')
        if '_built_at' in rf.columns:
            info['recent_filing_built_at'] = rf.agg(F.max('_built_at')).first()[0]
    else:
        print('OPTIONAL INPUT recent_filing: MISSING (dashboard will hide the filings section)', flush=True)
    if 'last_filing_date' not in out['companies'].columns:
        out['companies'] = (out['companies'].withColumn('last_filing_date', F.lit(None).cast('date'))
                            .withColumn('is_active', F.lit(None).cast('boolean')))
    return out, info


def checks(out, health_rows):
    res = []
    c = out['companies']
    n = c.count()
    res.append(('companies_unique', c.select('cik').distinct().count() == n and n > 0, 'rows=%d' % n))
    for name in ['health', 'financials']:
        orphan = out[name].join(c.select('cik'), 'cik', 'left_anti').count()
        res.append((name + '_cik_in_companies', orphan == 0, 'orphans=%d' % orphan))
    res.append(('health_rows_equal_platinum', out['health'].count() == health_rows, ''))
    if 'recent_filings' in out:
        rf = out['recent_filings']
        g = rf.groupBy('cik').agg(F.count('*').alias('n'), F.max('recent_rank').alias('mx'))
        res.append(('recent_filings_max_3_ranked', g.where('n > 3 OR mx <> n').count() == 0, ''))
        bad = rf.where(F.col('needs_attention').isNull() | F.col('attention_recent').isNull()
                       | (F.col('needs_attention') != (F.col('event_category') == 'Financial problem'))
                       | (F.col('attention_recent') & ~F.col('needs_attention'))).count()
        res.append(('recent_filings_flags_consistent', bad == 0, 'bad_rows=%d' % bad))
        n_rf = rf.count()
        res.append(('recent_filings_one_row_per_filing',
                    rf.select('cik', 'accession_number').distinct().count() == n_rf, 'rows=%d' % n_rf))
        print('INFO recent filings with an 8-K summary row: %d (summarized: %d)' % (
            rf.where(F.col('summary_text').isNotNull()).count(), rf.where("summary_status = 'summarized'").count()),
            flush=True)
        print('INFO recent filings flagged attention_recent: %d rows, %d companies' % (
            rf.where('attention_recent').count(), rf.where('attention_recent').select('cik').distinct().count()),
            flush=True)
    for name, df in out.items():
        res.append((name + '_not_empty', df.limit(1).count() == 1, ''))
    for name, ok, detail in res:
        print('CHECK %-36s %s %s' % (name, 'OK  ' if ok else 'FAIL', detail), flush=True)
    return [r[0] for r in res if not r[1]]


def _fs(spark, uri):
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    return path.getFileSystem(spark._jsc.hadoopConfiguration()), path


def publish(spark, out, info, dest):
    """Write every table to a staging folder, verify it, then swap each table into dest.

    The daily workflow (Ellena's) runs this every morning; a failure while writing leaves the previous extract in
    place, because nothing under dest is touched until the whole new extract is written and re-read correctly."""
    staging = dest.rsplit('/', 1)[0] + '/_staging/' + VERSION
    fs, sp = _fs(spark, staging)
    if fs.exists(sp):
        fs.delete(sp, True)
    manifest = []
    for name, df in out.items():
        df.coalesce(1).write.mode('errorifexists').parquet('%s/%s' % (staging, name))
        rows = spark.read.parquet('%s/%s' % (staging, name)).count()
        manifest.append((name, rows))
        print('STAGED %s rows=%d' % (name, rows), flush=True)
    m = (spark.createDataFrame(manifest, 'table string, rows long')
         .withColumn('built_at', F.current_timestamp()).withColumn('version', F.lit(VERSION))
         .withColumn('recent_filing_built_at', F.lit(info.get('recent_filing_built_at')).cast('timestamp'))
         .withColumn('filings_enriched_at', F.lit(info.get('filings_enriched_at')).cast('timestamp'))
         .withColumn('filings_source', F.lit(info.get('filings_source')).cast('string'))
         .withColumn('header_fields', F.lit(info.get('header_fields')).cast('string'))
         .withColumn('summaries_source', F.lit(info.get('summaries_source')).cast('string')))
    m.coalesce(1).write.mode('errorifexists').parquet(staging + '/_manifest')
    for name in [n for n, _ in manifest] + ['_manifest']:
        fs_t, target = _fs(spark, '%s/%s' % (dest, name))
        if fs_t.exists(target):
            fs_t.delete(target, True)
        fs_s, src = _fs(spark, '%s/%s' % (staging, name))
        fs_t.mkdirs(target.getParent())
        if not fs_s.rename(src, target):
            raise RuntimeError('could not move %s into place' % name)
    fs.delete(sp, True)
    for name, rows in manifest:
        print('WROTE %s/%s rows=%d' % (dest, name, rows), flush=True)
    return manifest


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--bucket', default='local')
    ap.add_argument('--write', action='store_true', help='write the extract (daily workflow uses this)')
    ap.add_argument('--check-only', action='store_true',
                    help='run every check and write nothing (same flag name as the other daily jobs)')
    ap.add_argument('--root', default=None)
    ap.add_argument('--format', default='delta')
    a = ap.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', a.bucket):
        ap.error('invalid bucket')
    if a.write and a.check_only:
        ap.error('use either --write or --check-only')
    spark = SparkSession.builder.appName('serving_01_app_extract').getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    root = a.root or 'gs://%s/lakehouse' % a.bucket
    dest = '%s/serving/%s' % (root, VERSION)
    print('SERVING STEP 1 - APP EXTRACT', flush=True)
    print('MODE:', 'WRITE (staged, then swapped in)' if a.write else 'CHECK ONLY / NO WRITES', flush=True)
    out, info = build(spark, root, a.format)
    health_rows = spark.read.format(a.format).load(root + '/platinum/v1/company_quarter_health').count()
    failed = checks(out, health_rows)
    for k in ('recent_filing_built_at', 'filings_enriched_at', 'filings_source', 'header_fields', 'summaries_source'):
        if info.get(k):
            print('INFO %s: %s' % (k, info[k]), flush=True)
    if failed:
        print('RESULT: FAIL', failed, flush=True)
        spark.stop()
        sys.exit(1)
    if not a.write:
        print('RESULT: ALL CHECKS PASSED (CHECK ONLY; NO WRITES)', flush=True)
        spark.stop()
        sys.exit(0)
    publish(spark, out, info, dest)
    print('RESULT: ALL CHECKS PASSED; APP EXTRACT WRITTEN TO', dest, flush=True)
    spark.stop()
    sys.exit(0)


if __name__ == '__main__':
    main()
