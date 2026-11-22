"""Serving step 1 (Misa): Platinum + Gold + Ruby's recent filings -> small Parquet files for the Streamlit dashboard.

The dashboard reads these files with DuckDB (only the rows and columns a page needs), so it runs on a laptop or on
Streamlit Community Cloud without Spark. Snowflake (marts + semantic view) reads Gold and Platinum directly and does
not use these files.

Reads:  gold/v1/dim_company, dim_industry
        platinum/v1/company_quarter_health, company_quarter_financials, industry_benchmark, metric_catalog
        silver/edgar/recent_filing   (Ruby's table, rebuilt every morning; only companies with financial data)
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

Recent filings: each company's 3 newest 10-K / 10-Q / 8-K filings, with the same event categories and attention rule
as Ruby's silver_recent_filing_enriched.py (copied, not changed): Financial problem = 8-K items 1.03, 1.05, 2.04,
2.06, 3.01, 4.02. needs_attention is only shown by the dashboard for filings in the last 365 days.

Checks: companies unique by cik; every health/financials cik is in companies; health rows = Platinum rows;
recent filings at most 3 per company with ranks 1..k; every file non-empty.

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
PROBLEM = ['1.03', '1.05', '2.04', '2.06', '3.01', '4.02']
GROUPS = [('Financial problem', PROBLEM), ('Earnings results', ['2.02']), ('Leadership change', ['5.02']),
          ('Deals and agreements', ['1.01', '1.02', '2.01']), ('Financing and securities', ['2.03', '3.02', '3.03']),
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
            .when(F.size(items) == 0, F.lit('Details not available')))
    for name, codes in GROUPS:
        expr = expr.when(F.arrays_overlap(items, F.array(*[F.lit(c) for c in codes])), F.lit(name))
    return (expr.when((F.size(items) == 1) & (items[0] == '9.01'), F.lit('Exhibits only'))
            .otherwise(F.lit('Other disclosure')))


def build(spark, root, fmt):
    load = lambda p: spark.read.format(fmt).load(root + p)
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
    out = dict(companies=companies, health=health.select(*HEALTH_COLS), financials=fin.select(*FIN_COLS),
               benchmarks=bench, metric_catalog=catalog)
    rf_path = root + '/silver/edgar/recent_filing'
    info = {}
    if path_exists(spark, rf_path):
        rf = spark.read.format(fmt).load(rf_path)
        rf = rf.where(F.col('has_financial_data')) if 'has_financial_data' in rf.columns else rf
        cat = event_category(F.col('form'), 'description')
        out['recent_filings'] = (rf.join(companies.select('cik'), 'cik', 'inner')
                                 .withColumn('event_category', cat)
                                 .withColumn('needs_attention', F.col('event_category') == 'Financial problem')
                                 .select('cik', 'accession_number', 'form', 'filing_date', 'report_date', 'description',
                                         'filing_link', 'source', 'recent_rank', 'event_category', 'needs_attention'))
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
         .withColumn('recent_filing_built_at', F.lit(info.get('recent_filing_built_at')).cast('timestamp')))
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
    if info.get('recent_filing_built_at'):
        print('INFO recent_filing built at', info['recent_filing_built_at'], flush=True)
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
