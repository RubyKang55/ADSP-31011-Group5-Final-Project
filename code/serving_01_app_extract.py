"""Serving step 1 (Misa): Platinum + Gold + Ruby's recent filings -> small Parquet files for the Streamlit dashboard.

The dashboard reads these files with DuckDB (only the rows and columns a page needs), so it runs on a laptop or on
Streamlit Community Cloud without Spark. Snowflake (marts + semantic view) reads Gold and Platinum directly and does
not use these files.

Reads:  gold/v1/dim_company, dim_industry
        platinum/v1/company_quarter_health, company_quarter_financials, industry_benchmark, metric_catalog
        silver/edgar/recent_filing   (Ruby's table, rebuilt every morning; only companies with financial data)
Writes: gs://<bucket>/lakehouse/serving/app_v1/<name>/  one Parquet file each:
        companies, health, financials, benchmarks, recent_filings, metric_catalog, _manifest
        (rebuilt completely on each run with --write, like Ruby's recent_filing; it is a cache, not a source of truth)

Recent filings: each company's 3 newest 10-K / 10-Q / 8-K filings, with the same event categories and attention rule
as Ruby's silver_recent_filing_enriched.py (copied, not changed): Financial problem = 8-K items 1.03, 1.05, 2.04,
2.06, 3.01, 4.02. needs_attention is only shown by the dashboard for filings in the last 365 days.

Checks: companies unique by cik; every health/financials cik is in companies; health rows = Platinum rows;
recent filings at most 3 per company with ranks 1..k; every file non-empty.

Run (after platinum_01 is published):
  bash code/submit_batch.sh serving_01_app_extract.py            # checks only
  bash code/submit_batch.sh serving_01_app_extract.py --write    # write the Parquet files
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
    if path_exists(spark, rf_path):
        rf = spark.read.format(fmt).load(rf_path)
        rf = rf.where(F.col('has_financial_data')) if 'has_financial_data' in rf.columns else rf
        cat = event_category(F.col('form'), 'description')
        out['recent_filings'] = (rf.join(companies.select('cik'), 'cik', 'inner')
                                 .withColumn('event_category', cat)
                                 .withColumn('needs_attention', F.col('event_category') == 'Financial problem')
                                 .select('cik', 'accession_number', 'form', 'filing_date', 'report_date', 'description',
                                         'filing_link', 'source', 'recent_rank', 'event_category', 'needs_attention'))
    else:
        print('OPTIONAL INPUT recent_filing: MISSING (dashboard will hide the filings section)', flush=True)
    return out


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


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--bucket', default='local')
    ap.add_argument('--write', action='store_true')
    ap.add_argument('--root', default=None)
    ap.add_argument('--format', default='delta')
    a = ap.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', a.bucket):
        ap.error('invalid bucket')
    spark = SparkSession.builder.appName('serving_01_app_extract').getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    root = a.root or 'gs://%s/lakehouse' % a.bucket
    dest = '%s/serving/%s' % (root, VERSION)
    out = build(spark, root, a.format)
    health_rows = spark.read.format(a.format).load(root + '/platinum/v1/company_quarter_health').count()
    failed = checks(out, health_rows)
    if failed:
        print('RESULT: FAIL', failed, flush=True)
        sys.exit(1)
    if not a.write:
        print('RESULT: ALL CHECKS PASSED (NO WRITES; add --write)', flush=True)
        return
    manifest = []
    for name, df in out.items():
        rows = df.count()
        df.coalesce(1).write.mode('overwrite').parquet('%s/%s' % (dest, name))
        manifest.append((name, rows))
        print('WROTE %s/%s rows=%d' % (dest, name, rows), flush=True)
    (spark.createDataFrame(manifest, 'table string, rows long').withColumn('built_at', F.current_timestamp())
     .withColumn('version', F.lit(VERSION)).coalesce(1).write.mode('overwrite').parquet(dest + '/_manifest'))
    print('RESULT: ALL CHECKS PASSED; APP EXTRACT WRITTEN TO', dest, flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
