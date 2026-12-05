"""Local tests for Misa's Gold and Platinum jobs, on made-up data shaped exactly like Gain's Silver Enriched tables
(column names and types read from the Delta logs in the bucket on 2026-11-20). No cloud access, no writes.

Run from the repository root:  python -m pytest tests/test_gold_platinum.py -q
Needs Java 17, Python 3.11 and pyspark 3.5 (Dataproc runtime 2.3 is Spark 3.5 on Python 3.11; PySpark 3.5 workers
crash on Python 3.13).
"""
import datetime as dt
import os
import sys
from decimal import Decimal

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, '..', 'code'))
os.environ.setdefault('PYSPARK_PYTHON', sys.executable)
os.environ.setdefault('PYSPARK_DRIVER_PYTHON', sys.executable)
os.environ.setdefault('SPARK_LOCAL_HOSTNAME', 'localhost')   # Windows host names with "_" are invalid Spark URLs

from pyspark.sql import SparkSession, functions as F  # noqa: E402

import gold_01_build_star_schema as gold  # noqa: E402
import platinum_01_financial_health as plat  # noqa: E402

D = Decimal
TS = dt.datetime
METRICS = ['revenue', 'operating_income', 'net_income', 'operating_cash_flow', 'capital_expenditures',
           'total_assets', 'total_liabilities', 'stockholders_equity']
FINAL_SCHEMA = (
    'cik_normalized string, fiscal_year int, fiscal_quarter int, metric string, uom string, period_end_date date, '
    'source_duration_quarters int, silver_quality_status string, proposed_candidate_value decimal(38,12), '
    'metric_value decimal(38,12), selected_tag string, selected_taxonomy string, selected_calculation_method string, '
    'source_accession_number string, source_filing_form string, source_filing_date date, '
    'current_accepted_at timestamp, cf_source_match_status string, cf_period_diagnostic string, '
    'filing_link_status string, history_asof_at timestamp, valid_from_observed timestamp, has_ancient_date boolean')


@pytest.fixture(scope='module')
def spark():
    s = (SparkSession.builder.master('local[2]').appName('test_gold_platinum')
         .config('spark.sql.shuffle.partitions', '4').config('spark.ui.enabled', 'false')
         .config('spark.driver.host', '127.0.0.1').config('spark.driver.bindAddress', '127.0.0.1')
         .config('spark.driver.memory', '2g')
         .config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    yield s
    s.stop()


def quarter_end(year, q):
    return dt.date(year, 3 * q, [31, 30, 30, 31][q - 1])


# Company A: software, renamed on 2024-01-15 (two SCD2 versions), growing.
# Company B: software, flat.  Company C: pharma (SIC 2834), loss-making, high leverage.
COMPANIES = {
    '0000000001': dict(sic='7372', base=dict(revenue=100, operating_income=20, net_income=15, operating_cash_flow=25,
                                            capital_expenditures=5, total_assets=1000, total_liabilities=400,
                                            stockholders_equity=600), growth=0.05),
    '0000000002': dict(sic='7372', base=dict(revenue=200, operating_income=10, net_income=8, operating_cash_flow=12,
                                            capital_expenditures=4, total_assets=1500, total_liabilities=900,
                                            stockholders_equity=600), growth=0.0),
    '0000000003': dict(sic='2834', base=dict(revenue=50, operating_income=-10, net_income=-12, operating_cash_flow=-8,
                                            capital_expenditures=2, total_assets=300, total_liabilities=280,
                                            stockholders_equity=20), growth=-0.02),
}
RENAME_AT = TS(2024, 1, 15)
QUARTERS = [(y, q) for y in (2023, 2024) for q in (1, 2, 3, 4)]


def acc(cik, i):
    return '%s-%02d-%06d' % (cik, 24, i)


def make_inputs(spark):
    final_rows, link_rows = [], []
    for cik, c in COMPANIES.items():
        for i, (y, q) in enumerate(QUARTERS):
            pe = quarter_end(y, q)
            accepted = TS(pe.year, pe.month, pe.day) + dt.timedelta(days=30)
            a = acc(cik, i + 1)
            vfrom = TS(2023, 1, 1) if (cik != '0000000001' or accepted < RENAME_AT) else RENAME_AT
            link_rows.append((cik, a, 'CO %s' % cik[-1], c['sic'], '10-Q' if q < 4 else '10-K', accepted,
                              pe + dt.timedelta(days=30), pe, '%dq%d' % (y, q), '10-Q', pe + dt.timedelta(days=30), pe,
                              'matched_edgar_submissions'))
            for m in METRICS:
                v = D(str(round(c['base'][m] * (1 + c['growth']) ** i, 6)))
                status = 'provisional_instant' if m.startswith(('total', 'stock')) else 'provisional_direct'
                mv = v
                # One review row: Company A FY2024 Q4 net income is withheld (metric_value NULL).
                if cik == '0000000001' and (y, q) == (2024, 4) and m == 'net_income':
                    status, mv = 'review_selected_calculation_quality', None
                final_rows.append((cik, y, q, m, 'USD', pe, 0 if status == 'provisional_instant' else 1, status, v, mv,
                                   'Tag', 'us-gaap/2024', 'instant_balance' if status == 'provisional_instant'
                                   else 'direct_quarter', a, '10-Q', pe + dt.timedelta(days=30), accepted,
                                   'exact_source_value_found', 'plausible', 'matched_edgar_submissions', accepted,
                                   vfrom, False))
    # One row with an ancient period end (as Silver flags it) to test the out-of-range date rule.
    final_rows.append(('0000000003', 2022, 4, 'total_assets', 'USD', dt.date(1900, 12, 31), 0, 'provisional_instant',
                       D('300'), D('300'), 'Assets', 'us-gaap/2022', 'instant_balance', acc('0000000003', 99), '10-K',
                       dt.date(2023, 2, 1), TS(2023, 2, 1), 'not_found', 'review_ancient', 'matched_edgar_submissions',
                       TS(2023, 2, 1), TS(2023, 1, 1), True))
    link_rows.append(('0000000003', acc('0000000003', 99), 'CO 3', '2834', '10-K', TS(2023, 2, 1), dt.date(2023, 2, 1),
                      dt.date(2022, 12, 31), '2023q1', '10-K', dt.date(2023, 2, 1), dt.date(2022, 12, 31),
                      'matched_edgar_submissions'))
    final = spark.createDataFrame(final_rows, FINAL_SCHEMA)
    history = spark.createDataFrame([
        ('0000000001', 'ALPHA SOFT INC', '7372', '1231', TS(2023, 1, 1), RENAME_AT, False, acc('0000000001', 1),
         '2023q1', False, False, 0, False, False),
        ('0000000001', 'ALPHA AI INC', '7372', '1231', RENAME_AT, None, True, acc('0000000001', 5), '2024q1', False,
         False, 0, False, False),
        ('0000000002', 'BETA SYSTEMS CORP', '7372.0', '1231', TS(2023, 1, 1), None, True, acc('0000000002', 1),
         '2023q1', False, False, 0, False, False),
        ('0000000003', 'GAMMA BIO', '2834', '1231', TS(2023, 1, 1), None, True, acc('0000000003', 1), '2023q1', False,
         False, 0, False, False),
    ], 'cik_normalized string, company_name string, sic string, fiscal_year_end string, valid_from_observed timestamp, '
       'valid_to_observed timestamp, is_current_observed boolean, source_accession_number string, source_quarter string, '
       'selected_timestamp_attribute_conflict boolean, company_has_timestamp_conflict boolean, '
       'company_conflict_timestamps long, sic_carried_forward boolean, fye_carried_forward boolean')
    links = spark.createDataFrame(link_rows, (
        'cik_normalized string, accession_number string, fsds_company_name string, fsds_sic string, fsds_form string, '
        'fsds_accepted_at timestamp, fsds_filed_date date, fsds_period_end date, fsds_source_quarter string, '
        'edgar_form string, edgar_filing_date date, edgar_report_date date, filing_link_status string'))
    metric_map = spark.createDataFrame([
        ('revenue', 'Revenues', 'USD', 'duration'), ('revenue', 'SalesRevenueNet', 'USD', 'duration'),
        ('net_income', 'NetIncomeLoss', 'USD', 'duration'), ('operating_income', 'OperatingIncomeLoss', 'USD', 'duration'),
        ('total_assets', 'Assets', 'USD', 'instant'), ('total_liabilities', 'Liabilities', 'USD', 'instant'),
        ('stockholders_equity', 'StockholdersEquity', 'USD', 'instant'),
        ('operating_cash_flow', 'NetCashProvidedByUsedInOperatingActivities', 'USD', 'duration'),
        ('capital_expenditures', 'PaymentsToAcquirePropertyPlantAndEquipment', 'USD', 'duration'),
    ], 'metric string, tag string, uom string, period_type string')
    sic_desc = spark.createDataFrame([('0000000001', '7372', 'SERVICES-PREPACKAGED SOFTWARE'),
                                      ('0000000003', '2834', 'PHARMACEUTICAL PREPARATIONS')],
                                     'cik string, sic string, sic_description string')
    recent = spark.createDataFrame([('0000000001', 'Alpha AI Inc.', 'alph', 1), ('0000000001', 'Old name', 'OLD', 2),
                                    ('0000000002', 'Beta Systems Corp', '', 1)],
                                   'cik string, company_name string, ticker string, recent_rank int')
    # Materialize once in the JVM: on Windows every task over Python-created data starts a new Python process.
    return tuple(df.localCheckpoint(eager=True) for df in (final, history, links, metric_map, sic_desc, recent))


@pytest.fixture(scope='module')
def built(spark):
    final, history, links, metric_map, sic_desc, recent = make_inputs(spark)
    di = gold.build_dim_industry(spark, history, sic_desc)
    dc = gold.build_dim_company(history, di, recent)
    dm = gold.build_dim_metric(spark, metric_map)
    dfp = gold.build_dim_fiscal_period(final)
    dd = gold.build_dim_date(spark)
    dfl = gold.build_dim_filing(links)
    fact = gold.build_fact(final, dc, dm)
    return dict(final=final, history=history, links=links, metric_map=metric_map, di=di, dc=dc, dm=dm, dfp=dfp,
                dd=dd, dfl=dfl, fact=fact)


# ------------------------------------------------------------------------------------------------------ Gold
def test_gold_all_checks_pass(built):
    chk = gold.Checks()
    gold.run_checks(chk, built['final'], built['history'], built['links'], built['metric_map'],
                    (built['dc'], built['di'], built['dm'], built['dfp'], built['dd'], built['dfl']), built['fact'],
                    expect=False)
    assert chk.failed == []


def test_gold_fact_keeps_every_silver_value(built):
    fact, final = built['fact'], built['final']
    assert fact.count() == final.count()
    row = fact.where("cik='0000000001' AND fiscal_year=2024 AND fiscal_quarter=4 AND metric='net_income'").first()
    assert row['metric_value'] is None and not row['is_publishable']
    assert row['proposed_candidate_value'] is not None and row['value_tier'] == 'withheld_for_review'


def test_gold_company_version_follows_rename(built):
    fact, dc = built['fact'], built['dc']
    names = (fact.where("cik='0000000001'").join(dc.select('company_sk', 'company_name_observed'), 'company_sk')
             .select('fiscal_year', 'fiscal_quarter', 'company_name_observed').distinct().collect())
    by_q = {(r[0], r[1]): r[2] for r in names}
    assert by_q[(2023, 3)] == 'ALPHA SOFT INC'   # accepted 2023-10-30, before the rename
    assert by_q[(2023, 4)] == 'ALPHA AI INC'     # accepted 2024-01-30, after the rename on 2024-01-15
    assert by_q[(2024, 2)] == 'ALPHA AI INC'


def test_gold_dim_company_current_attributes(built):
    cur = {r['cik']: r for r in built['dc'].where('is_current').collect()}
    assert cur['0000000001']['display_name'] == 'Alpha AI Inc.' and cur['0000000001']['ticker'] == 'ALPH'
    assert cur['0000000002']['display_name'] == 'Beta Systems Corp' and cur['0000000002']['ticker'] is None
    assert cur['0000000002']['sic_code'] == '7372'          # '7372.0' normalized
    assert cur['0000000003']['display_name'] == 'GAMMA BIO'  # no recent row: falls back to Gain's current name


def test_gold_industry_hierarchy(built):
    di = {r['sic_code']: r for r in built['di'].collect()}
    assert di['7372']['sic_major_group'] == '73' and di['7372']['sic_division'] == 'I'
    assert di['7372']['sic_description'] == 'SERVICES-PREPACKAGED SOFTWARE'
    assert di['2834']['sic_division'] == 'D' and di['2834']['sic_major_group_name'] == 'Chemicals and Allied Products'
    assert di[gold.UNKNOWN_SIC]['industry_sk'] == gold.UNKNOWN_SK


def test_gold_ancient_date_goes_to_unknown_date_key(built):
    r = built['fact'].where("cik='0000000003' AND fiscal_year=2022").first()
    assert r['period_end_date_sk'] == gold.UNKNOWN_SK and r['has_ancient_date']


def test_gold_aligned_calendar_quarter(spark):
    d = gold.build_dim_date(spark)
    r = {x['calendar_date']: x for x in d.where("calendar_date IN ('2024-10-03','2024-12-31','2025-01-31')").collect()}
    assert (r[dt.date(2024, 10, 3)]['aligned_calendar_year'], r[dt.date(2024, 10, 3)]['aligned_calendar_quarter']) == (2024, 3)
    assert r[dt.date(2024, 12, 31)]['aligned_calendar_quarter'] == 4
    assert (r[dt.date(2025, 1, 31)]['aligned_calendar_year'], r[dt.date(2025, 1, 31)]['aligned_calendar_quarter']) == (2025, 1)


def test_gold_checks_catch_a_broken_fact(built):
    chk = gold.Checks()
    broken = built['fact'].where("NOT (cik='0000000002' AND metric='revenue' AND fiscal_year=2023 AND fiscal_quarter=1)")
    gold.run_checks(chk, built['final'], built['history'], built['links'], built['metric_map'],
                    (built['dc'], built['di'], built['dm'], built['dfp'], built['dd'], built['dfl']), broken,
                    expect=False)
    assert 'fact_rows_equal_silver' in chk.failed and 'fact_value_sums_equal_silver_per_metric' in chk.failed


# -------------------------------------------------------------------------------------------------- Platinum
@pytest.fixture(scope='module')
def platinum(spark, built):
    old = plat.MIN_PEERS
    plat.MIN_PEERS = 2   # 2 software companies form a SIC-2 peer group; the pharma company falls back to "all"
    try:
        fin = plat.build_financials(built['fact'], built['dc'], built['di']).cache()
        health = plat.build_health(fin).cache()
        bench = plat.build_benchmarks(health).cache()
        pr = plat.add_peer_quartiles(plat.build_peer_rank(health), bench).cache()
        fin.count(), health.count(), bench.count(), pr.count()
    finally:
        plat.MIN_PEERS = old
    return dict(fin=fin, health=health, bench=bench, pr=pr)


def test_platinum_all_checks_pass(built, platinum):
    chk = plat.Checks()
    plat.run_checks(chk, built['fact'], built['dc'], platinum['fin'], platinum['health'], platinum['pr'],
                    platinum['bench'])
    assert chk.failed == []


def test_platinum_ttm_and_margin(platinum):
    r = platinum['fin'].where("cik='0000000002' AND fiscal_year=2024 AND fiscal_quarter=1").first()
    assert r['revenue_ttm'] == pytest.approx(800.0)               # 4 x 200 (flat company)
    assert r['net_margin'] == pytest.approx(32.0 / 800.0)
    assert r['liabilities_to_assets'] == pytest.approx(0.6)
    first3 = platinum['fin'].where("cik='0000000002' AND fiscal_year=2023 AND fiscal_quarter=3").first()
    assert first3['revenue_ttm'] is None and first3['net_margin'] is None   # only 3 quarters of history


def test_platinum_withheld_value_breaks_ttm(platinum):
    r = platinum['fin'].where("cik='0000000001' AND fiscal_year=2024 AND fiscal_quarter=4").first()
    assert r['net_income'] is None and r['net_income_ttm'] is None and r['net_margin'] is None
    assert r['revenue_ttm'] is not None   # other metrics are unaffected


def test_platinum_growth_needs_year_ago_ttm(platinum):
    r = platinum['fin'].where("cik='0000000001' AND fiscal_year=2024 AND fiscal_quarter=4").first()
    growth = (1.05 ** 4)
    assert r['revenue_growth_yoy'] == pytest.approx(growth - 1, rel=1e-6)
    assert platinum['fin'].where("cik='0000000002' AND fiscal_year=2024 AND fiscal_quarter=4").first()[
        'revenue_growth_yoy'] == pytest.approx(0.0, abs=1e-9)


def test_platinum_peer_levels(platinum):
    lv = {(r['cik']): (r['peer_level'], r['peer_group_code'], r['peer_count'])
          for r in platinum['health'].where('cal_index = %d' % (2024 * 4 + 3)).collect()}
    assert lv['0000000001'][:2] == ('sic2', '73') and lv['0000000001'][2] == 2
    assert lv['0000000003'][:2] == ('all', 'ALL') and lv['0000000003'][2] == 3


def test_platinum_scores_rank_the_stronger_company_higher(platinum):
    h = {r['cik']: r for r in platinum['health'].where('cal_index = %d' % (2024 * 4 + 2)).collect()}
    a, b = h['0000000001'], h['0000000002']
    assert a['health_score'] is not None and b['health_score'] is not None
    assert a['health_score'] > b['health_score']          # higher margins, growth and lower leverage
    assert a['health_band'] == 'Strong' and b['health_band'] == 'Weak'
    assert a['liabilities_to_assets_rank_best'] == 1      # lower leverage ranks first


def test_platinum_benchmark_quartiles(platinum):
    b = platinum['bench'].where("peer_level='all' AND ratio='liabilities_to_assets' AND cal_index=%d"
                                % (2024 * 4 + 3)).first()
    assert b['n'] == 3 and b['p10'] <= b['p50'] <= b['p90']


def test_platinum_catalog_has_every_ratio(spark, built):
    cat = plat.build_metric_catalog(spark, built['dm'])
    names = {r['name'] for r in cat.collect()}
    assert set(plat.RATIO_NAMES) <= names and 'health_score' in names and set(METRICS) <= names


# ------------------------------------------------------------------------------------------------------ Serving
import serving_01_app_extract as serving  # noqa: E402

RF_SCHEMA = ('cik string, accession_number string, form string, filing_date date, report_date date, '
             'description string, filing_link string, source string, recent_rank int, has_financial_data boolean, '
             'company_last_filing_date date, is_active boolean, _built_at timestamp')


def _serving_tables(spark, built, platinum, enriched=None, recent=None, company=None, summary=None):
    tables = {'/gold/v1/dim_company': built['dc'], '/gold/v1/dim_industry': built['di'],
              '/platinum/v1/company_quarter_health': platinum['health'],
              '/platinum/v1/company_quarter_financials': platinum['fin'],
              '/platinum/v1/industry_benchmark': platinum['bench'],
              '/platinum/v1/metric_catalog': plat.build_metric_catalog(spark, built['dm'])}
    if enriched is not None:
        tables['/silver_enriched/recent_filing_enriched'] = enriched
    if recent is not None:
        tables['/silver/edgar/recent_filing'] = recent
    if company is not None:
        tables['/silver/edgar/submissions_extra/20261111/company'] = company
    if summary is not None:
        tables['/silver_enriched/recent_filing_summary'] = summary
    return tables


def _rf_rows(today):
    old = today - dt.timedelta(days=200)
    return [('0000000001', 'a-1', '8-K', today, today, '8-K: Item 1.05: Cybersecurity', 'l', 'live', 1, True, today, True,
             TS(2026, 11, 27)),
            ('0000000001', 'a-2', '8-K', old, old, '8-K: Item 4.02: Non-reliance', 'l', 'history', 2, True, today, True,
             TS(2026, 11, 27)),
            ('0000000002', 'b-1', '8-K', today, today, '8-K: Item 2.04: Acceleration', 'l', 'live', 1, True, today,
             True, TS(2026, 11, 27)),
            ('0000000003', 'c-1', '10-Q', old, old, '10-Q', 'l', 'history', 1, True, old, False, TS(2026, 11, 27))]


def test_serving_uses_ruby_enriched_flags(spark, built, platinum):
    today = dt.date.today()
    rows = _rf_rows(today)
    # Ruby's table decides the flags; give it a value the copied rules would NOT produce (a-1 not recent) to prove
    # the extract passes her columns through instead of recomputing them.
    cat = {'a-1': ('Financial problem', True, False), 'a-2': ('Financial problem', True, False),
           'b-1': ('Financing and securities', False, False), 'c-1': ('Quarterly report', False, False)}
    enriched = spark.createDataFrame([r + cat[r[1]] for r in rows], RF_SCHEMA + ', event_category string, '
                                     'needs_attention boolean, attention_recent boolean')
    # Same columns as Ruby's company table (2026-11-28), including website, which the SEC leaves blank.
    company = spark.createDataFrame([('0000000001', 'Nasdaq', '', 'AUSTIN', 'TX', 'Texas', '1231'),
                                     ('0000000002', '', None, None, None, None, None)],
                                    'cik string, exchanges string, website string, business_city string, '
                                    'business_state string, business_region string, fiscal_year_end string')
    # Ruby's 8-K summary table (same columns as summaries.parquet, 2026-11-29). a-1 has two rows: the newest wins.
    # b-1 only attaches exhibits; a-2 and c-1 have no row (not summarized yet).
    summary = spark.createDataFrame([
        ('0000000001', 'a-1', 'summarized', 'Old text.', TS(2026, 11, 28), 'claude', 10, 5),
        ('0000000001', 'a-1', 'summarized', 'Alpha reported a cybersecurity incident.', TS(2026, 11, 29), 'claude', 10, 5),
        ('0000000002', 'b-1', 'exhibits_only', 'No summary available. This 8-K only attaches exhibits.',
         TS(2026, 11, 29), None, 0, 0),
        ('0000000009', 'z-1', 'summarized', 'A company that is not in our extract.', TS(2026, 11, 29), 'claude', 1, 1)],
        'cik string, accession_number string, summary_status string, summary_text string, '
        'summary_created_at timestamp, summary_model string, input_tokens long, output_tokens long')
    out, info = serving.build(spark, 'mem', 'parquet',
                              _serving_tables(spark, built, platinum, enriched=enriched, company=company,
                                              summary=summary))
    assert serving.checks(out, platinum['health'].count()) == []
    rf = {r['accession_number']: r for r in out['recent_filings'].collect()}
    got = {k: (r['event_category'], r['needs_attention'], r['attention_recent']) for k, r in rf.items()}
    assert got == cat                                               # summaries add no rows and change no flags
    assert rf['a-1']['summary_text'] == 'Alpha reported a cybersecurity incident.'
    assert rf['a-1']['summary_status'] == 'summarized' and rf['b-1']['summary_status'] == 'exhibits_only'
    assert rf['a-2']['summary_text'] is None and rf['c-1']['summary_status'] is None
    assert 'recent_filing_summary' in info['summaries_source']
    assert 'recent_filing_enriched' in info['filings_source']
    comp = {r['cik']: r for r in out['companies'].collect()}
    assert comp['0000000001']['exchanges'] == 'Nasdaq' and comp['0000000001']['business_city'] == 'AUSTIN'
    assert comp['0000000002']['exchanges'] is None                  # blank text becomes empty, not ''
    assert comp['0000000001']['business_region'] == 'Texas' and comp['0000000001']['fiscal_year_end'] == '1231'
    assert 'website' not in out['companies'].columns                # skipped: blank for every company
    assert comp['0000000003']['business_city'] is None and comp['0000000001']['is_active'] is True


def test_serving_fallback_follows_ruby_rules(spark, built, platinum):
    today = dt.date.today()
    recent = spark.createDataFrame(_rf_rows(today), RF_SCHEMA)
    out, info = serving.build(spark, 'mem', 'parquet', _serving_tables(spark, built, platinum, recent=recent))
    assert serving.checks(out, platinum['health'].count()) == []
    got = {r['accession_number']: (r['event_category'], r['needs_attention'], r['attention_recent'])
           for r in out['recent_filings'].collect()}
    assert got['a-1'] == ('Financial problem', True, True)          # 1.05 filed today: recent
    assert got['a-2'] == ('Financial problem', True, False)         # 4.02 filed 200 days ago: older than 90 days
    assert got['b-1'] == ('Financing and securities', False, False)  # 2.04 is not a problem item (Ruby, 2026-11-21)
    assert got['c-1'] == ('Quarterly report', False, False)
    assert 'fallback' in info['filings_source']
    assert set(serving.HEADER_COLS) <= set(out['companies'].columns)  # header columns exist even without the table
    assert set(serving.SUMMARY_COLS) <= set(out['recent_filings'].columns)  # summary columns too, all empty
    assert out['recent_filings'].where('summary_text IS NOT NULL').count() == 0 and 'summaries_source' not in info


@pytest.mark.parametrize('desc,want', [
    ('8-K: Item 3.01: Notice of Delisting; Item 2.01: Completion of Acquisition', 'Acquisition completed'),
    ('8-K: Item 3.01: Notice of Delisting; Item 5.01: Changes in Control of Registrant', 'Acquisition completed'),
    ('8-K: Item 3.01: Notice of Delisting; Item 2.01: Completion of Acquisition; Item 1.03: Bankruptcy',
     'Financial problem'),                                          # a real problem is never hidden by a buyout
    ('8-K: Item 3.01: Notice of Delisting', 'Financial problem'),   # a delisting alone is still flagged
    ('8-K: Item 2.01: Completion of Acquisition', 'Deals and agreements'),
    ('8-K: Item 5.01: Changes in Control of Registrant', 'Governance'),
])
def test_fallback_buyout_rule(spark, desc, want):
    """Buyout rule of 2026-12-04 (Ellena, Ruby): 3.01 with 2.01 or 5.01 is a completed acquisition, not a problem."""
    df = spark.createDataFrame([('8-K', desc)], 'form string, description string')
    got = df.select(serving.event_category(F.col('form'), 'description').alias('c')).first()['c']
    assert got == want
