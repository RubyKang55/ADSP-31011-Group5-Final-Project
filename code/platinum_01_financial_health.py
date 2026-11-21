"""Platinum step 1 (Misa): Gold star schema -> ratios, peer percentiles, health score, benchmarks, metric catalog.

Answers the project question: which public companies are improving or declining financially over time, and how do
they compare with peers in the same industry? Computed for EVERY company with publishable values; the industry is a
dashboard filter, never a load limit (professor's feedback).

Reads (Gold v1, built by gold_01_build_star_schema.py; never modified):
  gold/v1/fact_financial, dim_company, dim_industry, dim_metric

Writes NEW Delta tables under gs://<bucket>/lakehouse/platinum/v1/ (only with --publish; never overwrites):
  company_quarter_financials  one row per (cik, fiscal_year, fiscal_quarter): the 8 metrics side by side, trailing
                              twelve months (TTM) flows, year-ago values, ratios and data-quality flags
  company_quarter_health      one row per (cik, aligned calendar quarter): peer group, five pillar scores, the health
                              score (0-100), band, 1- and 4-quarter changes and an Improving / Steady / Declining label
  peer_rank                   one row per (cik, aligned calendar quarter, ratio): value, peer percentile, rank, peer
                              median and quartiles at the company's peer level
  industry_benchmark          one row per (peer level, peer group, aligned calendar quarter, ratio): n, p10-p90, mean
  metric_catalog              one definition per metric, ratio and score (formula, direction, unit, caveats) for the
                              dashboard, the Snowflake semantic view and Claude over MCP

Rules (decided here, documented in README_GOLD_PLATINUM.md):
  - Only publishable values (fact_financial.is_publishable = metric_value IS NOT NULL) are used. Review rows are never
    used through proposed_candidate_value. Every value keeps its Silver provenance in Gold.
  - TTM = sum of exactly 4 consecutive fiscal quarters (all publishable) whose period ends span 240-310 days.
  - Year-ago value = exactly 4 fiscal quarters earlier, with period ends 340-390 days apart.
  - A ratio is NULL when its denominator is missing, zero or negative (margins need TTM revenue > 0, ROE needs average
    equity > 0, leverage needs total assets > 0 and total liabilities >= 0). Ratios are never capped; percentiles are
    rank based, so extreme values cannot distort a peer comparison.
  - Peers: same aligned calendar quarter (quarter of period end - 7 days) and the company's CURRENT industry. Level =
    2-digit SIC major group when it has at least MIN_PEERS scored companies that quarter, else SIC division, else all
    companies. The level and the peer count are stored on every row.
  - Health score = mean of the available pillar scores (needs at least 3 of 5), each pillar = mean of its
    direction-adjusted peer percentiles x 100. Bands: Strong >= 65, Moderate 35-65, Weak < 35.
    Trend: change versus 4 aligned quarters earlier; Improving >= +10 points, Declining <= -10, else Steady.

Checks (all must pass before anything is written; the job exits with an error otherwise):
  reconcile   financials rows = distinct publishable (cik, fiscal year, fiscal quarter) in Gold; per-metric sums equal
  keys        (cik, fiscal_year, fiscal_quarter) and (cik, calendar quarter) unique; every cik is a current Gold company
  ttm         every TTM value comes from 4 quarters; no ratio from a missing, zero or negative denominator
  ranges      percentiles in [0, 1]; pillar and health scores in [0, 100]; peer counts >= 1; labels from the allowed list
  benchmark   p10 <= p25 <= p50 <= p75 <= p90 for every group; peer_rank rows = non-null ratio values
Prints a pilot hand-check list (software, SIC 7372) to compare with filings on sec.gov.

Run (Cloud Shell, after Gold; never with another Spark batch, never 4:00-5:00 AM Chicago):
  bash code/submit_batch.sh platinum_01_financial_health.py                                        # read-only
  bash code/submit_batch.sh platinum_01_financial_health.py --publish --confirm-scope=platinum_v1  # write NEW tables
Local test only: --root <folder> --format parquet
"""
import argparse
import re
import sys

from pyspark.sql import SparkSession, Window, functions as F

PLATINUM_VERSION = 'v1'
GOLD_VERSION = 'v1'
SCOPE = 'platinum_v1'
MIN_PEERS = 8
ALIGN_DAYS = 7
TTM_SPAN_DAYS = (240, 310)
YOY_SPAN_DAYS = (340, 390)
BANDS = [(65.0, 'Strong'), (35.0, 'Moderate'), (0.0, 'Weak')]
TREND_POINTS = 10.0
PILOT_SIC = '7372'

FLOWS = ['revenue', 'operating_income', 'net_income', 'operating_cash_flow', 'capital_expenditures']
BALANCES = ['total_assets', 'total_liabilities', 'stockholders_equity']
METRICS = FLOWS + BALANCES

# name, pillar (None = shown but not scored), direction, unit, formula, description
RATIOS = [
    ('net_margin', 'profitability', 'higher', 'ratio', 'net_income_ttm / revenue_ttm  (revenue_ttm > 0)',
     'Share of revenue kept as profit over the last 12 months'),
    ('operating_margin', 'profitability', 'higher', 'ratio', 'operating_income_ttm / revenue_ttm  (revenue_ttm > 0)',
     'Operating profit per dollar of revenue over the last 12 months'),
    ('roa', 'profitability', 'higher', 'ratio', 'net_income_ttm / average_total_assets  (average > 0)',
     'Return on assets: profit relative to the asset base (average of now and a year ago when available)'),
    ('roe', None, 'higher', 'ratio', 'net_income_ttm / average_stockholders_equity  (average > 0)',
     'Return on equity; not scored because negative equity makes it misleading'),
    ('ocf_margin', 'cash_generation', 'higher', 'ratio', 'operating_cash_flow_ttm / revenue_ttm  (revenue_ttm > 0)',
     'Cash from operations per dollar of revenue'),
    ('fcf_margin', 'cash_generation', 'higher', 'ratio',
     '(operating_cash_flow_ttm - |capital_expenditures_ttm|) / revenue_ttm  (revenue_ttm > 0)',
     'Free cash flow per dollar of revenue'),
    ('revenue_growth_yoy', 'growth', 'higher', 'ratio', 'revenue_ttm / revenue_ttm_year_ago - 1  (year-ago > 0)',
     'Growth of trailing-12-month revenue versus a year earlier'),
    ('liabilities_to_assets', 'solvency', 'lower', 'ratio',
     'total_liabilities / total_assets  (assets > 0, liabilities >= 0)', 'Share of assets financed by liabilities'),
    ('ocf_to_liabilities', 'solvency', 'higher', 'ratio', 'operating_cash_flow_ttm / total_liabilities  (> 0)',
     'How much of total liabilities one year of operating cash flow covers'),
    ('accruals_ratio', 'earnings_quality', 'lower', 'ratio',
     '(net_income_ttm - operating_cash_flow_ttm) / average_total_assets',
     'Profit not backed by cash; lower means earnings are better supported by cash flow'),
    ('equity_to_assets', None, 'higher', 'ratio', 'stockholders_equity / total_assets  (assets > 0)',
     "Share of assets financed by shareholders' equity"),
    ('capex_intensity', None, 'neutral', 'ratio', '|capital_expenditures_ttm| / revenue_ttm  (revenue_ttm > 0)',
     'Investment in property and equipment per dollar of revenue (neither good nor bad by itself)'),
    ('revenue_growth_qoq_yoy', None, 'higher', 'ratio', 'revenue / revenue_same_fiscal_quarter_year_ago - 1',
     'Single-quarter revenue growth versus the same fiscal quarter a year earlier'),
    ('asset_growth_yoy', None, 'neutral', 'ratio', 'total_assets / total_assets_year_ago - 1',
     'Growth of the balance sheet over a year'),
]
PILLARS = ['profitability', 'cash_generation', 'growth', 'solvency', 'earnings_quality']
PILLAR_LABELS = {'profitability': 'Profitability', 'cash_generation': 'Cash generation', 'growth': 'Growth',
                 'solvency': 'Solvency', 'earnings_quality': 'Earnings quality'}
RATIO_NAMES = [r[0] for r in RATIOS]
DIRECTION = {r[0]: r[2] for r in RATIOS}
TREND_LABELS = ['Improving', 'Steady', 'Declining', 'Not enough history']


def path_exists(spark, uri):
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def count_if(condition):
    return F.coalesce(F.sum(F.when(condition, 1).otherwise(0)), F.lit(0)).cast('long')


def add(df, cols):
    """Add many columns in ONE select (columns in one stage must not depend on each other)."""
    return df.select('*', *[expr.alias(name) for name, expr in cols.items()])


def safe_div(num, den, positive_den=True):
    cond = num.isNotNull() & den.isNotNull() & ((den > 0) if positive_den else (den != 0))
    return F.when(cond, num / den)


class Checks:
    def __init__(self):
        self.results = []

    def add(self, name, ok, detail=''):
        self.results.append((name, bool(ok), detail))
        print('CHECK %-46s %s %s' % (name, 'OK  ' if ok else 'FAIL', detail), flush=True)

    @property
    def failed(self):
        return [n for n, ok, _ in self.results if not ok]


# ------------------------------------------------------------------------------------- 1. company quarter wide
def build_financials(fact, dim_company, dim_industry):
    pub = fact.where('is_publishable')
    aggs = [F.max(F.when(F.col('metric') == m, F.col('metric_value'))).alias(m) for m in METRICS]
    aggs += [F.max(F.when(F.col('metric') == m, F.col('value_tier'))).alias(m + '_tier') for m in METRICS]
    wide = pub.groupBy('cik', 'fiscal_year', 'fiscal_quarter').agg(
        *aggs,
        F.max('period_end_date').alias('period_end_date'),
        F.countDistinct('period_end_date').alias('distinct_period_ends'),
        F.count('*').alias('metrics_reported'),
        count_if(F.col('value_tier') == 'provisional_ytd_derived').alias('metrics_ytd_derived'),
        F.expr('max_by(source_accession_number, current_accepted_at)').alias('latest_source_accession'),
        F.max('current_accepted_at').alias('latest_accepted_at'),
        F.expr('max_by(company_sk, history_asof_at)').alias('company_sk_asof'))
    cur = (dim_company.where('is_current')
           .select('cik', 'display_name', 'ticker', 'current_sic_code', 'current_industry_sk'))
    ind = dim_industry.select(F.col('industry_sk').alias('current_industry_sk'), 'sic_description', 'sic_major_group',
                              'sic_major_group_name', 'sic_division', 'sic_division_name')
    # Built in a few staged selects (not long withColumn chains), so the query plan stays small on Dataproc.
    aligned = F.date_sub(F.col('period_end_date'), ALIGN_DAYS)
    w = wide.join(cur, 'cik', 'left').join(F.broadcast(ind), 'current_industry_sk', 'left')
    w = add(w, dict(fiscal_period_index=F.col('fiscal_year') * 4 + F.col('fiscal_quarter') - 1,
                    cal_year=F.year(aligned), cal_quarter=F.quarter(aligned),
                    fiscal_label=F.concat(F.lit('FY'), F.col('fiscal_year'), F.lit(' Q'), F.col('fiscal_quarter')),
                    **{'_' + m: F.col(m).cast('double') for m in METRICS}))
    w = add(w, dict(cal_index=F.col('cal_year') * 4 + F.col('cal_quarter') - 1,
                    cal_label=F.concat(F.lit('CY'), F.col('cal_year'), F.lit(' Q'), F.col('cal_quarter'))))

    by_fp = Window.partitionBy('cik').orderBy('fiscal_period_index')
    last4 = by_fp.rangeBetween(-3, 0)
    year_ago = by_fp.rangeBetween(-4, -4)
    stage = dict(_pe_first_of_4=F.min('period_end_date').over(last4), _quarters_in_4=F.count('*').over(last4),
                 period_end_year_ago=F.first('period_end_date').over(year_ago))
    for m in FLOWS:
        stage[m + '_ttm_quarters'] = F.count('_' + m).over(last4)
        stage['_sum4_' + m] = F.sum('_' + m).over(last4)
    for m in METRICS:
        stage['_ya_' + m] = F.first('_' + m).over(year_ago)
    w = add(w, stage)
    w = add(w, dict(ttm_span_days=F.datediff('period_end_date', '_pe_first_of_4'),
                    yoy_window_valid=F.coalesce(F.datediff('period_end_date', 'period_end_year_ago')
                                                .between(*YOY_SPAN_DAYS), F.lit(False))))
    w = add(w, dict(ttm_window_valid=(F.col('_quarters_in_4') == 4) & F.col('ttm_span_days').between(*TTM_SPAN_DAYS)))
    stage = {m + '_ttm': F.when(F.col('ttm_window_valid') & (F.col(m + '_ttm_quarters') == 4), F.col('_sum4_' + m))
             for m in FLOWS}
    stage.update({m + '_year_ago': F.when(F.col('yoy_window_valid'), F.col('_ya_' + m)) for m in METRICS})
    w = add(w, stage)
    ta, tl, se = F.col('_total_assets'), F.col('_total_liabilities'), F.col('_stockholders_equity')
    ta_ya, se_ya = F.col('total_assets_year_ago'), F.col('stockholders_equity_year_ago')
    stage = {m + '_ttm_year_ago': F.when(F.col('yoy_window_valid'), F.first(m + '_ttm').over(year_ago)) for m in FLOWS}
    stage.update(average_total_assets=F.when((ta > 0) & (ta_ya > 0), (ta + ta_ya) / 2).when(ta > 0, ta),
                 average_stockholders_equity=F.when((se > 0) & (se_ya > 0), (se + se_ya) / 2).when(se > 0, se),
                 free_cash_flow_ttm=F.col('operating_cash_flow_ttm') - F.abs(F.col('capital_expenditures_ttm')))
    w = add(w, stage)
    rev = F.col('revenue_ttm')
    w = add(w, dict(
        net_margin=safe_div(F.col('net_income_ttm'), rev),
        operating_margin=safe_div(F.col('operating_income_ttm'), rev),
        roa=safe_div(F.col('net_income_ttm'), F.col('average_total_assets')),
        roe=safe_div(F.col('net_income_ttm'), F.col('average_stockholders_equity')),
        ocf_margin=safe_div(F.col('operating_cash_flow_ttm'), rev),
        fcf_margin=safe_div(F.col('free_cash_flow_ttm'), rev),
        revenue_growth_yoy=F.when(rev.isNotNull(), safe_div(rev, F.col('revenue_ttm_year_ago')) - 1),
        liabilities_to_assets=F.when(tl >= 0, safe_div(tl, ta)),
        ocf_to_liabilities=safe_div(F.col('operating_cash_flow_ttm'), tl),
        accruals_ratio=safe_div(F.col('net_income_ttm') - F.col('operating_cash_flow_ttm'),
                                F.col('average_total_assets')),
        equity_to_assets=safe_div(se, ta),
        capex_intensity=safe_div(F.abs(F.col('capital_expenditures_ttm')), rev),
        revenue_growth_qoq_yoy=F.when(F.col('_revenue').isNotNull(),
                                      safe_div(F.col('_revenue'), F.col('revenue_year_ago')) - 1),
        asset_growth_yoy=F.when(ta.isNotNull(), safe_div(ta, ta_ya) - 1),
        balance_sheet_gap_ratio=safe_div(ta - (tl + se), ta),
        # A company can map two fiscal periods to one calendar quarter (e.g. after a fiscal-year-end change).
        calendar_quarter_rows=F.count('*').over(Window.partitionBy('cik', 'cal_index')),
        is_latest_in_calendar_quarter=F.col('fiscal_period_index') ==
        F.max('fiscal_period_index').over(Window.partitionBy('cik', 'cal_index'))))
    keep = (['cik', 'display_name', 'ticker', 'fiscal_year', 'fiscal_quarter', 'fiscal_label', 'fiscal_period_index',
             'period_end_date', 'cal_year', 'cal_quarter', 'cal_index', 'cal_label', 'current_sic_code',
             'current_industry_sk', 'sic_description', 'sic_major_group', 'sic_major_group_name', 'sic_division',
             'sic_division_name', 'company_sk_asof']
            + METRICS + [m + '_tier' for m in METRICS]
            + [m + '_ttm' for m in FLOWS] + [m + '_ttm_quarters' for m in FLOWS] + ['free_cash_flow_ttm']
            + [m + '_year_ago' for m in METRICS] + [m + '_ttm_year_ago' for m in FLOWS]
            + ['average_total_assets', 'average_stockholders_equity'] + RATIO_NAMES
            + ['balance_sheet_gap_ratio', 'ttm_window_valid', 'ttm_span_days', 'yoy_window_valid',
               'distinct_period_ends', 'metrics_reported', 'metrics_ytd_derived', 'calendar_quarter_rows',
               'is_latest_in_calendar_quarter', 'latest_source_accession', 'latest_accepted_at'])
    return (w.select(*keep).withColumn('platinum_version', F.lit(PLATINUM_VERSION))
            .withColumn('_platinum_built_at', F.current_timestamp()))


# ------------------------------------------------------------------------------- 2. peers, percentiles, health
def assign_peer_groups(base):
    """Per (cik, calendar quarter): the peer level and group, using counts of scored companies per group."""
    scored = add(base, dict(_has_ratio=F.greatest(*[F.col(r).isNotNull().cast('int') for r in RATIO_NAMES]) == 1))
    sic2_ok = F.col('sic_major_group').isNotNull() & (F.col('sic_major_group') != '00')
    div_ok = F.col('sic_division').isNotNull() & (F.col('sic_division') != 'Z')
    n2 = (scored.where(sic2_ok & F.col('_has_ratio')).groupBy('sic_major_group', 'cal_index')
          .agg(F.countDistinct('cik').alias('n_sic2')))
    nd = (scored.where(div_ok & F.col('_has_ratio')).groupBy('sic_division', 'cal_index')
          .agg(F.countDistinct('cik').alias('n_division')))
    na = scored.where('_has_ratio').groupBy('cal_index').agg(F.countDistinct('cik').alias('n_all'))
    s = (scored.join(n2, ['sic_major_group', 'cal_index'], 'left').join(nd, ['sic_division', 'cal_index'], 'left')
         .join(na, 'cal_index', 'left'))
    level = (F.when(sic2_ok & (F.coalesce('n_sic2', F.lit(0)) >= MIN_PEERS), F.lit('sic2'))
             .when(div_ok & (F.coalesce('n_division', F.lit(0)) >= MIN_PEERS), F.lit('division'))
             .otherwise(F.lit('all')))
    s = s.withColumn('peer_level', level)
    return (s.withColumn('peer_group_code', F.when(F.col('peer_level') == 'sic2', F.col('sic_major_group'))
                         .when(F.col('peer_level') == 'division', F.col('sic_division')).otherwise(F.lit('ALL')))
            .withColumn('peer_group_name', F.when(F.col('peer_level') == 'sic2', F.col('sic_major_group_name'))
                        .when(F.col('peer_level') == 'division', F.col('sic_division_name'))
                        .otherwise(F.lit('All companies')))
            # 0 for a company-quarter with no ratio at all (it is not scored and not counted in any group)
            .withColumn('peer_count', F.coalesce(F.when(F.col('peer_level') == 'sic2', F.col('n_sic2'))
                        .when(F.col('peer_level') == 'division', F.col('n_division')).otherwise(F.col('n_all')),
                        F.lit(0)))
            .withColumn('peer_key', F.concat_ws(':', 'peer_level', 'peer_group_code'))
            .drop('_has_ratio', 'n_sic2', 'n_division', 'n_all'))


def build_health(fin):
    base = fin.where('is_latest_in_calendar_quarter').drop('is_latest_in_calendar_quarter')
    base = assign_peer_groups(base)
    # Percentiles for all ratios in ONE window over a long (company, quarter, ratio) table, then back to wide. This keeps
    # the plan to two window sorts instead of ~30 (one per ratio and direction).
    long = (base.select('cik', 'cal_index', 'peer_key', F.explode(F.array(*[
        F.struct(F.lit(r).alias('ratio'), F.col(r).cast('double').alias('value')) for r in RATIO_NAMES])).alias('x'))
            .select('cik', 'cal_index', 'peer_key', 'x.ratio', 'x.value').where('value IS NOT NULL'))
    grp = Window.partitionBy('peer_key', 'cal_index', 'ratio')
    direction = F.create_map(*[x for r in RATIO_NAMES for x in (F.lit(r), F.lit(DIRECTION[r]))])[F.col('ratio')]
    long = add(long, dict(peer_n=F.count('*').over(grp), rk_asc=F.rank().over(grp.orderBy(F.asc('value'))),
                          rk_desc=F.rank().over(grp.orderBy(F.desc('value'))), direction=direction))
    long = add(long, dict(pctile=F.when(F.col('peer_n') > 1, (F.col('rk_asc') - 1) / (F.col('peer_n') - 1))
                          .otherwise(F.lit(0.5)),
                          rank_best=F.when(F.col('direction') == 'higher', F.col('rk_desc')).otherwise(F.col('rk_asc'))))
    long = add(long, dict(score=F.when(F.col('direction') == 'higher', 100 * F.col('pctile'))
                          .when(F.col('direction') == 'lower', 100 * (1 - F.col('pctile')))))
    wide = (long.groupBy('cik', 'cal_index').pivot('ratio', RATIO_NAMES)
            .agg(F.first('peer_n').alias('peer_n'), F.first('pctile').alias('pctile'),
                 F.first('rank_best').alias('rank_best'), F.first('score').alias('score')))
    base = base.join(wide, ['cik', 'cal_index'], 'left')
    stage = {}
    for p in PILLARS:
        comps = [F.col(r[0] + '_score') for r in RATIOS if r[1] == p]
        avail = sum(c.isNotNull().cast('int') for c in comps)
        total = sum(F.coalesce(c, F.lit(0.0)) for c in comps)
        stage[p + '_score'] = F.when(avail > 0, total / avail)
    base = add(base, stage)
    avail = sum(F.col(p + '_score').isNotNull().cast('int') for p in PILLARS)
    total = sum(F.coalesce(F.col(p + '_score'), F.lit(0.0)) for p in PILLARS)
    base = add(base, dict(pillars_available=avail, health_score=F.when(avail >= 3, F.round(total / avail, 2))))
    band = F.when(F.col('health_score').isNull(), F.lit(None))
    for lo, label in BANDS:
        band = band.when(F.col('health_score') >= lo, F.lit(label))
    by_cal = Window.partitionBy('cik').orderBy('cal_index')
    stage = dict(health_band=band,
                 health_score_prev_quarter=F.first('health_score').over(by_cal.rangeBetween(-1, -1)),
                 health_score_year_ago=F.first('health_score').over(by_cal.rangeBetween(-4, -4)))
    stage.update({p + '_change_4q': F.col(p + '_score') - F.first(p + '_score').over(by_cal.rangeBetween(-4, -4))
                  for p in PILLARS})
    base = add(base, stage)
    base = add(base, dict(
        health_change_1q=F.round(F.col('health_score') - F.col('health_score_prev_quarter'), 2),
        health_change_4q=F.round(F.col('health_score') - F.col('health_score_year_ago'), 2)))
    trend = (F.when(F.col('health_change_4q').isNull(), F.lit('Not enough history'))
             .when(F.col('health_change_4q') >= TREND_POINTS, F.lit('Improving'))
             .when(F.col('health_change_4q') <= -TREND_POINTS, F.lit('Declining'))
             .otherwise(F.lit('Steady')))
    # The pillar that moved the most explains the trend in one phrase on the dashboard.
    moves = F.array(*[F.struct(F.abs(F.coalesce(F.col(p + '_change_4q'), F.lit(0.0))).alias('a'),
                               F.lit(PILLAR_LABELS[p]).alias('p'), F.col(p + '_change_4q').alias('d'))
                      for p in PILLARS])
    top = F.array_max(moves)
    has_change = F.col('health_change_4q').isNotNull() & (top['a'] > 0)
    base = add(base, dict(trend_label=F.when(F.col('health_score').isNull(), F.lit(None)).otherwise(trend),
                          main_driver=F.when(has_change, top['p']), main_driver_change=F.when(has_change, top['d'])))
    return base


def build_peer_rank(health):
    """Long table, built with ONE explode (a union of 14 copies of the health plan is too big to plan)."""
    items = F.array(*[F.struct(
        F.lit(name).alias('ratio'), F.lit(pillar).cast('string').alias('pillar'), F.lit(direction).alias('direction'),
        F.col(name).cast('double').alias('value'), F.col(name + '_peer_n').cast('long').alias('peer_n'),
        F.col(name + '_pctile').cast('double').alias('percentile'),
        F.col(name + '_rank_best').cast('long').alias('rank_best'),
        F.col(name + '_score').cast('double').alias('score')) for name, pillar, direction, _, _, _ in RATIOS])
    return (health.select('cik', 'display_name', 'cal_index', 'cal_label', 'fiscal_label', 'peer_level',
                          'peer_group_code', 'peer_group_name', F.explode(items).alias('x'))
            .select('cik', 'display_name', 'cal_index', 'cal_label', 'fiscal_label', 'peer_level', 'peer_group_code',
                    'peer_group_name', 'x.ratio', 'x.pillar', 'x.direction', 'x.value', 'x.peer_n', 'x.percentile',
                    'x.rank_best', 'x.score')
            .where('value IS NOT NULL'))


def build_benchmarks(health):
    """Quartiles per (level, group, quarter, ratio): explode ratios, then explode the three peer levels."""
    ratios = F.array(*[F.struct(F.lit(n).alias('ratio'), F.col(n).cast('double').alias('value')) for n in RATIO_NAMES])
    levels = F.array(
        F.struct(F.lit('sic2').alias('peer_level'), F.col('sic_major_group').alias('peer_group_code'),
                 F.col('sic_major_group_name').alias('peer_group_name')),
        F.struct(F.lit('division').alias('peer_level'), F.col('sic_division').alias('peer_group_code'),
                 F.col('sic_division_name').alias('peer_group_name')),
        F.struct(F.lit('all').alias('peer_level'), F.lit('ALL').alias('peer_group_code'),
                 F.lit('All companies').alias('peer_group_name')))
    allv = (health.select('cal_index', 'cal_label', F.explode(ratios).alias('r'), levels.alias('levels'))
            .where('r.value IS NOT NULL')
            .select('cal_index', 'cal_label', 'r.ratio', 'r.value', F.explode('levels').alias('l'))
            .select('l.peer_level', 'l.peer_group_code', 'l.peer_group_name', 'cal_index', 'cal_label', 'ratio', 'value')
            .where("peer_group_code IS NOT NULL AND peer_group_code NOT IN ('00', 'Z')"))
    q = F.percentile_approx('value', [0.1, 0.25, 0.5, 0.75, 0.9], 10000)
    return (allv.groupBy('peer_level', 'peer_group_code', 'peer_group_name', 'cal_index', 'cal_label', 'ratio')
            .agg(F.count('*').alias('n'), q.alias('_q'), F.avg('value').alias('mean'))
            .select('peer_level', 'peer_group_code', 'peer_group_name', 'cal_index', 'cal_label', 'ratio', 'n',
                    F.col('_q')[0].alias('p10'), F.col('_q')[1].alias('p25'), F.col('_q')[2].alias('p50'),
                    F.col('_q')[3].alias('p75'), F.col('_q')[4].alias('p90'), 'mean'))


def add_peer_quartiles(peer_rank, bench):
    b = bench.select('peer_level', 'peer_group_code', 'cal_index', 'ratio', F.col('p25').alias('peer_p25'),
                     F.col('p50').alias('peer_median'), F.col('p75').alias('peer_p75'))
    return peer_rank.join(b, ['peer_level', 'peer_group_code', 'cal_index', 'ratio'], 'left')


def build_metric_catalog(spark, dim_metric):
    rows = []
    for r in dim_metric.orderBy('metric_sk').collect():
        rows.append((r['metric'], r['metric_name'], 'base_metric', None, 'neutral', 'USD',
                     'Silver Enriched quarterly value (%s); XBRL tags: %s' % (r['preferred_method'], r['xbrl_tags']),
                     r['description'], 'Publishable values only (metric_value IS NOT NULL).'))
    for m in FLOWS:
        rows.append((m + '_ttm', m.replace('_', ' ').capitalize() + ' (TTM)', 'ttm', None, 'neutral', 'USD',
                     'sum of %s over 4 consecutive fiscal quarters (period ends %d-%d days apart)' % (m, *TTM_SPAN_DAYS),
                     'Trailing twelve months', 'NULL unless all 4 quarters are publishable.'))
    rows.append(('free_cash_flow_ttm', 'Free cash flow (TTM)', 'ttm', None, 'higher', 'USD',
                 'operating_cash_flow_ttm - |capital_expenditures_ttm|', 'Cash left after capital spending', ''))
    for name, pillar, direction, unit, formula, desc in RATIOS:
        rows.append((name, name.replace('_', ' ').capitalize(), 'ratio', pillar, direction, unit, formula, desc,
                     'NULL when the denominator is missing, zero or negative. Never capped.'))
    for p in PILLARS:
        comps = ', '.join(r[0] for r in RATIOS if r[1] == p)
        rows.append((p + '_score', PILLAR_LABELS[p] + ' score', 'pillar_score', p, 'higher', 'score 0-100',
                     'mean of direction-adjusted peer percentiles x 100 of: ' + comps,
                     PILLAR_LABELS[p] + ' compared with peers in the same quarter', ''))
    rows.append(('health_score', 'Financial health score', 'health_score', None, 'higher', 'score 0-100',
                 'mean of available pillar scores (at least 3 of %d)' % len(PILLARS),
                 'Overall financial health relative to industry peers in the same calendar quarter',
                 'Relative, not absolute: 50 = middle of the peer group. Bands: Strong >= 65, Moderate 35-65, '
                 'Weak < 35. Peer level and count are stored on every row.'))
    rows.append(('health_change_4q', 'Health change vs a year ago', 'trend', None, 'higher', 'points',
                 'health_score - health_score 4 aligned calendar quarters earlier',
                 'Improving >= +%g, Declining <= -%g, otherwise Steady' % (TREND_POINTS, TREND_POINTS), ''))
    return spark.createDataFrame(rows, 'name string, display_name string, kind string, pillar string, '
                                       'direction string, unit string, formula string, description string, '
                                       'caveats string')


# ------------------------------------------------------------------------------------------------------- checks
def run_checks(chk, fact, dim_company, fin, health, peer_rank, bench):
    pub = fact.where('is_publishable')
    n_keys = pub.select('cik', 'fiscal_year', 'fiscal_quarter').distinct().count()
    n_fin = fin.count()
    chk.add('financials_rows_equal_gold_company_quarters', n_fin == n_keys, '%d vs %d' % (n_fin, n_keys))
    chk.add('financials_key_unique',
            fin.select('cik', 'fiscal_year', 'fiscal_quarter').distinct().count() == n_fin)
    g = pub.groupBy('metric').agg(F.sum('metric_value').alias('g'), F.count('metric_value').alias('gn'))
    p = fin.agg(*[F.sum(m).alias(m) for m in METRICS], *[F.count(m).alias(m + '__n') for m in METRICS]).first()
    bad = [r['metric'] for r in g.collect()
           if r['metric'] in METRICS and (r['g'] != p[r['metric']] or r['gn'] != p[r['metric'] + '__n'])]
    chk.add('financials_sums_equal_gold_per_metric', not bad, 'mismatch=%s' % bad)
    cur = dim_company.where('is_current').select('cik')
    chk.add('financials_cik_in_current_gold_company', fin.join(cur, 'cik', 'left_anti').count() == 0)
    ttm_bad = fin.where(' OR '.join('(%s_ttm IS NOT NULL AND %s_ttm_quarters <> 4)' % (m, m) for m in FLOWS)).count()
    chk.add('ttm_from_exactly_4_quarters', ttm_bad == 0, 'violations=%d' % ttm_bad)
    den_bad = fin.where(
        '(net_margin IS NOT NULL AND NOT revenue_ttm > 0) OR (roe IS NOT NULL AND NOT average_stockholders_equity > 0)'
        ' OR (roa IS NOT NULL AND NOT average_total_assets > 0) OR (liabilities_to_assets IS NOT NULL AND '
        '(NOT total_assets > 0 OR total_liabilities < 0)) OR (liabilities_to_assets < 0)').count()
    chk.add('ratios_never_from_bad_denominator', den_bad == 0, 'violations=%d' % den_bad)

    n_h = health.count()
    chk.add('health_key_unique', health.select('cik', 'cal_index').distinct().count() == n_h, 'rows=%d' % n_h)
    rng = health.where(' OR '.join(['(%s_pctile < 0 OR %s_pctile > 1)' % (r, r) for r in RATIO_NAMES] +
                                   ['(%s_score < 0 OR %s_score > 100)' % (p, p) for p in PILLARS] +
                                   ['(health_score < 0 OR health_score > 100)'])).count()
    chk.add('scores_and_percentiles_in_range', rng == 0, 'violations=%d' % rng)
    chk.add('health_needs_3_pillars', health.where('health_score IS NOT NULL AND pillars_available < 3').count() == 0)
    chk.add('peer_count_at_least_1_when_scored',
            health.where('health_score IS NOT NULL AND (peer_count IS NULL OR peer_count < 1)').count() == 0)
    chk.add('peer_level_allowed', health.where("peer_level NOT IN ('sic2','division','all')").count() == 0)
    chk.add('trend_label_allowed', health.where('trend_label IS NOT NULL').where(
        ~F.col('trend_label').isin(*TREND_LABELS)).count() == 0)
    chk.add('band_matches_score', health.where(
        "(health_score >= 65 AND health_band <> 'Strong') OR (health_score < 35 AND health_band <> 'Weak') OR "
        "(health_score IS NULL AND health_band IS NOT NULL)").count() == 0)
    expected_pr = health.agg(*[F.count(r).alias(r) for r in RATIO_NAMES]).first()
    chk.add('peer_rank_rows_equal_non_null_ratios', peer_rank.count() == sum(expected_pr[r] for r in RATIO_NAMES))
    chk.add('benchmark_quantiles_ordered', bench.where(
        'NOT (p10 <= p25 AND p25 <= p50 AND p50 <= p75 AND p75 <= p90)').count() == 0)
    chk.add('benchmark_n_positive', bench.where('n < 1').count() == 0)


def print_profile(fin, health):
    print('PROFILE ratio coverage (rows with a value):', flush=True)
    fin.agg(F.count('*').alias('company_quarters'), *[F.count(r).alias(r) for r in RATIO_NAMES[:10]]).show(1, False)
    print('PROFILE extreme values (kept, rank-based scoring): |net_margin|>5=%d revenue_growth_yoy>10=%d' % (
        fin.where('abs(net_margin) > 5').count(), fin.where('revenue_growth_yoy > 10').count()), flush=True)
    print('PROFILE health by calendar year:', flush=True)
    (health.where('health_score IS NOT NULL').groupBy('cal_year')
     .agg(F.countDistinct('cik').alias('companies'), F.round(F.avg('health_score'), 1).alias('avg_score'),
          count_if(F.col('peer_level') == 'sic2').alias('sic2_level'),
          count_if(F.col('peer_level') == 'division').alias('division_level'),
          count_if(F.col('peer_level') == 'all').alias('all_level'))
     .orderBy('cal_year').show(30, False))
    print('PROFILE trend labels (latest quarter per company):', flush=True)
    latest = health.withColumn('_m', F.max('cal_index').over(Window.partitionBy('cik'))).where('cal_index = _m')
    latest.groupBy('trend_label').count().orderBy(F.desc('count')).show(10, False)
    print('PILOT HAND-CHECK LIST: SIC %s, latest scored quarter, largest 25 by total assets. Compare revenue, net income'
          ' and total assets with the filing on sec.gov:' % PILOT_SIC, flush=True)
    (latest.where((F.col('current_sic_code') == PILOT_SIC) & F.col('health_score').isNotNull())
     .orderBy(F.desc('total_assets'))
     .select('cik', 'display_name', 'fiscal_label', 'period_end_date', 'revenue', 'net_income', 'total_assets',
             F.round('net_margin', 3).alias('net_margin'), 'health_score', 'trend_label', 'latest_source_accession')
     .show(25, False))


# --------------------------------------------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--bucket', default='local')
    ap.add_argument('--publish', action='store_true')
    ap.add_argument('--confirm-scope', default=None)
    ap.add_argument('--root', default=None, help='local testing only')
    ap.add_argument('--format', default='delta', help='local testing only: parquet')
    a = ap.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', a.bucket):
        ap.error('invalid bucket')
    if a.publish and a.confirm_scope != SCOPE:
        ap.error('--publish requires --confirm-scope=' + SCOPE)
    if not a.publish and a.confirm_scope:
        ap.error('--confirm-scope is only used with --publish')

    spark = SparkSession.builder.appName('platinum_01_financial_health').getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    spark.conf.set('spark.sql.shuffle.partitions', '128')
    root = a.root or 'gs://%s/lakehouse' % a.bucket
    fmt = a.format
    gold = '%s/gold/%s' % (root, GOLD_VERSION)
    plat = '%s/platinum/%s' % (root, PLATINUM_VERSION)
    targets = {n: '%s/%s' % (plat, n) for n in ['company_quarter_financials', 'company_quarter_health', 'peer_rank',
                                                 'industry_benchmark', 'metric_catalog']}
    print('PLATINUM STEP 1 - RATIOS, PEERS, HEALTH SCORE', flush=True)
    print('MODE:', 'PUBLISH NEW TABLES' if a.publish else 'READ ONLY PREFLIGHT / NO WRITES', flush=True)
    for n in ['fact_financial', 'dim_company', 'dim_industry', 'dim_metric']:
        if not path_exists(spark, '%s/%s' % (gold, n)):
            raise RuntimeError('Gold input missing (run gold_01 with --publish first): %s/%s' % (gold, n))
    if a.publish:
        existing = [p for p in targets.values() if path_exists(spark, p)]
        if existing:
            raise RuntimeError('Destination exists; refusing overwrite: ' + ', '.join(existing))
    load = lambda n: spark.read.format(fmt).load('%s/%s' % (gold, n))
    fact, dim_company, dim_industry, dim_metric = (load(n) for n in
                                                   ['fact_financial', 'dim_company', 'dim_industry', 'dim_metric'])

    fin = build_financials(fact, dim_company, dim_industry).cache()
    health = build_health(fin).cache()
    peer_rank = build_peer_rank(health)
    bench = build_benchmarks(health).cache()
    peer_rank = add_peer_quartiles(peer_rank, bench).cache()
    catalog = build_metric_catalog(spark, dim_metric)
    health_out = health.select(
        'cik', 'display_name', 'ticker', 'cal_year', 'cal_quarter', 'cal_index', 'cal_label', 'fiscal_year',
        'fiscal_quarter', 'fiscal_label', 'period_end_date', 'current_sic_code', 'sic_description', 'sic_major_group',
        'sic_major_group_name', 'sic_division', 'sic_division_name', 'peer_level', 'peer_group_code', 'peer_group_name',
        'peer_count', *[p + '_score' for p in PILLARS], 'pillars_available', 'health_score', 'health_band',
        'health_score_prev_quarter', 'health_score_year_ago', 'health_change_1q', 'health_change_4q',
        *[p + '_change_4q' for p in PILLARS], 'trend_label', 'main_driver', 'main_driver_change',
        'revenue_ttm', 'net_income_ttm', 'operating_cash_flow_ttm', 'free_cash_flow_ttm', 'total_assets',
        'total_liabilities', 'stockholders_equity', *RATIO_NAMES, *[r + '_pctile' for r in RATIO_NAMES],
        'metrics_reported', 'metrics_ytd_derived', 'distinct_period_ends', 'calendar_quarter_rows',
        'latest_source_accession', 'latest_accepted_at',
        F.lit(PLATINUM_VERSION).alias('platinum_version'), F.current_timestamp().alias('_platinum_built_at'))

    chk = Checks()
    run_checks(chk, fact, dim_company, fin, health, peer_rank, bench)
    print_profile(fin, health)
    if chk.failed:
        print('RESULT: FAIL', chk.failed, flush=True)
        raise RuntimeError('QA FAILED; no write: ' + ', '.join(chk.failed))
    print('NOTE: scores are relative to industry peers in the same quarter, from provisional Silver values; '
          'they are not credit ratings or investment advice.', flush=True)
    if not a.publish:
        print('RESULT: ALL CHECKS PASSED (READ ONLY PREFLIGHT; NO WRITES)', flush=True)
        spark.stop()
        return
    frames = dict(company_quarter_financials=fin, company_quarter_health=health_out, peer_rank=peer_rank,
                  industry_benchmark=bench, metric_catalog=catalog)
    expected = {n: df.count() for n, df in frames.items()}
    for n, df in frames.items():
        if path_exists(spark, targets[n]):
            raise RuntimeError('Destination appeared during the run; refusing overwrite: ' + targets[n])
        print('WRITING', targets[n], flush=True)
        df.write.format(fmt).mode('errorifexists').save(targets[n])
    post = {n: spark.read.format(fmt).load(p).count() for n, p in targets.items()}
    print('POST-WRITE ROWS:', post, flush=True)
    if post != expected:
        raise RuntimeError('Post-write counts differ: %s vs %s' % (post, expected))
    print('RESULT: ALL CHECKS PASSED; PLATINUM %s PUBLISHED (NEW DELTA TABLES ONLY)' % PLATINUM_VERSION, flush=True)
    spark.stop()


if __name__ == '__main__':
    try:
        main()
    except RuntimeError as e:
        print('ERROR:', e, flush=True)
        sys.exit(1)
