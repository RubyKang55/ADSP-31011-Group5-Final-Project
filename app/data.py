"""Data access for the dashboard: DuckDB over the Parquet extract written by code/serving_01_app_extract.py.

Where the data comes from (first match wins):
  1. the folder in the SEC_APP_DATA environment variable
  2. app/data/app_v1   (gcloud storage cp -r gs://sec-fin-lakehouse-g5-lake/lakehouse/serving/app_v1 app/data/)
  3. app/data/demo     (made-up companies from app/make_demo_data.py; the app shows a "sample data" banner)
DuckDB reads only the rows and columns a page asks for, so the app stays fast on a laptop.
"""
import os

import duckdb
import pandas as pd
import streamlit as st

HERE = os.path.dirname(os.path.abspath(__file__))
TABLES = ['companies', 'health', 'financials', 'benchmarks', 'recent_filings', 'metric_catalog', '_manifest']
LEVELS = {'sic2': 'Industry group (2-digit SIC)', 'sic4': 'Industry (4-digit SIC)', 'division': 'Sector (SIC division)'}


def data_dir():
    for d in [os.environ.get('SEC_APP_DATA'), os.path.join(HERE, 'data', 'app_v1'), os.path.join(HERE, 'data', 'demo')]:
        if d and os.path.isdir(os.path.join(d, 'companies')):
            return d
    return None


def is_demo():
    d = data_dir()
    return d is not None and os.path.exists(os.path.join(d, '_DEMO'))


@st.cache_resource(show_spinner=False)
def _con(path):
    con = duckdb.connect()
    for t in TABLES:
        p = os.path.join(path, t)
        if os.path.isdir(p) and any(f.endswith('.parquet') for f in os.listdir(p)):
            con.execute("CREATE VIEW %s AS SELECT * FROM read_parquet('%s')"
                        % (t.strip('_') if t == '_manifest' else t, os.path.join(p, '*.parquet').replace('\\', '/')))
    return con


def q(sql, params=None):
    return _con(data_dir()).execute(sql, params or []).df()


def has(table):
    return table in set(q("SELECT table_name FROM information_schema.tables")['table_name'])


# --------------------------------------------------------------------------------------------------- queries
@st.cache_data(show_spinner=False)
def companies():
    df = q("SELECT * FROM companies")
    df['label'] = (df['display_name'].fillna('CIK ' + df['cik'])
                   + df['ticker'].fillna('').map(lambda t: '  (%s)' % t if t else '') + '  · CIK ' + df['cik'])
    # Companies scored within the last year first (largest revenue first), then everyone else.
    newest = df['latest_cal_index'].max()
    df['_recent'] = df['latest_cal_index'] >= newest - 4
    return (df.sort_values(['_recent', 'latest_revenue_ttm'], ascending=[False, False], na_position='last')
            .drop(columns='_recent').reset_index(drop=True))


@st.cache_data(show_spinner=False)
def quarters():
    return q("""SELECT cal_index, any_value(cal_label) AS cal_label, count(*) FILTER (WHERE health_score IS NOT NULL) AS scored
                FROM health GROUP BY cal_index HAVING scored > 0 ORDER BY cal_index DESC""")


def default_quarter_position(qs, share=0.6):
    """Newest quarter whose scored-company count is at least `share` of the best-covered quarter. The newest quarters
    fill in slowly (companies file 40-90 days after quarter end and the SEC data sets are quarterly), so the very
    latest quarter usually has only a handful of companies."""
    if qs.empty:
        return 0
    ok = qs.index[qs['scored'] >= share * qs['scored'].max()]
    return int(qs.index.get_loc(ok[0])) if len(ok) else 0


@st.cache_data(show_spinner=False)
def industries(level, cal_index):
    if level == 'sic4':
        return q("""SELECT c.sic_code AS code, any_value(c.sic_code || ' · ' || coalesce(c.sic_description, 'SIC ' || c.sic_code)) AS name,
                           count(*) AS companies
                    FROM health h JOIN companies c USING (cik)
                    WHERE h.cal_index = ? AND h.health_score IS NOT NULL GROUP BY 1 ORDER BY companies DESC""", [cal_index])
    col, name = ('sic_major_group', 'sic_major_group_name') if level == 'sic2' else ('sic_division', 'sic_division_name')
    return q("""SELECT c.%s AS code, any_value(c.%s || ' · ' || c.%s) AS name, count(*) AS companies
                FROM health h JOIN companies c USING (cik)
                WHERE h.cal_index = ? AND h.health_score IS NOT NULL GROUP BY 1 ORDER BY companies DESC"""
             % (col, col, name), [cal_index])


def _industry_filter(level):
    return {'sic4': 'c.sic_code', 'sic2': 'c.sic_major_group', 'division': 'c.sic_division'}[level]


@st.cache_data(show_spinner=False)
def industry_quarter(level, code, cal_index, min_assets):
    return q("""SELECT h.*, c.display_name, c.ticker, c.sic_code, c.sic_description
                FROM health h JOIN companies c USING (cik)
                WHERE %s = ? AND h.cal_index = ? AND coalesce(h.total_assets, 0) >= ?
                ORDER BY h.health_score DESC NULLS LAST""" % _industry_filter(level), [code, cal_index, min_assets])


@st.cache_data(show_spinner=False)
def industry_trend(level, code, ratio, min_assets, first_cal_index):
    return q("""SELECT h.cal_index, any_value(h.cal_label) AS cal_label, count(h.%(r)s) AS n,
                       quantile_cont(h.%(r)s, 0.25) AS p25, quantile_cont(h.%(r)s, 0.5) AS p50,
                       quantile_cont(h.%(r)s, 0.75) AS p75
                FROM health h JOIN companies c USING (cik)
                WHERE %(f)s = ? AND coalesce(h.total_assets, 0) >= ? AND h.cal_index >= ?
                GROUP BY 1 HAVING n >= 3 ORDER BY 1""" % dict(r=ratio, f=_industry_filter(level)),
             [code, min_assets, first_cal_index])


@st.cache_data(show_spinner=False)
def company_health(cik):
    return q("SELECT * FROM health WHERE cik = ? ORDER BY cal_index", [cik])


@st.cache_data(show_spinner=False)
def company_financials(cik):
    return q("SELECT * FROM financials WHERE cik = ? ORDER BY fiscal_period_index", [cik])


@st.cache_data(show_spinner=False)
def company_filings(cik):
    if not has('recent_filings'):
        return pd.DataFrame()
    return q("SELECT * FROM recent_filings WHERE cik = ? ORDER BY recent_rank", [cik])


@st.cache_data(show_spinner=False)
def peer_medians(peer_level, peer_group_code, cal_index):
    return q("""SELECT ratio, n, p25, p50, p75 FROM benchmarks
                WHERE peer_level = ? AND peer_group_code = ? AND cal_index = ?""",
             [peer_level, peer_group_code, cal_index])


@st.cache_data(show_spinner=False)
def compare_series(ciks, column):
    marks = ','.join('?' * len(ciks))
    return q("SELECT cik, cal_index, cal_label, %s AS value FROM health WHERE cik IN (%s) ORDER BY cal_index"
             % (column, marks), list(ciks))


@st.cache_data(show_spinner=False)
def peer_series(peer_level, peer_group_code, ratio):
    """Peer-group median of one ratio for every quarter (from Platinum's industry_benchmark)."""
    return q("""SELECT cal_index, cal_label, p50 AS peer_median, n FROM benchmarks
                WHERE peer_level = ? AND peer_group_code = ? AND ratio = ? ORDER BY cal_index""",
             [peer_level, peer_group_code, ratio])


@st.cache_data(show_spinner=False)
def market_medians(cal_index):
    """All-company medians for one quarter, to compare an industry with the whole market."""
    return q("""SELECT ratio, p50 AS market_median, n FROM benchmarks
                WHERE peer_level = 'all' AND cal_index = ?""", [cal_index])


@st.cache_data(show_spinner=False)
def peers_of(peer_level, peer_group_code, cal_index):
    """Every company scored in the same peer group and quarter (for the peer strip and the closest peers)."""
    return q("""SELECT h.cik, c.display_name, c.ticker, h.health_score, h.health_band, h.trend_label,
                       h.total_assets, h.revenue_ttm, h.net_margin, h.revenue_growth_yoy
                FROM health h JOIN companies c USING (cik)
                WHERE h.peer_level = ? AND h.peer_group_code = ? AND h.cal_index = ? AND h.health_score IS NOT NULL""",
             [peer_level, peer_group_code, cal_index])


@st.cache_data(show_spinner=False)
def industry_filings(level, code, limit=400):
    if not has('recent_filings'):
        return pd.DataFrame()
    return q("""SELECT f.*, c.display_name, c.ticker FROM recent_filings f JOIN companies c USING (cik)
                WHERE %s = ? ORDER BY f.filing_date DESC LIMIT %d""" % (_industry_filter(level), int(limit)), [code])


@st.cache_data(show_spinner=False)
def catalog():
    return q("SELECT * FROM metric_catalog") if has('metric_catalog') else pd.DataFrame()


@st.cache_data(show_spinner=False)
def manifest():
    return q("SELECT * FROM manifest") if has('manifest') else pd.DataFrame()


@st.cache_data(show_spinner=False)
def coverage():
    return q("""SELECT cal_index // 4 AS year, count(DISTINCT cik) AS companies,
                       count(*) FILTER (WHERE health_score IS NOT NULL) AS scored_company_quarters
                FROM health GROUP BY 1 ORDER BY 1""")


# ------------------------------------------------------------------------------- industries-first pages (2026-11-27)
def _group_cols(level):
    if level == 'sic4':
        return 'c.sic_code', "c.sic_code || ' · ' || coalesce(c.sic_description, 'SIC ' || c.sic_code)"
    col, name = ('sic_major_group', 'sic_major_group_name') if level == 'sic2' else ('sic_division', 'sic_division_name')
    return 'c.' + col, "c.%s || ' · ' || c.%s" % (col, name)


@st.cache_data(show_spinner=False)
def industry_ranking(level, cal_index, min_companies=5):
    """One row per industry for one quarter: companies scored, median score and its change since the previous
    quarter, and the share of companies improving / declining (4-quarter trend) and Strong / Weak."""
    code, name = _group_cols(level)
    return q("""WITH h AS (SELECT h.cal_index, h.health_score, h.trend_label, h.health_band, %(code)s AS code,
                                  %(name)s AS name
                           FROM health h JOIN companies c USING (cik)
                           WHERE h.cal_index IN (?, ? - 1) AND h.health_score IS NOT NULL AND %(code)s IS NOT NULL),
                     now AS (SELECT code, any_value(name) AS name, count(*) AS companies,
                                    median(health_score) AS median_score,
                                    avg(CASE WHEN trend_label = 'Improving' THEN 1 ELSE 0 END) AS share_improving,
                                    avg(CASE WHEN trend_label = 'Declining' THEN 1 ELSE 0 END) AS share_declining,
                                    avg(CASE WHEN health_band = 'Strong' THEN 1 ELSE 0 END) AS share_strong,
                                    avg(CASE WHEN health_band = 'Weak' THEN 1 ELSE 0 END) AS share_weak
                             FROM h WHERE cal_index = ? GROUP BY code),
                     prev AS (SELECT code, median(health_score) AS prev_median, count(*) AS prev_companies
                              FROM h WHERE cal_index = ? - 1 GROUP BY code)
                SELECT now.*, now.median_score - prev.prev_median AS change_1q, prev.prev_companies
                FROM now LEFT JOIN prev USING (code)
                WHERE now.companies >= ?
                ORDER BY now.median_score DESC""" % dict(code=code, name=name),
             [cal_index, cal_index, cal_index, cal_index, min_companies])


@st.cache_data(show_spinner=False)
def market_quarter(cal_index):
    """All scored companies in one quarter (for the market KPI strip)."""
    return q("""SELECT count(*) AS companies, median(health_score) AS median_score,
                       avg(CASE WHEN trend_label = 'Improving' THEN 1 ELSE 0 END) AS share_improving,
                       avg(CASE WHEN trend_label = 'Declining' THEN 1 ELSE 0 END) AS share_declining,
                       (SELECT median(health_score) FROM health WHERE cal_index = ? - 1 AND health_score IS NOT NULL)
                         AS prev_median
                FROM health WHERE cal_index = ? AND health_score IS NOT NULL""", [cal_index, cal_index]).iloc[0]


@st.cache_data(show_spinner=False)
def industry_history(level, code, ratios, min_companies=5):
    """Median of several ratios per quarter for one industry over the full history (for the 2009/2020/2022 marks)."""
    col = _industry_filter(level)
    parts = ', '.join("median(h.%s) AS %s, count(h.%s) AS n_%s" % (r, r, r, r) for r in ratios)
    df = q("""SELECT h.cal_index, any_value(h.cal_label) AS cal_label, %s
              FROM health h JOIN companies c USING (cik) WHERE %s = ? GROUP BY 1 ORDER BY 1""" % (parts, col), [code])
    for r in ratios:   # hide quarters with too few companies for a stable median
        df.loc[df['n_' + r] < min_companies, r] = None
    df['year'] = df['cal_index'] // 4 + (df['cal_index'] % 4) / 4.0
    return df


def _attention_sql():
    if has('recent_filings') and 'attention_recent' in set(q("DESCRIBE recent_filings")['column_name']):
        return ("(SELECT cik, bool_or(attention_recent) AS serious_8k_recent, "
                "max(CASE WHEN attention_recent THEN filing_date END) AS serious_8k_date "
                "FROM recent_filings GROUP BY cik)")
    return "(SELECT NULL::VARCHAR AS cik, NULL::BOOLEAN AS serious_8k_recent, NULL::DATE AS serious_8k_date)"


@st.cache_data(show_spinner=False)
def watchlist(cal_index, min_falls=3, level=None, code=None):
    """Companies whose health score fell in each of the last `min_falls` (or more) consecutive quarters, ending at
    cal_index. Adds Ruby's attention_recent flag: a "Financial problem" 8-K filed within her recent window."""
    flt, extra = ('AND %s = ?' % _industry_filter(level), [code]) if level else ('', [])
    return q("""WITH s AS (SELECT cik, cal_index, cal_label, health_score,
                                  lag(health_score) OVER w AS prev, lag(cal_index) OVER w AS prev_i
                           FROM health WHERE health_score IS NOT NULL AND cal_index <= ?
                           WINDOW w AS (PARTITION BY cik ORDER BY cal_index)),
                     d AS (SELECT *, coalesce(prev_i = cal_index - 1 AND health_score < prev, false) AS fell FROM s),
                     g AS (SELECT *, sum(CASE WHEN fell THEN 0 ELSE 1 END) OVER (PARTITION BY cik ORDER BY cal_index)
                                     AS grp FROM d),
                     runs AS (SELECT cik, grp, count(*) FILTER (WHERE fell) AS quarters_falling,
                                     arg_min(health_score, cal_index) AS score_before, max(cal_index) AS last_i,
                                     arg_max(health_score, cal_index) AS score_now,
                                     arg_min(cal_label, cal_index) AS from_label
                              FROM g GROUP BY cik, grp)
                SELECT r.cik, c.display_name, c.ticker, c.sic_major_group_name, c.sic_description,
                       r.quarters_falling, r.from_label, r.score_before, r.score_now,
                       r.score_now - r.score_before AS total_change, h.health_band, h.peer_group_name,
                       h.revenue_ttm, a.serious_8k_recent, a.serious_8k_date
                FROM runs r JOIN companies c USING (cik)
                JOIN health h ON h.cik = r.cik AND h.cal_index = r.last_i
                LEFT JOIN %s a ON a.cik = r.cik
                WHERE r.last_i = ? AND r.quarters_falling >= %d %s
                ORDER BY coalesce(a.serious_8k_recent, false) DESC, r.quarters_falling DESC, total_change"""
             % (_attention_sql(), int(min_falls), flt), [cal_index, cal_index] + extra)


@st.cache_data(show_spinner=False)
def score_percentile(peer_level, peer_group_code, cal_index, score):
    """Share of the other companies in the peer group with a lower score (0-1), and the peer-group size."""
    r = q("""SELECT count(*) FILTER (WHERE health_score < ?) AS below, count(*) AS n FROM health
             WHERE peer_level = ? AND peer_group_code = ? AND cal_index = ? AND health_score IS NOT NULL""",
          [score, peer_level, peer_group_code, cal_index]).iloc[0]
    return (None if r['n'] <= 1 else float(r['below']) / (r['n'] - 1)), int(r['n'])


@st.cache_data(show_spinner=False)
def handcheck():
    """Pilot hand-check against sec.gov (docs/pilot_handcheck_*.csv): companies and values that match."""
    import glob
    files = sorted(glob.glob(os.path.join(HERE, '..', 'docs', 'pilot_handcheck_*.csv')))
    if not files:
        return None
    df = pd.read_csv(files[-1], dtype=str)
    vals = df[[c for c in df.columns if c.endswith('_sec_match')]].stack()
    return dict(companies=len(df), values=int(len(vals)), matched=int((vals == 'yes').sum()),
                file=os.path.basename(files[-1]))


def keep(key, default=None):
    """Value saved under key by remember(); survives switching pages (widget state does not)."""
    return st.session_state.get('_keep_' + key, default)


def remember(key, value):
    st.session_state['_keep_' + key] = value
    return value
