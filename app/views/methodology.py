"""How the numbers are made: lineage, the score, definitions, coverage and limits."""
import streamlit as st

import charts
import data
import theme as T

LINEAGE = """
digraph {
  rankdir=LR; bgcolor="transparent";
  node [shape=box, style="rounded,filled", fillcolor="#ffffff", color="#a9cdee", fontcolor="#003864",
        fontname="Helvetica", fontsize=11];
  edge [color="#005ea2"];
  sec  [label="SEC FSDS + EDGAR\\n+ live 10-K/10-Q/8-K feed"];
  bronze [label="Bronze\\n(Ruby)"];
  silver [label="Silver +\\nSilver Enriched\\n(Gain)"];
  gold [label="Gold star schema\\n(Misa)", fillcolor="#cde2fb"];
  plat [label="Platinum ratios,\\npeers, health score\\n(Misa)", fillcolor="#cde2fb"];
  snow [label="Snowflake marts +\\nsemantic view"];
  app [label="This dashboard"];
  sec -> bronze -> silver -> gold -> plat -> app; plat -> snow; gold -> snow;
}
"""


def render():
    st.markdown(T.hero('Methodology', 'How the health score works',
                       'From SEC filings to a peer-relative score: the pipeline, the five pillars, the data rules and '
                       'the limits.'), unsafe_allow_html=True)
    with st.container(border=True):
        st.graphviz_chart(LINEAGE, use_container_width=True)
    st.markdown("""
**The question:** which public companies are getting financially stronger or weaker over time, compared with peers in
the same industry?

**Peers.** Companies are compared within the same *aligned calendar quarter* (the quarter of the period end minus 7
days, so 52/53-week years line up) and their current SEC industry code. The peer group is the 2-digit SIC industry
group when it has at least 8 scored companies that quarter, otherwise the SIC division, otherwise all companies. The
level and the number of peers are shown on every company page.

**Five pillars, each a peer percentile (0 = weakest, 100 = strongest):**

| Pillar | Ratios (trailing 12 months unless noted) | Better when |
|---|---|---|
| Profitability | net margin, operating margin, return on assets | higher |
| Cash generation | operating cash flow margin, free cash flow margin | higher |
| Growth | revenue growth vs a year earlier | higher |
| Solvency | liabilities / assets (lower is better), operating cash flow / liabilities | — |
| Earnings quality | accruals ratio: (net income − operating cash flow) / average assets | lower |

**Health score** = average of the available pillars (at least 3 of 5). Bands: **Strong** ≥ 65, **Moderate** 35–65,
**Weak** < 35. **Trend** compares the score with the same company four quarters earlier: Improving ≥ +10 points,
Declining ≤ −10, otherwise Steady.

**Data rules.** Only values that passed the Silver quality policy are used (values withheld for review are never
used). Trailing-twelve-month sums need 4 consecutive publishable quarters. A ratio is left empty when its denominator
is missing, zero or negative. Ratios are not capped; percentiles are rank-based, so outliers cannot distort a
comparison.
""")
    cat = data.catalog()
    if not cat.empty:
        st.markdown('#### Definitions')
        st.dataframe(cat[['display_name', 'kind', 'pillar', 'direction', 'unit', 'formula', 'caveats']],
                     hide_index=True, use_container_width=True)
    cov = data.coverage()
    if not cov.empty:
        with st.container(border=True):
            st.plotly_chart(charts.coverage_bars(cov, 'year', 'companies', 'Companies with data, by calendar year'),
                            use_container_width=True, config={'displayModeBar': False})
            st.caption('SEC XBRL coverage is thin in 2009–2010 and jumps in 2011, so peer comparisons are most reliable '
                       'from 2011 on.')
    st.markdown("""
#### Checks you can verify
- **Hand-check against sec.gov:** 25 pilot companies (prepackaged software, SIC 7372), revenue, net income and total
  assets compared with the SEC's own companyfacts data: 75 of 75 values match
  (`docs/pilot_handcheck_2026-11-22.csv`, with a sec.gov link per company).
- **Automated checks:** Gold (34 checks), Platinum (16) and this extract are published only when every check passes.
- **Snowflake:** every Snowflake table count equals the Spark count, and the semantic view gives the same numbers as
  this dashboard.

#### Watchlist and filing flags
- **Watchlist:** the health score fell from each quarter to the next for at least 3 consecutive quarters (no gaps).
- **Needs attention:** an 8-K in Ruby's "Financial problem" group (1.03 bankruptcy, 1.05 cybersecurity incident,
  3.01 delisting notice, 4.02 earlier financials not reliable) filed within the last 90 days (her `attention_recent`
  flag, rebuilt every weekday morning). It flags a filing, not the company.

#### Limits
- Values are **provisional**: they follow the documented Silver rules but are not audited or accounting-approved.
- Only 8 standardized metrics exist, so there is no current ratio or debt detail (current assets and liabilities are not
  in the metric map).
- Banks, insurers and funds report differently; their ratios are comparable within their own group, not across sectors.
- Scores are relative to peers in the same quarter. They are not credit ratings and not investment advice.
""")
    m = data.manifest()
    if not m.empty:
        st.caption('Extract: ' + ', '.join('%s %s rows' % (r.table, '{:,}'.format(r.rows)) for r in m.itertuples())
                   + ' · built %s' % m['built_at'].max())
