-- Semantic view over the marts: ONE definition per metric, used by Cortex Analyst and by Claude over the
-- Snowflake-managed MCP server (the MCP server setup itself is still to be agreed between Misa and Ellena).
-- STATUS: WRITTEN, NOT YET RUN. CREATE SEMANTIC VIEW clause order and keywords follow the Snowflake docs
-- (TABLES, RELATIONSHIPS, FACTS, DIMENSIONS, METRICS); verify against the current docs when running.
USE WAREHOUSE SEC_HEALTH_WH;
USE SCHEMA SEC_HEALTH.MARTS;

CREATE OR REPLACE SEMANTIC VIEW SEC_HEALTH_SV
  TABLES (
    health AS SEC_HEALTH.MARTS.MART_COMPANY_QUARTER_HEALTH
      PRIMARY KEY (CIK, CAL_INDEX)
      WITH SYNONYMS ('financial health', 'health score by quarter')
      COMMENT = 'One row per company and aligned calendar quarter. Scores are relative to industry peers in the same quarter.',
    company AS SEC_HEALTH.MARTS.MART_COMPANY
      PRIMARY KEY (CIK)
      WITH SYNONYMS ('companies', 'public companies', 'filers')
      COMMENT = 'Current company attributes and latest result',
    bench AS SEC_HEALTH.MARTS.MART_INDUSTRY_BENCHMARK
      PRIMARY KEY (PEER_LEVEL, PEER_GROUP_CODE, CAL_INDEX, RATIO)
      COMMENT = 'Industry quartiles per ratio and quarter'
  )
  RELATIONSHIPS (
    health_to_company AS health (CIK) REFERENCES company
  )
  FACTS (
    health.health_score_value AS HEALTH_SCORE COMMENT = '0-100; 50 = middle of the peer group',
    health.revenue_ttm_value AS REVENUE_TTM COMMENT = 'Revenue, trailing twelve months, USD',
    health.net_margin_value AS NET_MARGIN COMMENT = 'Net income TTM / revenue TTM',
    health.revenue_growth_value AS REVENUE_GROWTH_YOY COMMENT = 'Revenue TTM vs a year earlier',
    health.leverage_value AS LIABILITIES_TO_ASSETS COMMENT = 'Total liabilities / total assets; lower is better'
  )
  DIMENSIONS (
    company.company_name AS COMPANY_NAME WITH SYNONYMS ('company', 'name', 'issuer') COMMENT = 'Current company name',
    company.ticker AS TICKER WITH SYNONYMS ('symbol') COMMENT = 'Ticker when the SEC lists one (about a third of companies)',
    company.industry AS SIC_DESCRIPTION WITH SYNONYMS ('industry', 'sector', 'SIC') COMMENT = 'SEC industry (4-digit SIC description)',
    company.industry_group AS SIC_MAJOR_GROUP_NAME WITH SYNONYMS ('industry group') COMMENT = '2-digit SIC industry group',
    health.calendar_quarter AS CAL_LABEL WITH SYNONYMS ('quarter', 'period') COMMENT = 'Aligned calendar quarter, e.g. CY2026 Q3',
    health.calendar_year AS CAL_YEAR COMMENT = 'Aligned calendar year',
    health.health_band AS HEALTH_BAND COMMENT = 'Strong (>= 65), Moderate (35-65), Weak (< 35)',
    health.trend AS TREND_LABEL WITH SYNONYMS ('improving or declining', 'direction') COMMENT = 'Improving / Steady / Declining vs 4 quarters earlier (+/-10 points)',
    health.main_driver AS MAIN_DRIVER COMMENT = 'Pillar whose score moved most over the year',
    health.peer_group AS PEER_GROUP_NAME COMMENT = 'Peer group the company was compared with',
    health.source_filing AS SOURCE_FILING_URL COMMENT = 'sec.gov page of the latest filing behind the numbers'
  )
  METRICS (
    health.avg_health_score AS AVG(health.HEALTH_SCORE) COMMENT = 'Average health score',
    health.companies_scored AS COUNT(health.HEALTH_SCORE) COMMENT = 'Number of scored companies',
    health.companies_improving AS COUNT_IF(health.TREND_LABEL = 'Improving') COMMENT = 'Companies whose score rose 10+ points in a year',
    health.companies_declining AS COUNT_IF(health.TREND_LABEL = 'Declining') COMMENT = 'Companies whose score fell 10+ points in a year',
    health.median_net_margin AS MEDIAN(health.NET_MARGIN) COMMENT = 'Median net margin (TTM)',
    health.median_revenue_growth AS MEDIAN(health.REVENUE_GROWTH_YOY) COMMENT = 'Median revenue growth (TTM, year over year)',
    health.total_revenue_ttm AS SUM(health.REVENUE_TTM) COMMENT = 'Sum of trailing-twelve-month revenue'
  )
  COMMENT = 'SEC Financial Health (Group 5): which public companies are improving or declining, and how they compare with industry peers. Provisional values from SEC filings; not investment advice.';

-- Smoke test (Cortex Analyst / MCP will generate similar SQL):
SELECT * FROM SEMANTIC_VIEW(SEC_HEALTH_SV
  DIMENSIONS company.industry_group, health.calendar_quarter
  METRICS health.companies_scored, health.companies_improving, health.companies_declining)
WHERE calendar_quarter = 'CY2026 Q2' ORDER BY companies_scored DESC LIMIT 10;
