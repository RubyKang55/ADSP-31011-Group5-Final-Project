-- Semantic view over the marts: ONE definition per metric, used by Cortex Analyst and by Claude over the
-- Snowflake-managed MCP server (the MCP server setup itself is still to be agreed between Misa and Ellena).
-- STATUS: RUN 2026-11-22 in account JAVQZEO/GF06439 (GCP_US_CENTRAL1): "Semantic view SEC_HEALTH_SV successfully
-- created", and the smoke test below returned the same numbers as the dashboard (Chemicals and Allied Products,
-- CY2025 Q4: 316 scored, 38 improving, 47 declining).
-- Note: METRICS aggregate the FACTS and DIMENSIONS defined above them (for example AVG(health.health_score_value)),
-- not the raw table columns.
USE WAREHOUSE SEC_HEALTH_WH;
USE SCHEMA SEC_HEALTH.MARTS;

CREATE OR REPLACE SEMANTIC VIEW SEC_HEALTH.MARTS.SEC_HEALTH_SV
  TABLES (
    health AS SEC_HEALTH.MARTS.MART_COMPANY_QUARTER_HEALTH
      PRIMARY KEY (cik, cal_index)
      WITH SYNONYMS ('financial health', 'health score by quarter')
      COMMENT = 'One row per company and aligned calendar quarter. Scores are relative to industry peers in the same quarter.',
    company AS SEC_HEALTH.MARTS.MART_COMPANY
      PRIMARY KEY (cik)
      WITH SYNONYMS ('companies', 'public companies', 'filers')
      COMMENT = 'Current company attributes and latest result'
  )
  RELATIONSHIPS (
    health_to_company AS health (cik) REFERENCES company
  )
  FACTS (
    health.health_score_value AS health_score COMMENT = '0-100; 50 = middle of the peer group',
    health.revenue_ttm_value AS revenue_ttm COMMENT = 'Revenue, trailing twelve months, USD',
    health.net_margin_value AS net_margin COMMENT = 'Net income TTM / revenue TTM',
    health.revenue_growth_value AS revenue_growth_yoy COMMENT = 'Revenue TTM vs a year earlier',
    health.leverage_value AS liabilities_to_assets COMMENT = 'Total liabilities / total assets; lower is better'
  )
  DIMENSIONS (
    company.company_name AS company_name WITH SYNONYMS ('company', 'name', 'issuer') COMMENT = 'Current company name',
    company.ticker AS ticker WITH SYNONYMS ('symbol') COMMENT = 'Ticker when the SEC lists one',
    company.industry AS sic_description WITH SYNONYMS ('industry', 'SIC') COMMENT = 'SEC industry (4-digit SIC description)',
    company.industry_group AS sic_major_group_name WITH SYNONYMS ('industry group', 'sector') COMMENT = '2-digit SIC industry group',
    health.calendar_quarter AS cal_label WITH SYNONYMS ('quarter', 'period') COMMENT = 'Aligned calendar quarter, e.g. CY2025 Q4',
    health.calendar_year AS cal_year COMMENT = 'Aligned calendar year',
    health.health_band AS health_band COMMENT = 'Strong (>= 65), Moderate (35-65), Weak (< 35)',
    health.trend AS trend_label WITH SYNONYMS ('improving or declining', 'direction') COMMENT = 'Improving / Steady / Declining vs 4 quarters earlier (+/-10 points)',
    health.main_driver AS main_driver COMMENT = 'Pillar whose score moved most over the year',
    health.peer_group AS peer_group_name COMMENT = 'Peer group the company was compared with',
    health.source_filing AS source_filing_url COMMENT = 'sec.gov page of the latest filing behind the numbers'
  )
  METRICS (
    health.avg_health_score AS AVG(health.health_score_value) COMMENT = 'Average health score',
    health.companies_scored AS COUNT(health.health_score_value) COMMENT = 'Number of scored companies',
    health.companies_improving AS COUNT_IF(health.trend = 'Improving') COMMENT = 'Companies whose score rose 10+ points in a year',
    health.companies_declining AS COUNT_IF(health.trend = 'Declining') COMMENT = 'Companies whose score fell 10+ points in a year',
    health.median_net_margin AS MEDIAN(health.net_margin_value) COMMENT = 'Median net margin (TTM)',
    health.median_revenue_growth AS MEDIAN(health.revenue_growth_value) COMMENT = 'Median revenue growth (TTM, year over year)',
    health.total_revenue_ttm AS SUM(health.revenue_ttm_value) COMMENT = 'Sum of trailing-twelve-month revenue'
  )
  COMMENT = 'SEC Financial Health (Group 5): which public companies are improving or declining, and how they compare with industry peers. Provisional values from SEC filings; not investment advice.';

-- Smoke test (Cortex Analyst / MCP generate similar SQL). Ran 2026-11-22: top row Chemicals and Allied Products,
-- 316 scored, 38 improving, 47 declining (same as the dashboard for CY2025 Q4).
SELECT * FROM SEMANTIC_VIEW(SEC_HEALTH.MARTS.SEC_HEALTH_SV
  DIMENSIONS company.industry_group, health.calendar_quarter
  METRICS health.companies_scored, health.companies_improving, health.companies_declining, health.avg_health_score)
WHERE calendar_quarter = 'CY2025 Q4' ORDER BY companies_scored DESC LIMIT 8;
