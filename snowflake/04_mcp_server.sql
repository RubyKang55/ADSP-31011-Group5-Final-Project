-- Claude over MCP: a Snowflake-managed MCP server that exposes ONE tool, Cortex Analyst on SEC_HEALTH_SV,
-- plus a read-only role for whoever connects (never ACCOUNTADMIN, never PUBLIC).
-- Shared item: Misa and Ellena (proposal). Run after 01-03.
-- STATUS: RUN 2026-11-22 in account JAVQZEO/GF06439: role, grants and SEC_HEALTH_MCP created (SHOW MCP SERVERS lists
-- it); the check in step 4 as SEC_HEALTH_ANALYST returned Chemicals and Allied Products 316 / 38 / 47.
-- Cortex Analyst check 2026-11-22 (Snowsight playground on SEC_HEALTH_SV): "Which industry groups had the most
-- companies improving in CY2025 Q4?" -> Chemicals and Allied Products 38, Business Services 33, ... (same as the
-- 03 smoke test and the dashboard).
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE SEC_HEALTH_WH;

-- 1. Read-only role: can query the marts and the semantic view, nothing else.
CREATE ROLE IF NOT EXISTS SEC_HEALTH_ANALYST COMMENT = 'Read-only: SEC_HEALTH marts, semantic view and MCP server';
GRANT USAGE ON WAREHOUSE SEC_HEALTH_WH TO ROLE SEC_HEALTH_ANALYST;
GRANT USAGE ON DATABASE SEC_HEALTH TO ROLE SEC_HEALTH_ANALYST;
GRANT USAGE ON SCHEMA SEC_HEALTH.MARTS TO ROLE SEC_HEALTH_ANALYST;
GRANT SELECT ON ALL VIEWS IN SCHEMA SEC_HEALTH.MARTS TO ROLE SEC_HEALTH_ANALYST;
GRANT SELECT ON SEMANTIC VIEW SEC_HEALTH.MARTS.SEC_HEALTH_SV TO ROLE SEC_HEALTH_ANALYST;
GRANT DATABASE ROLE SNOWFLAKE.CORTEX_USER TO ROLE SEC_HEALTH_ANALYST;

-- 2. The MCP server. Only the Cortex Analyst tool: Claude asks in English, Snowflake writes read-only SQL
--    against the semantic view. No free-form SQL tool on purpose.
CREATE OR REPLACE MCP SERVER SEC_HEALTH.MARTS.SEC_HEALTH_MCP
  FROM SPECIFICATION $$
    tools:
      - name: "sec-financial-health"
        type: "CORTEX_ANALYST_MESSAGE"
        identifier: "SEC_HEALTH.MARTS.SEC_HEALTH_SV"
        title: "SEC Financial Health (Group 5)"
        description: "Answers questions about which US public companies are improving or declining financially and how they compare with industry peers, per calendar quarter (health score 0-100, bands, trend, pillars, TTM revenue, margins, growth, leverage). Data from SEC filings; provisional; not investment advice."
  $$;

GRANT USAGE ON MCP SERVER SEC_HEALTH.MARTS.SEC_HEALTH_MCP TO ROLE SEC_HEALTH_ANALYST;

-- 3. Give the role to the person running this script (so they can test it as the read-only role).
SET me = CURRENT_USER();
GRANT ROLE SEC_HEALTH_ANALYST TO USER IDENTIFIER($me);

-- Checks
SHOW MCP SERVERS IN SCHEMA SEC_HEALTH.MARTS;
DESCRIBE MCP SERVER SEC_HEALTH.MARTS.SEC_HEALTH_MCP;
SHOW GRANTS TO ROLE SEC_HEALTH_ANALYST;

-- 4. Read-only role can answer the smoke-test question (must return Chemicals and Allied Products, 316 / 38 / 47).
USE ROLE SEC_HEALTH_ANALYST;
SELECT * FROM SEMANTIC_VIEW(SEC_HEALTH.MARTS.SEC_HEALTH_SV
  DIMENSIONS company.industry_group, health.calendar_quarter
  METRICS health.companies_scored, health.companies_improving, health.companies_declining)
WHERE calendar_quarter = 'CY2025 Q4' ORDER BY companies_scored DESC LIMIT 3;
USE ROLE ACCOUNTADMIN;

-- 5. Connecting Claude (done by the person who connects; see README_GOLD_PLATINUM.md section 6b):
--    Endpoint: https://<org>-<account>.snowflakecomputing.com/api/v2/databases/SEC_HEALTH/schemas/MARTS/mcp-servers/SEC_HEALTH_MCP
--    Auth: a programmatic access token (PAT) restricted to role SEC_HEALTH_ANALYST, created by that person in
--    Snowsight (profile > Settings > Authentication). Never commit the token.
