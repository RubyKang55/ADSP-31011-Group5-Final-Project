-- Workaround for "Access denied for trial accounts" on the SYSTEM_EXECUTE_SQL tool (Ellena, 2026-11-30): Snowflake
-- refuses that built-in tool on our free trial account before any SQL runs (her Query History shows nothing). The
-- docs list no trial limit, but the message does. A GENERIC MCP tool backed by our own stored procedure gives Claude
-- the same thing: it runs one SELECT and returns the rows.
-- Safety: EXECUTE AS CALLER, so it runs with the caller's role (a SEC_HEALTH_ANALYST token can only read the marts and
-- the semantic view); only a single SELECT / WITH statement is accepted; at most 200 rows come back.
-- Run as ACCOUNTADMIN in Snowsight after 04_mcp_server.sql.
-- STATUS: RUN 2026-12-01 in JAVQZEO/GF06439. Tests as SEC_HEALTH_ANALYST with secondary roles OFF (Snowsight otherwise
-- adds the user's other roles, which hid the LAKE check in a first try): the semantic-view query returned Chemicals
-- and Allied Products 316 / 38 / 47 (same as the dashboard); a DELETE came back as {"error": "Only a single SELECT
-- ..."}; SELECT on SEC_HEALTH.LAKE failed with "Schema 'SEC_HEALTH.LAKE' does not exist or not authorized".
-- Through MCP the trial blocks this tool too (Ellena, 2026-12-02: "Access denied for trial accounts"), so the
-- demo calls the same procedure through Snowflake's SQL API from the local MCP server (mcp_local/; passed 2026-12-02).
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE SEC_HEALTH_WH;

CREATE OR REPLACE PROCEDURE SEC_HEALTH.MARTS.RUN_READONLY_QUERY(QUERY STRING)
  RETURNS VARIANT
  LANGUAGE SQL
  COMMENT = 'Group 5: runs one read-only SELECT for Claude over MCP (caller''s rights, max 200 rows)'
  EXECUTE AS CALLER
AS
$$
DECLARE
  q STRING DEFAULT REGEXP_REPLACE(TRIM(:QUERY), ';\\s*$', '');
  stmt STRING;
  res VARIANT;
BEGIN
  IF (NOT REGEXP_LIKE(:q, '(select|with)\\s.*', 'is')) THEN
    RETURN OBJECT_CONSTRUCT('error', 'Only a single SELECT (or WITH ... SELECT) statement is allowed.');
  END IF;
  IF (CONTAINS(:q, ';')) THEN
    RETURN OBJECT_CONSTRUCT('error', 'Only one statement is allowed (no semicolons inside the query).');
  END IF;
  stmt := 'SELECT * FROM (' || :q || ') LIMIT 200';
  EXECUTE IMMEDIATE :stmt;
  SELECT ARRAY_AGG(OBJECT_CONSTRUCT_KEEP_NULL(*)) INTO :res FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
  RETURN OBJECT_CONSTRUCT('rows', COALESCE(:res, ARRAY_CONSTRUCT()), 'row_limit', 200);
END;
$$;

GRANT USAGE ON PROCEDURE SEC_HEALTH.MARTS.RUN_READONLY_QUERY(STRING) TO ROLE SEC_HEALTH_ANALYST;

-- The MCP server with three tools. CREATE OR REPLACE drops its grants, so the USAGE grant follows in the same run.
CREATE OR REPLACE MCP SERVER SEC_HEALTH.MARTS.SEC_HEALTH_MCP
  FROM SPECIFICATION $$
    tools:
      - name: "sec-financial-health"
        type: "CORTEX_ANALYST_MESSAGE"
        identifier: "SEC_HEALTH.MARTS.SEC_HEALTH_SV"
        title: "SEC Financial Health (Group 5)"
        description: "Answers questions about which US public companies are improving or declining financially and how they compare with industry peers, per calendar quarter (health score 0-100, bands, trend, pillars, TTM revenue, margins, growth, leverage). Returns the SQL; run it with run-query to get the numbers. Data from SEC filings; provisional; not investment advice."
      - name: "run-query"
        type: "GENERIC"
        identifier: "SEC_HEALTH.MARTS.RUN_READONLY_QUERY"
        title: "Run a read-only query on SEC_HEALTH.MARTS"
        description: "Runs ONE SELECT on the SEC_HEALTH.MARTS views or the SEC_HEALTH_SV semantic view (for example the SQL that sec-financial-health returned) and returns up to 200 rows as JSON. Read-only; no semicolons."
        config:
          type: "procedure"
          warehouse: "SEC_HEALTH_WH"
          query_timeout: 120
          input_schema:
            type: "object"
            properties:
              query:
                description: "A single SELECT or WITH ... SELECT statement."
                type: "string"
      - name: "run-sql"
        type: "SYSTEM_EXECUTE_SQL"
        title: "Run read-only SQL (blocked on trial accounts)"
        description: "Snowflake's built-in SQL runner. On our trial account it returns 'Access denied for trial accounts'; use run-query instead."
        config:
          read_only: true
          warehouse: "SEC_HEALTH_WH"
          query_timeout: 120
  $$;
GRANT USAGE ON MCP SERVER SEC_HEALTH.MARTS.SEC_HEALTH_MCP TO ROLE SEC_HEALTH_ANALYST;

-- Checks (Ellena asked for these two)
DESCRIBE MCP SERVER SEC_HEALTH.MARTS.SEC_HEALTH_MCP;
SHOW GRANTS TO ROLE SEC_HEALTH_ANALYST;

-- Test as the read-only role ONLY (secondary roles off): the smoke-test question must return Chemicals and Allied
-- Products, 316 / 38 / 47 ...
USE ROLE SEC_HEALTH_ANALYST;
USE SECONDARY ROLES NONE;
CALL SEC_HEALTH.MARTS.RUN_READONLY_QUERY($$SELECT * FROM SEMANTIC_VIEW(SEC_HEALTH.MARTS.SEC_HEALTH_SV
  DIMENSIONS company.industry_group, health.calendar_quarter
  METRICS health.companies_scored, health.companies_improving, health.companies_declining)
  WHERE calendar_quarter = 'CY2025 Q4' ORDER BY companies_scored DESC LIMIT 3$$);
-- ... and anything that is not a single SELECT is refused.
CALL SEC_HEALTH.MARTS.RUN_READONLY_QUERY('DELETE FROM SEC_HEALTH.MARTS.MART_COMPANY');
-- ... and the raw LAKE tables stay out of reach (must fail with "not authorized").
CALL SEC_HEALTH.MARTS.RUN_READONLY_QUERY('SELECT COUNT(*) FROM SEC_HEALTH.LAKE.GOLD_FACT_FINANCIAL');
USE SECONDARY ROLES ALL;
USE ROLE ACCOUNTADMIN;
