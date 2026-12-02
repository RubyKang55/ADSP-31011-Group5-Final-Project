-- Can we use Cortex Search for Gain's Notes text on our trial account? (Misa, 2026-12-02)
-- The group agreed to test on a small slice before spending credits (emails from Ellena and Ruby, 2026-12-02).
-- This is the smallest possible test: 5 made-up sample notes (not real company text), one search service, one search.
-- RESULT: Cortex Search is NOT available on the trial account. Creating the service fails before any index is built:
--   default embedding model:              "AI function EMBED_TEXT_768 is not available for trial accounts."
--   snowflake-arctic-embed-l-v2.0 model:  "AI function EMBED_TEXT_1024 is not available for trial accounts."
-- Plain keyword search (SEARCH(), no AI) DOES work on the trial; see the last query.
-- So a Notes tool for Claude could use keyword search through the local MCP server (mcp_local/) at no extra
-- cost, or Cortex Search would need a paid account.
-- The test objects were dropped after the run (last statement). Credits used: a few seconds on an XSMALL warehouse.
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;

CREATE SCHEMA IF NOT EXISTS SEC_HEALTH.CORTEX_SEARCH_TEST
  COMMENT = 'Misa 2026-12-02: tiny Cortex Search trial test; dropped after the test';

CREATE OR REPLACE TABLE SEC_HEALTH.CORTEX_SEARCH_TEST.NOTES_SAMPLE AS
SELECT column1::INT AS chunk_id, column2 AS company, column3 AS note_title, column4 AS chunk_text FROM VALUES
 (1, 'Sample Co A', 'Goodwill and intangible assets', 'During the fourth quarter the company recorded a goodwill impairment charge of 45 million dollars because the fair value of the reporting unit fell below its carrying amount after lower sales forecasts.'),
 (2, 'Sample Co B', 'Debt', 'The company was not in compliance with the leverage covenant of its credit agreement at quarter end and obtained a waiver from its lenders; the waiver expires in March.'),
 (3, 'Sample Co C', 'Going concern', 'Recurring losses and negative operating cash flow raise substantial doubt about the company ability to continue as a going concern within one year.'),
 (4, 'Sample Co D', 'Revenue recognition', 'Revenue from subscription contracts is recognized ratably over the contract term, and implementation fees are deferred and recognized over the expected customer life.'),
 (5, 'Sample Co E', 'Leases', 'Operating lease right-of-use assets and lease liabilities are recognized at commencement based on the present value of future lease payments over the lease term.');
-- Result: Table NOTES_SAMPLE successfully created.

CREATE OR REPLACE CORTEX SEARCH SERVICE SEC_HEALTH.CORTEX_SEARCH_TEST.NOTES_SEARCH
  ON chunk_text
  ATTRIBUTES company, note_title
  WAREHOUSE = COMPUTE_WH
  TARGET_LAG = '1 day'
  AS SELECT chunk_id, company, note_title, chunk_text FROM SEC_HEALTH.CORTEX_SEARCH_TEST.NOTES_SAMPLE;
-- Result: AI function EMBED_TEXT_768 is not available for trial accounts.

CREATE OR REPLACE CORTEX SEARCH SERVICE SEC_HEALTH.CORTEX_SEARCH_TEST.NOTES_SEARCH
  ON chunk_text
  ATTRIBUTES company, note_title
  WAREHOUSE = COMPUTE_WH
  TARGET_LAG = '1 day'
  EMBEDDING_MODEL = 'snowflake-arctic-embed-l-v2.0'
  AS SELECT chunk_id, company, note_title, chunk_text FROM SEC_HEALTH.CORTEX_SEARCH_TEST.NOTES_SAMPLE;
-- Result: AI function EMBED_TEXT_1024 is not available for trial accounts.

-- The free alternative: keyword search with SEARCH() (no AI functions, no index needed).
SELECT company, note_title, LEFT(chunk_text, 80) AS excerpt
FROM SEC_HEALTH.CORTEX_SEARCH_TEST.NOTES_SAMPLE
WHERE SEARCH(chunk_text, 'covenant waiver lenders')
ORDER BY chunk_id;
-- Result: 1 row, Sample Co B / Debt ("The company was not in compliance with the leverage covenant ...").

DROP SCHEMA IF EXISTS SEC_HEALTH.CORTEX_SEARCH_TEST CASCADE;
-- Result: CORTEX_SEARCH_TEST successfully dropped.
