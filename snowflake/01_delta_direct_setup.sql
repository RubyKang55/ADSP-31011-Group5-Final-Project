-- Snowflake reads Gold and Platinum Delta tables IN PLACE on our GCS bucket (no copy), as the professor's design asks.
-- Feature: Snowflake "Delta Direct" (Iceberg tables created from Delta files via an OBJECT_STORE catalog integration).
--
-- STATUS: RUN 2026-11-21/22 in account JAVQZEO/GF06439 (GCP_US_CENTRAL1). Every statement below worked as written.
-- SYSTEM$VERIFY_EXTERNAL_VOLUME returned "success": true after Ruby's read grant; all 12 Iceberg tables were created
-- and their row counts equal the Dataproc POST-WRITE ROWS exactly (see README_GOLD_PLATINUM.md section 6).
-- Column names stay lower case from the Delta files; unquoted identifiers resolve to them (e.g. is_publishable).
--
-- Prerequisites
--   * A Snowflake account on Google Cloud us-central1 (same region as the bucket: no egress cost).
--   * Gold v1 and Platinum v1 published (gold_01 / platinum_01 with --publish).
--   * Someone with bucket IAM rights (Ruby owns the project) grants Snowflake's GCS service account read access
--     (step 3). Read only: storage.buckets.get, storage.objects.get, storage.objects.list.
-- Cost: an XSMALL warehouse with AUTO_SUSPEND = 60 seconds; queries only run when the dashboard/Claude asks.

USE ROLE ACCOUNTADMIN;

-- 1. Warehouse, database and schemas -----------------------------------------------------------------------------
CREATE WAREHOUSE IF NOT EXISTS SEC_HEALTH_WH WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE COMMENT = 'Group 5 SEC Financial Health: marts, semantic view, dashboard, Claude MCP';
CREATE DATABASE IF NOT EXISTS SEC_HEALTH;
CREATE SCHEMA IF NOT EXISTS SEC_HEALTH.LAKE  COMMENT = 'Iceberg tables over the Gold/Platinum Delta files (zero copy)';
CREATE SCHEMA IF NOT EXISTS SEC_HEALTH.MARTS COMMENT = 'Analyst-facing views and the semantic view';

-- 2. External volume on the bucket (read only) -------------------------------------------------------------------
CREATE EXTERNAL VOLUME IF NOT EXISTS SEC_LAKE_VOL
  STORAGE_LOCATIONS = ((
    NAME = 'sec-lake-us-central1'
    STORAGE_PROVIDER = 'GCS'
    STORAGE_BASE_URL = 'gcs://sec-fin-lakehouse-g5-lake/lakehouse/'
  ))
  ALLOW_WRITES = FALSE;

-- 3. Find Snowflake's service account and give it READ access on the bucket ---------------------------------------
DESC EXTERNAL VOLUME SEC_LAKE_VOL;   -- copy STORAGE_GCP_SERVICE_ACCOUNT from the output
-- In Cloud Shell (project owner; read-only roles; replace <SA> with the value above):
--   gcloud storage buckets add-iam-policy-binding gs://sec-fin-lakehouse-g5-lake \
--       --member="serviceAccount:<SA>" --role="roles/storage.objectViewer"
--   gcloud storage buckets add-iam-policy-binding gs://sec-fin-lakehouse-g5-lake \
--       --member="serviceAccount:<SA>" --role="roles/storage.legacyBucketReader"
--   (objectViewer = objects.get/list; legacyBucketReader adds buckets.get, which Snowflake also checks.)
-- Group 5 account (2026-11-21): org JAVQZEO, account GF06439, region GCP_US_CENTRAL1,
--   <SA> = kjw160000@gcpuscentral1-1dfa.iam.gserviceaccount.com. Steps 1, 2 and 4 are done there; the grant is Ruby's.
SELECT SYSTEM$VERIFY_EXTERNAL_VOLUME('SEC_LAKE_VOL');   -- expect "success": true for read

-- 4. Catalog integration for Delta files in object storage --------------------------------------------------------
CREATE CATALOG INTEGRATION IF NOT EXISTS SEC_DELTA_CATALOG
  CATALOG_SOURCE = OBJECT_STORE
  TABLE_FORMAT = DELTA
  ENABLED = TRUE;

-- 5. One Iceberg table per Delta table (BASE_LOCATION is relative to the volume's base URL) ------------------------
USE SCHEMA SEC_HEALTH.LAKE;
CREATE ICEBERG TABLE IF NOT EXISTS GOLD_DIM_COMPANY        CATALOG = 'SEC_DELTA_CATALOG' EXTERNAL_VOLUME = 'SEC_LAKE_VOL' BASE_LOCATION = 'gold/v1/dim_company/';
CREATE ICEBERG TABLE IF NOT EXISTS GOLD_DIM_INDUSTRY       CATALOG = 'SEC_DELTA_CATALOG' EXTERNAL_VOLUME = 'SEC_LAKE_VOL' BASE_LOCATION = 'gold/v1/dim_industry/';
CREATE ICEBERG TABLE IF NOT EXISTS GOLD_DIM_METRIC         CATALOG = 'SEC_DELTA_CATALOG' EXTERNAL_VOLUME = 'SEC_LAKE_VOL' BASE_LOCATION = 'gold/v1/dim_metric/';
CREATE ICEBERG TABLE IF NOT EXISTS GOLD_DIM_FISCAL_PERIOD  CATALOG = 'SEC_DELTA_CATALOG' EXTERNAL_VOLUME = 'SEC_LAKE_VOL' BASE_LOCATION = 'gold/v1/dim_fiscal_period/';
CREATE ICEBERG TABLE IF NOT EXISTS GOLD_DIM_DATE           CATALOG = 'SEC_DELTA_CATALOG' EXTERNAL_VOLUME = 'SEC_LAKE_VOL' BASE_LOCATION = 'gold/v1/dim_date/';
CREATE ICEBERG TABLE IF NOT EXISTS GOLD_DIM_FILING         CATALOG = 'SEC_DELTA_CATALOG' EXTERNAL_VOLUME = 'SEC_LAKE_VOL' BASE_LOCATION = 'gold/v1/dim_filing/';
CREATE ICEBERG TABLE IF NOT EXISTS GOLD_FACT_FINANCIAL     CATALOG = 'SEC_DELTA_CATALOG' EXTERNAL_VOLUME = 'SEC_LAKE_VOL' BASE_LOCATION = 'gold/v1/fact_financial/';
CREATE ICEBERG TABLE IF NOT EXISTS PLAT_COMPANY_QUARTER_FINANCIALS CATALOG = 'SEC_DELTA_CATALOG' EXTERNAL_VOLUME = 'SEC_LAKE_VOL' BASE_LOCATION = 'platinum/v1/company_quarter_financials/';
CREATE ICEBERG TABLE IF NOT EXISTS PLAT_COMPANY_QUARTER_HEALTH     CATALOG = 'SEC_DELTA_CATALOG' EXTERNAL_VOLUME = 'SEC_LAKE_VOL' BASE_LOCATION = 'platinum/v1/company_quarter_health/';
CREATE ICEBERG TABLE IF NOT EXISTS PLAT_PEER_RANK                  CATALOG = 'SEC_DELTA_CATALOG' EXTERNAL_VOLUME = 'SEC_LAKE_VOL' BASE_LOCATION = 'platinum/v1/peer_rank/';
CREATE ICEBERG TABLE IF NOT EXISTS PLAT_INDUSTRY_BENCHMARK         CATALOG = 'SEC_DELTA_CATALOG' EXTERNAL_VOLUME = 'SEC_LAKE_VOL' BASE_LOCATION = 'platinum/v1/industry_benchmark/';
CREATE ICEBERG TABLE IF NOT EXISTS PLAT_METRIC_CATALOG             CATALOG = 'SEC_DELTA_CATALOG' EXTERNAL_VOLUME = 'SEC_LAKE_VOL' BASE_LOCATION = 'platinum/v1/metric_catalog/';

-- 6. Prove the numbers: row counts must equal the POST-WRITE ROWS printed by gold_01 and platinum_01 ---------------
SELECT 'GOLD_FACT_FINANCIAL' t, COUNT(*) n, COUNT_IF(IS_PUBLISHABLE) publishable FROM GOLD_FACT_FINANCIAL   -- expect 2,368,173 / 2,064,441
UNION ALL SELECT 'GOLD_DIM_COMPANY', COUNT(*), COUNT_IF(IS_CURRENT) FROM GOLD_DIM_COMPANY                     -- expect 28,350 versions
UNION ALL SELECT 'GOLD_DIM_FILING', COUNT(*), NULL FROM GOLD_DIM_FILING                                       -- expect 440,233
UNION ALL SELECT 'PLAT_COMPANY_QUARTER_HEALTH', COUNT(*), COUNT(HEALTH_SCORE) FROM PLAT_COMPANY_QUARTER_HEALTH;
-- Per-metric sums must equal Silver exactly (same check gold_01 runs in Spark):
SELECT METRIC, COUNT(METRIC_VALUE) n, SUM(METRIC_VALUE) total FROM GOLD_FACT_FINANCIAL GROUP BY METRIC ORDER BY METRIC;
