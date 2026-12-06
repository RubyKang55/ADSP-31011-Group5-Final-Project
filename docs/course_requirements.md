# Course requirements: where the project stands

This page maps the course requirements and the instructor's feedback to what the project delivers. Each row links to the page with the details.

## 1. Design changes after the proposal feedback

| Original proposal | Final design | Why |
|---|---|---|
| Cloud SQL as normalized staging | Spark (PySpark) at the front | 240.8M facts exceed what a row store handles well, and staging would be a second copy |
| Raw files, then Cloud SQL, then Snowflake | Lakehouse on one Cloud Storage bucket: Bronze, Silver, Silver Enriched, Gold, Platinum | Each layer has one job and its own checks |
| Snowflake loads data from staging | Snowflake reads Gold and Platinum in place (Delta Direct, Iceberg, no copy) | One pipeline, one copy |
| A 20–50 company pilot limits the load | Load all history; the pilot industry is a dashboard filter | The pilot limits the demo, not the ingestion |
| Mixed regions | Google Cloud us-central1 only | No cross-region transfer cost |
| Cloud SQL as the central control table | Manifest CSVs in the bucket track what is loaded | Same job without another database |

## 2. Requirements

| Requirement | Status | Where |
|---|---|---|
| Keep the business question and the industry filter | Met: the dashboard filters by industry group, industry level and quarter | [05](05_gold_platinum_snowflake_app.md) |
| Spark at the front, PySpark | Met for every layer, from Bronze to Platinum and the dashboard extract | [01](01_ingestion_bronze_live.md)–[05](05_gold_platinum_snowflake_app.md) |
| Databricks or open-source Spark on Dataproc | Met: Dataproc Serverless; the instructor confirmed Dataproc is acceptable | [01](01_ingestion_bronze_live.md) |
| All layers on the same Cloud Storage bucket | Met: Bronze, Silver, Silver Enriched, Gold, Platinum and serving on one bucket | [01](01_ingestion_bronze_live.md) |
| Google Cloud us-central1 | Met for the bucket, Dataproc, Cloud Run, Secret Manager and Snowflake (GCP_US_CENTRAL1) | [05](05_gold_platinum_snowflake_app.md) |
| Compute in zone us-central1-a | Not pinned: Dataproc Serverless chooses its own zone within us-central1 | [01](01_ingestion_bronze_live.md) |
| Process all of history, filter later | Met: all 71 quarters loaded; every company is scored | [05](05_gold_platinum_snowflake_app.md) |
| Sources land unchanged with a manifest (file, bytes, SHA-256, fetch time) | Met | [01](01_ingestion_bronze_live.md) |
| Bronze checks: rows = source lines; each manifest file loaded once | Met | [01](01_ingestion_bronze_live.md) |
| Idempotent reruns | Met: `replaceWhere` by partition, manifest skip, and publish jobs that never overwrite a version | [02](02_silver_fsds_edgar.md), [05](05_gold_platinum_snowflake_app.md) |
| EDGAR APIs and daily increments | Met: bulk files in Bronze, a live poller every 10 minutes and a scheduled daily load. Auto Loader is Databricks-only, so incremental loading is a Spark job over landed files | [01](01_ingestion_bronze_live.md), [04](04_live_filings_8k_summaries.md) |
| Snowflake reads Gold and Platinum with no copy | Met: 12 zero-copy Iceberg tables through Delta Direct; every row count equals Spark | [05](05_gold_platinum_snowflake_app.md) |
| EDA questions answered with real numbers on full history | Met | [data_quality_and_eda.md](data_quality_and_eda.md) |
| 20–50 pilot companies hand-checked | Met: 25 companies, 75 of 75 values match sec.gov | [05](05_gold_platinum_snowflake_app.md) |
| Showcase SQL queries | 4 queries in `snowflake/07_showcase_queries.sql`, run in Snowflake with results recorded | [05](05_gold_platinum_snowflake_app.md) |
| Deployment of dashboards (Docker, gcloud scripting) | Met: Streamlit on Cloud Run, built from a Dockerfile by a deploy script | [05](05_gold_platinum_snowflake_app.md) |
| Orchestration | Met: Cloud Scheduler and Cloud Workflows run the daily chain | [06](06_orchestration.md) |
| CI (GitHub Actions) | Met: every pull request runs the unit tests and the workflow check | [06](06_orchestration.md) |

## 3. Scale options from the proposal feedback

The feedback asked for at least one way to make the pipeline work at scale. All three were delivered.

| Option | Status |
|---|---|
| **A. Full history through PySpark** | Met: 240.8M Bronze facts processed, and ratios and health scores computed for every company; the industry is only an app filter |
| **B. Financial Statement and Notes data sets** | Met: 80 files and 887.9M Bronze rows, 411.1M audited numeric facts in Silver, and 14.2M note documents split into 41.5M chunks ([03](03_notes.md)) |
| **C. Live poller on EDGAR's latest-filings feed** | Met: the poller lands new filings every 10 minutes, and a scheduled daily load carries them through Silver to the dashboard; the instructor confirmed this design ([04](04_live_filings_8k_summaries.md)) |

## 4. Claude over MCP

| Tier | Status |
|---|---|
| **Core:** a semantic view over Gold and Platinum, used by Claude over MCP | Met. The semantic view `SEC_HEALTH_SV` and Snowflake's hosted MCP server exist; the trial account blocks the hosted query tools, so Claude uses local MCP servers that call the same read-only procedure ([07](07_claude_mcp_tools.md)) |
| **Stretch:** "why" questions answered from the Notes data | Proof of concept: Claude searches Amazon's Notes chunks and cites each filing. Cortex Search is not available on the trial account, so the search is keyword-based ([03](03_notes.md)) |
| **Extra:** recent 8-K events | Met: Claude searches recent 8-Ks with their AI summaries and sec.gov links ([07](07_claude_mcp_tools.md)) |
