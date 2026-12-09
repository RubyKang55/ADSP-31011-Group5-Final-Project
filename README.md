<h1 align="center">SEC Financial Health Monitor</h1>

<p align="center">
<b>1.1 billion rows of SEC filing data turned into a peer-relative health score for U.S. public companies, with new filings picked up every 10 minutes.</b>
</p>

<p align="center">
<a href="https://github.com/RubyKang55/ADSP-31011-Group5-Final-Project/actions/workflows/ci.yml"><img src="https://github.com/RubyKang55/ADSP-31011-Group5-Final-Project/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
<img src="https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white" alt="Python">
<img src="https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white" alt="PySpark">
<img src="https://img.shields.io/badge/Delta%20Lake-3.2-00ADD4?logo=delta&logoColor=white" alt="Delta Lake">
<img src="https://img.shields.io/badge/Google%20Cloud-Dataproc%20%C2%B7%20Cloud%20Run%20%C2%B7%20Workflows-4285F4?logo=googlecloud&logoColor=white" alt="Google Cloud">
<img src="https://img.shields.io/badge/Snowflake-Iceberg%20%C2%B7%20Cortex%20Analyst-29B5E8?logo=snowflake&logoColor=white" alt="Snowflake">
<img src="https://img.shields.io/badge/Streamlit-dashboard-FF4B4B?logo=streamlit&logoColor=white" alt="Streamlit">
<img src="https://img.shields.io/badge/DuckDB-serving-FFF000?logo=duckdb&logoColor=black" alt="DuckDB">
<img src="https://img.shields.io/badge/Claude-MCP%20%C2%B7%20Haiku-D97757?logo=anthropic&logoColor=white" alt="Claude">
</p>

<p align="center">
<a href="https://sec-dashboard-256490951476.us-central1.run.app"><b>Open the live dashboard →</b></a> (UChicago Google login required)
<br/><a href="https://github.com/RubyKang55/ADSP-31011-Group5-Final-Project/releases/tag/final-submission"><b>Watch the presentation recording →</b></a> (MP4 on the Releases page)
</p>

**Team:** Ruby Kang · Gain Lee · Michaela Kasparcova · Ellena Ko
**Course:** ADSP 31011 Cloud Native Data Engineering, University of Chicago

---

## Project Overview

**Problem:** Which public companies are getting financially stronger or weaker over time, and how do they compare with peers in the same industry? The answer is buried in more than a billion rows of SEC filings that repeat, revise and contradict each other.

**Solution:** An end-to-end lakehouse on Google Cloud that ingests every SEC financial filing since 2009, cleans and standardizes it, scores each company against its industry peers every quarter, and serves the results through a dashboard, Snowflake and Claude. The data comes from:

- **240.8M financial facts** from 71 quarterly SEC Financial Statement Data Sets (2009–2026)
- **887.9M rows** from 80 SEC Financial Statement and Notes data sets, including note text, refined into 411.1M audited numeric facts and 14.2M note documents split into 41.5M searchable chunks
- **EDGAR Company Facts and Submissions** for every filer (126.8M facts, 27.4M filings)
- **A live feed** of new 10-K, 10-Q and 8-K filings, polled every 10 minutes on weekdays

Everything is computed for all companies. The industry is a filter in the app, never a limit on what gets loaded.

---

## Key Findings

<table>
<tr>
<td width="33%" valign="top">
<h3>Data quality</h3>
<b>48%</b> of reported facts repeat figures from earlier filings, and <b>3.4%</b> of filings are later amended.<br><br>
That is why Silver keeps one value per fact and lets the latest filing win. After cleaning, <b>75 of 75</b> values checked by hand matched sec.gov exactly.
</td>
<td width="33%" valign="top">
<h3>Industry trends (CY2025 Q4)</h3>
<b>2,071</b> companies scored, with 33 industry groups of 10+ companies. <b>14%</b> improved over the year and <b>14%</b> declined.<br><br>
<b>Chemicals and Allied Products</b> had the most improving companies (38 of 316), ahead of Business Services (33).
</td>
<td width="33%" valign="top">
<h3>Early warning</h3>
<b>217</b> companies saw their health score fall in each of at least 3 quarters in a row.<br><br>
<b>10</b> of them also filed a serious 8-K in the last 90 days (bankruptcy, cybersecurity incident, delisting notice or non-reliance on earlier financials).
</td>
</tr>
</table>

---

## Architecture

```mermaid
flowchart LR
    subgraph SRC["SEC sources"]
        FSDS["Financial Statement<br/>Data Sets (71 qtrs)"]
        NOTES["Financial Statement<br/>and Notes (80 files)"]
        EDGAR["EDGAR Company Facts<br/>and Submissions"]
        FEED["XBRL filings feed<br/>(every 10 min)"]
    end

    subgraph LAKE["Delta lakehouse on Cloud Storage (us-central1)"]
        B["Bronze<br/>as delivered"] --> S["Silver<br/>typed, one row per fact"]
        S --> SE["Silver Enriched<br/>quarterly metrics,<br/>company history"]
        SE --> G["Gold<br/>star schema"]
        G --> P["Platinum<br/>ratios, peers,<br/>health score"]
    end

    FSDS --> B
    NOTES --> B
    EDGAR --> B
    FEED --> POLL["Cloud Run poller"] --> B
    P --> X["Dashboard extract"] --> APP["Streamlit dashboard<br/>(Cloud Run)"]
    S --> SUM["8-K summaries<br/>(Claude Haiku)"] --> X
    P --> SF["Snowflake<br/>zero-copy Iceberg,<br/>marts, semantic view"]
    SF --> ASK["Ask a question<br/>(Cortex Analyst)"]
    SF --> MCP["Claude over MCP"]
```

| Layer | Job | Checks that must pass before anything is written |
|---|---|---|
| **Land** | Download SEC files unchanged, with a manifest (file, bytes, SHA-256, fetch time) | Every file matches its manifest row |
| **Bronze** | Load each file as delivered, all text, plus lineage columns | Rows loaded = lines in the source file; every manifest file loaded exactly once |
| **Silver** | Real types, one row per fact, latest filing wins, consolidated facts only | Unique keys; no superseded filing used; row counts reconcile |
| **Silver Enriched** | Fiscal calendar, discrete quarters, company history (SCD2), EDGAR cross-checks | Every fact finds one company version; direct quarters vs year-to-date differences reconciled |
| **Gold** | Star schema with surrogate keys | Counts and per-metric sums equal Silver; every foreign key resolves |
| **Platinum** | 14 ratios, peer percentiles, five pillar scores, health score | Scores within 0–100; bands match scores; peer ranks complete |
| **Snowflake** | Reads Gold and Platinum in place (Delta Direct, no copy) | Every table's row count equals the Spark count |

**Data flow**

1. **Ingest:** shell scripts and a Cloud Run poller land SEC files in Cloud Storage, following SEC fair-access rules.
2. **Process:** PySpark on Dataproc Serverless builds Bronze → Silver → Silver Enriched → Gold → Platinum as Delta tables.
3. **Serve:** a small Parquet extract feeds the Streamlit dashboard; Snowflake reads Gold and Platinum with zero copy.
4. **Analyze:** a semantic view gives Cortex Analyst and Claude one definition per metric.
5. **Automate:** Cloud Scheduler and Cloud Workflows refresh the live data every morning, Tuesday to Saturday.

### Design decisions

| Decision | Why |
|---|---|
| **Spark at the front**, not a relational staging database | 240.8M facts are too many for a row store, and staging would add a second copy of the data |
| **Open-source PySpark on Dataproc Serverless**, not Databricks | Same Spark and Delta Lake, with no trial limit and pay-per-use compute |
| **One Cloud Storage bucket for every layer** | Each layer has one job and its own checks, and nothing is copied between systems |
| **Snowflake reads Gold and Platinum in place** (Delta Direct, Iceberg) | One pipeline and one copy of the data; Snowflake adds SQL, marts and Cortex Analyst on top |
| **Load all history, filter later** | The pilot industry is a dashboard filter, not a limit on ingestion |
| **One region (us-central1)** | No cross-region transfer cost |
| **Health score uses validated quarterly data only** | Live filings appear in the filings views but do not change the score until they pass the same quarterly rules |

---

## Features

### Dashboard

<p align="center"><img src="docs/images/industry_overview.png" alt="Industry overview" width="90%"></p>

The app opens on industries, because the question compares companies with their peers. From the industry ranking you can open an industry, then any company in it.

| Page | What it shows |
|---|---|
| **Industry overview** | Industries ranked by median health score, share improving and declining, and a "Can you trust these numbers?" panel |
| **Industry page** | Biggest movers, pillar heatmap, score distribution, industry trends since 2009 |
| **Company profile** | Health score and trend, plain-English summary, key financials, peer comparison, recent SEC filings |
| **Watchlist** | Companies whose score fell 3+ quarters in a row, with serious recent 8-Ks first |
| **Compare companies** | Up to 5 companies on one measure over time |
| **SEC filings feed** | Recent filings by industry, filings needing attention, live-feed badge, AI summaries of 8-Ks |
| **Ask a question** | Plain-English questions answered by Snowflake Cortex Analyst on the semantic view |
| **Methodology** | Lineage, score formula, data rules, checks and limits |

<p align="center"><img src="docs/images/company_profile.png" alt="Company profile" width="90%"></p>

<p align="center"><img src="docs/images/watchlist.png" alt="Watchlist" width="90%"></p>

### Standardized metrics

Silver Enriched maps 10 US-GAAP tags to **8 metrics**: revenue, net income, operating income, operating cash flow, capital expenditures, total assets, total liabilities and stockholders' equity. The final table has one row per company, fiscal quarter and metric (**2.37M rows**).

Each row keeps two values on purpose:

- `metric_value` is the value that passed every quality rule (**2.06M rows**). It is NULL when a value is held for review.
- `proposed_candidate_value` keeps the selected value even when it is held for review, so nothing is hidden.

The dashboard, Gold and Platinum use only `metric_value`. Details: [docs/02_silver_fsds_edgar.md](docs/02_silver_fsds_edgar.md).

### How the health score works

Each company is scored every quarter against companies in the same industry group and calendar quarter:

- **Five pillars:** profitability, cash generation, growth, solvency and earnings quality, each built from peer percentiles of 1–3 ratios.
- **Health score (0–100):** the average of the available pillars (at least 3 of 5 needed). 50 is the middle of the peer group.
- **Bands:** Strong ≥ 65, Moderate 35–65, Weak < 35.
- **Trend:** Improving or Declining when the score moved by 10+ points versus a year earlier.

A falling score is a reason to look closer, not a verdict.

**Serious 8-K flag:** an 8-K is flagged when it lists Item 1.03 (bankruptcy), 1.05 (cybersecurity incident), 3.01 (delisting notice) or 4.02 (non-reliance on earlier financial statements). The dashboard shows the flag only for filings from the last 90 days, because most flagged filings are years old. A delisting notice that comes with a completed acquisition is labeled "Acquisition completed" instead of being flagged.

### Does the health score work? (validation)

We checked whether a low score is followed by real trouble. For every company scored in CY2024 Q4, we looked for a serious 8-K (bankruptcy, cybersecurity incident, delisting notice or non-reliance on earlier financials; buyouts excluded) filed in the following 12 months (April 2025 to March 2026, so the score was known before the events). The 8-Ks come from the full filing history in the EDGAR submissions data, not only the newest filings.

| Band (CY2024 Q4) | Companies | With a serious 8-K | Rate |
|---|---:|---:|---:|
| Weak | 405 | 81 | **20.0%** |
| Moderate | 1,339 | 145 | 10.8% |
| Strong | 443 | 11 | **2.5%** |

Weak companies were about **8 times** as likely as Strong ones to file a serious 8-K the following year. By score decile, the rate falls from 21.9% in the lowest tenth to 1.8–3.2% in the top two. The more recent window (CY2025 Q4 scores, 8-Ks since April 2026) shows the same pattern: 23.0% for Weak against 3.1% for Strong.

This shows the score ranks companies in the right order; it is a check, not a prediction model. Delisting notices are partly triggered by a low share price, so part of the link is expected. Query and full results: [code/queries_health_validation.py](code/queries_health_validation.py).

### Snowflake

Snowflake reads Gold and Platinum straight from the Delta files in Cloud Storage, with no copy:

- **12 zero-copy Iceberg tables** whose row counts equal the Spark tables
- **4 marts:** companies, quarterly health, financial facts with sec.gov links, and industry benchmarks
- **Semantic view `SEC_HEALTH_SV`** with one definition per metric, used by Cortex Analyst and Claude
- **Showcase SQL queries** ([snowflake/07_showcase_queries.sql](snowflake/07_showcase_queries.sql)): an industry scoreboard, the watchlist (gaps-and-islands, which returns the same 217 companies as the dashboard), a data profile of the Gold fact table, and a point-in-time SCD2 join that finds 2,116 companies whose values were filed under an older industry code
- **Spark SQL showcase queries** on Dataproc: [`code/queries_live_filings.py`](code/queries_live_filings.py) (live filings feed) and [`code/queries_silver_enriched.py`](code/queries_silver_enriched.py) (Silver Enriched value quality by metric and calculation method)

### AI features

| Feature | What it does | Limit |
|---|---|---|
| **8-K summaries** | A Cloud Run job asks Claude (Haiku) for a 2–3 sentence summary of each new 8-K. Summaries are labeled "AI-generated" next to the sec.gov link. About $0.0003 per filing | Reads the main filing document only. For earnings 8-Ks it says results were released, not what they were (those are in Exhibit 99.1) |
| **Claude over MCP: financial health** | A local MCP server lets Claude Desktop ask Cortex Analyst for SQL on the semantic view, then run it with a read-only role | Runs on the presenter's laptop with a personal read-only token |
| **Claude over MCP: recent 8-Ks** | `search_8k_filings` finds recent 8-Ks by company, keyword, event category or flag, with the AI summary and sec.gov link (26,800 8-Ks from 12,914 companies) | Local file, refreshed by hand |
| **Claude over MCP: Notes search** (proof of concept) | `search_sec_notes` searches 7,280 excerpts from Amazon's SEC filing notes (70 filings, 2009–2026) and cites each filing | One company, keyword search; extending to all companies is a next step |
| **Ask a question** | Snowflake Cortex Analyst turns a plain-English question into SQL on the semantic view and shows the answer and the SQL | Runs on the hosted dashboard through a read-only Snowflake service user; its access token has to be renewed every 30 days |

---

## Data Quality

Every Spark job runs its checks before writing and exits with an error if any check fails, so a broken run never replaces good data.

| Check | Result |
|---|---|
| Bronze rows = source file lines, every quarter | Passed for all 71 FSDS quarters and all 80 Notes files |
| Balance sheet identity (assets = liabilities + equity, within 1%) | 99.93% of 850,556 balance sheets pass |
| Duplicate facts resolved in Silver | 47.9M repeated rows collapsed to one value per fact |
| Notes numeric facts, Bronze vs Silver | Full audit passed: 411,097,501 rows in both, 0 parse or join errors |
| Gold vs Silver | Same 2,368,173 rows, identical per-metric sums |
| Snowflake vs Spark | Every table's row count is equal |
| Hand check against sec.gov | **75 of 75** values match (revenue, net income, total assets for the 25 largest software companies) |
| Unit tests on every pull request | GitHub Actions runs the test suite and validates the workflow file |

**EDA at a glance:** thin coverage before 2011, the share of values withheld for review by metric (cash flow most, balance sheet least), and extreme note-length outliers.

![EDA: coverage, missing values and outliers](docs/images/1796846847738_image.png)

Full EDA results and data quirks: [docs/data_quality_and_eda.md](docs/data_quality_and_eda.md).

---

## Getting Started

### Run the dashboard on your laptop (no cloud access needed)

```bash
git clone https://github.com/RubyKang55/ADSP-31011-Group5-Final-Project.git
cd ADSP-31011-Group5-Final-Project

pip install -r app/requirements.txt
python app/make_demo_data.py        # fictional sample companies, for trying the app
streamlit run app/streamlit_app.py
```

The app shows a "Sample data" banner while it uses the fictional set.

### Run the pipeline

The pipeline runs in Google Cloud Shell against project `sec-fin-lakehouse-g5`. Every Spark job is submitted the same way and is read-only unless a write flag is given:

```bash
bash code/submit_batch.sh <script>.py [--check-only | --write flags]
```

| Step | Guide |
|---|---|
| Land SEC files, Bronze, live poller | [docs/01_ingestion_bronze_live.md](docs/01_ingestion_bronze_live.md) |
| Silver and Silver Enriched (FSDS, EDGAR) | [docs/02_silver_fsds_edgar.md](docs/02_silver_fsds_edgar.md) |
| Notes Silver and Silver Enriched | [docs/03_notes.md](docs/03_notes.md) |
| Live filings, recent filings table, 8-K summaries | [docs/04_live_filings_8k_summaries.md](docs/04_live_filings_8k_summaries.md) |
| Gold, Platinum, Snowflake, dashboard | [docs/05_gold_platinum_snowflake_app.md](docs/05_gold_platinum_snowflake_app.md) |
| Daily workflow | [docs/06_orchestration.md](docs/06_orchestration.md) |
| Claude MCP servers | [docs/07_claude_mcp_tools.md](docs/07_claude_mcp_tools.md) |
| Data quality, EDA and data quirks | [docs/data_quality_and_eda.md](docs/data_quality_and_eda.md) |
| Data model (ERD) | [docs/ERD.md](docs/ERD.md) |

---

## Daily Automation

| What | When (America/Chicago) | How |
|---|---|---|
| **Live poller** | Every 10 minutes, 5 AM–9 PM, Mon–Fri | Cloud Run job lands each new 10-K, 10-Q and 8-K from the SEC feed |
| **Morning workflow** | 4:00 AM, Tue–Sat, about 45 minutes | Cloud Workflows runs six steps in order, each only if the previous one passed |

Morning workflow steps: live Bronze → live Silver → recent filings → industry and event labels → 8-K summaries → dashboard extract.

Each run writes a log to Cloud Storage. Only one Spark batch fits the project's CPU quota, so no other batch should run between 4:00 and 5:30 AM.

---

## Security

- **No key files:** Spark jobs, the poller, the summary job and the dashboard each run as their own service account, with no downloaded keys.
- **Least privilege:** each service account gets only what its job needs (for example, the dashboard can only read the bucket, and the scheduler can only start its own job).
- **Secrets in Secret Manager:** the SEC contact email and the Claude API key are stored in Secret Manager in us-central1, never in code.
- **Read-only Snowflake access:** the dashboard and Claude use the role `SEC_HEALTH_ANALYST`, which can only run SELECT on the marts and the semantic view. Snowflake itself has read-only access to the bucket.
- **Dashboard sign-in:** the hosted dashboard sits behind Identity-Aware Proxy and accepts UChicago Google accounts only.
- **Nothing sensitive in Git:** tokens and local data files are git-ignored, and every pull request runs CI.

---

## Project Structure

```
ADSP-31011-Group5-Final-Project/
├── README.md                  # this page
├── ADSP31011_Group5_Final_Presentation.pptx  # final presentation slides
├── code/                      # pipeline scripts (Spark jobs, poller, 8-K summaries)
│   ├── 00–06_*.sh             # Cloud setup, SEC downloads, live-feed checks
│   ├── bronze_*.py            # Bronze loads (FSDS, EDGAR, Notes, live)
│   ├── silver_*.py            # Silver (FSDS, EDGAR, Notes, live, recent filings)
│   ├── enriched_*.py          # Silver Enriched steps 01–10
│   ├── gold_01_*.py           # Gold star schema
│   ├── platinum_01_*.py       # ratios, peers, health score
│   ├── serving_01_*.py        # dashboard extract
│   ├── queries_*.py           # showcase Spark SQL queries (read-only)
│   ├── live_poller.py         # SEC feed poller (Cloud Run)
│   ├── summarize_8k.py        # 8-K summaries with Claude (Cloud Run)
│   └── submit_batch.sh        # submit any Spark job to Dataproc Serverless
├── app/                       # Streamlit dashboard and its Cloud Run image
├── snowflake/                 # zero-copy tables, marts, semantic view, MCP, showcase queries
├── mcp_local/                 # local MCP servers for Claude Desktop
├── orchestration/             # daily Cloud Workflows definition and its checker
├── tests/                     # unit tests (run by GitHub Actions)
├── docs/                      # detailed guides, ERD, data quality, screenshots
└── .github/workflows/ci.yml   # CI
```

---

## Skills Demonstrated

**Data engineering:** medallion lakehouse on Delta Lake · PySpark at billion-row scale · idempotent, check-before-write jobs · SCD2 company history · star-schema modeling · zero-copy sharing to Snowflake (Iceberg) · incremental live ingestion

**Cloud and operations:** Dataproc Serverless · Cloud Run jobs and services · Cloud Scheduler and Cloud Workflows · Secret Manager · Identity-Aware Proxy · least-privilege service accounts · GitHub Actions CI

**Analytics and AI:** peer-percentile scoring · EDA on SEC data quirks · semantic view for Cortex Analyst · Claude over MCP · LLM summaries with cost tracking

## Use Cases

- **Credit and equity analysts:** spot companies weakening relative to their industry before it shows up in headlines.
- **Investors and researchers:** compare a company with its peers over 15+ years of consistent data.
- **Risk teams:** watch for serious 8-K events (bankruptcy, cyber incidents, delisting notices) on companies already declining.

---

## Limitations and Next Steps

- **Coverage:** SEC data starts in 2009 Q2 and few companies are scored before 2011, so peer comparisons are most reliable from 2011 on. The latest quarter end in the scored data is 2026-07-31.
- **Revenue ratios** are rarer than balance-sheet ratios, because companies report revenue under many different tags.
- **Live filings** feed the "Recent SEC filings" views but not the health score, which uses only the validated quarterly data sets.
- **Snowflake trial:** the trial account blocks query tools on Snowflake's hosted MCP server and Cortex Search, so Claude uses local MCP servers instead.
- **8-K summaries** of earnings releases say results were released, not what they were. Reading Exhibit 99.1 is a next step.
- **Notes search** covers one company. Extending it to all companies is a next step.
- **Poller:** about 1% of runs hit an SEC rate limit; the next run recovers, and no filings have been lost.

---

## Team

| Name | Role |
|---|---|
| **Ruby Kang** | Ingestion and Bronze, live EDGAR poller, live Silver and recent filings, 8-K summaries |
| **Gain Lee** | Silver and Silver Enriched (FSDS, EDGAR, Notes), Notes search proof of concept |
| **Michaela Kasparcova** | Gold, Platinum, Snowflake, dashboard, local Claude MCP server |
| **Ellena Ko** | Daily workflow orchestration, CI, 8-K MCP tool, Claude demo |

## Data Sources

All data is free and public from the SEC:

- SEC Financial Statement Data Sets (quarterly, 2009–2026)
- SEC Financial Statement and Notes Data Sets (quarterly and monthly)
- SEC EDGAR bulk data: Company Facts, Submissions and company tickers
- SEC XBRL filings feed (`https://www.sec.gov/Archives/edgar/usgaap.rss.xml`)

Download URLs and fair-access rules are in [docs/01_ingestion_bronze_live.md](docs/01_ingestion_bronze_live.md).

The data itself is not stored in this repo or the submission zip; the pipeline downloads it from the SEC into Cloud Storage (`code/01_download_fsds.sh`, `code/03_download_edgar.sh`).

## Acknowledgments

- The U.S. Securities and Exchange Commission for free public access to EDGAR data.

---

<sub>Student project, not affiliated with the U.S. Securities and Exchange Commission. Scores are relative to industry peers and are not investment advice. AI-generated summaries may contain errors; always check the linked SEC filing.</sub>
