# Gold, Platinum, Snowflake and the dashboard (Misa's part)

**Silver Enriched → Gold star schema → Platinum ratios, peers and health score → Snowflake marts + semantic view → Streamlit**

This README covers Misa's part of the pipeline: everything after Gain's `final_silver_enriched_v1`. It follows the
conventions of Gain's `README_SILVER_PIPELINE.md` and Ruby's `README_SILVER_LIVE.md`: Delta tables on the same
bucket, PySpark on Dataproc Serverless through `code/submit_batch.sh`, a read-only preflight by default, writes only
behind an explicit flag plus a scope confirmation, never overwriting a published path, and hard checks that stop the
job before anything is written.

> **Status (2026-11-20):** code, a dashboard draft (on fictional sample data) and 16 unit tests are written; all 16
> tests pass locally (Spark 3.5.3, Python 3.11, made-up data).
> **Nothing has been run on Dataproc or Snowflake yet**, so no real Gold/Platinum numbers exist. The numbers quoted
> below are Gain's published Silver checkpoints that the Gold job must reproduce, not Gold results.

## 1. What this part answers

The project question: *which public companies are improving or declining financially over time, and how do they
compare with peers in the same industry?* Platinum gives every company, every quarter, a **health score (0–100)
relative to its industry peers**, five pillar scores that explain it, and an **Improving / Steady / Declining** label
versus a year earlier. Following the professor's feedback, everything is computed for **all companies**; the industry
is a dashboard filter, never a load limit.

## 2. Pipeline at a glance

```text
silver_enriched/final_silver_enriched_v1  (Gain; 2,368,173 rows, one per company x FY x FQ x metric)
silver_enriched/company_history_scd2_v1   (Gain; 28,350 observed company versions)
silver_enriched/company_filing_links_v1   (Gain; 440,233 FSDS filings linked to EDGAR)
config/metric_map.csv                     (8 metrics, 10 US-GAAP tags)
silver/edgar/submissions_extra/.../company, silver/edgar/recent_filing   (Ruby; SIC descriptions, names, tickers)
        |
        |  code/gold_01_build_star_schema.py
        v
gold/v1/  dim_company (SCD2) · dim_industry · dim_metric · dim_fiscal_period · dim_date · dim_filing · fact_financial
        |
        |  code/platinum_01_financial_health.py
        v
platinum/v1/  company_quarter_financials · company_quarter_health · peer_rank · industry_benchmark · metric_catalog
        |                                              |
        |  code/serving_01_app_extract.py              |  snowflake/01-03 (zero copy: Iceberg over the Delta files)
        v                                              v
serving/app_v1/*.parquet  ->  app/ (Streamlit)    SEC_HEALTH.LAKE -> SEC_HEALTH.MARTS -> SEC_HEALTH_SV (semantic view)
```

All paths are under `gs://sec-fin-lakehouse-g5-lake/lakehouse/`.

## 3. Gold: star schema (`code/gold_01_build_star_schema.py`)

OLTP → OLAP: Gain's normalized, long Silver table becomes a dimensional model with surrogate keys and SCD2 company
history, as the professor's deck asks.

| Table | Grain | Key columns | Built from |
|---|---|---|---|
| `fact_financial` | company × fiscal year × fiscal quarter × metric (**same grain and row count as Silver**) | `company_sk`, `industry_sk`, `metric_sk`, `fiscal_period_sk`, `period_end_date_sk`, `filing_sk`; measures `metric_value`, `proposed_candidate_value`, `is_publishable`, `value_tier` | `final_silver_enriched_v1` |
| `dim_company` | one row per observed company version (SCD2) | `company_sk`; `cik`, `valid_from`, `valid_to`, `is_current`, as-of `company_name_observed` and `sic_code`; type-1 current `display_name`, `ticker`, `current_sic_code` | `company_history_scd2_v1` + Ruby's `recent_filing` |
| `dim_industry` | one row per 4-digit SIC (+ an Unclassified row, key −1) | `industry_sk`; SEC description, 2-digit major group, SIC division | company history + Ruby's `submissions_extra/.../company` |
| `dim_metric` | the 8 metrics | `metric_sk` 1–8; statement, flow/instant, mapped XBRL tags | `config/metric_map.csv` |
| `dim_fiscal_period` | fiscal year × quarter | `fiscal_period_sk` = FY×10+FQ | Silver |
| `dim_date` | calendar day 2000–2027 | `date_sk` = yyyymmdd; aligned calendar quarter | generated |
| `dim_filing` | one row per (cik, accession) FSDS filing | `filing_sk`; form, amendment flag, dates, EDGAR link status, `sec_filing_url` | `company_filing_links_v1` |

**Rules**
- **Every Silver value is kept unchanged**, including review rows (`metric_value` NULL). Gold never fills a NULL from
  `proposed_candidate_value` and never uses `gold_approved` (always False in Silver; see Gain's README 5.1).
  `value_tier` = `provisional_reported`, `provisional_ytd_derived` or `withheld_for_review`.
- **As-of company version:** `company_sk` is the version Gain attached to the row (`valid_from_observed`), so the
  name and SIC at the time are exactly Silver Enriched's choice. Intervals are first-observed filing times, not legal
  effective dates (Gain's `history_semantics`).
- **Surrogate keys** are deterministic `xxhash64` hashes of the natural key, so a rebuild gives identical keys;
  uniqueness of every key is checked (this also catches hash collisions).
- **Aligned calendar quarter** = quarter of (period end − 7 days), so 52/53-week years line up (a quarter ending
  2024-10-03 is calendar Q3 2024). Used only to line up peers.
- **SIC labels:** descriptions are the SEC's own (from the raw submissions JSON). Major-group and division names come
  from the 1987 SIC manual structure, written into the script; check a few against the SEC/OSHA list.
- The single row Silver flags with an ancient date gets `period_end_date_sk = −1` (unknown) instead of a 1900 date.

**Checks** (job exits with an error, nothing written, if any fails): input counts equal Gain's published checkpoints
(2,368,173 rows and keys; 2,064,441 publishable; 28,350 history versions; 440,233 filing links); metric map = Silver
metrics = Gold metrics; every dimension key unique; fact rows, publishable rows, withheld rows, per-status counts and
**per-metric value sums equal Silver exactly**; every foreign key resolves; each fact's company version contains its
`history_asof_at`; Company Facts match counts carried through (2,187,692 exact, 175,041 near-date).

## 4. Platinum: ratios, peers and the health score (`code/platinum_01_financial_health.py`)

| Table | Grain | What is in it |
|---|---|---|
| `company_quarter_financials` | cik × fiscal year × fiscal quarter | the 8 metrics side by side, TTM flows, year-ago values, 14 ratios, data-quality flags |
| `company_quarter_health` | cik × aligned calendar quarter | peer level/group/count, 5 pillar scores, health score, band, 1q/4q change, trend label, main driver, ratios and percentiles |
| `peer_rank` | cik × quarter × ratio | value, peer percentile, rank (1 = best), peer median and quartiles |
| `industry_benchmark` | peer level × group × quarter × ratio | n, p10, p25, median, p75, p90, mean |
| `metric_catalog` | one row per metric / ratio / score | formula, direction, unit, caveats (one definition for the app, Snowflake and Claude) |

**Rules**
- Only **publishable** values (`is_publishable`). **TTM** = 4 consecutive publishable fiscal quarters whose period
  ends are 240–310 days apart. **Year-ago** = exactly 4 fiscal quarters earlier, 340–390 days apart.
- A ratio is NULL when its denominator is missing, zero or negative. Ratios are never capped; percentiles are rank
  based, so outliers cannot distort comparisons.
- Capital expenditures are taken as a magnitude (`|capex|`); the mapped tag `PaymentsToAcquirePropertyPlantAndEquipment`
  is a positive outflow, and the metric map's review note asks to clarify the sign.
- **Peers:** same aligned calendar quarter and the company's *current* SEC industry. Level = 2-digit SIC group if it
  has ≥ 8 scored companies that quarter, else SIC division, else all companies. Level and peer count are on every row.
- **Pillars** (each the mean of direction-adjusted peer percentiles × 100): profitability (net margin, operating
  margin, ROA), cash generation (OCF margin, FCF margin), growth (TTM revenue growth), solvency (liabilities/assets ↓,
  OCF/liabilities), earnings quality (accruals ratio ↓). **Health score** = mean of available pillars, needs ≥ 3 of 5.
  **Bands:** Strong ≥ 65, Moderate 35–65, Weak < 35. **Trend:** vs 4 aligned quarters earlier, ±10 points.
- Not possible with the 8 Silver metrics: current ratio, quick ratio, debt-to-equity (no current assets/liabilities or
  debt tags in the metric map). Adding tags would be a Silver change (Gain).

**Checks:** rows = distinct publishable company-quarters in Gold and per-metric sums equal; unique keys; every company
is a current Gold company; TTM always from 4 quarters; no ratio from a bad denominator; percentiles in [0, 1] and
scores in [0, 100]; health needs ≥ 3 pillars; band matches score; allowed labels only; peer_rank rows = non-null
ratios; benchmark quantiles ordered. The job also prints a **pilot hand-check list** (SIC 7372, largest 25 companies,
with the source accession) to compare against sec.gov, which is the "20–50 pilot companies hand-checked" requirement.

## 5. How to run (Cloud Shell or any machine with gcloud; one Spark batch at a time)

Never start a batch between 4:00 and 5:00 AM Chicago (Ruby's scheduled live jobs) and check first:
`gcloud dataproc batches list --region=us-central1 --limit=3`. Large runs use Ruby's free credits; say in the group
chat before starting one.

```bash
# 1. Gold: read-only preflight (prints every CHECK line), then publish NEW tables
bash code/submit_batch.sh gold_01_build_star_schema.py
bash code/submit_batch.sh gold_01_build_star_schema.py --publish --confirm-scope=gold_v1

# 2. Platinum
bash code/submit_batch.sh platinum_01_financial_health.py
bash code/submit_batch.sh platinum_01_financial_health.py --publish --confirm-scope=platinum_v1

# 3. Dashboard extract (small Parquet files), then copy to the app
bash code/submit_batch.sh serving_01_app_extract.py --write
gcloud storage cp -r gs://sec-fin-lakehouse-g5-lake/lakehouse/serving/app_v1 app/data/
```

Done when each job prints `RESULT: ALL CHECKS PASSED ...` and, for publish runs, `POST-WRITE ROWS` equal to the
preflight counts. Lost the log? `bash code/get_batch_output.sh <BATCH_ID> "^CHECK|^RESULT|^POST"`.

## 6. Snowflake (`snowflake/`)

| File | What it does |
|---|---|
| `01_delta_direct_setup.sql` | XSMALL warehouse (auto-suspend 60 s), external volume on the bucket (read only), Delta catalog integration, one Iceberg table per Gold/Platinum table (**zero copy**), and row-count / per-metric-sum checks against the Spark numbers |
| `02_marts.sql` | views `MART_COMPANY`, `MART_COMPANY_QUARTER_HEALTH`, `MART_FINANCIAL_FACT` (with provenance and sec.gov links), `MART_INDUSTRY_BENCHMARK`, plus row checks |
| `03_semantic_view.sql` | semantic view `SEC_HEALTH_SV` with one definition per metric, synonyms and comments, for Cortex Analyst and Claude over MCP |

**Not run yet.** Needs a Snowflake account on GCP us-central1 and a one-time read grant on the bucket for Snowflake's
service account (step 3 in file 01, done by the project owner). Syntax follows the Snowflake docs but is untested;
any change made while running will be recorded here.

## 7. Dashboard (`app/`)

A Streamlit draft that the team can refine (agreed 2026-11-20): **Industry overview** (strongest/weakest, band split,
profitability-vs-growth quadrant, industry trend with quartile band, ranked table), **Company** (health score and
trend, pillar meters vs a year ago, TTM revenue/income/cash flow/balance sheet, peer comparison, Ruby's recent SEC
filings feed with the attention flag shown only for the last 12 months), **Compare** (up to 5 companies), and
**Methodology**. Every chart has a "View data" table. It reads the Parquet extract with DuckDB, so it runs on a laptop.

```bash
pip install -r app/requirements.txt
python app/make_demo_data.py        # optional: FICTIONAL sample companies, for layout review only
streamlit run app/streamlit_app.py
```

The app shows a **Sample data** banner whenever it reads the fictional set; real data takes priority once
`app/data/app_v1` exists. `app/data/` is git-ignored.

## 8. Tests (`tests/test_gold_platinum.py`)

Unit tests for these scripts only, on made-up data shaped exactly like Gain's tables (schemas read from the Delta logs
in the bucket): a company rename (two SCD2 versions), a review row with NULL `metric_value`, an ancient date, a SIC
stored as `7372.0`, two industries and a peer-group fallback. They check that all Gold checks pass and that a broken
fact is caught, TTM and margins, that a withheld value breaks TTM, year-over-year growth, peer levels, ranking
direction and bands. Needs Java 17, Python 3.11 and `pyspark==3.5.3` (Dataproc 2.3 runtime);
`python -m pytest tests/test_gold_platinum.py -q`. Pipeline-level workflow testing is Ellena's part.

## 9. Handoff to Ellena (orchestration is her part; nothing here is scheduled)

| Order | Job | Reads | Writes | Pass line | Notes |
|---|---|---|---|---|---|
| 1 | `gold_01_build_star_schema.py --publish --confirm-scope=gold_v1` | Silver Enriched v1, metric map, Ruby's `submissions_extra` + `recent_filing` | `gold/v1/*` | `RESULT: ALL CHECKS PASSED; GOLD v1 PUBLISHED` | refuses to overwrite; a new Silver version needs a new Gold version (`GOLD_VERSION`) |
| 2 | `platinum_01_financial_health.py --publish --confirm-scope=platinum_v1` | `gold/v1/*` | `platinum/v1/*` | `RESULT: ALL CHECKS PASSED; PLATINUM v1 PUBLISHED` | same |
| 3 | `serving_01_app_extract.py --write` | Gold, Platinum, Ruby's `recent_filing` | `serving/app_v1/*` | `RESULT: ALL CHECKS PASSED; APP EXTRACT WRITTEN` | overwrites (cache); can follow Ruby's 4:50 AM recent-filing job if the feed should stay fresh |

Gold and Platinum are built from the historical FSDS snapshot (the group agreed live data stays out of the score), so
they only need a rerun when Silver Enriched is republished. Exit code is non-zero on any failed check.

## 10. Open items

- Run steps 1–3 on Dataproc and record the real counts and the pilot hand-check here.
- Snowflake account (GCP us-central1) and the bucket read grant; run `snowflake/01–03` and record results.
- Claude over MCP on top of `SEC_HEALTH_SV`: owners Misa and Ellena (Ruby's README); decide who sets up the server.
- Dashboard layout feedback from the group (Ruby's question: company-first or industry-first main page).
- Check the SIC major-group names against the official list.
- GitHub Actions (course requirement) is not built here; decide whether it sits with Ellena's workflow testing.
