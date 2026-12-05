# Gold, Platinum, Snowflake and the dashboard (Misa's part)

**Silver Enriched → Gold star schema → Platinum ratios, peers and health score → Snowflake marts + semantic view → Streamlit**

This README covers Misa's part of the pipeline: everything after Gain's `final_silver_enriched_v1`. It follows the
conventions of Gain's `README_SILVER_PIPELINE.md` and Ruby's `README_SILVER_LIVE.md`: Delta tables on the same
bucket, PySpark on Dataproc Serverless through `code/submit_batch.sh`, a read-only preflight by default, writes only
behind an explicit flag plus a scope confirmation, never overwriting a published path, and hard checks that stop the
job before anything is written.

> **Status (2026-11-22):** Gold v1, Platinum v1 and the dashboard extract are **published on Dataproc with every
> check passing** (results in section 5a). The dashboard extract is the last step of Ellena's daily workflow
> (section 9), so the dashboard's SEC filings stay one day fresh. **Snowflake is set up** (section 6): 12 zero-copy
> tables whose counts equal Dataproc, 4 marts and the semantic view. **Pilot hand-check against sec.gov:** 25 of 25
> companies, 75 of 75 values match (section 5a). **Claude over MCP:** Cortex Analyst answers questions on the
> semantic view, and the MCP server `SEC_HEALTH_MCP` plus a read-only role exist (section 6b). **Not done:** the
> last step of connecting a Claude client (it needs a personal access token that each person creates for themselves).
> **Dashboard (2026-11-27):** industries first, as Ruby and Ellena proposed, with Ruby's watchlist, trust panel,
> 2009/2020/2022-marked industry trends, company header and the question box (section 7); the extract now uses
> Ruby's `attention_recent` flag as is (section 9).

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

**ERD and schema snapshot:** `docs/ERD.md` (renders on GitHub; `docs/erd.html` shows the diagrams full-screen for
slides): the Gold star schema with keys and grain, the Platinum tables, the Snowflake layer, and a table of every
published table with its primary key, foreign keys and row count.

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

On Windows, `code/submit_batch.ps1` does the same as `submit_batch.sh` (same runtime, service account, jars):
`powershell -File code\submit_batch.ps1 gold_01_build_star_schema.py --publish --confirm-scope=gold_v1`.
**Wait about 1–2 minutes between batches:** a batch submitted 28 seconds after the previous one finished was rejected
with `Insufficient 'CPUS_ALL_REGIONS' quota. Requested 12.0, available 4.0` (nothing ran, nothing was written).

## 5a. Results (Dataproc, 2026-11-21)

| Step | Batch | Result |
|---|---|---|
| Gold preflight (read only) | `29eea09a23fb4a06b11ed4da96b0876a` | ALL CHECKS PASSED (34 checks), about 4 minutes |
| Gold publish | `a01d6cfead5e4c4cac0900f883ed31a8` | ALL CHECKS PASSED; GOLD v1 PUBLISHED, about 5 minutes |
| Platinum publish (first try) | `184795a637dd487e865c3f4f172d6016` | rejected at startup (CPU quota, see above); no code ran, nothing written |
| Platinum publish | `778a337541374c65b327f19745676386` | ALL CHECKS PASSED (16 checks); PLATINUM v1 PUBLISHED |
| Dashboard extract | `9806e78b17c6489db1e53871bb059dd1` | ALL CHECKS PASSED (11 checks); written to `serving/app_v1` |

**Gold v1** (`gold/v1/`): `fact_financial` 2,368,173 rows (2,064,441 publishable, 303,732 withheld for review),
equal to Silver row for row, with identical per-metric value sums and per-status counts; every foreign key resolves;
Company Facts matches carried through (2,187,692 exact, 175,041 near-date). Dimensions: `dim_company` 28,350
versions of 17,176 companies (5,355 current versions with a ticker), `dim_industry` 442 SIC codes,
`dim_metric` 8, `dim_fiscal_period` 72, `dim_date` 10,227 days, `dim_filing` 440,233. No fact row needed the
"unknown date" key.

**Platinum v1** (`platinum/v1/`): `company_quarter_financials` 370,821 company-quarters (per-metric sums equal Gold),
`company_quarter_health` 370,778 company × calendar-quarter rows, `peer_rank` 1,757,061 rows, `industry_benchmark`
66,189 rows, `metric_catalog` 35 definitions. Ratio coverage (company-quarters with a value): liabilities/assets
270,590; ROA 194,064; ROE 154,806; net margin 95,968; operating margin 85,597; revenue growth 79,620; OCF margin
30,809; FCF margin 18,534. Revenue-based ratios are rarer because revenue is spread over competing tags in the metric
map (Gain's `review_overlap` note) and TTM needs 4 publishable quarters.

Scored companies per calendar year: 161 (2009), 201 (2010), 805 (2011), then about 1,700–3,500 a year from 2012 on
(3,478 in 2022). Peer level used: almost always the 2-digit SIC group (for example 8,234 of 8,372 scored rows in
2024); the division or all-company fallback is rare. Average score per year stays near 50, as a peer-relative score
should. Latest quarter per company: Steady 1,545, Improving 516, Declining 602, Not enough history 1,426 (9,881 have
no score yet). The newest quarters fill in slowly: CY2025 Q4 has 2,071 scored companies, CY2026 Q1 174, Q2 73, Q3 4,
so the dashboard opens on the newest quarter with full coverage.

**Pilot hand-check against sec.gov (2026-11-22): 25 of 25 companies, 75 of 75 values match exactly.** Pilot = the 25
largest software companies (SIC 7372) scored in the last year (Microsoft, Oracle, Salesforce, Block, Adobe, ServiceNow,
SS&C, Gen Digital, Shopify, Mobileye, Twilio, Snowflake, Palantir, SailPoint, Unity, ZoomInfo, PTC, Datadog,
Cloudflare, Tyler, Dynatrace, CCC, MongoDB, Bentley, ACI Worldwide). For each, our revenue, net income and total
assets for its latest fiscal Q1–Q3 quarter (from the dashboard extract) were compared with the SEC's official XBRL
data for that company (`data.sec.gov/api/xbrl/companyfacts`): a quarter-length value (80–100 days) or a balance at the
period end, reported in the company's 10-Q. Every value matched to the dollar, each from the 10-Q filed for that
quarter (accessions and sec.gov links in `docs/pilot_handcheck_2026-11-22.csv`). Example: Microsoft FY2026 Q3 revenue
$82.886B, net income $31.778B, total assets $694.228B (10-Q `0001193125-26-191507`).
Notes: (1) FSDS rounds period ends to the month end, while companies with 52/53-week years end quarters on a weekday,
so the comparison allows ±7 days (Adobe 2025-08-29, Gen Digital 2026-01-02, Mobileye 2025-09-27); the values are
identical. (2) This checks the reported quarterly inputs; Q4 values derived from year-to-date figures and the ratios
built from them were not part of this check. (3) `latest_source_accession` in Platinum is the newest filing that
reported any of the quarter's metrics, which can be a later 10-K repeating the figure (e.g. PTC); the values are the
same as in the original 10-Q.

**Dashboard extract** (`serving/app_v1/`, about 72 MB of Parquet): 13,970 companies, 370,778 health rows,
370,821 financial rows, 66,189 benchmark rows, 41,901 recent filings (has_financial_data companies only).

## 6. Snowflake (`snowflake/`)

| File | What it does |
|---|---|
| `01_delta_direct_setup.sql` | XSMALL warehouse (auto-suspend 60 s), external volume on the bucket (read only), Delta catalog integration, one Iceberg table per Gold/Platinum table (**zero copy**), and row-count / per-metric-sum checks against the Spark numbers |
| `02_marts.sql` | views `MART_COMPANY`, `MART_COMPANY_QUARTER_HEALTH`, `MART_FINANCIAL_FACT` (with provenance and sec.gov links), `MART_INDUSTRY_BENCHMARK`, plus row checks |
| `03_semantic_view.sql` | semantic view `SEC_HEALTH_SV` with one definition per metric, synonyms and comments, for Cortex Analyst and Claude over MCP |
| `07_showcase_queries.sql` | four showcase queries on Gold and Platinum, which the professor asked for (at least 5 for the group). Q1: industry scoreboard (conditional aggregation, MEDIAN, RANK over aggregates). Q2: watchlist (LAG, gaps and islands, MIN_BY/MAX_BY, SCD2 current join). Q3: data profile of the Gold fact (star joins, GROUP BY ROLLUP). Q4: point-in-time SCD2 join (industry at filing vs today). Run in Snowflake on 2026-12-02, with results recorded under each query. Q2 returns 217 companies, the same as the dashboard's Watchlist (built separately in DuckDB). Q3's grand total equals the Gold row and publishable counts. Q4 finds 2,116 companies and 136,804 publishable values (6.6%) filed under an older industry. Q1 and Q2 are shown with their results in the deck |
| `08_cortex_search_trial_test.sql` | Does Cortex Search work on our trial, for Gain's Notes text? I tested it on 5 made-up sample notes (2026-12-02), and the answer is **no**: creating the service fails with "AI function EMBED_TEXT_768 is not available for trial accounts" (EMBED_TEXT_1024 with the other embedding model). Plain keyword search with `SEARCH()` works on the trial. A Notes tool for Claude could therefore use keyword search through `mcp_local/` at no extra cost; Cortex Search would need a paid account. The test objects were dropped |
| `09_dashboard_service_user.sql` | Read-only **service** user `SEC_HEALTH_DASHBOARD` for the hosted dashboard's Ask page, which showed "Not connected" on Cloud Run (Ellena, 2026-12-04). It has no password and no login (TYPE = SERVICE), only the read-only role `SEC_HEALTH_ANALYST`, and the PAT network policy. User created 2026-12-05. Still to do: Misa creates the token and puts it straight into Secret Manager (`sec-dashboard-snowflake-pat`, us-central1); Ruby grants the dashboard's service account access to it and redeploys with `SNOWFLAKE_PAT` and `SNOWFLAKE_ACCOUNT_URL` (steps in the script) |

**Status (2026-11-22): done.** Account org `JAVQZEO`, account `GF06439`, region `GCP_US_CENTRAL1` (same as the bucket,
so no transfer cost). Ruby granted Snowflake's service account (`kjw160000@gcpuscentral1-1dfa.iam.gserviceaccount.com`)
read-only access (`objectViewer`, `legacyBucketReader`); `SYSTEM$VERIFY_EXTERNAL_VOLUME` returned success.

| Object | Result |
|---|---|
| `SEC_HEALTH_WH` | XSMALL warehouse, auto-suspend 60 s |
| `SEC_LAKE_VOL`, `SEC_DELTA_CATALOG` | read-only external volume on the bucket, Delta catalog integration |
| `SEC_HEALTH.LAKE` | 12 Iceberg tables read in place from the Delta files (zero copy) |
| `SEC_HEALTH.MARTS` | `MART_COMPANY`, `MART_COMPANY_QUARTER_HEALTH`, `MART_FINANCIAL_FACT`, `MART_INDUSTRY_BENCHMARK` |
| `SEC_HEALTH.MARTS.SEC_HEALTH_SV` | semantic view: 2 tables, 1 relationship, 5 facts, 11 dimensions, 7 metrics, with synonyms and comments |

**Proving the numbers (Snowflake vs Dataproc):** Gold fact 2,368,173 rows / 2,064,441 publishable; dim_company 28,350
versions / 17,176 current; dim_filing 440,233; dim_industry 442; Platinum financials 370,821; health 370,778; peer_rank
1,757,061; industry_benchmark 66,189; metric_catalog 35: **all equal** to the Dataproc POST-WRITE ROWS. Per-metric
totals of the Gold fact equal the Platinum financials columns (revenue, net income, operating cash flow, total assets,
total liabilities). The marts keep every row (`MART_FINANCIAL_FACT` = 2,368,173; `MART_COMPANY` = 17,176). The semantic
view's smoke test (CY2025 Q4 by industry group) gives Chemicals and Allied Products 316 scored, 38 improving, 47
declining: the same numbers the dashboard shows from the separate Dataproc extract.

## 6b. Claude over MCP (`snowflake/04_mcp_server.sql`; shared item, Misa and Ellena)

**Status (2026-12-02): Claude connects to Snowflake's hosted MCP server and gets the SQL, but the trial account blocks every tool that runs a query through it. For the demo, Claude uses a local MCP server instead (`mcp_local/`, below), which calls the same read-only procedure through Snowflake's SQL API. Built and unit-tested; live test passed on 2026-12-02 (Ellena, with the read-only user): Claude called `ask_sec_financial_health` for the SQL, then `run_query` for the numbers, and the top row (Chemicals and Allied Products, 38 of 316 improving) matched the dashboard.**

| Step | Result |
|---|---|
| Cortex Analyst on `SEC_HEALTH_SV` (Snowsight playground) | "Which industry groups had the most companies improving in CY2025 Q4?" became SQL on the semantic view and returned Chemicals and Allied Products 38, Business Services 33, Electronic and Other Electrical Equipment 27, the same as the smoke test and the dashboard |
| Read-only role `SEC_HEALTH_ANALYST` | usage on `SEC_HEALTH_WH`, `SEC_HEALTH`, `SEC_HEALTH.MARTS`; select on the marts and the semantic view; `SNOWFLAKE.CORTEX_USER`. No access to `LAKE`, no write rights. Querying the semantic view as this role returned 316 scored / 38 improving / 47 declining (Chemicals, CY2025 Q4) |
| MCP server `SEC_HEALTH.MARTS.SEC_HEALTH_MCP` | two tools: `sec-financial-health` (type `CORTEX_ANALYST_MESSAGE` on `SEC_HEALTH_SV`, writes the SQL) and, since 2026-11-30, `run-sql` (type `SYSTEM_EXECUTE_SQL`, runs it and returns the rows). Ellena's first test (2026-11-29) connected the Claude desktop app but only got the SQL back, so the runner was added. It runs with the caller's role, so a token restricted to `SEC_HEALTH_ANALYST` can only SELECT the marts and the semantic view (no `LAKE` tables, no writes). **But on our free trial account Snowflake refuses `run-sql` ("Access denied for trial accounts", Ellena 2026-11-30)**, so since 2026-12-01 there is a third tool, `run-query` (type `GENERIC`), backed by our procedure `SEC_HEALTH.MARTS.RUN_READONLY_QUERY` (`snowflake/06_mcp_query_tool.sql`): caller's rights, one SELECT only, at most 200 rows. Tested as the read-only role alone: the semantic-view question returns the dashboard's numbers, DELETE is refused, `LAKE` is not authorized. Not yet tested through MCP itself (Ellena tests with her token) |
| Teammate user `ELLENA_KO` (`snowflake/05_team_user.sql`) | read-only (`SEC_HEALTH_ANALYST`), created 2026-11-29; she set her own password through a one-time link (no password typed or emailed). Network policy `SEC_HEALTH_PAT_POLICY` on her user only (2026-11-30), because Snowflake rejects access tokens from users without one ("Missing network policy") |
| `run-query` through MCP (Ellena, 2026-12-02) | Claude connected and saw all three tools; `sec-financial-health` wrote the SQL correctly, but `run-query` also returned "Access denied for trial accounts", even for `SELECT CURRENT_USER()`. So the trial blocks any query-running tool on Snowflake's hosted MCP server, not just `run-sql`. The procedure itself works |
| Local MCP server `mcp_local/sec_health_mcp.py` (2026-12-02) | runs on the presenter's laptop, with two tools: `ask_sec_financial_health` (Cortex Analyst REST API on `SEC_HEALTH_SV`, returns the SQL) and `run_query` (Snowflake SQL API: `CALL SEC_HEALTH.MARTS.RUN_READONLY_QUERY(?)` with the query bound as a parameter, as `SEC_HEALTH_ANALYST`). It is the same approach as the dashboard's Ask page and costs nothing extra. The token is read from a file and never printed. `--check` tests the connection with one tiny query. 18 unit tests, including a real MCP client over stdio. Setup steps and the Claude Desktop config are in `mcp_local/README.md`. Live test passed 2026-12-02 (Ellena) |

**Connecting Claude (each person does this for themselves; never commit a token):**

1. In Snowsight: profile > Settings > Authentication > Programmatic access tokens > Generate, restricted to role
   `SEC_HEALTH_ANALYST`. Snowflake requires a network policy on the user for the token to work (see
   `snowflake/05_team_user.sql`).
2. Endpoint: `https://JAVQZEO-GF06439.snowflakecomputing.com/api/v2/databases/SEC_HEALTH/schemas/MARTS/mcp-servers/SEC_HEALTH_MCP`
3. Claude Code: `claude mcp add --transport http sec-health <endpoint> --header "Authorization: Bearer <token>"`.
   Claude Desktop / claude.ai custom connectors use OAuth instead, which needs a Snowflake OAuth security
   integration (an account admin creates it; not done).
4. Test question: "Which industry groups had the most companies improving in CY2025 Q4?" (expect Chemicals and
   Allied Products, 38).

## 7. Dashboard (`app/`)

A Streamlit draft that the team can refine (agreed 2026-11-20), styled after the SEC.gov palette (navy, federal blue,
Public Sans; chart colors checked with a colorblind-safety validator). It says on every page that it is a student
project not affiliated with the SEC, and uses no SEC logo.

**Industries first (2026-11-27).** Ruby and Ellena proposed (email, 2026-11-22) that the app open on industries,
because the question is about companies compared with their industry peers. The flow is now industry ranking ->
industry page -> company page, with Ruby's extras. The quarter, industry level and industry you pick are kept when you
switch pages.

| Page | What it shows |
|---|---|
| Industry overview (opens first) | quarter and industry-level pickers; market KPIs (companies scored, median score and its change since last quarter, share improving / declining, watchlist size); **trust panel** (companies scored, data-as-of date, filings feed date, **75 of 75 values checked against sec.gov** read from `docs/pilot_handcheck_*.csv`); **ranking of industries** (companies scored, median score, change since last quarter, share improving / declining / Strong / Weak; select a row to open the industry); improving-vs-declining chart for the 15 largest industries; watchlist preview; link to the question box |
| Industry page | KPI strip, band split, biggest movers vs a year ago, strongest / weakest, pillar heatmap, **score distribution**, **this industry's watchlist**, profitability vs growth, **industry medians since 2009 for growth, margins, leverage and cash flow quality, with 2009, 2020 and 2022 shaded**, industry vs all companies, latest filings, ranked list of its companies (select a row to open the company) |
| Company profile | **header from our data** (ticker and exchange, SIC industry, business city and region, fiscal year end, all from Ruby's company table and formatted by `app/header.py` with her rules of 2026-11-28: city title-cased, region shown unless it is just "United States", MMDD shown as "Sept 26", invalid values hidden, no website because the SEC leaves it blank); **plain-English summary** written by rules from our tables (revenue change, margin change, falling or rising streak, percentile, main driver; every number is on the page); score with band, trend and **percentile within its industry**; 8 KPI tiles; score history; pillars; position among peers; four ratios vs the peer median; TTM trends; **the 8 reported metrics, one chart each**; peer table; closest peers; recent SEC filings with Ruby's `attention_recent` flag |
| Watchlist | companies whose score fell in each of at least N consecutive quarters (default 3) up to the chosen quarter; recent serious 8-K first (Ruby's `attention_recent`); filter by industry; select a row to open the company |
| Compare companies | up to 5 companies on one measure over time, plus a side-by-side table |
| SEC filings feed | per industry and time window: what kinds of events were filed, filings needing attention (`attention_recent`), links to sec.gov, and Ruby's **AI-generated 8-K summaries** (2026-11-30). Since 2026-12-01 (Ruby's suggestions): a green **Live** badge and a "From the live poller" count for filings the live poller picked up (`source = 'live'`), a **"Since yesterday"** window, a Source column in the table, and 8-K item labels cut at about 80 characters with the full text on hover |

**8-K summaries (Ruby's `summarize-8k` job, 2026-11-30).** Ruby's Cloud Run job writes Claude summaries of recent 8-Ks
to `silver_enriched/recent_filing_summary/` (plain Parquet, one row per `cik` + `accession_number`); Ellena's workflow
runs it before the extract. `serving_01_app_extract.py` left-joins it onto `recent_filings` (newest row per filing;
a check confirms the join adds no rows) and carries `summary_status`, `summary_text`, `summary_created_at` and
`summary_model`. The dashboard shows a summarized filing's text in a blue box labeled **AI-generated** with the
sec.gov link next to it (company page, industry page, filings feed); other statuses show Ruby's fixed "No summary
available…" reason in grey; filings without a row (not summarized yet) show nothing. Rendering is
`theme.summary_html`, tested in `tests/test_app_header.py` (text is escaped, never raw HTML).
| Ask a question | plain-English questions answered by Snowflake Cortex Analyst on `SEC_HEALTH_SV` (the same semantic view Claude uses over MCP), run as the read-only role `SEC_HEALTH_ANALYST`; shows the answer table and the SQL. Needs each person's own token in `.streamlit/secrets.toml` (git-ignored); without it the page shows the setup steps and example questions |
| Methodology | lineage, the score, data rules, the checks you can verify (hand-check, automated checks, Snowflake), watchlist and flag rules, definitions, coverage, limits |

Claude-written 8-K summaries are live since 2026-12-01 (Ruby's `summarize-8k` step in the morning workflow, shown on the
filings rows with an "AI-generated" label and the sec.gov link). Not built: an AI-generated company profile with web search.

Every chart has a "View data" table. It reads the Parquet extract with DuckDB, so it runs on a laptop.
`tests/test_app_cortex.py` tests the question box with a fake Snowflake (no token needed).

```bash
pip install -r app/requirements.txt
python app/make_demo_data.py        # optional: FICTIONAL sample companies, for layout review only
streamlit run app/streamlit_app.py
```

### 7a. Hosted dashboard (Cloud Run)

So the dashboard is not only on a laptop (the brief asks for "Deployment of reports and dashboards", Docker and gcloud
scripting), it runs as Cloud Run service `sec-dashboard` in `us-central1`, the same service type as Ruby's poller.

| Piece | What it does |
|---|---|
| `app/deploy/Dockerfile` | Python 3.11 image with the app, the hand-check CSV and the theme; runs as a non-root user; Streamlit on Cloud Run's port |
| `app/fetch_data.py` | runs at container start: downloads the newest extract from `gs://…/lakehouse/serving/app_v1` (rewritten by Ellena's 4 AM workflow) into a temp folder and swaps it in; on any error it keeps the copy baked into the image, so the app always starts |
| `code/deploy_dashboard.ps1` / `.sh` | stages the app plus a copy of the newest extract, then `gcloud run deploy --source` (Cloud Build builds the Dockerfile). Default **UChicago accounts only** through Identity-Aware Proxy (`--no-allow-unauthenticated --iap`); `-Public` / `--public` opens it to anyone with the link (not what the group chose) |
| Who can open it | **UChicago Google accounts only** (Ruby and Ellena, 2026-11-28: the "Ask a question" page uses Snowflake credits). IAP is enabled on the service (2026-11-28); opening the link shows a Google sign-in. Granting access needs the project owner (Editor cannot set IAM on the service), once: `gcloud run services add-iam-policy-binding sec-dashboard --region=us-central1 --member=serviceAccount:service-256490951476@gcp-sa-iap.iam.gserviceaccount.com --role=roles/run.invoker` and `gcloud iap web add-iam-policy-binding --member=domain:uchicago.edu --role=roles/iap.httpsResourceAccessor --region=us-central1 --resource-type=cloud-run --service=sec-dashboard`. Because the project is not in a Google organization, Google's docs say the first IAP use may also need a console step (Cloud Run > sec-dashboard > Security > IAP > configure consent screen, External, auto-generate credentials); unverified whether it is needed here |
| Service account `sec-dashboard` | created 2026-11-27 with **no project roles**. For the start-up refresh it needs only `roles/storage.objectViewer` on the bucket, which Ruby granted on 2026-11-27 with: `gcloud storage buckets add-iam-policy-binding gs://sec-fin-lakehouse-g5-lake --member=serviceAccount:sec-dashboard@sec-fin-lakehouse-g5.iam.gserviceaccount.com --role=roles/storage.objectViewer`. Until then it shows the extract baked in at deploy time |
| Settings | 1 CPU, 2 GiB, 0 to 2 instances (scales to zero when idle, so no cost while unused), 20 users per instance, session affinity for Streamlit's websocket, 60-minute request timeout |

The "Ask a question" page needs a Snowflake token; on Cloud Run that would be a Secret Manager secret in
`us-central1` passed as `SNOWFLAKE_PAT`. The read-only service user `SEC_HEALTH_DASHBOARD` for this was created on 2026-12-05
(`snowflake/09_dashboard_service_user.sql`); its token goes straight into Secret Manager (`sec-dashboard-snowflake-pat`),
then the service is redeployed with it. Redeploy after changing the app: `powershell -File
code\deploy_dashboard.ps1` (or `bash code/deploy_dashboard.sh`).

The app shows a **Sample data** banner whenever it reads the fictional set; real data takes priority once
`app/data/app_v1` exists. `app/data/` is git-ignored.

## 8. Tests (`tests/test_gold_platinum.py`)

Unit tests for these scripts only, on made-up data shaped exactly like Gain's tables (schemas read from the Delta logs
in the bucket): a company rename (two SCD2 versions), a review row with NULL `metric_value`, an ancient date, a SIC
stored as `7372.0`, two industries and a peer-group fallback. They check that all Gold checks pass and that a broken
fact is caught, TTM and margins, that a withheld value breaks TTM, year-over-year growth, peer levels, ranking
direction and bands. Needs Java 17, Python 3.11 and `pyspark==3.5.3` (Dataproc 2.3 runtime);
`python -m pytest tests/test_gold_platinum.py -q`. Pipeline-level workflow testing is Ellena's part.
Since 2026-11-27 it also has two serving-extract tests (Ruby's flags passed through unchanged; the fallback follows her
rules), which pass tables from memory instead of files. Result 2026-11-27 on a Windows laptop: 17 of 18 passed in one
46-minute run; the remaining one stopped inside Spark's memory manager late in that run and passed when rerun with
`-k serving` (2 passed). On a small laptop, run `-k "not serving"` and `-k serving` separately.
`tests/test_app_cortex.py` (6 tests, no Spark) covers the dashboard's question box. `tests/test_mcp_local.py` (18 tests,
no Spark, no Snowflake account) covers the local MCP server for the Claude demo.

## 9. How this part fits the daily workflow (orchestration is Ellena's part)

Ellena's Cloud Workflow `sec-daily-refresh-test` (2026-11-21/22; replaces Ruby's four fixed-time morning jobs with one
4:00 AM schedule, agreed by Ruby on 2026-11-22) runs one job after another, each only if the previous one passed:

```text
bronze_live.py -> silver_live.py -> silver_recent_filing.py -> silver_recent_filing_enriched.py -> serving_01_app_extract.py
   (Ruby)            (Ruby)              (Ruby)                        (Ruby)                          (Misa, last step)
```

| Job | In the daily workflow? | Real run | Test run (workflow `check_only`) | Pass line | Notes |
|---|---|---|---|---|---|
| `gold_01_build_star_schema.py` | **No** | `--publish --confirm-scope=gold_v1` (by hand) | no flag = read-only preflight | `RESULT: ALL CHECKS PASSED; GOLD v1 PUBLISHED` | built from the historical FSDS snapshot; rerun only when Silver Enriched is republished, as a new version (`GOLD_VERSION`) |
| `platinum_01_financial_health.py` | **No** | `--publish --confirm-scope=platinum_v1` (by hand) | no flag | `RESULT: ALL CHECKS PASSED; PLATINUM v1 PUBLISHED` | same; live filings stay out of the score (group decision 2026-11-20) |
| `serving_01_app_extract.py` | **Yes, last step** | `--write` | no flag or `--check-only` | `RESULT: ALL CHECKS PASSED; APP EXTRACT WRITTEN` | refreshes the dashboard's Recent SEC filings and Ruby's `is_active` / last-filing date every morning; staged then swapped in, so a failed run keeps yesterday's extract. Since 2026-11-27 it reads Ruby's `silver_enriched/recent_filing_enriched` (step 4) and keeps her `event_category`, `needs_attention` and `attention_recent` as they are, so the dashboard's flag is exactly hers (financial-problem 8-K items 1.03, 1.05, 3.01, 4.02, filed within 90 days). Before, it re-derived the flag with an older copy of her rules (it also counted 2.04 and 2.06) and a 365-day window. If her table is missing it applies a copy of her current rules |

All three exit 0 when every check passed and 1 otherwise, so a Dataproc batch FAILED state means a check failed. Only
one Spark batch fits the CPU quota: start nothing by hand during the morning run (4:00 AM Chicago, Tue–Sat, about
an hour), and wait 1–2 minutes after another batch ends (the workflow pauses 90 s and retries for the same reason).
The extract reads the copy of the script in `gs://…/code/`, so after editing `serving_01_app_extract.py` re-upload it
with `submit_batch` (a check-only run is enough) before the next morning.

## 10. Open items

- Claude over MCP: done. Snowflake's hosted MCP server writes the SQL, but the trial blocks query tools, so the demo uses
  the local MCP server (`mcp_local/`; live test passed 2026-12-02; Ellena demos it).
- Dashboard layout: industries first, as Ruby and Ellena proposed (2026-11-22); built 2026-11-27.
- Check the SIC major-group names against the official list.
- GitHub Actions: done (Ellena's CI runs every test file on each pull request that changes code).
- Hosted Ask page: token for `SEC_HEALTH_DASHBOARD` into Secret Manager, then the access grant and redeploy (Ruby).
