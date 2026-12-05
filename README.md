# SEC Financial Health Monitoring Pipeline

ADSP 31011 Cloud Native Data Engineering · Group 5
Team: Ruby Kang (ingestion) · Gain Lee · Misa Kasparcova · Ellena Ko
Last updated: 2026-11-13
Repository (private): https://github.com/RubyKang55/ADSP-31011-Group5-Final-Project

> **Guiding question:** Which public companies are improving or declining financially over time, and how do they compare with peers in the same industry?

This README covers the whole design (from the professor's feedback) and, in detail, **Ruby's part: Sources → Land → Bronze**, which is built and tested. Code is in [`code/`](code/).

## Project folder

```
sec-financial-project/
  README.md            # this file: design, how to run, results, status
  CLAUDE.md            # context for Claude when resuming work
  prompt.md            # prompt to paste into a new Claude session
  code/
    00_setup_gcp.sh        # one-time Google Cloud setup
    01_download_fsds.sh    # land the 71 SEC ZIPs + manifest (no Spark)
    02_upload_jars.sh      # Delta Lake jars into the bucket
    03_download_edgar.sh   # land EDGAR bulk files (companyfacts, submissions, tickers)
    04_notes_pilot.sh      # Notes data sets: probe URLs, land 3 pilot files, land all 80 (mode all), peek inside
    bronze_notes.py        # PySpark: Notes zips -> bronze.notes_* (pilot of 3 files passed 2026-11-12)
    eda_notes.py           # PySpark: EDA on the Notes Bronze tables (written, not yet run)
    bronze_fsds.py         # PySpark: ZIPs -> Bronze Delta tables + checks
    eda_bronze.py          # PySpark: EDA on Bronze (run 2026-11-11)
    bronze_edgar.py        # PySpark: EDGAR zips -> bronze.edgar_* (run, all checks passed)
    submit_batch.sh        # run a PySpark script on Dataproc Serverless
    get_batch_output.sh    # reread a finished batch's output
```

All new code and docs from the team go in this folder. Add new scripts to `code/` and update the Status table below.

## 1. What changed after the professor's feedback

We keep the business question and the industry filter. We rebuild the engine.

| Original proposal | Revised design | Why |
|---|---|---|
| Cloud SQL as normalized staging | **Spark (PySpark)** at the front | 240.8 M facts exceed what a row store handles well, and staging would be a second copy |
| Raw files, then Cloud SQL, then Snowflake | **Lakehouse on one Cloud Storage bucket:** Bronze, Silver, Silver Enriched, Gold, Platinum | Each layer has one job and its own checks |
| Snowflake loads data from staging | **Snowflake reads Gold and Platinum in place** (Iceberg, no copy) | One pipeline, one copy |
| 20-50 company pilot limits the load | **Load all history.** The pilot industry is a dashboard filter | The pilot limits the demo, not the ingestion |
| Mixed regions | **Google Cloud `us-central1` only** | No cross-region egress cost |
| Cloud SQL is central | Cloud SQL is optional (control table). Our manifest CSV does that job for now | Tracks what is loaded |

## 2. Architecture

```
SEC FSDS quarterly ZIPs ─┐
EDGAR APIs (JSON) ───────┼─► Cloud Storage bucket, us-central1:  landing/ + manifest/
Augment (FRED, prices…) ─┘                     │
                                   PySpark (Dataproc Serverless, open-source Spark)
                                               │
              Delta lakehouse on the SAME bucket:
              Bronze → Silver → Silver Enriched → Gold → Platinum
                                               │  (Snowflake reads Gold + Platinum Delta files in place: Delta Direct, to be tested)
                              Snowflake on GCP us-central1 (zero copy)
                              marts → semantic view
                                               │
                                Streamlit · BI · Claude over MCP
```

| Layer | Job | Tables | Checks that must pass |
|---|---|---|---|
| **Bronze** | As delivered. All text plus lineage columns | `bronze/sub, num, tag, pre`; later `edgar_*` | Rows per file = TSV lines; every manifest file loaded exactly once |
| **Silver** | Real types; one row per fact (latest filing wins); consolidated; ~25 standard metrics | `filing, fact, metric_map` | Unique keys; USD; Assets = Liabilities + Equity within 1%; no superseded filing used |
| **Silver Enriched** | Company history (SCD2), industry (Fama-French), discrete quarters, prices, macro | `company_scd2, fact_quarterly, market_daily, macro_monthly` | Every fact finds exactly one company version; Q1+Q2+Q3+Q4 = year |
| **Gold** | Star schema, surrogate keys | `fact_financial, dim_company (SCD2), dim_industry, dim_period, dim_metric, dim_filing` | Counts reconcile to Silver; every foreign key resolves; samples match EDGAR |
| **Platinum** | Ratios, peer percentiles, health score | `company_quarter_health, peer_rank, metric_catalog` | Ratios in sane ranges; 20-50 pilot companies hand-checked |

## 3. Who owns what

| Member | Part |
|---|---|
| **Ruby Kang** | **Sources → Land → Bronze** (sections 4-6) |
| Gain Lee | Silver and Silver Enriched, optional control table |
| Misa Kasparcova | Gold, Platinum, Snowflake marts and semantic view |
| Ellena Ko | Orchestration, incremental updates, workflow testing |

*Roles for Gain, Misa and Ellena are a suggested remapping. Confirm with the team.*

## 4. Status (2026-11-17)

| Item | Status |
|---|---|
| Google Cloud project, regional bucket, service account, Dataproc, budget alert | Done |
| 71 FSDS ZIPs landed with manifest (5.32 GiB) | Done |
| Bronze `sub`, `num`, `tag`, `pre` for all 71 quarters | Done, all checks passed |
| Bronze EDA (slide 9 questions) | **Done 2026-11-11** (`code/eda_bronze.py`; results in section 6; CSVs in `gs://sec-fin-lakehouse-g5-lake/eda/`) |
| EDGAR landing (`companyfacts`, `submissions`, `company_tickers.json`) | **Landed 2026-11-11** (2.79 GiB, sizes verified, manifest written) |
| `bronze.edgar_*` Spark load | **Done** (`code/bronze_edgar.py`, all checks passed, see section 6) |
| Notes data sets (option B) | **Done 2026-11-13.** 80 files landed and verified, 8 Bronze tables loaded (about 887.9 M rows), all checks passed, EDA done (see section 6 and the Week 8 section) |
| Live poller for new 10-K and 10-Q filings (option C, professor confirmed it is wanted) | **In progress.** Feed format checked and `live_poller.py` run by hand on 2 filings (2026-11-17): zips and `companyfacts` landed, numbers ready. A new filing landed on its own at 11:15 Eastern with its numbers ready. `bronze_live.py` run on Dataproc (batch `6e11055a8e3d4fe2ba7ecf96fe130a32`, about 2 minutes, `ALL CHECKS PASSED`: 100 manifest rows, 3 ready, 97 seeded). Rerun on 2026-11-18 (batch `4bcb80248b0c46fdae11ba885e38955d`, about 2 minutes) after a day of scheduled polling: `ALL CHECKS PASSED` with 143 manifest rows (45 ready, 97 seeded, 1 pending), 46 zips matching the manifest, and 45 `companyfacts` files loaded. Scheduling not set up. Design in the "Option C" section below |
| Silver and later layers, Snowflake, Streamlit, Claude over MCP | Not started (other members) |

## 5. How to run Ruby's part

Run everything in **Cloud Shell** (nothing runs on a laptop). Project `sec-fin-lakehouse-g5`, bucket `gs://sec-fin-lakehouse-g5-lake`, region `us-central1`.

| Step | Command | Result |
|---|---|---|
| 0. One-time setup | `bash code/00_setup_gcp.sh` | Project, bucket, service account `sec-fin-spark`, Dataproc API, private Google access, folders |
| 1. Land the SEC ZIPs | `SEC_CONTACT_EMAIL=<you> bash code/01_download_fsds.sh` | 71 ZIPs in `landing/fsds/`, manifest in `manifest/fsds_manifest.csv`. Rerun-safe |
| 2. Delta jars | `bash code/02_upload_jars.sh` | Jars in `gs://…/jars/` (Serverless has no internet) |
| 3. Pilot | `bash code/submit_batch.sh bronze_fsds.py --quarters=2009q2,2016q3,2026q3` | `ALL CHECKS PASSED` |
| 4. Full Bronze load | `bash code/submit_batch.sh bronze_fsds.py --quarters=all` | 71 quarters, `ALL CHECKS PASSED` |
| 5. EDA | `bash code/submit_batch.sh eda_bronze.py` | Results printed and saved to `gs://…/eda/` |
| 6. Land EDGAR | `EDGAR_DATE=20261111 SEC_CONTACT_EMAIL=<you> bash code/03_download_edgar.sh` | Three files in `landing/edgar/` and `landing/reference/`, manifest `manifest/edgar_manifest.csv` |
| 7. EDGAR Bronze | `bash code/submit_batch.sh bronze_edgar.py --date=20261111` (add `--check-only` to recheck without reloading) | `bronze/edgar_*` tables, `ALL CHECKS PASSED` |
| 8. Land Notes (all 80) | `SEC_CONTACT_EMAIL=<you> bash code/04_notes_pilot.sh all` (resumable, skips files in the manifest) | 80 ZIPs in `landing/notes/`, manifest `manifest/notes_manifest.csv` |
| 9. Notes Bronze | `bash code/submit_batch.sh bronze_notes.py --files=all` (or `--files=2009q4,2026_10` for a pilot) | `bronze/notes_{sub,tag,dim,ren,cal,pre,num,txt}`, `ALL CHECKS PASSED` |
| 10. Check the live feeds (read-only) | `SEC_CONTACT_EMAIL=<you> bash code/05_check_live_feed.sh`, then `bash code/06_check_live_filing.sh` | Prints feed format, and for one new filing the zip contents and whether `companyfacts` has it |
| 11. Live poller | `python3 code/live_poller.py --bucket sec-fin-lakehouse-g5-lake` (dry run). Once: add `--seed-only --apply`. Then `--apply --max-new 3` | New filings land in `landing/live/<date>/`, numbers in `landing/live_companyfacts/<date>/`, rows in `manifest/live_manifest.csv` |
| 12. Live Bronze (daily) | `bash code/submit_batch.sh bronze_live.py` (add `--check-only` to recheck) | `bronze/live_filings`, `bronze/live_companyfacts`, `ALL CHECKS PASSED` |
| 13. Live Silver (after the Bronze load) | `bash code/submit_batch.sh silver_live.py` (add `--check-only` to recheck). Ran on Dataproc 2026-11-19 (batch `fde1426f…`): all checks passed, 168 filing rows (70 ready, 1 pending, 97 seeded) and 23,470 fact rows. Scheduled 2026-11-19 as its own Cloud Scheduler job, then moved on 2026-11-24 into Ellena's morning workflow (step 2 after the Bronze load, started by `sec-daily-refresh-4am`, `0 4 * * 2-6`, America/Chicago; the old `live-silver-daily` job is paused). Only one Spark batch fits the CPU quota: a batch started at 22:09 UTC on 2026-11-19 while another was running failed at startup ("Insufficient CPUS_ALL_REGIONS quota. Requested 12.0, available 4.0"), so nobody should start Spark batches between 4:00 and 5:00 AM Chicago, and a failed scheduled batch is not retried (rerun it by hand). Check each morning with `gcloud dataproc batches list --region=us-central1 --limit=3`. The workflow runs the copy in the bucket, so rerun `bash submit_batch.sh silver_live.py` after editing it | `lakehouse/silver/edgar/live/filing` (one row per filing, with `cf_status`, `superseded_by`) and `.../live/fact` (same columns as Gain's `silver/edgar/companyfacts/.../fact`), `ALL CHECKS PASSED` |
| 14. Recent filings table (after live Silver) | `bash code/submit_batch.sh silver_recent_filing.py` (add `--check-only` to recheck). Ran on Dataproc 2026-11-20 (136,856 rows, 48,014 companies, all five checks passed; all 15,307 companies with financial data have a name, 5,741 companies have a ticker, 32,320 companies without financial data had no name). Then `bash code/submit_batch.sh silver_submissions_extra.py` (one-off; takes the company name and 8-K item numbers from the raw Bronze submissions JSON into `silver/edgar/submissions_extra/20261111/`) and a rerun of `silver_recent_filing.py`: all five checks passed, 0 rows without a company name, 60,991 rows with SEC item descriptions (old-style pre-2004 items keep the plain label). Then `bash code/submit_batch.sh silver_recent_filing_enriched.py` (step 4 of the morning workflow; no Spark batch should run 4:00-5:00 AM Chicago): `lakehouse/silver_enriched/recent_filing_enriched` = `recent_filing` plus `sic`, `industry`, `event_category` and `needs_attention` (136,856 rows, all four checks passed; see `README_SILVER_LIVE.md`). Sample rows read on 2026-11-21 (`probe_sample_rows.py`) showed that filings of 2026-11-11 to 11-13 are in neither the history (ends 2026-11-10) nor the live data (starts 2026-11-16); `code/backfill_gap.py` filled them from the SEC daily index into the live manifest (11-11 was a holiday; 1,856 filings added for 11-12 and 11-13; manifest 516 -> 2,372 rows), then live Bronze, live Silver, `recent_filing` and the enriched table were rebuilt and all checks passed. `recent_filing` now has 136,891 rows and the new columns `company_last_filing_date` and `is_active` (newest filing within 18 months; 7,804 active companies). The attention flag covers only items 1.03, 1.05, 3.01 and 4.02 (6,493 rows over all dates); `attention_recent` (flagged and filed within 90 days) is the one for the dashboard (235 rows, 210 companies). Runs as step 3 of the morning workflow (the earlier separate scheduler jobs for steps 1-4 are paused). The first unattended workflow run on 2026-11-24 succeeded for all five steps in about 21 minutes, and the scheduled runs Tuesday to Friday that week all succeeded at about 31 minutes each (per `README_ORCHESTRATION.md`). Details in `README_SILVER_LIVE.md` | `lakehouse/silver/edgar/recent_filing`: each company's 3 newest 10-K / 10-Q / 8-K filings (and amendments), merged from Gain's Submissions Silver (history to 2026-11-11) and `silver/edgar/live/filing`, with company name, ticker, `has_financial_data`, description, SEC filing-page link, `source` and `recent_rank`. For the dashboard's "Recent SEC filings" section; not used for the financial calculations (Misa's Gold script reads it only as an optional source of display name and ticker per company) |
| 15. 8-K summaries (Claude, stretch goal; Cloud Run, not Spark) | Cloud Run job `summarize-8k` runs `code/summarize_8k.py` (plain Python, because Dataproc Serverless has no internet). Dry run by default; `--apply --max-new N` summarizes up to N filings. Tested 2026-11-29: a 20-filing trial (19 summarized, 34 fixed "No summary available" messages for exhibit-only filings), then 150-filing runs (the last: 150 of 150, 6 min 24 s, 413,559 input and 18,589 output tokens, about $0.05 at the listed Haiku 5.5 prices). Thinking is switched off because Haiku 5.5 otherwise used its whole token limit thinking for some filings. Details, limits and cost in `README_SILVER_LIVE.md` section 5d. Added to the daily workflow on 2026-12-01 as the step before `serving_01` (non-fatal; `--max-new 400`, 60-minute limit; first unattended run 2026-12-02); not yet joined into the dashboard extract | `lakehouse/silver_enriched/recent_filing_summary/summaries.parquet` (Parquet): `cik`, `accession_number`, `summary_status`, `summary_text`, `summary_created_at`, `summary_model`, token counts. The dashboard labels each summary "AI-generated" and shows the SEC link |
| Lost the log? | `bash code/get_batch_output.sh <BATCH_ID> "^TABLE\|^RESULT"` | Reprints saved driver output |

### What each piece does

- **Land (no Spark).** `01_download_fsds.sh` downloads each ZIP with a descriptive `User-Agent` (SEC fair access), tests it, uploads it unchanged, and appends a manifest row: `file, source_url, bytes, sha256, fetched_at`. About 1 request per second (the SEC limit is 10). Quarters already in the manifest are skipped.
- **Bronze (PySpark).** `bronze_fsds.py` reads the ZIPs as binary with `sc.binaryFiles`, so each ZIP becomes its own Spark task. Tasks stream the four TSVs, split rows (quoted fields go through Python's CSV parser because they can contain tabs), and write Delta tables partitioned by `_quarter`. Every column stays text. Lineage columns: `_quarter`, `_source_file`, `_ingested_at`, `_n_fields`. Columns that differ between quarters are unioned by name.
- **Rerun safety.** Delta `replaceWhere` replaces only the quarters being loaded, so rerunning never duplicates rows.
- **Checks.** (1) Rows loaded per quarter equal the TSV line count minus the header, counted independently from the raw bytes. (2) Every row has as many fields as its header. The job exits with an error if either fails. Check 2 caught a real quirk (section 7).
- **Compute.** Dataproc Serverless batch, region `us-central1`, runtime 2.3 (Spark 3.5), Delta Lake 3.2.1 from jars in the bucket, run as service account `sec-fin-spark` (no JSON keys).

### Bucket layout

```
gs://sec-fin-lakehouse-g5-lake/
  landing/fsds/2009q1.zip … 2026q3.zip     # raw, never edited (71 files)
  landing/edgar/ , landing/reference/       # EDGAR bulk files and ticker file, dated names
  landing/notes/                           # 80 Notes ZIPs, raw
  landing/live/<date>/<adsh>-xbrl.zip      # live poller: each new filing's XBRL zip, raw
  landing/live_companyfacts/<date>/        # live poller: companyfacts JSON once a filing's numbers are available
  manifest/{fsds,edgar,notes}_manifest.csv
  manifest/live_manifest.csv               # live poller: one row per filing seen (also the "already seen" list)
  lakehouse/bronze/{sub,num,tag,pre}/       # FSDS, Delta, partitioned by _quarter
  lakehouse/bronze/edgar_*/                 # EDGAR, one row per JSON file
  lakehouse/bronze/notes_*/                 # Notes (8 tables), partitioned by _period
  lakehouse/bronze/live_*/                  # live filings and live companyfacts (2 tables)
  code/  jars/  eda/  eda_notes/
```

## 6. Results

**Landing:** 71 ZIPs, 5.32 GiB (equals the 5.71 GB in the proposal), manifest with 71 rows.

**EDGAR landing (2026-11-11):** `companyfacts_20261111.zip` 1,423,778,421 bytes (1.33 GiB) and `submissions_20261111.zip` 1,574,112,446 bytes (1.47 GiB), both matching the SEC's reported size exactly and passing a zip test, plus `company_tickers_20261111.json` (796,325 bytes). Total 2.79 GiB, about 3.0 GB, in `landing/edgar/` and `landing/reference/`. Manifest: `manifest/edgar_manifest.csv`. The SEC rebuilds these archives nightly, so each fetch gets a dated name. The big files were uploaded as composite objects (parallel upload), which Spark and `gcloud` read normally.

**EDGAR Bronze (loaded and checked 2026-11-11):** one row per JSON file, raw JSON text kept as delivered, parsing left to Silver.

| Table | Rows (JSON files) | Uncompressed size | Notes |
|---|---|---|---|
| `bronze/edgar_companyfacts` | 20,571 | 19,498,949,345 bytes (18.2 GiB) | 62 files are empty `{}`; 8 files have no `cik` key |
| `bronze/edgar_submissions` | 997,849 | 5,775,342,757 bytes (5.4 GiB) | Includes the overflow files (`CIK#-submissions-00N.json`) |
| `bronze/edgar_company_tickers` | 1 (whole file) | 796,325 bytes | 10,405 ticker entries |

Checks passed: rows loaded = JSON files in the zip, bytes stored = uncompressed bytes in the zip, every file starts with `{`, file-name CIK matches the CIK inside the JSON for every file that has one (0 mismatches), and every file in the EDGAR manifest was loaded exactly once. With FSDS (32.24 GB extracted, from the proposal), the full collection is roughly 57 GB extracted (the units are mixed, so call it "about 57 GB").

**Notes data sets (landed and loaded 2026-11-13):** 80 ZIPs, about 26.9 GB zipped. The manifest has 80 unique rows and matches the 80 objects in the bucket by name and size.

| Table | Rows |
|---|---|
| `notes_num` | 411,097,501 |
| `notes_pre` | 284,802,844 |
| `notes_txt` | 52,223,180 |
| `notes_tag` | 46,748,691 |
| `notes_cal` | 39,243,559 |
| `notes_dim` | 27,296,368 |
| `notes_ren` | 25,591,059 |
| `notes_sub` | 891,713 |
| **Total** | **887,894,915** |

**Checks:** for every table and period, rows loaded equal the TSV lines minus the header, and every row has the header's field count. 2009q1 has only header lines (0 rows in every table except `dim`, which has 1). Parse rules are in section 7.

**Bronze row counts, all quarters loaded (FSDS):**

| Table | Rows |
|---|---|
| `num` | 188,865,277 |
| `pre` | 46,512,048 |
| `tag` | 4,964,611 |
| `sub` | 440,233 |
| **Total** | **240,782,169** |

The total matches the **240.8 million** measured in the proposal. Each table shows `loaded_quarters=70/71`, because 2009q1 has no data rows. Its check passes with 0 expected and 0 loaded.

**Checks:** every table and quarter shows rows loaded = TSV lines and `bad_width=0`. Example: `num` 2026q3 has 3,905,397 rows, matching the proposal's "about 3.9 million".

### Bronze EDA results (slide 9), full history 2009-2026

Run 2026-11-11 with `code/eda_bronze.py`. One Spark query per question over all of Bronze. CSVs are in `gs://sec-fin-lakehouse-g5-lake/eda/`.

| Question | Result | What it means |
|---|---|---|
| Filers and filings per year, by form | 2009: 477 filers, 941 filings. 2010: 1,504 and 3,903. From 2011 on: about 6,900 to 8,500 filers and 20,000 to 32,700 filings a year. 2026 is partial (Q1-Q3): 7,059 filers, 20,399 filings | **2009-2010 are thin**, and coverage jumps in 2011. Compare peers only from 2011 on. The jump is probably the XBRL phase-in for smaller companies (not verified) |
| Top tags by number of companies | Assets 17,065; LiabilitiesAndStockholdersEquity 16,123; NetIncomeLoss 15,912; operating cash flow 15,893; StockholdersEquity 15,453. No revenue tag appears in the top 25 | Balance sheet, net income and cash flow tags are comparable across companies. **Revenue is spread over many tags**, so the `metric_map` with priority is needed |
| % of facts on custom tags (`version = adsh`) | 16,000,979 of 188,865,277 facts = **8.47%**. By year: highest 12.69% (2009), lowest 6.96% (2017) | About 1 in 12 facts cannot be compared across companies |
| Duplicate facts per (cik, tag, ddate, qtrs, uom), consolidated facts without segments | 99,478,438 rows collapse to 51,624,980 distinct keys. 27,771,538 keys repeat. **47,853,458 excess rows = 48.1%** | Nearly half of consolidated facts are repeats (each 10-K repeats prior-year figures). Silver's "latest filing wins" rule is essential. Whether the repeats have different values was not measured |
| Share of filings later amended | 15,125 of 440,233 filings superseded (`prevrpt = 1`) = **3.44%**. 26,009 filings are amendment forms (/A) = 5.91% | Numbers change after filing for a small but real share of filings |
| Balance sheet identity: Assets vs LiabilitiesAndStockholdersEquity within 1% | 849,954 of 850,556 balance sheets pass = **99.93%** (602 fail) | Bronze data is internally consistent. This is a simple version. The full Assets = Liabilities + Equity check belongs in Silver |

Notes: the duplicate and balance-sheet queries use consolidated facts only (`coreg` empty and no `segments`). Not yet answered: revenue found for each pilot company and quarter, and companyfacts vs NUM for the same accession.

## 7. Data quirks found (use these in EDA)

1. **2009q1 contains only header lines.** All four tables have 0 data rows, so the SEC data effectively starts in 2009 Q2. The ZIP is kept so the file count is complete.
2. **Quoted fields can contain tabs.** In `num` 2026q3, 22 lines from one filing (`0001628280-26-051793`, an investment company) have quoted text fields with embedded tabs. A plain tab split shifted the columns. Bronze now uses a CSV-aware parse for any line containing a quote.
3. **Columns change over time.** Some `num` and `sub` columns exist only in later quarters (for example `segments`), so Bronze unions columns by name and leaves older quarters empty there.
4. **62 EDGAR `companyfacts` files are empty (`{}`).** They are probably entities with no facts. Bronze keeps them as delivered. Silver should skip them.
5. **8 `companyfacts` files have no `cik` key** (small files for investment funds and variable accounts, such as Pruco Life and John Hancock funds). The CIK is in the file name. Silver should take the CIK from the file name (the `cik` column in Bronze), not from inside the JSON.
6. **Notes `txt`: the note text is the last column and contains raw tabs** (tables inside notes). Bronze splits on the first (columns minus 1) tabs and keeps the rest as the value.
7. **Notes: other tables have stray, unclosed quote characters in text fields.** A CSV-aware parse would swallow tabs and strip quotes, so Bronze uses a plain split on tabs. The exception is `dim`: from 2022q4 its `segments` field is genuinely quoted and holds tabs, so `dim` keeps the CSV-aware rule.
8. **Notes file names and sizes.** Quarterly files are `<yyyy>q<n>_notes.zip` (2009q1 to 2025q3) and monthly files are `<yyyy>_<mm>_notes.zip` (Oct 2025 onward). The SEC page lists sizes in MiB. The SEC may later roll monthly files into quarterly ones. Today no filing appears in two files.
9. **Only about half (49.37%) of Notes filings join to FSDS on `adsh`.** Most Notes tags are cover-page values. Filter `txt` to `TextBlock` tags for note text.

## 8. Professor's requirements: where we stand

| Requirement (from his deck) | Status |
|---|---|
| Keep the business question and industry filter | Kept. The filter is part of the dashboard, which is not built yet |
| Spark at the front, PySpark | **Met for Bronze** (open-source PySpark on Dataproc Serverless) |
| Databricks or open-source Spark on Dataproc | **Met. Professor confirmed by email (2026-11-11) that Dataproc is acceptable** as an open-source Spark solution. His proposal feedback had said "PySpark on Databricks", so keep his reply saved |
| Layers on the same Cloud Storage bucket | Bronze done on the bucket. Silver to Platinum not built |
| Google Cloud `us-central1` | Met for bucket and Dataproc batches |
| Compute in zone `us-central1-a` | **Not pinned.** Serverless batches pick their own zone. I could not confirm a way to pin it. Ask him if it matters |
| Process all of history, filter later | **Met.** All 71 quarters loaded; nothing limited to a pilot industry |
| Sources land unchanged with a manifest (`file, bytes, sha256, fetched_at`) | **Met** |
| Bronze checks: rows = TSV lines; each manifest file loaded exactly once | **Met** |
| Idempotent reruns | **Met** (`replaceWhere`; manifest skip) |
| EDGAR APIs: companyfacts, submissions, Auto Loader, daily increments | **Partly met.** Bulk files landed and loaded into Bronze with checks (2026-11-11). The new-filing poller is in progress (see Option C): run by hand on 2 filings, not scheduled yet. Auto Loader is Databricks-only, so incremental loading would be a Spark job over landed files |
| Snowflake reads Gold and Platinum with no copy (Iceberg and Unity Catalog) | Not started. Unity Catalog is Databricks-only, but Snowflake's documented **"Delta Direct"** feature creates Iceberg tables straight from Delta files in Cloud Storage (catalog integration with `CATALOG_SOURCE = OBJECT_STORE`, `TABLE_FORMAT = DELTA`, plus a GCS external volume). So Gold and Platinum can stay Delta on our bucket. Found in Snowflake docs, **not yet tested** |
| EDA questions answered with real numbers on full history | **Partly met.** Six Bronze questions answered (section 6). Revenue per pilot company and companyfacts vs NUM wait for Silver and EDGAR |

Suggested message to the professor: *We ran Bronze with open-source PySpark on Dataproc Serverless in us-central1 instead of Databricks to avoid the trial limit and cost. Is that acceptable? If not, we will move to Databricks on GCP.*

## Week 8: scale and Claude over MCP (professor's proposal feedback)

Proposal score 9/10. The gap he named is **scale**: 32 GB fits on a laptop disk, and if the real analysis runs on 20-50 companies the pipeline never has to work hard. By Week 8 we must do **at least one** of:

| Option | What he asked | How we meet it | Status |
|---|---|---|---|
| **A. Full history through PySpark on Databricks** | Run all 240 M rows, compute ratios for **every** company, filter in the app | Bronze already holds all 71 quarters (240,782,169 rows) via PySpark. Silver to Platinum must compute for all companies. The pilot industry is only an app filter | Bronze done. Silver to Platinum not built. Platform: professor confirmed Dataproc (open-source Spark) is acceptable |
| **B. Add the much larger Financial Statement and Notes data sets** | More volume | Same pattern as FSDS: download script plus Bronze job. 80 ZIPs (67 quarterly, 2009 Q1 to 2025 Q3, plus 13 monthly, Oct 2025 to Oct 2026), about 26.9 GB compressed (25.0 GiB), 4.7 times the FSDS archives. Largest file 810 MiB (2021 Q1). Extracted size not measured (about 150 GB at the FSDS ratio, an estimate) | **Done 2026-11-13.** All 80 files landed and verified, all 8 tables loaded into Bronze (about 887.9 M rows) with every check passed, EDA done. Details in section 6, section 7 and the Notes EDA results below |
| **C. Live poller on EDGAR's latest-filings feed** | New 10-Qs and 10-Ks flow through as they post | A poller reads the SEC XBRL feed and lands each new 10-K, 10-K/A, 10-Q and 10-Q/A, then a daily Spark job loads it to Bronze. See "Option C" below | **In progress** (professor confirmed 2026-11-17 that live pulling is wanted). The poller runs on its own as a Cloud Run job (every 10 minutes, Monday to Friday, 5am to 9pm Chicago time), `bronze_live.py` ran on Dataproc with all checks passed. The daily Spark load of `bronze_live.py` is step 1 of the morning workflow (Cloud Scheduler job `sec-daily-refresh-4am`, 4 AM Chicago time, Tuesday to Saturday); the first unattended run succeeded on 2026-11-24 |

**Our plan:** A is the core of the project, so it is the commitment. B is done. C is now also in scope because the professor asked for it.

### Option C: live poller (design and verified facts)

**Source (checked 2026-11-17).** The SEC XBRL feed `https://www.sec.gov/Archives/edgar/usgaap.rss.xml` lists up to 200 of the latest filings that carry financial statements and refreshes every 10 minutes. Each item has form type, CIK, accession number (`adsh`), filing date, period, assigned SIC, fiscal year end, and a link to the filing's `-xbrl.zip`. It lists every form type, so the poller keeps 10-K, 10-K/A, 10-Q and 10-Q/A (amendments keep the numbers correct). The Latest Filings Atom feed (`browse-edgar?action=getcurrent&type=10-Q&output=atom`) also works and returns 10-Q/A with a 10-Q filter, but it has no SIC and no data link. SEC rules: a descriptive User-Agent and at most 10 requests per second.

**What gets loaded.** The XBRL zip holds the taxonomy files, the filing as a `.htm` with the numbers inline, and the exhibits, and no separate XBRL instance file. Parsing numbers from the HTML is the hard route, so Silver does not do it. Instead: (1) the poller lands the zip unchanged as the raw record, and (2) it asks the `companyfacts` API for that company and lands the JSON as soon as the filing's accession number appears in it (same shape as `edgar_companyfacts`, so Silver reuses that parser). Lag measured on a live filing (2026-11-17): accepted 11:03 Eastern, seen in the feed and its `companyfacts` numbers already present at 11:15 Eastern, so at most about 12 minutes end to end (the poll interval was 10 minutes, so the true lag is lower). One sample. Note the feed's filing date for that filing was the day before its acceptance date, so Silver should use the accepted time for freshness. The manifest records `cf_status`: `pending`, `ready`, `gave_up` (after 48 hours) or `seeded`.

**Flow.** `live_poller.py` (hand-run now; later Cloud Scheduler plus Cloud Run every 10 minutes) lands files and updates `manifest/live_manifest.csv`. `bronze_live.py` runs once a day, early morning US Central, never at the same time as another Spark batch (only one Serverless batch fits the CPU quota), and writes `bronze.live_filings` (one row per manifest row) and `bronze.live_companyfacts`. Checks: manifest lines equal Bronze rows, field counts, unique `adsh`, every landed zip matches the manifest size, every ready filing's `companyfacts` file is loaded once and contains its accession number.

**Run once before going live:** `live_poller.py --seed-only --apply` marks the filings already in the feed as seen so only later filings are landed. Done 2026-11-17 (99 filings in the manifest: 2 practice landings and 97 seeded).

**Silver (live part).** Silver keeps one row per `adsh`, the latest filing wins, and a filing that a later amendment replaces is marked superseded. Live filings follow the same rule against the quarterly FSDS file. Silver for live filings starts with the metadata and the `cf_status` flag, and takes numbers from `live_companyfacts`.

**Cloud setup (2026-11-17).** The poller runs as Cloud Run job `live-poller` in `us-central1`, built from `code/cloudrun/` (Dockerfile, requirements) and `live_poller.py` with `STORE=lib` (Python storage library plus a lock object `manifest/live_poller.lock`, taken over after 20 minutes). Arguments: `--bucket sec-fin-lakehouse-g5-lake --apply --max-new 50`, no retries, 600 s timeout, 1 vCPU, 512 MiB. It runs as service account `sec-live-poller`, which has `objectAdmin` on the bucket only. The contact email is a Secret Manager secret `sec-contact-email` stored in `us-central1` only (the organization's location rule blocks global secrets), read by the job as `SEC_CONTACT_EMAIL`; it is in no file. Cloud Scheduler job `live-poller-every-10min` (`*/10 5-20 * * 1-5`, America/Chicago) starts it through service account `sec-scheduler`, which can only run that job. A scheduler-started run completed on its own at 11:30 Chicago time. Off switch: `gcloud scheduler jobs pause live-poller-every-10min --location=us-central1`. To redeploy after editing `live_poller.py`: copy it, `Dockerfile` and `requirements.txt` into one folder and rerun `gcloud run jobs deploy live-poller --source .` with the same options.

**First failure (2026-11-17 20:40 Chicago).** One run out of about 95 stopped with HTTP 429 from the SEC on a `companyfacts` request, which is the SEC's rate limit. Our own rate is about 4 requests per second at most, so a likely cause is that Cloud Run shares outgoing IP addresses with other customers (a guess, not verified). Later runs worked. The poller now saves its progress to the manifest before stopping on a 403 or 429, so landed filings are not left out of the manifest (the Bronze check would flag them as stray zips).

**Second 429 and failure rate (checked 2026-11-19).** Of 180 runs from 2026-11-17 to 2026-11-18, 178 completed and 2 stopped with HTTP 429: `live-poller-95j2q` (2026-11-18 02:40 UTC) and `live-poller-vcc48` (2026-11-18 19:20 UTC). The second one hit the feed request itself (`usgaap.rss.xml`), the first request of the run, so our own request rate is probably not the cause (the shared-IP guess above is still unverified). About 1% of runs, and the next 10-minute run succeeded each time, so no filings were lost. **Fix (deployed 2026-11-19, about 15:15 UTC):** on a 429 the poller now waits 30 seconds and retries once per run; a second 429, or any 403, still stops the run (and the manifest is saved first), so a throttled address is never hammered. The retry logic was tested with mocked responses (429 then OK, 429 twice, 403, and a later 429 in the same run). The redeployed job kept its settings (service account `sec-live-poller`, 600 s timeout, `--bucket … --apply --max-new 50`), and the first scheduled run on the new code (15:20 UTC) completed. The retry itself has not yet been seen on a real 429; the log line to look for is "HTTP 429: waiting 30s, then one retry". This lowers the failure rate but cannot guarantee zero failures if the SEC throttles for longer than the wait. Hourly polling would reduce exposure further if failures persist.

**Two more 429 failures after the retry was deployed (checked 2026-11-20).** `live-poller-lwt8t` (2026-11-19 17:30 UTC) got its feed, then a 429 on a `companyfacts` request; `live-poller-bkk67` (18:10 UTC) got a 429 on the first request (the feed). In both the 30-second retry fired and the SEC answered 429 again, so the run stopped (progress saved first). The next run succeeded each time. Four failures in total so far (the first one has dropped out of the 200-run list), about 1% of runs. The Bronze and Silver checks on 2026-11-20 passed with no missing filings, so the decision is to leave it as is and recheck the failure count in a few days. Option if it becomes more frequent: wait 30, 60, then 120 seconds (up to two retries per run); a static outgoing IP (Cloud NAT) would cost money and is not planned.

**8-K extension for the recent filings feed (deployed 2026-11-20).** The group agreed (Gain, option B) to keep the 10-K and 10-Q polling and add 8-Ks, used only for a "Recent SEC filings" part of the dashboard (2 or 3 newest filings per company with type, date, description and link) and not in the financial calculations. The XBRL feed already lists 8-Ks (they carry cover-page XBRL), so the poller keeps `8-K` and `8-K/A` too. For them it stores `company_name` and `filing_link` from the feed, opens the filing's index page and takes the SEC's own item label from its "Items" box as `description` (for example "8-K: Item 5.02: Departure of Directors or Certain Officers…"; Item 9.01 is dropped when another item is listed, and the text is cut at 300 characters), downloads no zip, makes no `companyfacts` request, and sets `cf_status = not_applicable`. 10-K and 10-Q rows get "Annual report" or "Quarterly report" (and "Amended …") as description, and rows written before these columns existed are filled in the same way, so every manifest row has the same format. `--max-8k 30` caps the page requests per run (a dry run on 2026-11-20 found 145 new 8-Ks among the feed's 200 items, so the first runs worked through the backlog 30 at a time). If a page has no Items box the description is the plain label "8-K (see filing for details)". Checked on 6 real filing pages (all had an Items box) and on the first run (30 rows recorded, company names and item labels filled in). `silver_live.py` carries the three new columns into `silver/edgar/live/filing` (and limits `superseded_by` to 10-K and 10-Q). **Bronze bug found and fixed (2026-11-20):** `bronze_live.py` checked each manifest line's width by splitting on commas, so a quoted company name such as "Aether Holdings, Inc." counted as an extra column and would have made the 4 AM batch report `bad_width` and exit 1. The check now counts fields with a CSV reader (tested: old check flagged 1 line, new check 0). Run by hand on Dataproc the same afternoon: Bronze passed all three checks (317 manifest lines, 19 columns, 90 8-K rows `not_applicable`, 129 ready filings, 130 zips, no stray or missing), and Silver passed all four (317 filing rows, 129 ready, 45,468 fact rows). The first scheduled run on the new code is the 4:00 and 4:30 AM pair on 2026-11-21. Not built: summaries of what an 8-K says (the label only says the kind of event), outside news, and 8-Ks before 2026-11-20. Ideas for later are in `notes_8k_feed_and_news_research.md`.

**First unattended Bronze load (2026-11-19 04:00 Chicago).** Scheduler-started batch `3bc7932c-6349-4eee-a435-4ac9112dd50f` finished SUCCEEDED and all checks passed: 168 manifest lines = 168 `live_filings` rows, 71 manifest zips = 71 landed zips (no missing, stray or size mismatch), 70 ready filings = 70 `live_companyfacts` files (no duplicates, CIK mismatches or missing accession numbers). One landed zip was still waiting for its `companyfacts` numbers (`pending`).

**First unattended Bronze and Silver pair (2026-11-20).** Scheduler-started batches `3debf253-aef3-48b8-89a9-d15e12db0fca` (10:00 UTC, `bronze_live.py`) and `3efa6fe8-ae75-4c92-8b30-de9000b8bb6d` (10:30 UTC, `silver_live.py`) both finished SUCCEEDED with all checks passed. Bronze: 209 manifest lines = 209 rows, 112 zips (none missing, stray or mismatched), 111 ready filings with 110 companyfacts files loaded and no duplicates, mismatches or missing accession numbers (the likely reason for 111 vs 110 is two filings of one company handled in the same poller run, which share one file; not verified). Silver: 209 filing rows and 38,766 fact rows, no duplicates, orphans or missing facts for any of the 111 ready filings. Two hand-started batches earlier that morning (07:24 and 07:31 UTC) finished before the scheduled ones, so there was no CPU quota clash.

**Limits and unverified.** The feed holds only the latest 200 items, so a long gap, or a very busy filing day with a slower poll, could miss filings. A catch-up from the SEC daily index is not built or verified. Cost of the scheduled version is not measured: Billing must be checked (estimate: Cloud Run and Scheduler inside the free tier, which is unverified). If cost is a concern, switching to hourly cuts runs by about 6 times. **Daily Spark load (scheduled 2026-11-18).** Cloud Scheduler job `live-bronze-daily` (`0 4 * * 2-6`, America/Chicago) posts a Dataproc Serverless batch for `gs://sec-fin-lakehouse-g5-lake/code/bronze_live.py` through the Dataproc batches API, using service account `sec-scheduler` (granted `dataproc.editor` on the project and `serviceAccountUser` on `sec-fin-spark`). The first test right after granting failed with PERMISSION_DENIED (code 7), most likely because new permissions take a few minutes to apply; a retry about 12 minutes later worked and the batch `18ee5025-6ee9-4d7c-94e8-18d83c0f73f0` finished with all checks passed (46 ready filings, 47 zips). The batch runs the copy of `bronze_live.py` in the bucket, which `submit_batch.sh` overwrites, so rerun `bash submit_batch.sh bronze_live.py` after editing it. Since 2026-11-24 this job is paused and the same step runs inside the morning workflow (`sec-daily-refresh-4am`); to stop the morning run, pause that job instead. Known race: `bronze_live.py` now reads the manifest once and uses that snapshot, but a zip that the poller lands just after the snapshot, before it rewrites the manifest, would show as a stray zip. The 4 AM run is outside the poller's hours (5 AM to 9 PM), so it is safe; a manual run during the day could hit it, and then a rerun fixes it.

**Claude over MCP is a commitment, not "if feasible".** Update the proposal wording from "if feasible" to "will". Owners: Misa and Ellena. Scope in two tiers:

1. **Core (commit):** a Snowflake semantic view over Gold and Platinum, exposed through the Snowflake-managed MCP server (Cortex Analyst tool), with Claude connected as a custom connector. Claude answers "which companies are improving or declining, and how do they compare with industry peers?" using one definition per metric.
2. **Drivers (stretch, needs the Notes data sets):** Claude answers follow-up "why" questions with evidence. Structured facts (segment revenue, debt detail, leases from the Notes `num` data) go in a semantic view. Note text goes in a Cortex Search service, limited to the pilot industry or a few note types to control volume and cost. Claude must cite the filing (accession number and EDGAR link) and say "not found" when the notes do not explain a change. The Notes data sets hold financial statement notes, not management's discussion (MD&A), so they show **what changed**, not always **why**. Cost of Cortex Search and the Notes table list are unverified. Each MCP tool needs its own grant, and the role must not be granted to PUBLIC.

### Data sources (all free, all from the SEC)

| Source | What it holds | Size | In Bronze (2026-11-13) |
|---|---|---|---|
| **Financial Statement Data Sets (FSDS)**, 71 quarterly ZIPs, 2009 to 2026 | Filings (`sub`), reported numbers (`num`), tag definitions (`tag`), statement layout (`pre`) | 5.32 GiB zipped | Done: 240,782,169 rows, all checks passed |
| **EDGAR `companyfacts`** | Every XBRL fact per company, one nested JSON file per company | about 1.4 GB zipped | Done: 20,571 files (62 empty, 8 without a `cik` key) |
| **EDGAR `submissions`** | Filing history, tickers, former names, industry code (SIC) per company | about 1.6 GB zipped | Done: 997,849 files |
| **EDGAR `company_tickers.json`** | Ticker to CIK lookup | small | Done: 10,405 entries |
| **Financial Statement and Notes data sets**, 80 ZIPs (67 quarterly, 13 monthly) | The same tables plus note text (`txt`), dimensions (`dim`), report names (`ren`), calculations (`cal`) | about 26.9 GB zipped | Done: all 80 landed and verified, 887,894,915 rows in 8 tables, all checks passed |

### What Claude over MCP can and cannot answer

| Question type | Data used | Can Claude answer? | Limit |
|---|---|---|---|
| Which companies are improving or declining, and how do they compare with peers? | Gold and Platinum ratios (FSDS and EDGAR) | **Yes** (core tier) | Only as good as the ratio definitions. Silver must handle duplicate facts (48.1% in the EDA) and superseded filings (3.44%). Coverage for 2009 and 2010 is thin |
| What changed inside a segment, or in debt or leases? | Notes `num` and `dim` | **Yes**, when the company reports it | Only companies that tag that detail. It gives amounts, not reasons |
| What does the filing say about a policy, covenant or lease term? | Notes `txt` through note-text search | **Yes**, with the filing cited | Needs the extra search tool. Planned for the pilot industry or a few note types, to control cost |
| Why did revenue or profit change? | Notes only | **Partly** | The Notes hold financial statement notes, not management's discussion (MD&A). Claude must say "not found in the notes" when they don't explain it |
| What was filed this week? | Bulk files are a snapshot | **No** (until option C) | Needs the live EDGAR poller, which is not started |
| Stock prices, forecasts, buy or sell advice | Not in our data | **No** | Out of scope. Not financial advice |

Status: none of the MCP pieces are built yet (Misa and Ellena). Every "Yes" above is the design, not a tested result.

### Notes EDA results (run 2026-11-13, `code/eda_notes.py`; CSVs in `gs://sec-fin-lakehouse-g5-lake/eda_notes/`)

| Question | Result | What it means, and limits |
|---|---|---|
| Volume | 891,713 filings; about 887.9 M rows over 8 tables (`num` 411,097,501; `pre` 284,802,844; `txt` 52,223,180) | Filings per year grow from about 1 K in 2009 to about 100 K in 2023 to 2025. 2026 is partial (to October) |
| Do monthly files overlap quarterly ones? | 0 filings appear in more than one file | No duplicates today. Recheck when the SEC rolls monthly files into a new quarter |
| Do Notes filings join to FSDS on `adsh`? | Only 49.37% (440,223 of 891,713) are also in FSDS `sub` | Likely because the Notes data also holds other filing types with cover-page data (for example, the most common tags are cover-page tags such as `EntityRegistrantName`, in 891,330 filings). **Not yet verified by form type**; join on `adsh` and expect about half to match |
| Note types in `txt` | Most common text blocks by number of filings: Commitments and Contingencies 300,663; Income Taxes 270,525; Accounting Pronouncements 274,747; Debt 219,276 | Use text-block tags (names ending in `TextBlock`) for note search, because most `txt` rows are short cover-page values |
| Text length | Median 10 characters; 90th percentile 1,909; 99th 13,295; maximum 590,563 | The median is tiny for the reason above. Long notes are the exception, so plan chunking |
| Empty text | 87,792 rows (0.17%) | Negligible |
| Stored text length vs `srclen` and `txtlen` | `srclen` > `txtlen` in 36.17% of rows. The stored text is shorter than `txtlen` in 22.98% of rows (12,001,847), a flat 20% to 30% every year | Per the Notes data dictionary, `srclen` is the byte size of the original value and `txtlen` the length of the whitespace-normalized value. Samples show gaps of only 1 to 6 characters for long notes, blank originals for the 8,114 empty rows, and no size cap, so this looks like whitespace handling, not truncation. That is a reading of samples, not proof. Use `value` as delivered and do not assume `length(value) = txtlen`. |
| Facts with a dimension (segment or other breakdown) | 16% in 2009, about 58% to 60% in 2012 to 2023, 63.93% in 2026 | Most Notes numbers are breakdowns, which is what segment, debt and lease questions need |
| Coverage of 10-K and 10-Q filings by note type (guessed tag patterns) | Segment: 51% to 57% in 2011 to 2024, then 87.69% (2025) and 92.91% (2026). Lease: 4.14% (2009), 24.82% (2012), 75.15% (2019), about 61% to 64% since 2021. Debt: 72% to 85% | The 2025 segment jump and the 2019 lease jump probably follow new accounting rules (segment expense disclosures, lease standard). **That is my reading, not verified.** The debt figure is overstated: the pattern also catches debt-securities investment notes (61,620 filings) |


## 9. Next steps

1. Hand Bronze (FSDS, EDGAR, Notes) to Gain for Silver, using the quirks in section 7. Silver must skip empty EDGAR files, take the CIK from the file name, and keep the latest filing per fact.
2. Misa and Ellena: test Snowflake "Delta Direct" against the bucket, then the semantic view and the Claude over MCP tools (section "What Claude over MCP can and cannot answer").
3. After Silver: revenue per pilot company and quarter, and a check of EDGAR `companyfacts` against FSDS `num`.
4. Option C (live EDGAR poller): the poller and the daily Spark load (`bronze_live.py`) are both scheduled and have run on their own (first unattended load 2026-11-19, all checks passed). The professor confirmed on 2026-11-19 that this design (poller every 10 minutes plus a scheduled daily Bronze load) meets the requirement, and that polling plus a scheduled load is fine on free credits as long as the live feed is running and visible in the demo. Next: check the Billing credit balance and expiry, keep the poller running and show it in the demo (executions list, `live_filings` rows by `first_seen_utc`), and tell Gain the live table includes amendments.

**Professor feedback to act on (2026-11-19):** (1) what is left to build is Silver through Platinum, Snowflake reading Gold and Platinum, and the app; (2) give the business problem its own slide (who the analyst is and what decision they make); (3) batch vs streaming into Bronze is settled as above.
5. Ask the professor whether the compute zone `us-central1-a` must be pinned.
6. EDGAR bulk URLs used: `https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip`, `https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip`, `https://www.sec.gov/files/company_tickers.json` (rebuilt nightly by the SEC).

## 10. Extra free data (optional, pick about two)

| Source | Free? | Joins on | Why |
|---|---|---|---|
| **FRED macro** (rates, CPI, GDP) | Free API key | date | Real vs nominal growth; small and easy |
| **SEC insider transactions** (Forms 3/4/5) | SEC, free | issuer `cik` | Clean CIK join; "do insiders buy before numbers improve?" |
| **SEC Financial Statement and Notes data sets** | SEC, free | `adsh`, `tag` | Much larger; strengthens the big-data case |
| **SEC Form 13F data sets** | SEC, free | CUSIP / name | Institutions vs company health, but needs a CUSIP mapping |
| **BigQuery SEC public dataset** | Free tier (1 TB queries/month) | `adsh`, `cik` | Cross-check of our parsing inside Google Cloud. Same SEC source, so it checks parsing, not SEC accuracy. Table paths unverified |
| **Snowflake Public Data (Free)** | Free, about 3-month lag | `cik`, `ticker` | SEC tables for validation and daily prices. Lives in Snowflake, not the bucket, so use it to cross-check there. Table names and free-tier scope unverified |

Check each license before publishing. File sizes were not verified.

## 11. Open questions and unverified items

- Dataproc vs Databricks is settled (professor confirmed Dataproc). Still open: whether zone `us-central1-a` must be pinned, and testing Snowflake Delta Direct against our bucket (Misa). Notes for that test: the Snowflake account should be on Google Cloud `us-central1`; Snowflake uses one GCS service account per account, which needs read access (`storage.buckets.get`, `storage.objects.get`, `storage.objects.list`) on the bucket; write Gold and Platinum as plain Delta (avoid row tracking, change data feed and protocol upgrades); Snowflake streams are not supported on partitioned Delta tables.
- Snowflake free-listing table names and terms. FRED terms. Sizes of the optional SEC datasets.
- How Snowflake will read Gold and Platinum without Unity Catalog (Misa).
- Cost: the budget alert is $10 and only warns. The billing report showed a very small amount after the full run, but reports lag, so recheck.

## 12. References

- [SEC Financial Statement Data Sets](https://www.sec.gov/data-research/sec-markets-data/financial-statement-data-sets) and its [field documentation](https://www.sec.gov/files/financial-statement-data-sets.pdf)
- [SEC EDGAR APIs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces)
- [SEC: Accessing EDGAR Data (fair access)](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data)
- [Snowflake Public Data (Free)](https://app.snowflake.com/marketplace/listing/GZTSZ290BV255/snowflake-public-data-products-snowflake-public-data-free)
- Professor's deck: *ADSP31011_Group5_SEC_Architecture_and_EDA.pptx*
