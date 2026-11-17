# CLAUDE.md: SEC Financial Health Pipeline (Ruby Kang's ingestion part)

Context for Claude when resuming this project. Read README.md for the full design and results.

## Project

University project (ADSP 31011 Cloud Native Data Engineering, Group 5). A pipeline that answers: which public companies are improving or declining financially, and how do they compare with peers in the same industry? User: Ruby Kang, owner of **Sources → Land → Bronze**. The professor's feedback deck (`ADSP31011_Group5_SEC_Architecture_and_EDA.pptx`) defines the architecture. Everything must align with it.

## Professor's design (do not deviate without saying so)

- Spark at the front (PySpark). Databricks on GCP, or open-source Spark on Dataproc.
- Lakehouse layers on one Cloud Storage bucket: Bronze, Silver, Silver Enriched, Gold, Platinum. SCD2 company history and surrogate keys in Gold.
- Google Cloud `us-central1` only, compute zone `us-central1-a`. Snowflake reads Gold and Platinum with no copy (Iceberg), then marts, semantic view, Streamlit, Claude over MCP.
- Process ALL history (2009 to today). The pilot industry is a dashboard filter, not a load limit.
- Bronze: sources land unchanged with a manifest (file, bytes, sha256, fetched_at). Checks: rows per file = TSV lines; every manifest file loaded exactly once.

## Fixed names

| Thing | Value |
|---|---|
| GCP project | `sec-fin-lakehouse-g5` |
| Bucket | `gs://sec-fin-lakehouse-g5-lake` (regional `us-central1`) |
| Service account | `sec-fin-spark@sec-fin-lakehouse-g5.iam.gserviceaccount.com` (no JSON keys) |
| Spark | Dataproc Serverless batches, runtime 2.3, Delta Lake 3.2.1 jars from `gs://…/jars/` |
| Budget | $10 alert (warns only) |
| GitHub (private, owner RubyKang55) | https://github.com/RubyKang55/ADSP-31011-Group5-Final-Project. Files are uploaded through the browser, so after editing a file here, re-upload it there |

## Status (2026-11-12)

Done: GCP setup; 71 FSDS ZIPs landed (5.32 GiB) with manifest; Bronze `sub/num/tag/pre` for all quarters, all checks passed; total 240,782,169 rows (matches the proposal's 240.8 M).
Bronze EDA run 2026-11-11 (`code/eda_bronze.py`, results in README section 6; CSVs in `gs://…/eda/`). Highlights: 8.47% custom-tag facts, 48.1% duplicate consolidated facts, 3.44% filings superseded, 99.93% balance-sheet identity pass, 2009-2010 coverage thin.
EDGAR files landed 2026-11-11: `companyfacts_20261111.zip` (1,423,778,421 bytes), `submissions_20261111.zip` (1,574,112,446 bytes), `company_tickers_20261111.json`; manifest `manifest/edgar_manifest.csv`. `bronze.edgar_*` loaded 2026-11-11 (all checks passed): 20,571 companyfacts files (62 empty `{}`, 8 with no `cik` key), 997,849 submissions files, 10,405 ticker entries. Not started: Silver and later (other members).

Notes (option B): Gain and Misa agreed on 2026-11-12. All 80 files landed with `04_notes_pilot.sh all` and verified 2026-11-13 (manifest 80 unique rows = 80 bucket objects, names and sizes match). Full Bronze load 2026-11-13 (batch b5c80792608942f489800dc1c3d1067f, about 2 h): row counts match raw lines, but RESULT: FAIL because 69 rows (tag 17, ren 19, pre 28, num 5) have a wrong field count in older quarters. Cause (probe batch b31be9f48b9a4dd49574d38f0788e394): stray quotes in text fields broke the CSV-aware parse; plain split is right. `bronze_notes.py` now splits plain on tabs for all tables except `txt` and has `--tables`. Reloaded all 80 periods with a plain split for `num`, `cal`, `pre`, `tag`, `ren`, `sub`: all checks passed, totals equal the first load. `dim` failed width in 19 periods with plain split (its `segments` field has real quoted tabs from 2022q4 on), so `bronze_notes.py` keeps the CSV rule for `dim` only. `dim` reloaded with the CSV rule: ALL CHECKS PASSED (batch 10fec5593832405fbf2afc231d85af53, about 3 min). Notes Bronze is complete: 8 tables, about 887.9 M rows. Notes EDA run 2026-11-13 (batch e89816cc7c97447681f282e526000b27, about 12 min), results are in the README. Open: `srclen` is bytes of the raw value, `txtlen` is the length of the whitespace-normalized value (readme.htm); 36% of txt rows have srclen > txtlen (expected, markup stripped), and 22.98% have stored text shorter than txtlen with no sign of a size cap (probe batches d2bdfc75f35747f0b8bc40dc347e6403 and 71c513da59e147ddb72ef7674aaf2db5; samples show gaps of only 1 to 6 characters for long notes and blank originals for the 8,114 empty rows, so likely whitespace handling, not truncation; run p7 in `probe_notes_truncation.py` to measure gap sizes), whether the 50% non-join with FSDS is other form types (count by `form`), and the coverage tag patterns are guesses. Next: hand over to Gain and Misa. Only one Serverless batch can run at a time (CPU quota). Read a finished batch's output with `gcloud storage cat "<driveroutput path>"` (path printed by `describe`); `get_batch_output.sh` was missing in that Cloud Shell. Gotcha: a leftover `nohup` copy ran alongside a second copy and caused size/upload errors; check `pgrep -af 04_notes_pilot` before starting one. Cloud Shell can lose its gcloud login (rerun `gcloud auth login`). After that: `bronze_notes.py --files=all`, then a Notes EDA (`eda_notes.py`, not yet written). Pilot 2026-11-12: `04_notes_pilot.sh` landed 2009q4, 2021q1, 2026_10 (SEC page "MB" is MiB). `bronze_notes.py` passed all checks for 2009q4 + 2026_10. Notes `txt.tsv` has raw tabs in the last column (value): split on the first 19 tabs. 2021q1 (810 MiB, largest) also passed, so memory is fine. Next: wait for Misa/Gain to approve, then extend `04_notes_pilot.sh` to land all 80 files (about 26.9 GB, Cloud Shell download about 3.5 MiB/s, so roughly 2 hours, resumable) and run `--files=all`. Monthly files get rolled into quarterly ones later: never load both.

Live poller (option C, professor confirmed 2026-11-17 that live pulling is wanted): decisions made with Ruby: poll the SEC XBRL feed `usgaap.rss.xml` (latest 200 filings, refreshed every 10 min), keep 10-K, 10-K/A, 10-Q, 10-Q/A; land each filing's `-xbrl.zip` unchanged plus the company's `companyfacts` JSON once the accession number appears in it (measured on one live filing 2026-11-17: accepted 11:03 Eastern, landed with numbers ready at 11:15, so at most about 12 minutes; its feed filing date was the day before acceptance, so use accepted time for freshness; one sample; the zip has no separate XBRL data file, numbers are inline in the .htm, so Silver does not parse it); daily Spark load (early morning US Central, never at the same time as another batch). Ruby also takes the live part of Silver (metadata plus `cf_status` first, numbers from `live_companyfacts`). Done: `05_check_live_feed.sh` and `06_check_live_filing.sh` run; `live_poller.py` run by hand 2026-11-17 (2 filings landed with sha256, numbers ready, then `--seed-only --apply` marked 97 more as seen; manifest 99 rows). A real new 10-Q then landed on its own during a manual loop (accession 0001493152-26-052463, numbers ready; manifest 100 rows). `bronze_live.py` ran on Dataproc 2026-11-17 (batch 6e11055a8e3d4fe2ba7ecf96fe130a32, about 2 minutes): `RESULT: ALL CHECKS PASSED`, `live_filings` 100 rows (3 ready, 97 seeded), 3 zips matched the manifest, 3 `companyfacts` files loaded. Not done: scheduling (Cloud Scheduler plus Cloud Run), lock against overlapping runs, catch-up from the SEC daily index (unverified), telling Gain and Ellena, deck and Billing check. `live_poller.py` calls `gcloud`, so it runs in Cloud Shell only. Contact email is read from `SEC_CONTACT_EMAIL` and never printed.

## How things are run

The user runs commands in **Google Cloud Shell**, not on a laptop. Claude cannot run anything in their cloud account and has no web fetch, so Claude writes commands and scripts and the user pastes the output back. Never claim a job ran unless the user showed the output.

Scripts live in `code/`: `00_setup_gcp.sh`, `01_download_fsds.sh`, `02_upload_jars.sh`, `03_download_edgar.sh`, `04_notes_pilot.sh` (modes probe, download, all, peek), `bronze_fsds.py`, `bronze_edgar.py`, `bronze_notes.py`, `eda_bronze.py`, `eda_notes.py` (written 2026-11-13, not yet run), `submit_batch.sh`, `get_batch_output.sh`, and for the live poller `05_check_live_feed.sh`, `06_check_live_filing.sh`, `live_poller.py`, `bronze_live.py`. Commands are in README section 5.

## Gotchas already learned

- 2009q1 ZIP has header-only files (0 rows). Data effectively starts 2009q2. Total is 71 files.
- `num.txt` has quoted fields containing tabs. Bronze uses a CSV-aware parse for lines with a quote.
- Columns differ across quarters (for example `segments`). Union by name.
- Dataproc Serverless has no internet: Delta jars must be in the bucket. The subnet needs Private Google Access.
- Pasting long heredocs into Cloud Shell can look garbled on screen. Verify with `wc -l`, `grep -c gcloud` (expect 0) and `python3 -c "import ast; ..."`.
- `gcloud storage du` needs `--summarize --readable-sizes`, not `-h`.
- Streaming `curl | gcloud storage cp -` truncated both big EDGAR zips at about 110 MB (twice). Download to local disk with resumable `curl -C -`, verify size and zip, then upload. That worked first time. The SEC itself did not drop the connection.
- Cloud Shell's Upload does not always replace an existing file. After editing a script, check the Cloud Shell copy (for example `grep`) before running it.
- EDGAR `companyfacts`: 62 files are empty `{}` and 8 have no `cik` key. Take the CIK from the file name. My first two guesses about the failing check (parser limit, all empty) were wrong; measure with a sample before guessing.
- Cloud Shell loses scrollback. Use `code/get_batch_output.sh <BATCH_ID>` to reread a finished batch.

## Open items

- **Professor's written proposal feedback (9/10):** the gap is scale. By Week 8 do at least one of (A) full 240 M-row history through PySpark **on Databricks**, ratios for every company, filter in the app; (B) add the much larger Financial Statement and Notes data sets; (C) live poller on EDGAR's latest-filings feed. Also commit to Claude over MCP (not "if feasible"). See README "Week 8" section.
- **Settled 2026-11-11:** the professor confirmed by email that Dataproc (open-source Spark) is acceptable, so no Databricks subscription is needed. Open: whether zone `us-central1-a` must be pinned (Serverless picks its own zone), and testing Snowflake "Delta Direct" (Iceberg table created straight from Delta files in GCS via catalog integration `OBJECT_STORE` + `TABLE_FORMAT = DELTA` and a GCS external volume) for the zero-copy read. Found in Snowflake docs, not tested. See README section 11.
- EDGAR bulk URLs and sizes are verified (landed and loaded 2026-11-11). The Notes URLs and sizes are verified too (probe 2026-11-12).
- Unity Catalog and Auto Loader are Databricks-only. On Dataproc, EDGAR incremental loading and the Snowflake zero-copy path need a different design (not verified).
- Snowflake free listing table names, FRED terms, optional SEC dataset sizes are unverified.

## Rules for Claude on this project

- **Keep everything in the `sec-financial-project/` folder, located at `C:\Users\nnaay\OneDrive\Desktop\sec-financial-project`.** All new code goes in `code/`, docs stay at the top level of this folder, and it is shared with the group. Update `README.md` (status, results) whenever something is built or run.
- Check every suggestion against the professor's deck. Say plainly when something deviates or is unverified.
- The user does not want to pay. Avoid anything that creates cost without a heads-up (Databricks Marketplace trial, clusters left running). Remind about the budget alert.
- Keep the user's email private. Do not put it in documents. Scripts read it from `SEC_CONTACT_EMAIL`.
- Keep answers short and give copy-paste commands with a clear "done when" check.
- Do not make up numbers. Use only what the user's outputs showed.
