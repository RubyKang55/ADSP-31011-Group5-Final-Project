# Ingestion: landing, Bronze and the live poller

This page covers the first part of the pipeline: SEC sources, landing in Cloud Storage, and Bronze Delta tables, plus the live poller that lands new filings every 10 minutes. Silver for the live data is in [04_live_filings_8k_summaries.md](04_live_filings_8k_summaries.md); the daily schedule is in [06_orchestration.md](06_orchestration.md).

## 1. Data sources (all free, all from the SEC)

| Source | What it holds | Size | In Bronze (2026-11-13) |
|---|---|---|---|
| **Financial Statement Data Sets (FSDS)**, 71 quarterly ZIPs, 2009 to 2026 | Filings (`sub`), reported numbers (`num`), tag definitions (`tag`), statement layout (`pre`) | 5.32 GiB zipped | Done: 240,782,169 rows, all checks passed |
| **EDGAR `companyfacts`** | Every XBRL fact per company, one nested JSON file per company | about 1.4 GB zipped | Done: 20,571 files (62 empty, 8 without a `cik` key) |
| **EDGAR `submissions`** | Filing history, tickers, former names, industry code (SIC) per company | about 1.6 GB zipped | Done: 997,849 files |
| **EDGAR `company_tickers.json`** | Ticker to CIK lookup | small | Done: 10,405 entries |
| **Financial Statement and Notes data sets**, 80 ZIPs (67 quarterly, 13 monthly) | The same tables plus note text (`txt`), dimensions (`dim`), report names (`ren`), calculations (`cal`) | about 26.9 GB zipped | Done: all 80 landed and verified, 887,894,915 rows in 8 tables, all checks passed |


## 2. How to run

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
| 13. Live Silver | `bash code/submit_batch.sh silver_live.py` (add `--check-only` to recheck) | `lakehouse/silver/edgar/live/filing` and `.../live/fact`; step 2 of the morning workflow. Details: [04_live_filings_8k_summaries.md](04_live_filings_8k_summaries.md) |
| 14. Recent filings | `bash code/submit_batch.sh silver_recent_filing.py`, then `silver_recent_filing_enriched.py` (both accept `--check-only`) | `silver/edgar/recent_filing` and `silver_enriched/recent_filing_enriched`; steps 3 and 4 of the morning workflow. Details: [04_live_filings_8k_summaries.md](04_live_filings_8k_summaries.md) |
| 15. 8-K summaries (Cloud Run, not Spark) | `gcloud run jobs execute summarize-8k --region us-central1` (the job runs `code/summarize_8k.py`; dry run unless `--apply`) | `lakehouse/silver_enriched/recent_filing_summary/summaries.parquet`; step 5 of the morning workflow. Details: [04_live_filings_8k_summaries.md](04_live_filings_8k_summaries.md) |
| Lost the log? | `bash code/get_batch_output.sh <BATCH_ID> "^TABLE\|^RESULT"` | Reprints saved driver output |


### What each piece does

- **Land (no Spark).** `01_download_fsds.sh` downloads each ZIP with a descriptive `User-Agent` (SEC fair access), tests it, uploads it unchanged, and appends a manifest row: `file, source_url, bytes, sha256, fetched_at`. About 1 request per second (the SEC limit is 10). Quarters already in the manifest are skipped.
- **Bronze (PySpark).** `bronze_fsds.py` reads the ZIPs as binary with `sc.binaryFiles`, so each ZIP becomes its own Spark task. Tasks stream the four TSVs, split rows (quoted fields go through Python's CSV parser because they can contain tabs), and write Delta tables partitioned by `_quarter`. Every column stays text. Lineage columns: `_quarter`, `_source_file`, `_ingested_at`, `_n_fields`. Columns that differ between quarters are unioned by name.
- **Rerun safety.** Delta `replaceWhere` replaces only the quarters being loaded, so rerunning never duplicates rows.
- **Checks.** (1) Rows loaded per quarter equal the TSV line count minus the header, counted independently from the raw bytes. (2) Every row has as many fields as its header. The job exits with an error if either fails. Check 2 caught a real quirk (see [data_quality_and_eda.md](data_quality_and_eda.md)).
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


## 3. Bronze results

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

**Checks:** for every table and period, rows loaded equal the TSV lines minus the header, and every row has the header's field count. 2009q1 has only header lines (0 rows in every table except `dim`, which has 1). Parse rules are in [data_quality_and_eda.md](data_quality_and_eda.md).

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


EDA on Bronze, data quirks and the Notes EDA are in [data_quality_and_eda.md](data_quality_and_eda.md).

## 4. Live poller: design and verified facts

**Source (checked 2026-11-17).** The SEC XBRL feed `https://www.sec.gov/Archives/edgar/usgaap.rss.xml` lists up to 200 of the latest filings that carry financial statements and refreshes every 10 minutes. Each item has form type, CIK, accession number (`adsh`), filing date, period, assigned SIC, fiscal year end, and a link to the filing's `-xbrl.zip`. It lists every form type, so the poller keeps 10-K, 10-K/A, 10-Q and 10-Q/A (amendments keep the numbers correct). The Latest Filings Atom feed (`browse-edgar?action=getcurrent&type=10-Q&output=atom`) also works and returns 10-Q/A with a 10-Q filter, but it has no SIC and no data link. SEC rules: a descriptive User-Agent and at most 10 requests per second.

**What gets loaded.** The XBRL zip holds the taxonomy files, the filing as a `.htm` with the numbers inline, and the exhibits, and no separate XBRL instance file. Parsing numbers from the HTML is the hard route, so Silver does not do it. Instead: (1) the poller lands the zip unchanged as the raw record, and (2) it asks the `companyfacts` API for that company and lands the JSON as soon as the filing's accession number appears in it (same shape as `edgar_companyfacts`, so Silver reuses that parser). Lag measured on a live filing (2026-11-17): accepted 11:03 Eastern, seen in the feed and its `companyfacts` numbers already present at 11:15 Eastern, so at most about 12 minutes end to end (the poll interval was 10 minutes, so the true lag is lower). One sample. Note the feed's filing date for that filing was the day before its acceptance date, so Silver should use the accepted time for freshness. The manifest records `cf_status`: `pending`, `ready`, `gave_up` (after 48 hours) or `seeded`.

**Flow.** `live_poller.py` (Cloud Run job, started every 10 minutes by Cloud Scheduler) lands files and updates `manifest/live_manifest.csv`. `bronze_live.py` runs once a day, early morning US Central, never at the same time as another Spark batch (only one Serverless batch fits the CPU quota), and writes `bronze.live_filings` (one row per manifest row) and `bronze.live_companyfacts`. Checks: manifest lines equal Bronze rows, field counts, unique `adsh`, every landed zip matches the manifest size, every ready filing's `companyfacts` file is loaded once and contains its accession number.

**Run once before going live:** `live_poller.py --seed-only --apply` marks the filings already in the feed as seen so only later filings are landed. Done 2026-11-17 (99 filings in the manifest: 2 practice landings and 97 seeded).

**Silver (live part).** Silver keeps one row per `adsh`, the latest filing wins, and a filing that a later amendment replaces is marked superseded. Live filings follow the same rule against the quarterly FSDS file. Silver for live filings starts with the metadata and the `cf_status` flag, and takes numbers from `live_companyfacts`.

**Cloud setup (2026-11-17).** The poller runs as Cloud Run job `live-poller` in `us-central1`, built from `code/cloudrun/` (Dockerfile, requirements) and `live_poller.py` with `STORE=lib` (Python storage library plus a lock object `manifest/live_poller.lock`, taken over after 20 minutes). Arguments: `--bucket sec-fin-lakehouse-g5-lake --apply --max-new 50`, no retries, 600 s timeout, 1 vCPU, 512 MiB. It runs as service account `sec-live-poller`, which has `objectAdmin` on the bucket only. The contact email is a Secret Manager secret `sec-contact-email` stored in `us-central1` only (the organization's location rule blocks global secrets), read by the job as `SEC_CONTACT_EMAIL`; it is in no file. Cloud Scheduler job `live-poller-every-10min` (`*/10 5-20 * * 1-5`, America/Chicago) starts it through service account `sec-scheduler`, which can only run that job. A scheduler-started run completed on its own at 11:30 Chicago time. Off switch: `gcloud scheduler jobs pause live-poller-every-10min --location=us-central1`. To redeploy after editing `live_poller.py`: copy it, `Dockerfile` and `requirements.txt` into one folder and rerun `gcloud run jobs deploy live-poller --source .` with the same options.

**8-K extension for the recent filings feed (deployed 2026-11-20).** Besides 10-Ks and 10-Qs, the poller keeps 8-Ks, used only for a "Recent SEC filings" part of the dashboard (2 or 3 newest filings per company with type, date, description and link) and not in the financial calculations. The XBRL feed already lists 8-Ks (they carry cover-page XBRL), so the poller keeps `8-K` and `8-K/A` too. For them it stores `company_name` and `filing_link` from the feed, opens the filing's index page and takes the SEC's own item label from its "Items" box as `description` (for example "8-K: Item 5.02: Departure of Directors or Certain Officers…"; Item 9.01 is dropped when another item is listed, and the text is cut at 300 characters), downloads no zip, makes no `companyfacts` request, and sets `cf_status = not_applicable`. 10-K and 10-Q rows get "Annual report" or "Quarterly report" (and "Amended …") as description, and rows written before these columns existed are filled in the same way, so every manifest row has the same format. `--max-8k 30` caps the page requests per run (a dry run on 2026-11-20 found 145 new 8-Ks among the feed's 200 items, so the first runs worked through the backlog 30 at a time). If a page has no Items box the description is the plain label "8-K (see filing for details)". Checked on 6 real filing pages (all had an Items box) and on the first run (30 rows recorded, company names and item labels filled in). `silver_live.py` carries the three new columns into `silver/edgar/live/filing` (and limits `superseded_by` to 10-K and 10-Q). **Bronze bug found and fixed (2026-11-20):** `bronze_live.py` checked each manifest line's width by splitting on commas, so a quoted company name such as "Aether Holdings, Inc." counted as an extra column and would have made the 4 AM batch report `bad_width` and exit 1. The check now counts fields with a CSV reader (tested: old check flagged 1 line, new check 0). Run by hand on Dataproc the same afternoon: Bronze passed all three checks (317 manifest lines, 19 columns, 90 8-K rows `not_applicable`, 129 ready filings, 130 zips, no stray or missing), and Silver passed all four (317 filing rows, 129 ready, 45,468 fact rows). The first scheduled run on the new code is the 4:00 and 4:30 AM pair on 2026-11-21. Not built: summaries of what an 8-K says (the label only says the kind of event), outside news, and 8-Ks before 2026-11-20.

**Limits and unverified.** The feed holds only the latest 200 items, so a long gap, or a very busy filing day with a slower poll, could miss filings. A catch-up from the SEC daily index is not built or verified. Cost of the scheduled version is not measured: Billing must be checked (estimate: Cloud Run and Scheduler inside the free tier, which is unverified). If cost is a concern, switching to hourly cuts runs by about 6 times. **Daily Spark load (scheduled 2026-11-18).** Cloud Scheduler job `live-bronze-daily` (`0 4 * * 2-6`, America/Chicago) posts a Dataproc Serverless batch for `gs://sec-fin-lakehouse-g5-lake/code/bronze_live.py` through the Dataproc batches API, using service account `sec-scheduler` (granted `dataproc.editor` on the project and `serviceAccountUser` on `sec-fin-spark`). The first test right after granting failed with PERMISSION_DENIED (code 7), most likely because new permissions take a few minutes to apply; a retry about 12 minutes later worked and the batch `18ee5025-6ee9-4d7c-94e8-18d83c0f73f0` finished with all checks passed (46 ready filings, 47 zips). The batch runs the copy of `bronze_live.py` in the bucket, which `submit_batch.sh` overwrites, so rerun `bash submit_batch.sh bronze_live.py` after editing it. Since 2026-11-24 this job is paused and the same step runs inside the morning workflow (`sec-daily-refresh-4am`); to stop the morning run, pause that job instead. Known race: `bronze_live.py` now reads the manifest once and uses that snapshot, but a zip that the poller lands just after the snapshot, before it rewrites the manifest, would show as a stray zip. The 4 AM run is outside the poller's hours (5 AM to 9 PM), so it is safe; a manual run during the day could hit it, and then a rerun fixes it.


Run history (first runs, rate-limit incidents, batch IDs): [project_log.md](project_log.md).

## 5. References

- [SEC Financial Statement Data Sets](https://www.sec.gov/data-research/sec-markets-data/financial-statement-data-sets) and its [field documentation](https://www.sec.gov/files/financial-statement-data-sets.pdf)
- [SEC EDGAR APIs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces)
- [SEC: Accessing EDGAR Data (fair access)](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data)
- [Snowflake Public Data (Free)](https://app.snowflake.com/marketplace/listing/GZTSZ290BV255/snowflake-public-data-products-snowflake-public-data-free)
- Professor's deck: *ADSP31011_Group5_SEC_Architecture_and_EDA.pptx*

