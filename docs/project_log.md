# Project log

Dated runs, batch IDs and incidents, kept for traceability. The other pages describe the current state; this page records how it was reached.

## 1. Status snapshot, 2026-11-17


| Item | Status |
|---|---|
| Google Cloud project, regional bucket, service account, Dataproc, budget alert | Done |
| 71 FSDS ZIPs landed with manifest (5.32 GiB) | Done |
| Bronze `sub`, `num`, `tag`, `pre` for all 71 quarters | Done, all checks passed |
| Bronze EDA (slide 9 questions) | **Done 2026-11-11** (`code/eda_bronze.py`; results in [data_quality_and_eda.md](data_quality_and_eda.md); CSVs in `gs://sec-fin-lakehouse-g5-lake/eda/`) |
| EDGAR landing (`companyfacts`, `submissions`, `company_tickers.json`) | **Landed 2026-11-11** (2.79 GiB, sizes verified, manifest written) |
| `bronze.edgar_*` Spark load | **Done** (`code/bronze_edgar.py`, all checks passed, see [01_ingestion_bronze_live.md](01_ingestion_bronze_live.md)) |
| Notes data sets (option B) | **Done 2026-11-13.** 80 files landed and verified, 8 Bronze tables loaded (about 887.9 M rows), all checks passed, EDA done (see [01_ingestion_bronze_live.md](01_ingestion_bronze_live.md)) |
| Live poller for new 10-K and 10-Q filings (option C, professor confirmed it is wanted) | **In progress.** Feed format checked and `live_poller.py` run by hand on 2 filings (2026-11-17): zips and `companyfacts` landed, numbers ready. A new filing landed on its own at 11:15 Eastern with its numbers ready. `bronze_live.py` run on Dataproc (batch `6e11055a8e3d4fe2ba7ecf96fe130a32`, about 2 minutes, `ALL CHECKS PASSED`: 100 manifest rows, 3 ready, 97 seeded). Rerun on 2026-11-18 (batch `4bcb80248b0c46fdae11ba885e38955d`, about 2 minutes) after a day of scheduled polling: `ALL CHECKS PASSED` with 143 manifest rows (45 ready, 97 seeded, 1 pending), 46 zips matching the manifest, and 45 `companyfacts` files loaded. Scheduling not set up. Design in the "Option C" section below |
| Silver and later layers, Snowflake, Streamlit, Claude over MCP | Not started (other members) |


## 2. Live poller: incidents and first unattended runs

**First failure (2026-11-17 20:40 Chicago).** One run out of about 95 stopped with HTTP 429 from the SEC on a `companyfacts` request, which is the SEC's rate limit. Our own rate is about 4 requests per second at most, so a likely cause is that Cloud Run shares outgoing IP addresses with other customers (a guess, not verified). Later runs worked. The poller now saves its progress to the manifest before stopping on a 403 or 429, so landed filings are not left out of the manifest (the Bronze check would flag them as stray zips).

**Second 429 and failure rate (checked 2026-11-19).** Of 180 runs from 2026-11-17 to 2026-11-18, 178 completed and 2 stopped with HTTP 429: `live-poller-95j2q` (2026-11-18 02:40 UTC) and `live-poller-vcc48` (2026-11-18 19:20 UTC). The second one hit the feed request itself (`usgaap.rss.xml`), the first request of the run, so our own request rate is probably not the cause (the shared-IP guess above is still unverified). About 1% of runs, and the next 10-minute run succeeded each time, so no filings were lost. **Fix (deployed 2026-11-19, about 15:15 UTC):** on a 429 the poller now waits 30 seconds and retries once per run; a second 429, or any 403, still stops the run (and the manifest is saved first), so a throttled address is never hammered. The retry logic was tested with mocked responses (429 then OK, 429 twice, 403, and a later 429 in the same run). The redeployed job kept its settings (service account `sec-live-poller`, 600 s timeout, `--bucket … --apply --max-new 50`), and the first scheduled run on the new code (15:20 UTC) completed. The retry itself has not yet been seen on a real 429; the log line to look for is "HTTP 429: waiting 30s, then one retry". This lowers the failure rate but cannot guarantee zero failures if the SEC throttles for longer than the wait. Hourly polling would reduce exposure further if failures persist.

**Two more 429 failures after the retry was deployed (checked 2026-11-20).** `live-poller-lwt8t` (2026-11-19 17:30 UTC) got its feed, then a 429 on a `companyfacts` request; `live-poller-bkk67` (18:10 UTC) got a 429 on the first request (the feed). In both the 30-second retry fired and the SEC answered 429 again, so the run stopped (progress saved first). The next run succeeded each time. Four failures in total so far (the first one has dropped out of the 200-run list), about 1% of runs. The Bronze and Silver checks on 2026-11-20 passed with no missing filings, so the decision is to leave it as is and recheck the failure count in a few days. Option if it becomes more frequent: wait 30, 60, then 120 seconds (up to two retries per run); a static outgoing IP (Cloud NAT) would cost money and is not planned.

**First unattended Bronze load (2026-11-19 04:00 Chicago).** Scheduler-started batch `3bc7932c-6349-4eee-a435-4ac9112dd50f` finished SUCCEEDED and all checks passed: 168 manifest lines = 168 `live_filings` rows, 71 manifest zips = 71 landed zips (no missing, stray or size mismatch), 70 ready filings = 70 `live_companyfacts` files (no duplicates, CIK mismatches or missing accession numbers). One landed zip was still waiting for its `companyfacts` numbers (`pending`).

**First unattended Bronze and Silver pair (2026-11-20).** Scheduler-started batches `3debf253-aef3-48b8-89a9-d15e12db0fca` (10:00 UTC, `bronze_live.py`) and `3efa6fe8-ae75-4c92-8b30-de9000b8bb6d` (10:30 UTC, `silver_live.py`) both finished SUCCEEDED with all checks passed. Bronze: 209 manifest lines = 209 rows, 112 zips (none missing, stray or mismatched), 111 ready filings with 110 companyfacts files loaded and no duplicates, mismatches or missing accession numbers (the likely reason for 111 vs 110 is two filings of one company handled in the same poller run, which share one file; not verified). Silver: 209 filing rows and 38,766 fact rows, no duplicates, orphans or missing facts for any of the 111 ready filings. Two hand-started batches earlier that morning (07:24 and 07:31 UTC) finished before the scheduled ones, so there was no CPU quota clash.

## 3. Live Silver and recent filings: run results

**Result (hand-run 2026-11-20, after the 8-K change):** 317 filing rows (90 8-K rows, 129 ready, 97 seeded, 1 gave_up) and
45,468 fact rows, all checks passed.

**Result of the first run (2026-11-20, before the ticker and name change):** 136,856 rows for 48,014 companies, all four checks
passed. 316 rows were live (87 8-K, 3 8-K/A, 161 10-Q, 10 10-Q/A, 53 10-K, 2 10-K/A) and 90 had an SEC item description.
32,704 companies (68%) had no name, because the company history only covers companies with FSDS data. The ticker and
name change (the SEC tickers title as last-resort name, `ticker`, `has_financial_data`, and a fifth check) was tested on made-up
data first.

**Result of the second run (2026-11-20, with names and tickers, batch `586bf5f1…`):** same 136,856 rows and 48,014 companies, all
five checks passed. 10,405 entries were read from `company_tickers.json`. 15,307 companies have financial data and every one of
them has a name (the fifth check). 5,741 companies (of all 48,014) have a ticker; This did not count how many of the 15,307 have
one. 32,320 companies still have no name (down from 32,704; the tickers file added only 384). They are companies without FSDS
data that are not listed in the tickers file (for example funds, trusts, individuals and older registrants), so the dashboard can
leave them out with `has_financial_data = true`.

**Result (Dataproc 2026-11-20, batch `1dc76e04…`):** all four checks passed, 136,856 rows. 7,047 rows have `needs_attention`
(only 3 of them live; most are older history rows, so the dashboard should show the flag only for recent filing dates).
Rows per category: Quarterly report 31,892; Other disclosure 23,004; Details not available 22,055 (old-style or missing item
numbers); Annual report 21,918; Deals and agreements 9,520; Leadership change 7,054; Financial problem 7,047; Earnings results
5,412; Governance 5,399; Exhibits only 2,505; Financing and securities 1,050. 5,606 rows (2,363 companies) have no industry,
because the SEC lists no industry for them. The biggest industry among all 48,014 companies is Asset-Backed Securities (11,590),
which are not companies with financial data, so industry comparisons should use `has_financial_data = true`.

**Result with `attention_recent` (Dataproc 2026-11-21, batch `865e3c03…`):** all five checks passed, 136,891 rows. 235 rows
(210 companies) are flagged and were filed within the last 90 days, against 6,493 flagged rows over all time. Because
`attention_recent` counts back from the build date, the table is rebuilt every morning as step 4 of the morning workflow
 (see [06_orchestration.md](06_orchestration.md)). It first ran unattended on 2026-11-24 as part of that workflow and succeeded.

**Result after the backfill and the new columns (2026-11-21, batches `ac072d78…` Bronze, `1def385a…` Silver, `6930d851…`
recent filings, `4b9fbea1…` enriched):** all checks passed at every step. Live Bronze and Silver have 2,372 filing rows (52,857
fact rows, unchanged because backfilled filings carry no numbers). `recent_filing` has 136,891 rows for 48,019 companies, all
six checks passed, and live 8-K rows went from 87 to 1,085. 7,804 companies are active (newest filing within 18 months), and only
6,438 of the 15,307 companies with financial data are active, so filtering on `is_active` shows fewer than half of them. Two
companies (3 rows) filed on 11-12 or 11-13 and have no name, because they are in neither the JSON snapshot nor the tickers file.
The enriched table has 136,891 rows, all four checks passed. `needs_attention` now covers 6,493 rows (39 of them live), down from
7,047 with the wider flag, so the narrower flag is still frequent (Financial problem is 4.7% of rows). What drives it by item
has not been counted yet; the dashboard should show the flag only for recent filing dates, which is what `attention_recent` is
for (added afterwards, tested on made-up data; the count from Dataproc follows).

**Sample-row check (2026-11-21).**

`code/probe_sample_rows.py` (read-only, batch `02914b5e…`) printed real rows from all four tables. They looked right: live
filing (516 rows, 157 ready = 157 filings in `fact`), readable names and descriptions, funds without an industry as expected.
It also found three things: the 11-11 to 11-13 gap above; the noisy attention flag (fixed); and that "recent" can be very old for
inactive companies (the `is_active` column). Smaller notes: 61% of company names are all upper case (older SEC names), 4,446
descriptions are longer than 250 characters, the live `filing` rows from before the 8-K change have no company name (the name
fallback in `recent_filing` still names every company), and one 10-K (CIK 0001126956) is `gave_up`.
