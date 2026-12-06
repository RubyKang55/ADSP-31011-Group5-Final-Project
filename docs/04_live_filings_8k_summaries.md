# Live filings: Silver, recent filings and 8-K summaries

**Live SEC filings (10-K, 10-Q, 8-K) → typed Silver tables → a "Recent SEC filings" table and AI summaries for the dashboard**

This page covers the live part of the pipeline from Bronze onward. The historical Silver and Silver Enriched pipeline is described in [02_silver_fsds_edgar.md](02_silver_fsds_edgar.md). This part follows the same design (typed dates next to `_raw` text, one row per filing, one row per reported fact, numbers kept as text) and does not replace it.

## 1. What the live data is for

- **The health score uses only validated quarterly data.** Financial analysis and the health score stay on the FSDS-based `final_silver_enriched_v1`. Live numbers are not mixed into the quarterly metrics, because they would need the same year-to-date and quarter rules. Comparing live and FSDS values for the same filing is a possible next step before live data could enter the score.
- **Live filings feed the "Recent SEC filings" views** on the dashboard: each company's 3 newest filings with type, date, a short description, an AI summary for 8-Ks, and a link to the filing on sec.gov.

## 2. How the data gets here

```text
SEC XBRL feed (every 10 min, weekdays 5 AM - 9 PM Chicago)
  | Cloud Run job live-poller
  v
landing/live/ (10-K/10-Q zips)   landing/live_companyfacts/   manifest/live_manifest.csv
  | Step 1 of the morning workflow (bronze_live.py)
  v
bronze/live_filings   bronze/live_companyfacts
  | Step 2 (silver_live.py)
  v
silver/edgar/live/filing   silver/edgar/live/fact
  | Step 3 (silver_recent_filing.py)
  v
silver/edgar/recent_filing  -> Gold layer / the dashboard
  | Step 4 (silver_recent_filing_enriched.py)
  v
silver_enriched/recent_filing_enriched (industry, event category, attention flags)
  | Step 5 (summarize-8k, Cloud Run job, not Spark: Claude summaries of recent 8-Ks)
  v
silver_enriched/recent_filing_summary (Parquet; a failure here does not stop the morning run)
  | Step 6 (serving_01_app_extract.py: dashboard extract)
```

All tables are Delta tables under `gs://sec-fin-lakehouse-g5-lake/lakehouse/` except the summary table, which is Parquet. The six steps run in order in the daily workflow, started by Cloud Scheduler job `sec-daily-refresh-4am` (`0 4 * * 2-6`, America/Chicago, Tuesday to Saturday). Each step waits for the previous one, with a 90-second pause and a retry if the CPU quota is busy. The run takes about 45 minutes and ends before the poller starts at 5:00 AM. Only one Spark batch fits the project's CPU quota, so no other batch should run between 4:00 and 5:30 AM Chicago. Details: [06_orchestration.md](06_orchestration.md).

## 3. The polling step (summary)

The poller (`code/live_poller.py`) keeps `10-K`, `10-Q`, `8-K` and their amendments:

| Form | What is kept | Numbers |
|---|---|---|
| 10-K, 10-Q (and /A) | the filing's XBRL zip, unchanged | the company's `companyfacts` JSON once the filing appears in it (`cf_status` = pending, ready, or gave_up after 48 h) |
| 8-K, 8-K/A | only the details: company name, filing-page link and a description from the SEC's own "Items" line | none (`cf_status` = not_applicable) |

For an 8-K the description is built from the filing page, for example "8-K: Item 5.02: Departure of Directors or Certain Officers". Item 9.01 (exhibits only) is dropped when another item is listed, and text over 300 characters is cut. If a page has no Items box, the description is "8-K (see filing for details)". It is a label of the kind of event, not a summary (summaries are in section 5c).

Ingestion details for the poller itself (feed, rate limits, Cloud Run setup) are in [01_ingestion_bronze_live.md](01_ingestion_bronze_live.md).

## 4. Silver: `silver/edgar/live/`

Built by `code/silver_live.py` (rebuilt completely each run, overwrite mode, because `cf_status` changes as numbers arrive).

**`filing`** has one row per filing the poller has seen (including ones only marked as seen at the first run). Columns follow the `silver/edgar/submissions/.../filing` table where the feed has the field:

| Column | Meaning |
|---|---|
| `cik`, `accession_number`, `form` | company, filing id, form type |
| `filing_date_raw`, `report_date_raw`, `acceptance_datetime_raw` | text as delivered |
| `filing_date`, `report_date` | typed dates |
| `sic`, `fiscal_year_end` | from the feed |
| `company_name`, `filing_link`, `description` | from the feed and the filing page |
| `cf_status` | ready, pending, gave_up, seeded, not_applicable |
| `first_seen_utc`, `cf_ready_utc` | when the poller saw it and when its numbers arrived |
| `is_amendment`, `superseded_by` | `superseded_by` is the accession number of a later 10-K/A or 10-Q/A of the same company and period (10-K and 10-Q only) |

**`fact`** has one row per reported fact of each ready filing, with the same 23 columns as the Company Facts `fact` table (`value_text` keeps the number as the SEC wrote it). A companyfacts file holds the company's whole history, so only the entries whose accession number is a live filing are kept, and only the newest file per company is used (it is cumulative), so no fact is loaded twice.

**Checks** (the job exits 1 if one fails): filing rows equal Bronze rows, with unique, well-formed accession numbers; every ready filing has facts and every fact belongs to a filing; no duplicate facts, and every `value_text` is numeric; every ready filing's accession number is in its company's newest companyfacts file.

## 5. Recent filings: `silver/edgar/recent_filing`

Built by `code/silver_recent_filing.py` (rebuilt completely each run). Each company keeps its 3 newest filings (`recent_rank` 1 = newest) from two sources:

| Source | Covers | Notes |
|---|---|---|
| Submissions Silver (`source = submissions`) | every filing up to 2026-11-10 (snapshot fetched 2026-11-11) | 8-Ks get the SEC item label from the raw JSON (see section 7); other forms get a plain label ("Annual report", "Quarterly report") |
| Live `filing` (`source = live`) | filings since 2026-11-16 | 8-Ks have the SEC item label as description |

Filings of 2026-11-11 to 11-13 fell between the two sources (the SEC feed holds only the latest 200 filings). `code/backfill_gap.py` filled them from the SEC's daily indexes (see section 7).

A filing in both sources is kept once, as the live row. Forms other than 10-K, 10-Q, 8-K and their amendments (for example insider forms 3, 4 and 5) are left out. The SEC link is the filing's index page, built the same way for both sources.

| Column | Meaning |
|---|---|
| `cik`, `accession_number`, `form`, `filing_date`, `report_date`, `acceptance_datetime_raw` | the filing |
| `company_name` | newest live name, else the name in the submissions JSON, else the current name in `company_history_scd2_v1`, else the title in the SEC's `company_tickers.json` |
| `ticker` | from `company_tickers.json` (first listed if a company has several; empty if not listed there) |
| `has_financial_data` | true when the company is in the company history, i.e. it has FSDS financial statements and a health score |
| `description`, `description_source` | the text and where it came from (`sec_items` or `form_label`) |
| `filing_link` | the filing's page on sec.gov |
| `source`, `recent_rank`, `_built_at` | live or submissions; 1 = newest; build time |
| `company_last_filing_date`, `is_active` | date of the company's newest filing in the table; true when it is within 548 days (18 months) of the build date. Inactive companies keep filings from years ago, so the dashboard can filter on `is_active` or show the date |

**Checks:** one row per (cik, accession number); at most 3 rows per company, with ranks 1..k and dates not increasing with rank; only allowed forms, well-formed accession numbers, and no blank link, description or date; every company with a live filing shows one at least as new; every company with financial data has a name; no row is newer than its company's last filing date, and `is_active` is set.

**Size at the last full check:** 136,891 rows for 48,019 companies, with no row missing a company name. 15,307 companies have financial data, and only about a third of them have a ticker (many are delisted or small), so the dashboard matches companies by CIK and uses the ticker only for search. 7,804 companies are active.

## 5b. Recent filings enriched: `silver_enriched/recent_filing_enriched`

Built by `code/silver_recent_filing_enriched.py` (rebuilt completely each run). It is `recent_filing` plus a few columns, and it does not touch any financial numbers:

| Column | Meaning |
|---|---|
| `sic`, `industry` | the SEC's industry code and description, from `submissions_extra/.../company` |
| `event_category` | Annual report, Quarterly report, or for an 8-K one of: Financial problem, Earnings results, Leadership change, Deals and agreements, Financing and securities, Governance, Other disclosure, Exhibits only, Details not available (the first group that matches the 8-K's item numbers, in that order) |
| `needs_attention` | true for Financial problem: Items 1.03 (bankruptcy), 1.05 (cybersecurity incident), 3.01 (delisting notice) and 4.02 (non-reliance on earlier financial statements). It says the company reported such an event in that filing, not how things stand now |
| `attention_recent` | `needs_attention` and filed within the last 90 days. The dashboard uses this one, because most flagged filings are years old |

The grouping is a project convention, not an SEC standard. Items 2.04 and 2.06 are not flagged: sample rows showed they also appear on ordinary acquisitions and refinancing (2.04 counts as Financing and securities, 2.06 as Other disclosure). An 8-K with Item 3.01 together with Item 2.01 (completed acquisition) or 5.01 (change in control) is labeled "Acquisition completed" and is not flagged, unless it also lists Item 1.03, 1.05 or 4.02.

**Checks:** same rows as `recent_filing`; `attention_recent` never true without `needs_attention`; a category on every row; the flag agrees with the category; 10-K and 10-Q rows have the right category. Because `attention_recent` counts back from the build date, the table is rebuilt every morning.

**Size at the last full check:** 6,493 flagged rows over all dates, of which 235 rows (210 companies) were filed within the last 90 days. 2,363 companies have no industry, because the SEC lists none for them (mostly funds and trusts); industry comparisons use `has_financial_data = true`.

## 5c. 8-K summaries (Claude)

`code/summarize_8k.py` writes a short plain-English summary of each recent 8-K for the dashboard's "Recent SEC filings" views. It is plain Python, not Spark, because it has to reach the SEC and the Claude API, and Dataproc Serverless in this project has no internet access. It runs as Cloud Run job `summarize-8k` under its own service account `sec-summary`, which can read the bucket and the two secrets it needs (the Claude API key `anthropic-api-key` and the SEC contact `sec-contact-email` in Secret Manager; neither is in any file).

**What it does:** reads `silver_enriched/recent_filing_enriched`, keeps 8-K and 8-K/A rows filed in the last 30 days, skips filings already in the summary table, opens each filing's index page, takes the first document, cuts its text to 12,000 characters, and asks Claude (`claude-haiku-5-5`, thinking switched off, under 60 words, "state only what the text says") for a 2 to 3 sentence summary. Only whole sentences are kept. Flagged filings (`attention_recent`) go first, then the newest. `--max-new` caps the Claude calls per run; dry run is the default.

**No Claude call** for `exhibits_only` (Item 9.01 alone; the main page has no text) and `no_items` (no item numbers listed). They get a fixed message that starts "No summary available" and says why. `no_text` (a page with almost no text) and `unavailable` (Claude gave nothing usable; retried on the next run) work the same way.

**Table:** `lakehouse/silver_enriched/recent_filing_summary/summaries.parquet` (one small Parquet file, not Delta). Columns: `cik`, `accession_number`, `summary_status` (summarized / exhibits_only / no_items / no_text / unavailable), `summary_text`, `summary_created_at`, `summary_model`, `input_tokens`, `output_tokens`. The dashboard extract joins it onto recent filings, and the dashboard labels each summary "AI-generated" next to the sec.gov link.

**Schedule:** step 5 of the morning workflow, with `--apply --max-new 400` and a 60-minute limit. A failure is logged without stopping the run. A backlog run by hand: `gcloud run jobs execute summarize-8k --region us-central1 --async`.

**Quality:** summaries state dates, amounts and deadlines and say "the filing says" where needed. A hand check of a workforce-reduction 8-K matched every figure in its summary (employees, share of workforce, annual savings and one-time charges).

**Limit:** the job reads only the main filing document. For earnings 8-Ks the results are in the attached press release (Exhibit 99.1), so the summary says that results were released, not what they were. Reading Exhibit 99.1 is a possible next step.

**Cost:** at the listed Haiku 5.5 prices ($0.10 per million input tokens and $0.50 per million output tokens for prompts up to 100,000 tokens), a 400-filing run costs about $0.12, or about $0.0003 per filing. The real cost is on the Anthropic Console's usage page.

## 6. How to run

```bash
bash code/submit_batch.sh silver_live.py                    # live Silver (step 2 of the morning workflow)
bash code/submit_batch.sh silver_recent_filing.py           # recent filings table (add --check-only to recheck without writing)
bash code/submit_batch.sh silver_recent_filing_enriched.py  # industry, category and attention columns (step 4; --check-only works too)
```

One-off gap backfill (Cloud Shell, on a weekend or at night, never while the poller runs; a dry run first):

```bash
export SEC_CONTACT_EMAIL=<your email>
python3 code/backfill_gap.py --bucket sec-fin-lakehouse-g5-lake          # dry run: counts and sample rows, writes nothing
python3 code/backfill_gap.py --bucket sec-fin-lakehouse-g5-lake --apply  # appends the rows to the live manifest
```

Then run `bronze_live.py`, `silver_live.py`, `silver_recent_filing.py` and `silver_recent_filing_enriched.py` once by hand, one after another.

Run Spark jobs one after another, never together, and never between 4:00 and 5:30 AM Chicago. The workflow runs the copy of each script that is in the bucket, so rerun the `submit_batch.sh` command after editing a script.

## 7. Limits and open points

- **History 8-Ks (before the live feed).** The Submissions Silver keeps neither the company name nor the SEC item numbers, but the raw Bronze JSON has both. `code/silver_submissions_extra.py` reads them into `silver/edgar/submissions_extra/20261111/company` and `filing_items` (only for companies and filings in `recent_filing`), and `silver_recent_filing.py` uses them, so history 8-Ks get "8-K: Item X.XX: label" like live ones. Run order: `silver_recent_filing.py`, `silver_submissions_extra.py`, then `silver_recent_filing.py` again (the extra job reads the recent table to know which rows it needs). The item labels follow the SEC's item list but have not been compared line by line with the labels on live filings. About 22,000 `items` values in the history are not in the usual "5.02,9.01" format (mostly non-8-K forms) and are not used.
- **The 11-12 to 11-13 gap** was filled by `backfill_gap.py` from the SEC daily index (11-11 was a holiday with no index): 1,856 rows, of which 994 are 10-K/10-Q filings listed without a zip or numbers (`cf_status = seeded`) and 862 are 8-Ks with their item labels. The period, SIC and acceptance time are empty for these rows, so `superseded_by` could in theory link two gap rows of one company; `recent_filing` does not use it.
- **Freshness:** a filing reaches Silver and the dashboard the morning after it arrives (daily batches).
- **Old schedule:** the four earlier fixed-time jobs (`live-bronze-daily`, `live-silver-daily`, `live-recent-filing-daily`, `live-recent-filing-enriched-daily`) are paused, not deleted, and can be resumed if the workflow is switched off. Off switch for the workflow: `gcloud scheduler jobs pause sec-daily-refresh-4am --location=us-central1`.
- **SEC rate limit:** about 1% of poller runs stop on HTTP 429, and the next run recovers; no filings have been lost in the checks so far.
- **Companies with neither a name nor a ticker** show only the CIK; the dashboard uses `has_financial_data` to list only companies with a health score.

Run history with dates and batch IDs: [project_log.md](project_log.md).
