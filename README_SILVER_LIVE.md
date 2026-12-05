# Live filings: Silver and the Recent Filings table

**Live SEC filings (10-K, 10-Q, 8-K) -> typed Silver tables -> a small "Recent SEC filings" table for the dashboard**

This README covers the live-polling part of the pipeline from Bronze onward (Ruby's part). The historical Silver and Silver
Enriched pipeline is described in Gain's `README_SILVER_PIPELINE.md`; this part follows its design (typed dates next to
`_raw` text, one row per filing, one row per reported fact, numbers kept as text) and does not replace it.

## 1. What the live data is for

- **Financial analysis and the health score stay on the validated FSDS data** (Gain's `final_silver_enriched_v1`). The live
  numbers are not mixed into the quarterly metrics, because they would need the same year-to-date and quarter rules.
- **Agreement (group emails, 2026-11-20): the health score and financial calculations stay on the validated FSDS data, and
  live filings are shown as a Recent SEC filings feed** (Gain, Ellena and Misa). The emails did not mention Silver Enriched or
  Gold by name, so no live financial Silver Enriched table has been built; the filings feed itself goes on to Gold. Ellena
  suggested comparing live and FSDS values for the same filing later, if there is time, and then deciding whether live data
  should go into the score.
- **The live data feeds a "Recent SEC filings" section on the dashboard:** each company's 3 newest filings with type, date,
  a short description and a link to the filing on sec.gov. This was agreed with the group (Gain's idea, option B).

## 2. How the data gets here

```text
SEC XBRL feed (every 10 min, weekdays 5 AM - 9 PM Chicago)
        |  Cloud Run job live-poller
        v
landing/live/ (10-K/10-Q zips)   landing/live_companyfacts/   manifest/live_manifest.csv
        |  Step 1 of the morning workflow (bronze_live.py)
        v
bronze/live_filings   bronze/live_companyfacts
        |  Step 2 (silver_live.py)
        v
silver/edgar/live/filing    silver/edgar/live/fact
        |  Step 3 (silver_recent_filing.py)
        v
silver/edgar/recent_filing   ->  Misa's Gold layer / the dashboard
        |  Step 4 (silver_recent_filing_enriched.py)
        v
silver_enriched/recent_filing_enriched   (industry, event category, attention flags; optional for Gold)
        |  Step 5 (summarize-8k, Cloud Run job, not Spark: Claude summaries of recent 8-Ks; added to the workflow 2026-12-01)
        v
silver_enriched/recent_filing_summary   (Parquet; a failure here does not stop the morning run)
        |  Step 6 (Misa's serving_01 extract)
```

All tables are Delta tables under `gs://sec-fin-lakehouse-g5-lake/lakehouse/` except the summary table, which is Parquet. The six
steps are run in order by Ellena's workflow, started by Cloud Scheduler job `sec-daily-refresh-4am` (`0 4 * * 2-6`, America/Chicago, Tuesday to Saturday). Each
step waits for the previous one, with a 90 s pause and a retry if the CPU quota is busy. The first unattended run (2026-11-24)
took about 21 minutes, and Ellena reports that all scheduled runs Tuesday to Friday that week succeeded at about 31 minutes
each (details in `README_ORCHESTRATION.md`). With the summary step added (2026-12-01, first run on 2026-12-02) Ellena expects the
morning run to take about 45 minutes, so it ends around 4:45 AM Chicago, 15 minutes before the poller starts at 5:00 AM. Only one
Spark batch fits the project's CPU quota, so nothing else should run between 4:00 and 5:00 AM Chicago.

## 3. The polling step (summary)

The poller (`code/live_poller.py`) keeps `10-K`, `10-Q`, `8-K` and their amendments:

| Form | What is kept | Numbers |
|---|---|---|
| 10-K, 10-Q (and /A) | the filing's XBRL zip, unchanged | the company's `companyfacts` JSON once the filing appears in it (`cf_status` = pending, ready or gave_up after 48 h) |
| 8-K, 8-K/A | only the details: company name, filing-page link and a description from the SEC's own "Items" line | none (`cf_status` = not_applicable) |

For an 8-K the description is built from the filing page, for example "8-K: Item 5.02: Departure of Directors or Certain
Officers". Item 9.01 (exhibits only) is dropped when another item is listed, and text over 300 characters is cut. If a page
has no Items box the description is "8-K (see filing for details)". It is a label of the kind of event, not a summary.

## 4. Silver: `silver/edgar/live/`

Built by `code/silver_live.py` (rebuilt completely each run, overwrite mode, because `cf_status` changes as numbers arrive).

**`filing`** has one row per filing the poller has seen (including ones only marked as seen at the first run). Columns follow
Gain's `silver/edgar/submissions/.../filing` table where the feed has the field:

| Column | Meaning |
|---|---|
| `cik`, `accession_number`, `form` | company, filing id, form type |
| `filing_date_raw`, `report_date_raw`, `acceptance_datetime_raw` | text as delivered |
| `filing_date`, `report_date` | typed dates |
| `sic`, `fiscal_year_end` | from the feed |
| `company_name`, `filing_link`, `description` | from the feed and the filing page (since 2026-11-20) |
| `cf_status` | ready, pending, gave_up, seeded, not_applicable |
| `first_seen_utc`, `cf_ready_utc` | when the poller saw it and when its numbers arrived |
| `is_amendment`, `superseded_by` | `superseded_by` is the accession number of a later 10-K/A or 10-Q/A of the same company and period (10-K and 10-Q only) |

**`fact`** has one row per reported fact of each ready filing, with exactly the same 23 columns as Gain's Company Facts `fact`
table (`value_text` keeps the number as the SEC wrote it). A companyfacts file holds the company's whole history, so only the
entries whose accession number is a live filing are kept, and only the newest file per company is used (it is cumulative),
so no fact is loaded twice.

**Checks** (the job exits 1 if one fails): filing rows equal Bronze rows with unique, well-formed accession numbers; every
ready filing has facts and every fact belongs to a filing; no duplicate facts and every `value_text` is numeric; every ready
filing's accession number is in its company's newest companyfacts file.

**Result (hand-run 2026-11-20, after the 8-K change):** 317 filing rows (90 8-K rows, 129 ready, 97 seeded, 1 gave_up) and
45,468 fact rows, all checks passed.

## 5. Recent filings: `silver/edgar/recent_filing`

Built by `code/silver_recent_filing.py` (rebuilt completely each run). Each company keeps its 3 newest filings (`recent_rank`
1 = newest) from two sources:

| Source | Covers | Notes |
|---|---|---|
| Gain's Submissions Silver (`source = submissions`) | every filing up to 2026-11-10 (snapshot fetched 2026-11-11) | no description in the table, so 8-Ks get the SEC item label from the raw JSON (see section 7) and other forms a plain label ("Annual report", "Quarterly report") |
| Live `filing` (`source = live`) | filings since 2026-11-16 | 8-Ks have the SEC item label as description |

**Gap:** filings of 2026-11-11, 12 and 13 are in neither source (the SEC feed holds only the latest 200 filings), found when the
sample rows were read on 2026-11-21. `code/backfill_gap.py` fills it from the SEC's daily indexes (see section 7).

A filing in both sources is kept once, as the live row. Forms other than 10-K, 10-Q, 8-K and their amendments (for example
insider forms 3, 4 and 5) are left out. The SEC link is the filing's index page, built the same way for both sources.

| Column | Meaning |
|---|---|
| `cik`, `accession_number`, `form`, `filing_date`, `report_date`, `acceptance_datetime_raw` | the filing |
| `company_name` | newest live name, else the current name in Gain's `company_history_scd2_v1`, else the title in the SEC's `company_tickers.json` |
| `ticker` | from `company_tickers.json` (first listed if a company has several; empty if not listed there) |
| `has_financial_data` | true when the company is in Gain's company history, i.e. it has FSDS financial statements and a health score |
| `description`, `description_source` | the text and where it came from (`sec_items` or `form_label`) |
| `filing_link` | the filing's page on sec.gov |
| `source`, `recent_rank`, `_built_at` | live or submissions; 1 = newest; build time |
| `company_last_filing_date`, `is_active` | date of the company's newest filing in the table; true when it is within 548 days (18 months) of the build date. Inactive companies keep filings from years ago (for example 2013 or 2016), so the dashboard can filter on `is_active` or show the date (added 2026-11-21) |

**Checks:** one row per (cik, accession number); at most 3 rows per company with ranks 1..k and dates not increasing with
rank; only allowed forms, well-formed accession numbers, no blank link, description or date; every company with a live filing
shows one at least as new; every company with financial data has a name; no row is newer than its company's last filing date
and `is_active` is set (sixth check, added 2026-11-21).

**Result of the first run (2026-11-20, before the ticker and name change):** 136,856 rows for 48,014 companies, all four checks
passed. 316 rows were live (87 8-K, 3 8-K/A, 161 10-Q, 10 10-Q/A, 53 10-K, 2 10-K/A) and 90 had an SEC item description.
32,704 companies (68%) had no name, because Gain's company history only covers companies with FSDS data. The ticker and
name change (the SEC tickers title as last-resort name, `ticker`, `has_financial_data`, and a fifth check) was tested on made-up
data first.

**Result of the second run (2026-11-20, with names and tickers, batch `586bf5f1…`):** same 136,856 rows and 48,014 companies, all
five checks passed. 10,405 entries were read from `company_tickers.json`. 15,307 companies have financial data and every one of
them has a name (the fifth check). 5,741 companies (of all 48,014) have a ticker; I did not count how many of the 15,307 have
one. 32,320 companies still have no name (down from 32,704; the tickers file added only 384). They are companies without FSDS
data that are not listed in the tickers file (for example funds, trusts, individuals and older registrants), so the dashboard can
leave them out with `has_financial_data = true`.

**Row counts (check-only run 2026-11-20, batch `7a03d108…`, nothing written):** 90,067 of 136,856 rows (66%) have no company name,
and 119,780 rows have no ticker. 45,746 rows (33%) belong to the 15,307 companies with financial data. Of those 15,307
companies, 5,355 (35%) have a ticker, so about two thirds have none (probably delisted or small companies, not checked). The
dashboard should therefore match companies by CIK and use the ticker only as a search convenience.

## 5b. Recent filings enriched: `silver_enriched/recent_filing_enriched`

Built by `code/silver_recent_filing_enriched.py` (rebuilt completely each run). It is `recent_filing` plus three columns,
and it does not touch any financial numbers: `sic` and `industry` (the SEC's industry code and description, from
`submissions_extra/.../company`, available for every company), `event_category` (Annual report, Quarterly report, or for an
8-K one of Financial problem, Earnings results, Leadership change, Deals and agreements, Financing and securities, Governance,
Other disclosure, Exhibits only, Details not available; the first group that matches the 8-K's item numbers, in that order)
`needs_attention` (true for Financial problem: items 1.03, 1.05, 3.01, 4.02; it says the company reported such an event in that
filing, not how things stand now) and `attention_recent` (needs_attention and filed within the last 90 days; the dashboard should
use this one, because most flagged filings are years old; added 2026-11-21). The grouping is my own simple choice, not an
SEC standard, and can be changed in Gold. Items 2.04 and 2.06 were flagged at first and removed on 2026-11-21: sample rows showed
they also appear on ordinary acquisitions and refinancing, which made the flag noisy (2.04 now counts as Financing and
securities, 2.06 as Other disclosure). The numbers in the result below are from before that change. Five checks (same rows as `recent_filing`, `attention_recent` never true without `needs_attention`, category on every row,
flag agrees with category, 10-K and 10-Q rows have the right category).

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
(see section 2). It first ran unattended on 2026-11-24 as part of that workflow and succeeded.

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

**Buyouts no longer flagged (2026-12-04).** Ellena Ko found that a company that is bought out stops trading and files the same
delisting notice (3.01) as one in trouble, so buyouts were flagged as "Financial problem". An 8-K with 3.01 together with 2.01 or
5.01 is now labelled **Acquisition completed** and is not flagged, unless the same filing also lists 1.03, 1.05 or 4.02. Rebuilt
on Dataproc (batch `45d278c5…`): all five checks passed, 136,923 rows; Financial problem 3,609 rows (111 live), Acquisition
completed 2,908; 210 rows (189 companies) flagged within 90 days. This is a simple rule on item numbers, not a judgement of the
company. The dashboard's own copy of the rule is in `serving_01_app_extract.py` and has to match.

## 5c. Sample-row check (2026-11-21)

`code/probe_sample_rows.py` (read-only, batch `02914b5e…`) printed real rows from all four tables. They looked right: live
filing (516 rows, 157 ready = 157 filings in `fact`), readable names and descriptions, funds without an industry as expected.
It also found three things: the 11-11 to 11-13 gap above; the noisy attention flag (fixed); and that "recent" can be very old for
inactive companies (the `is_active` column). Smaller notes: 61% of company names are all upper case (older SEC names), 4,446
descriptions are longer than 250 characters, the live `filing` rows from before the 8-K change have no company name (the name
fallback in `recent_filing` still names every company), and one 10-K (CIK 0001126956) is `gave_up`.

## 5d. 8-K summaries (Claude), built 2026-11-29

`code/summarize_8k.py` writes a short plain-English summary for each recent 8-K, for the dashboard's Recent SEC filings box (Gain's
idea, agreed by the group as a stretch goal). It is plain Python, not Spark: it has to reach the SEC and the Claude API, and
Dataproc Serverless in this project has no internet. It runs as Cloud Run job `summarize-8k` (service account `sec-summary`, which
can read the bucket and the two secrets it needs; the Claude key is Secret Manager secret `anthropic-api-key`, the SEC contact is
`sec-contact-email`; neither is in any file).

- **What it does:** reads `silver_enriched/recent_filing_enriched`, keeps 8-K and 8-K/A rows filed in the last 30 days, skips filings
  already in the summary table, opens each filing's index page, takes the first document, cuts its text to 12,000 characters, and asks
  Claude (`claude-haiku-5-5`, thinking switched off, under 60 words, "state only what the text says") for a 2 to 3 sentence summary.
  Flagged filings (`attention_recent`) go first, then the newest. `--max-new` caps the Claude calls per run. Dry run is the default.
- **No Claude call for:** `exhibits_only` (Item 9.01 alone; the main page has no text) and `no_items` (no item numbers listed). They get
  a fixed message that starts "No summary available" and says why. `no_text` (page with almost no text) and `unavailable` (Claude gave
  nothing usable; retried on the next run) work the same way.
- **Table:** `lakehouse/silver_enriched/recent_filing_summary/summaries.parquet` (one small Parquet file, not Delta; Spark reads it with
  `spark.read.parquet`). Columns: `cik`, `accession_number`, `summary_status` (summarized / exhibits_only / no_items / no_text /
  unavailable), `summary_text`, `summary_created_at`, `summary_model`, `input_tokens`, `output_tokens`. The dashboard must label the
  text "AI-generated" and show the SEC link next to it.
- **Results (Cloud Run, 2026-11-29):** a 20-filing trial summarized 19 (one failed) and wrote the 34 fixed messages (all `exhibits_only`);
  it used 50,304 input and 3,471 output tokens. Reading the 19 summaries showed they state dates, amounts and deadlines and hedge with
  "the filing says"; one was cut off mid-sentence at a 250-token limit, which led to a higher limit and a rule that keeps only whole
  sentences. A 150-filing run then had 12 filings with no text: the log showed the model returned only a `thinking` block (Haiku 5.5
  thinks by default and used the whole token limit). With thinking switched off, a further run summarized 150 of 150 with no failures
  (413,559 input and 18,589 output tokens; 6 min 24 s, about 2.6 seconds per filing). I have not yet compared the summaries with the
  SEC filings; two or three should be checked by hand.
- **Cost:** at the prices listed on Anthropic's page for Haiku 5.5 ($0.10 per million input tokens, $0.50 per million output tokens;
  checked by search, not against the bill), a 150-filing run is about $0.05 and the whole 30-day backlog (about 4,700 filings) about
  $1.70. The real cost is on the Anthropic Console's usage page.
- **Nightly run (2026-12-01):** Ellena added the job to the daily workflow between the enriched step and `serving_01` (PR #10): the
  workflow waits for it, and a failure is logged without stopping the run. The job is set to `--apply --max-new 400` with a 60-minute
  time limit, the workflow's service account `sec-fin-spark` can run it (role Cloud Run Jobs Executor on the job) and read its status
  (Cloud Run Viewer on the project). Her test run first could not wait for the job until the viewer role was added. The first
  unattended run with this step is the morning of 2026-12-02; its result is not known yet.
- **Not done yet:** the join into Misa's `serving_01` extract and the dashboard display (Misa). The dashboard's SEC filings feed
  therefore shows no summaries yet. Older filings in the 30-day window are summarized 400 a night after the newest; a backlog run by
  hand is `gcloud run jobs execute summarize-8k --region us-central1 --async`.

## 6. How to run

```bash
bash submit_batch.sh silver_live.py              # live Silver (also step 2 of the morning workflow)
bash submit_batch.sh silver_recent_filing.py     # recent filings table (add --check-only to recheck without writing)
bash submit_batch.sh silver_recent_filing_enriched.py   # industry / category / attention columns (also step 4 of the morning workflow; add --check-only to recheck without writing)
```

One-off gap backfill (Cloud Shell, in `~/poller`, on a weekend or at night, never while the poller runs; first a dry run):

```bash
export SEC_CONTACT_EMAIL=<your email>
python3 backfill_gap.py --bucket sec-fin-lakehouse-g5-lake            # dry run: counts and sample rows, writes nothing
python3 backfill_gap.py --bucket sec-fin-lakehouse-g5-lake --apply    # appends the rows to the live manifest
```

Then run `bronze_live.py`, `silver_live.py`, `silver_recent_filing.py` and `silver_recent_filing_enriched.py` once by hand, one
after another (the morning workflow does it from the next Tuesday).

Run them one after another, never together and never between 4:00 and 5:00 AM Chicago. The workflow runs the copy of
each script that is in the bucket, so rerun the command after editing a script.

## 7. Limits and open points

- **8-Ks before 2026-11-20 are not in the live data.** Gain's Submissions Silver keeps neither the company name nor the SEC
  item numbers, but the raw Bronze JSON has both (checked with `probe_submissions_fields.py`: the top-level `name` and the
  `items` list of each filing; a full scan of the 5.78 GB takes about 30 s). `code/silver_submissions_extra.py` reads them
  into `silver/edgar/submissions_extra/20261111/company` and `filing_items` (only for companies and filings in
  `recent_filing`), and `silver_recent_filing.py` uses them: name = live, else submissions JSON, else company history, else
  tickers title; history 8-Ks get "8-K: Item X.XX: label" like live ones. Item labels were written from memory of the SEC list
  and are not yet compared with the live descriptions. Gain's tables are not changed. Run order: `silver_recent_filing.py`,
  `silver_submissions_extra.py`, `silver_recent_filing.py` again (the extra job reads the recent table to know which rows it
  needs).
  **Result (Dataproc, 2026-11-20):** the extraction job (batch `c1e54edd…`) found all 48,014 companies and all 136,540 needed
  history filings; 82,954 of 82,956 history 8-Ks have item numbers. The rebuilt `recent_filing` (batch `313bd06f…`) passed all
  five checks with the same 136,856 rows: **0 rows without a company name** (was 90,067) and 83,044 rows with an SEC item
  description (was 90). 22,053 `items` values were not in the "5.02,9.01" format; mostly not 8-Ks, but I have not looked at
  what they are. Unchecked: whether my item labels match the SEC's text on the live rows.
- **The 11-11 to 11-13 gap is filled by `backfill_gap.py`** (daily SEC index; 10-K/10-Q are listed only, with no zip and no
  numbers, and `cf_status = seeded`; 8-Ks get the item label from the filing page; company name left empty so the name comes
  from the raw JSON; the period, SIC and acceptance time are empty). Because the period is empty, `superseded_by` in live
  `filing` could in theory link two gap rows of one company; `recent_filing` does not use it. Status: tested on made-up data;
  Run on 2026-11-21 (a dry run first, then `--apply`): the SEC's index for 11-11 does not exist (Veterans Day), 11-12 had 1,063
  and 11-13 had 810 wanted filings; 1,856 rows were added (994 10-K/10-Q listed, 862 8-Ks, every one with an item line, no
  page missing) and the manifest went from 516 to 2,372 rows. The first dry run got an HTTP 403 for the 11-11 file, which the
  SEC sends for a missing file; the script now checks the SEC feed after such a 403 and skips the day only if the feed answers.
- **The description is a label, not a summary.** A short Claude summary on demand (for example through the MCP tools) was
  discussed as a later option; see `notes_8k_feed_and_news_research.md`. Outside news is not part of the data.
- **Freshness:** a filing reaches Silver the morning after it arrives (daily batches).
- **Scheduling moved to one workflow (2026-11-24).** Ellena's workflow, started by Cloud Scheduler job
  `sec-daily-refresh-4am`, now runs the five morning steps in order. The four earlier jobs (`live-bronze-daily`,
  `live-silver-daily`, `live-recent-filing-daily`, `live-recent-filing-enriched-daily`) are paused, not deleted, and can be
  resumed if the workflow is ever switched off. The poller job stays enabled. Scheduler-started test runs of the earlier
  jobs had passed all checks (for example batch `f59f511a…` for `recent_filing` on 2026-11-20). Off switch:
  `gcloud scheduler jobs pause sec-daily-refresh-4am --location=us-central1`. The workflow's service account needed the
  `roles/workflows.invoker` role to start it.
- **About 1% of poller runs stop on an SEC rate limit (HTTP 429)** and the next run recovers; no filings were lost in the
  checks so far.
- Companies with neither a name nor a ticker show only the CIK; the dashboard can use `has_financial_data` to list only
  companies with a health score.
