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
        |  Spark batch live-bronze-daily, 4:00 AM Chicago, Tue-Sat (bronze_live.py)
        v
bronze/live_filings   bronze/live_companyfacts
        |  Spark batch live-silver-daily, 4:30 AM Chicago, Tue-Sat (silver_live.py)
        v
silver/edgar/live/filing    silver/edgar/live/fact
        |  Spark batch live-recent-filing-daily, 4:50 AM Chicago, Tue-Sat (silver_recent_filing.py)
        v
silver/edgar/recent_filing   ->  Misa's Gold layer / the dashboard
```

All tables are Delta tables under `gs://sec-fin-lakehouse-g5-lake/lakehouse/`. Only one Spark batch fits the project's CPU
quota, so nothing else should run between 4:00 and 5:00 AM Chicago.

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
| Gain's Submissions Silver (`source = submissions`) | every filing up to the 2026-11-11 snapshot | has no description, so a plain label is used ("Annual report", "Quarterly report", "8-K (see filing for details)") |
| Live `filing` (`source = live`) | filings since 2026-11-17 | 8-Ks have the SEC item label as description |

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

**Checks:** one row per (cik, accession number); at most 3 rows per company with ranks 1..k and dates not increasing with
rank; only allowed forms, well-formed accession numbers, no blank link, description or date; every company with a live filing
shows one at least as new; every company with financial data has a name.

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
and `needs_attention` (true for Financial problem: items 1.03, 1.05, 2.04, 2.06, 3.01, 4.02). The grouping is my own simple
choice, not an SEC standard, and can be changed in Gold. Four checks (same rows as `recent_filing`, category on every row,
flag agrees with category, 10-K and 10-Q rows have the right category).

**Result (Dataproc 2026-11-20, batch `1dc76e04…`):** all four checks passed, 136,856 rows. 7,047 rows have `needs_attention`
(only 3 of them live; most are older history rows, so the dashboard should show the flag only for recent filing dates).
Rows per category: Quarterly report 31,892; Other disclosure 23,004; Details not available 22,055 (old-style or missing item
numbers); Annual report 21,918; Deals and agreements 9,520; Leadership change 7,054; Financial problem 7,047; Earnings results
5,412; Governance 5,399; Exhibits only 2,505; Financing and securities 1,050. 5,606 rows (2,363 companies) have no industry,
because the SEC lists no industry for them. The biggest industry among all 48,014 companies is Asset-Backed Securities (11,590),
which are not companies with financial data, so industry comparisons should use `has_financial_data = true`. Not scheduled yet.

## 6. How to run

```bash
bash submit_batch.sh silver_live.py              # live Silver (also scheduled: live-silver-daily)
bash submit_batch.sh silver_recent_filing.py     # recent filings table (add --check-only to recheck without writing)
```

Run them one after another, never together and never between 4:00 and 5:00 AM Chicago. The scheduled jobs run the copy of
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
- **The description is a label, not a summary.** A short Claude summary on demand (for example through the MCP tools) was
  discussed as a later option; see `notes_8k_feed_and_news_research.md`. Outside news is not part of the data.
- **Freshness:** a filing reaches Silver the morning after it arrives (daily batches).
- **`recent_filing` is scheduled** as Cloud Scheduler job `live-recent-filing-daily` (`50 4 * * 2-6`, America/Chicago, after the
  4:30 AM live Silver job; same Dataproc batch request as the other two jobs). A scheduler-started test run on 2026-11-20
  (batch `f59f511a…`) passed all five checks. It is the fourth scheduler job (the free tier may cover only three, not
  verified). Off switch: `gcloud scheduler jobs pause live-recent-filing-daily --location=us-central1`.
- **About 1% of poller runs stop on an SEC rate limit (HTTP 429)** and the next run recovers; no filings were lost in the
  checks so far.
- Companies with neither a name nor a ticker show only the CIK; the dashboard can use `has_financial_data` to list only
  companies with a health score.
