"""Showcase queries on Ruby's live-filings tables (Spark SQL, run on Dataproc). Read-only: nothing is written.

The professor asked for at least 5 meaty queries in the repo, with a few shown with results in the presentation. Misa has 4 on Gold and
Platinum (snowflake/07_showcase_queries.sql) and Gain has Silver ones; these 4 are on the live side:

  Q1  Which industries have the most recently flagged filings (attention_recent: items 1.03, 1.05, 3.01, 4.02 filed in the last 90 days)?
  Q2  How many filings did the live poller see each day since 2026-11-12, by form group (8-K, annual, quarterly)?
  Q3  For each 8-K event category (last 30 days): how many filings, and how many already have an AI summary? (a join of two tables)
  Q4  What did the summaries cost, by status? (tokens from the summary table; price per million tokens as listed for Claude Haiku 5.5)

Reads : lakehouse/silver_enriched/recent_filing_enriched (Delta), lakehouse/silver_enriched/recent_filing_summary (Parquet)
Notes : recent_filing keeps only each company's 3 newest 10-K / 10-Q / 8-K filings, so Q2 and Q3 count the filings that are in that table, not
        every filing the SEC received. Q4's price is from search results of Anthropic's pricing (not from a bill).

Run:  bash submit_batch.sh queries_live_filings.py
Local test only: --root <folder> --format parquet

Status: written 2026-12-02, run on Dataproc 2026-12-02 (all 4 queries finished). Q2 showed 0 8-Ks for 2026-11-16 to 11-18, the gap that
backfill_gap.py then filled in the manifest (4,772 rows); Q2 should be re-run after the next nightly workflow.
"""
import argparse

from pyspark.sql import SparkSession

QUERIES = [
    ("Q1_flagged_filings_by_industry",
     """SELECT COALESCE(industry, '(no industry listed)') AS industry,
               COUNT(*)                 AS flagged_filings,
               COUNT(DISTINCT cik)      AS companies
        FROM   recent_filing_enriched
        WHERE  attention_recent
        GROUP  BY COALESCE(industry, '(no industry listed)')
        ORDER  BY flagged_filings DESC
        LIMIT  10"""),
    ("Q2_live_poller_filings_per_day",
     """SELECT filing_date,
               SUM(CASE WHEN form LIKE '8-K%'                  THEN 1 ELSE 0 END) AS eight_k,
               SUM(CASE WHEN form IN ('10-K', '10-K/A')        THEN 1 ELSE 0 END) AS annual_reports,
               SUM(CASE WHEN form IN ('10-Q', '10-Q/A')        THEN 1 ELSE 0 END) AS quarterly_reports,
               COUNT(*)                                                            AS all_forms
        FROM   recent_filing_enriched
        WHERE  source = 'live' AND filing_date >= DATE'2026-11-12'
        GROUP  BY filing_date
        ORDER  BY filing_date"""),
    ("Q3_event_categories_and_summary_coverage",
     """SELECT e.event_category,
               COUNT(*)                                                           AS filings,
               SUM(CASE WHEN s.summary_status = 'summarized' THEN 1 ELSE 0 END)   AS ai_summarized,
               SUM(CASE WHEN s.accession_number IS NULL     THEN 1 ELSE 0 END)    AS no_summary_yet,
               ROUND(100.0 * SUM(CASE WHEN s.summary_status = 'summarized' THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_summarized
        FROM   recent_filing_enriched e
        LEFT   JOIN recent_filing_summary s
               ON e.cik = s.cik AND e.accession_number = s.accession_number
        WHERE  e.form IN ('8-K', '8-K/A') AND e.filing_date >= date_sub(current_date(), 30)
        GROUP  BY e.event_category
        ORDER  BY filings DESC"""),
    ("Q4_summary_status_and_estimated_cost",
     """SELECT summary_status,
               COUNT(*)                                           AS summaries,
               SUM(input_tokens)                                  AS input_tokens,
               SUM(output_tokens)                                 AS output_tokens,
               ROUND(SUM(input_tokens) * 0.10 / 1e6 + SUM(output_tokens) * 0.50 / 1e6, 3) AS est_cost_usd
        FROM   recent_filing_summary
        GROUP  BY summary_status
        ORDER  BY summaries DESC"""),
]

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", default="local")
ap.add_argument("--root", default=None)        # local testing only
ap.add_argument("--format", default="delta")   # local testing only (parquet)
a = ap.parse_args()

spark = SparkSession.builder.appName("queries_live_filings").getOrCreate()
spark.conf.set("spark.sql.ansi.enabled", "false")
root = a.root or "gs://%s/lakehouse" % a.bucket
spark.read.format(a.format).load(root + "/silver_enriched/recent_filing_enriched").createOrReplaceTempView("recent_filing_enriched")
spark.read.parquet(root + "/silver_enriched/recent_filing_summary").createOrReplaceTempView("recent_filing_summary")

for name, sql in QUERIES:
    print("\n==== %s ====" % name, flush=True)
    spark.sql(sql).show(50, truncate=False)
print("QUERIES DONE (nothing was written)", flush=True)
spark.stop()
