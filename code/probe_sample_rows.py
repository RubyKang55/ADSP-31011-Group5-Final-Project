"""Read-only probe: print real sample rows from the live tables so a person can check them by eye. Writes nothing.

The jobs' own checks test structure (unique keys, row counts, numeric values). This probe shows actual rows, and a few simple
sanity numbers the checks do not cover (date ranges per source, very long or blank descriptions, odd names).

Tables read:
  silver/edgar/live/filing, silver/edgar/live/fact, silver/edgar/recent_filing, silver_enriched/recent_filing_enriched
Prints lines/blocks that start with SAMPLE or SANITY. Rows are picked in a fixed, repeatable way (sorted by a hash), so a rerun
shows the same rows.

Run:  bash submit_batch.sh probe_sample_rows.py
Local test only: --root <folder> --format parquet

Status: run on Dataproc 2026-11-21 (batch 02914b5e...). It found the 11-11 to 11-13 gap, a noisy attention flag and very old
"recent" filings for inactive companies; all three were then addressed (see README_SILVER_LIVE.md, section 5c).
"""
import argparse

from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", default="local")
ap.add_argument("--root", default=None)        # local testing only
ap.add_argument("--format", default="delta")   # local testing only (parquet)
a = ap.parse_args()

spark = SparkSession.builder.appName("probe_sample_rows").getOrCreate()
root = a.root or "gs://%s/lakehouse" % a.bucket
fmt = a.format


def load(path):
    return spark.read.format(fmt).load(root + "/" + path)


def pick(df, names):
    return df.select([c for c in names if c in df.columns])


def show(title, df, n=8, truncate=60):
    print("SAMPLE %s" % title, flush=True)
    df.show(n, truncate=truncate)


def pick_rows(df, n, key="accession_number"):
    return df.orderBy(F.hash(F.col(key))).limit(n)


# ---- 1) live filing
lf = load("silver/edgar/live/filing")
print("SANITY live filing: %d rows" % lf.count(), flush=True)
lf.groupBy("cf_status", "form").count().orderBy("cf_status", "form").show(40, truncate=False)
cols = ["cik", "accession_number", "form", "filing_date", "company_name", "description", "cf_status"]
show("live filing: 8-K rows", pick(pick_rows(lf.where(F.col("form").isin("8-K", "8-K/A")), 8), cols))
show("live filing: 10-K / 10-Q rows that are ready", pick(pick_rows(lf.where((F.col("cf_status") == "ready") &
     F.col("form").isin("10-K", "10-Q")), 6), cols + ["is_amendment", "superseded_by"]))
show("live filing: gave_up rows", pick(lf.where(F.col("cf_status") == "gave_up"), cols + ["first_seen_utc"]), n=10)

# ---- 2) live fact
fa = load("silver/edgar/live/fact")
print("SANITY live fact: %d rows, %d filings" % (fa.count(), fa.select("accession_number").distinct().count()), flush=True)
one = pick_rows(fa.select("accession_number").distinct(), 1).collect()
if one:
    acc = one[0]["accession_number"]
    print("SAMPLE live fact: 3 rows (vertical) of filing %s" % acc, flush=True)
    fa.where(F.col("accession_number") == acc).orderBy(F.hash(F.col("accession_number"), F.col("tag") if "tag" in fa.columns else F.lit(0))) \
        .limit(3).show(3, truncate=40, vertical=True)

# ---- 3) recent filing
rf = load("silver/edgar/recent_filing")
n = rf.count()
print("SANITY recent_filing: %d rows" % n, flush=True)
rf.groupBy("source").agg(F.min("filing_date").alias("oldest_filing"), F.max("filing_date").alias("newest_filing"),
                         F.count("*").alias("rows")).show(truncate=False)
print("SANITY descriptions: blank=%d, longer than 250 characters=%d, ending in '...'=%d" % (
    rf.where(F.trim("description") == "").count(), rf.where(F.length("description") > 250).count(),
    rf.where(F.col("description").endswith("...")).count()), flush=True)
print("SANITY names: shorter than 3 characters=%d, all upper case=%d, containing a digit only=%d (informational)" % (
    rf.where(F.length("company_name") < 3).count(),
    rf.where(F.col("company_name") == F.upper(F.col("company_name"))).count(),
    rf.where(F.col("company_name").rlike(r"^\d+$")).count()), flush=True)
rc = ["recent_rank", "company_name", "ticker", "form", "filing_date", "description", "source", "has_financial_data"]
fin = rf.where("has_financial_data").select("cik").distinct()
for label, ciks in [("companies with financial data", pick_rows(fin, 3, "cik")),
                    ("companies with a live filing", pick_rows(rf.where("source = 'live'").select("cik").distinct(), 2, "cik")),
                    ("companies without financial data", pick_rows(rf.where("not has_financial_data").select("cik").distinct(), 2, "cik"))]:
    ids = [r["cik"] for r in ciks.collect()]
    for cik in ids:
        show("recent_filing, %s, cik %s" % (label, cik), pick(rf.where(F.col("cik") == cik).orderBy("recent_rank"), rc), n=3, truncate=70)

# ---- 4) enriched
en = load("silver_enriched/recent_filing_enriched")
print("SANITY enriched: %d rows" % en.count(), flush=True)
ec = ["company_name", "industry", "form", "filing_date", "event_category", "needs_attention", "description"]
show("enriched: needs_attention rows (live first)", pick(en.where("needs_attention").orderBy(F.when(F.col("source") == "live", 0).otherwise(1),
     F.hash(F.col("accession_number"))), ec), n=8, truncate=70)
show("enriched: random 8-K rows", pick(pick_rows(en.where(F.col("form") == "8-K"), 8), ec), n=8, truncate=70)
show("enriched: rows without an industry", pick(pick_rows(en.where(F.col("industry").isNull()), 5), ec), n=5, truncate=70)
print("SAMPLE DONE (nothing was written)", flush=True)
spark.stop()
