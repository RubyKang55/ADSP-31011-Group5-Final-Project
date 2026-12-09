"""Validation of the health score against later serious 8-Ks (PySpark on Dataproc). Read-only: nothing is written.

Question (professor's feedback, 2026-12-09): do companies with a low health score go on to file serious 8-Ks more often
than companies with a high score?

Serious 8-K = the "Financial problem" group: item 1.03 bankruptcy, 1.05 cybersecurity incident, 3.01 delisting notice,
4.02 non-reliance on earlier financials. Buyouts are excluded with the same rule as silver_recent_filing_enriched.py
(3.01 together with 2.01 or 5.01 and none of 1.03, 1.05, 4.02 = "Acquisition completed", not serious).

Full filing history (Ellena's suggestion, 2026-12-09): recent_filing keeps only each company's 3 newest filings, so this job
does NOT use it for history. It reads every 8-K with its item numbers from the raw EDGAR Submissions JSON in Bronze
(snapshot 2026-11-11, filings up to 2026-11-10), and adds the live 8-Ks after that from recent_filing_enriched
(source = 'live', needs_attention already has the buyout rule).

Method (no look-ahead): the score of a calendar quarter is only known after its 10-K / 10-Q is filed, so the outcome window
starts the April after the quarter.
  V1  band in CY2024 Q4  ->  serious 8-K filed 2025-04-01 to 2026-03-31 (a full 12 months, all inside the Bronze snapshot)
  V2  the same, by score decile (does the rate fall as the score rises?)
  V3  band in CY2025 Q4  ->  serious 8-K filed 2026-04-01 to the build date (shorter, most recent window)
  V4  counts behind the outcome, by source (bronze history vs live), as a check

Limits (say these with the result): this is a sanity check of the score, not a prediction model. Serious 8-Ks are rare, so
counts per band are small; read the direction and the ratio between bands, not exact percentages. A company that stopped
filing (for example after a delisting) is still counted in its band.

Reads : lakehouse/platinum/v1/company_quarter_health, lakehouse/bronze/edgar_submissions (scope 20261111),
        lakehouse/silver_enriched/recent_filing_enriched (all Delta)
Run   : bash submit_batch.sh queries_health_validation.py
Local test only: --root <folder> --format parquet

Status: written 2026-12-09; run on Dataproc 2026-12-09 (batch 3f6b4d66c0534be5a16e575c7f90734b), all 4 queries finished.
2,766 companies were scored in CY2024 Q4 or CY2025 Q4.

Result V1 (band in CY2024 Q4 -> serious 8-K filed 2025-04-01 to 2026-03-31):
  health_band  companies  with_serious_8k  pct    avg_score
  Weak               405               81  20.00       24.9
  Moderate         1,339              145  10.83       50.4
  Strong             443               11   2.48       74.3
  Reading: Weak companies were about 8 times as likely as Strong ones (20.0% vs 2.5%) to file a serious 8-K in the
  following 12 months.

Result V2 (same window, by score decile, 1 = lowest scores):
  decile  scores       companies  with_serious_8k  pct
  1        0.0-27.8          219               48  21.92
  2       27.9-36.1          219               36  16.44
  3       36.2-41.6          219               34  15.53
  4       41.6-46.4          219               41  18.72
  5       46.4-50.9          219               24  10.96
  6       50.9-55.1          219               14   6.39
  7       55.2-60.1          219               17   7.76
  8       60.1-65.1          218               12   5.50
  9       65.1-72.5          218                4   1.83
  10      72.6-96.4          218                7   3.21
  Reading: the rate falls from about 22% in the lowest decile to 2-3% in the top two; not perfectly smooth
  (decile 4 > decile 3, decile 10 > decile 9), as expected with counts this small.

Result V3 (band in CY2025 Q4 -> serious 8-K filed 2026-04-01 to 2026-12-08):
  Weak       405 companies,  93 with a serious 8-K, 22.96%
  Moderate 1,277 companies, 151 with a serious 8-K, 11.82%
  Strong     389 companies,  12 with a serious 8-K,  3.08%
  The three bands add up to 2,071 companies, the same count as the dashboard (CY2025 Q4). Same pattern: about 7.5 times.

Result V4 (check): bronze history 56,941 8-Ks (1,309 serious), 2025-01-02 to 2026-11-10, 2,719 companies;
  live 3,204 8-Ks (128 serious), 2026-11-12 to 2026-12-08, 2,256 companies.

Note: delisting notices (3.01) are partly triggered by a low share price, so part of the link between a weak score and a
serious 8-K is expected; the result shows the score ranks companies in the right order, not that it causes anything.
The WindowExec warning in V2 (NTILE over all rows) is harmless at this size (about 2,200 rows).
"""
import argparse
import json
import re

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, BooleanType

SCOPE = "20261111"
PROBLEM = {"1.03", "1.05", "3.01", "4.02"}
ITEM = re.compile(r"(\d{1,2}\.\d{2})")


def serious(items_text):
    """True for a 'Financial problem' 8-K, with buyouts excluded (same rule as silver_recent_filing_enriched.py)."""
    codes = set(ITEM.findall(items_text or ""))
    if not codes & PROBLEM:
        return False
    if "3.01" in codes and codes & {"2.01", "5.01"} and not codes & (PROBLEM - {"3.01"}):
        return False
    return True


ap = argparse.ArgumentParser()
ap.add_argument("--bucket", default="local")
ap.add_argument("--root", default=None)      # local testing only
ap.add_argument("--format", default="delta")  # local testing only (parquet)
a = ap.parse_args()

spark = SparkSession.builder.appName("queries_health_validation").getOrCreate()
spark.conf.set("spark.sql.ansi.enabled", "false")
root = a.root or "gs://%s/lakehouse" % a.bucket
fmt = a.format

health = spark.read.format(fmt).load(root + "/platinum/v1/company_quarter_health")
health.createOrReplaceTempView("health")
scored = (health.where(F.col("cal_label").isin("CY2024 Q4", "CY2025 Q4") & F.col("health_score").isNotNull())
          .select("cik").distinct())
need = spark.sparkContext.broadcast({r["cik"] for r in scored.collect()})
print("companies scored in CY2024 Q4 or CY2025 Q4:", len(need.value), flush=True)

# ---- history: every 8-K from 2025 on, with its items, from the raw Submissions JSON (main and overflow files)
bronze = (spark.read.format(fmt).load(root + "/bronze/edgar_submissions").where(F.col("_fetched_date") == SCOPE)
          .select("cik", "_member", "_json"))


def parse(rows):
    for r in rows:
        cik = r["cik"]
        if cik not in need.value:
            continue
        obj = json.loads(r["_json"])
        lists = obj if "-submissions-" in (r["_member"] or "") else ((obj.get("filings") or {}).get("recent") or {})
        acc = lists.get("accessionNumber") or []

        def col(key, i):
            v = lists.get(key)
            return v[i] if isinstance(v, list) and len(v) == len(acc) else None
        for i, a_ in enumerate(acc):
            form, date = col("form", i), col("filingDate", i) or ""
            if form in ("8-K", "8-K/A") and date >= "2025-01-01":
                items = col("items", i)
                yield (cik, a_, date, form, items, serious(items))


hs = StructType([StructField("cik", StringType()), StructField("accession_number", StringType()),
                 StructField("filing_date", StringType()), StructField("form", StringType()),
                 StructField("items", StringType()), StructField("is_serious", BooleanType())])
hist = (spark.createDataFrame(bronze.rdd.mapPartitions(parse), hs)
        .withColumn("filing_date", F.to_date("filing_date")).withColumn("source", F.lit("bronze_history")))

# ---- after the snapshot: live 8-Ks (needs_attention already applies the same rule)
live = (spark.read.format(fmt).load(root + "/silver_enriched/recent_filing_enriched")
        .where((F.col("source") == "live") & F.col("form").isin("8-K", "8-K/A"))
        .select("cik", "accession_number", "filing_date", "form", F.col("description").alias("items"),
                F.col("needs_attention").alias("is_serious"))
        .withColumn("source", F.lit("live")))

eightk = (hist.unionByName(live)
          .dropDuplicates(["cik", "accession_number"]))   # a filing in both keeps one row
eightk.createOrReplaceTempView("eightk")

QUERIES = [
    ("V1_band_CY2024Q4_vs_serious_8k_next_12_months",
     """WITH band AS (
          SELECT cik, health_band, health_score FROM health
          WHERE cal_label = 'CY2024 Q4' AND health_score IS NOT NULL),
        hit AS (
          SELECT DISTINCT cik FROM eightk
          WHERE is_serious AND filing_date BETWEEN DATE'2025-04-01' AND DATE'2026-03-31')
        SELECT b.health_band,
               COUNT(*) AS companies,
               SUM(CASE WHEN h.cik IS NOT NULL THEN 1 ELSE 0 END) AS with_serious_8k,
               ROUND(100.0 * SUM(CASE WHEN h.cik IS NOT NULL THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_with_serious_8k,
               ROUND(AVG(b.health_score), 1) AS avg_score
        FROM band b LEFT JOIN hit h ON b.cik = h.cik
        GROUP BY b.health_band
        ORDER BY CASE b.health_band WHEN 'Weak' THEN 1 WHEN 'Moderate' THEN 2 ELSE 3 END"""),
    ("V2_decile_CY2024Q4_vs_serious_8k_next_12_months",
     """WITH band AS (
          SELECT cik, health_score, NTILE(10) OVER (ORDER BY health_score) AS decile FROM health
          WHERE cal_label = 'CY2024 Q4' AND health_score IS NOT NULL),
        hit AS (
          SELECT DISTINCT cik FROM eightk
          WHERE is_serious AND filing_date BETWEEN DATE'2025-04-01' AND DATE'2026-03-31')
        SELECT b.decile,
               ROUND(MIN(b.health_score), 1) AS min_score, ROUND(MAX(b.health_score), 1) AS max_score,
               COUNT(*) AS companies,
               SUM(CASE WHEN h.cik IS NOT NULL THEN 1 ELSE 0 END) AS with_serious_8k,
               ROUND(100.0 * SUM(CASE WHEN h.cik IS NOT NULL THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_with_serious_8k
        FROM band b LEFT JOIN hit h ON b.cik = h.cik
        GROUP BY b.decile ORDER BY b.decile"""),
    ("V3_band_CY2025Q4_vs_serious_8k_since_2026_04",
     """WITH band AS (
          SELECT cik, health_band, health_score FROM health
          WHERE cal_label = 'CY2025 Q4' AND health_score IS NOT NULL),
        hit AS (
          SELECT DISTINCT cik FROM eightk WHERE is_serious AND filing_date >= DATE'2026-04-01')
        SELECT b.health_band,
               COUNT(*) AS companies,
               SUM(CASE WHEN h.cik IS NOT NULL THEN 1 ELSE 0 END) AS with_serious_8k,
               ROUND(100.0 * SUM(CASE WHEN h.cik IS NOT NULL THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_with_serious_8k,
               ROUND(AVG(b.health_score), 1) AS avg_score
        FROM band b LEFT JOIN hit h ON b.cik = h.cik
        GROUP BY b.health_band
        ORDER BY CASE b.health_band WHEN 'Weak' THEN 1 WHEN 'Moderate' THEN 2 ELSE 3 END"""),
    ("V4_check_8k_counts_by_source",
     """SELECT source, COUNT(*) AS eight_ks, SUM(CASE WHEN is_serious THEN 1 ELSE 0 END) AS serious,
               MIN(filing_date) AS first_date, MAX(filing_date) AS last_date, COUNT(DISTINCT cik) AS companies
        FROM eightk GROUP BY source ORDER BY source"""),
]

for name, sql in QUERIES:
    print("\n==== %s ====" % name, flush=True)
    spark.sql(sql).show(50, truncate=False)
print("QUERIES DONE (nothing was written)", flush=True)
spark.stop()
