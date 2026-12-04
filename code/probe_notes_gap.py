"""Read-only probe: is the Notes note text really cut short, or only slightly different from txtlen?

Why: probe_notes_truncation.py (README, section "Notes EDA") found that the stored text is shorter than txtlen in about 23% of rows,
and samples showed gaps of 1 to 6 characters, which looks like whitespace or character handling. That was a reading of samples. Gain's
Chunks table for Claude / Cortex Search is built from these notes, so before trusting it we want numbers for ALL text-block rows.
It writes nothing.

Only rows whose tag ends in "TextBlock" are used (these are the real note texts; the other rows are short cover-page values).
gap = txtlen - length(stored value). Prints lines that start with PROBE:
  p1  how many text-block rows fall in each gap bucket (not shorter, 1-5, 6-20, 21-100, 101-1000, over 1000 characters), with percent
  p2  the same buckets split by the `escaped` flag, if the column exists
  p3  for rows with a gap over 100: how many end like a finished text (last character . ! ? ) " ; :) and how many do not
  p4  8 sample rows with a gap over 1000: tag, txtlen, stored length, the last 80 characters of the stored text
  p5  for notes with txtlen over 5000: percentiles of stored / txtlen (1st, 5th, 50th, 95th)
How to read it: nearly all rows in "not shorter" to "6-20" and a ratio near 1 means whitespace/character handling, not cut text.
A real share of rows over 100 characters short that stop mid-sentence (p3, p4) would mean text was cut.

Run:  bash submit_batch.sh probe_notes_gap.py
Local test only: --root <folder> --format parquet

Status: written 2026-12-02, tested on made-up data only. NOT yet run on Dataproc.
"""
import argparse

from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", default="local")
ap.add_argument("--root", default=None)        # local testing only
ap.add_argument("--format", default="delta")   # local testing only (parquet)
a = ap.parse_args()

spark = SparkSession.builder.appName("probe_notes_gap").getOrCreate()
spark.conf.set("spark.sql.ansi.enabled", "false")
root = a.root or "gs://%s/lakehouse" % a.bucket
txt = spark.read.format(a.format).load(root + "/bronze/notes_txt")
cols = txt.columns

d = txt
if "tag" in cols:
    d = d.where(F.col("tag").endswith("TextBlock"))
d = (d.withColumn("txtlen_n", F.col("txtlen").cast("long")).where(F.col("txtlen_n").isNotNull())
       .withColumn("stored", F.length("value")).withColumn("gap", F.col("txtlen_n") - F.col("stored")))
bucket = (F.when(F.col("gap") <= 0, "a_not_shorter").when(F.col("gap") <= 5, "b_1-5").when(F.col("gap") <= 20, "c_6-20")
          .when(F.col("gap") <= 100, "d_21-100").when(F.col("gap") <= 1000, "e_101-1000").otherwise("f_over_1000"))
d = d.withColumn("bucket", bucket).cache()
total = d.count()
print("PROBE text-block rows with a txtlen: %d" % total, flush=True)

print("PROBE p1 gap buckets (all text-block rows):", flush=True)
for r in d.groupBy("bucket").count().orderBy("bucket").collect():
    print("PROBE   %-14s %12d  %6.2f%%" % (r["bucket"], r["count"], 100.0 * r["count"] / max(total, 1)), flush=True)

if "escaped" in cols:
    print("PROBE p2 gap buckets by the escaped flag:", flush=True)
    for r in d.groupBy("escaped", "bucket").count().orderBy("escaped", "bucket").collect():
        print("PROBE   escaped=%-6s %-14s %12d" % (r["escaped"], r["bucket"], r["count"]), flush=True)

big = d.where(F.col("gap") > 100)
n_big = big.count()
ends_ok = big.where(F.rtrim(F.col("value")).rlike("[.!?)\"”’;:]$")).count()
print("PROBE p3 rows with a gap over 100 characters: %d; ending like finished text: %d; not: %d"
      % (n_big, ends_ok, n_big - ends_ok), flush=True)

print("PROBE p4 samples with a gap over 1000 characters (tag | txtlen | stored | last 80 characters):", flush=True)
for r in (d.where(F.col("gap") > 1000).select("tag", "txtlen_n", "stored", F.expr("substring(value, -80)").alias("tail"))
          .limit(8).collect()):
    print("PROBE   %s | %s | %s | %r" % (r["tag"], r["txtlen_n"], r["stored"], r["tail"]), flush=True)

pc = (d.where(F.col("txtlen_n") > 5000)
      .select(F.expr("percentile_approx(stored / txtlen_n, array(0.01, 0.05, 0.5, 0.95))").alias("p")).first()["p"])
print("PROBE p5 stored / txtlen for notes over 5000 characters, percentiles 1/5/50/95: %s" % (pc,), flush=True)
print("PROBE DONE (nothing was written)", flush=True)
spark.stop()
