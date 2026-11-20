"""Read-only probe for the recent filings table. Writes nothing.

Two questions after the first run of silver_submissions_extra.py:
  1. What are the 22,053 `items` values that were not in the "5.02,9.01" format? Prints the form types they belong to and the
     most common values.
  2. Do the item labels in silver_recent_filing.py (written from memory) match the SEC's own text? History 8-K descriptions
     use our labels, live 8-K descriptions use the SEC's text from the filing page. For every item number that appears in both,
     the probe prints whether the label is identical, and lists the ones that differ or appear on only one side.

Prints lines that start with PROBE.
Run:  bash submit_batch.sh probe_items_labels.py
Local test only: --root <folder> --format parquet

Status: written 2026-11-20, tested locally on made-up data only. NOT yet run on Dataproc.
"""
import argparse
import re

from pyspark.sql import SparkSession, functions as F

SCOPE = "20261111"
ITEMS_OK = r"^(\d{1,2}\.\d{2}(,\d{1,2}\.\d{2})*)?$"

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", default="local")
ap.add_argument("--root", default=None)        # local testing only
ap.add_argument("--format", default="delta")   # local testing only (parquet)
a = ap.parse_args()

spark = SparkSession.builder.appName("probe_items_labels").getOrCreate()
root = a.root or "gs://%s/lakehouse" % a.bucket
fmt = a.format

# ---- 1) odd items values
fi = spark.read.format(fmt).load(root + "/silver/edgar/submissions_extra/" + SCOPE + "/filing_items")
odd = fi.where(F.trim(F.coalesce(F.col("items"), F.lit(""))) != "").where(~F.trim("items").rlike(ITEMS_OK))
print("PROBE odd items values: %d rows" % odd.count(), flush=True)
for r in odd.groupBy("form").count().orderBy(F.desc("count")).collect():
    print("PROBE odd by form: %s = %d" % (r["form"], r["count"]), flush=True)
for r in odd.groupBy("form", "items").count().orderBy(F.desc("count")).limit(15).collect():
    print("PROBE odd value: form=%s items=%r count=%d" % (r["form"], r["items"], r["count"]), flush=True)

# ---- 2) labels: history (our text) against live (the SEC's text)
rf = (spark.read.format(fmt).load(root + "/silver/edgar/recent_filing")
      .where(F.col("form").isin("8-K", "8-K/A") & (F.col("description_source") == "sec_items"))
      .select("source", "description").distinct().collect())
PART = re.compile(r"^Item (\d{1,2}\.\d{2})(?:: (.*))?$")


def parts(desc):
    body = re.sub(r"^(Amended )?8-K: ", "", desc or "")
    for p in re.split(r";\s*(?=Item \d)", body):
        m = PART.match(p.strip())
        if m:
            yield m.group(1), (m.group(2) or "").strip()


ours, sec = {}, {}
for r in rf:
    for code, label in parts(r["description"]):
        # a multi-item description splits on "Item N" only, so label text with "; " stays attached to its item
        (sec if r["source"] == "live" else ours).setdefault(code, set()).add(label)
print("PROBE item numbers: ours=%d, live (SEC text)=%d" % (len(ours), len(sec)), flush=True)
same = diff = 0
for code in sorted(set(ours) & set(sec)):
    if ours[code] == sec[code]:
        same += 1
    else:
        diff += 1
        print("PROBE LABEL DIFFERS %s\n   ours: %s\n   SEC : %s" % (code, sorted(ours[code]), sorted(sec[code])), flush=True)
print("PROBE labels identical: %d, different: %d" % (same, diff), flush=True)
print("PROBE only in live (SEC text, no comparison possible):", sorted(set(sec) - set(ours)), flush=True)
print("PROBE only in history (our label, not seen live yet):", sorted(set(ours) - set(sec)), flush=True)
print("PROBE DONE (nothing was written)", flush=True)
spark.stop()
