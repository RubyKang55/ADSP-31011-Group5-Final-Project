"""Read-only probe: which fields does the raw EDGAR Submissions JSON in Bronze really have, and how long does a full scan take?

Why: the recent filings table lacks company names for companies without FSDS data, and history 8-K rows lack the SEC item
numbers. Both should be in the raw submissions JSON (top-level `name`, and `items` in the filing lists), but nobody has
checked that they are in what was loaded into Bronze. This probe checks on ONE company and times a scan of the JSON column,
so the real extraction job can be sized before it is written. It writes nothing.

Prints lines that start with PROBE:
  - Bronze scope: JSON rows and total JSON bytes (from the _json_bytes column, which is cheap to read)
  - scan timing: seconds to read the whole _json column (sum of lengths), the cost of any job that must read all the JSON
  - for one company (default CIK 0000320193): the Bronze members found, the top-level keys, name / sic / tickers,
    the keys of filings.recent, and the first filings with form, items and primaryDocDescription

Run:  bash submit_batch.sh probe_submissions_fields.py            (default company)
      bash submit_batch.sh probe_submissions_fields.py --cik=0000789019
Local test only: --root <folder> --format parquet

Status: written 2026-11-20, tested locally on made-up data only. NOT yet run on Dataproc.
"""
import argparse
import json
import re
import time

from pyspark.sql import SparkSession, functions as F

SCOPE = "20261111"

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", default="local")
ap.add_argument("--cik", default="0000320193")
ap.add_argument("--root", default=None)        # local testing only
ap.add_argument("--format", default="delta")   # local testing only (parquet)
a = ap.parse_args()
if not re.fullmatch(r"\d{10}", a.cik):
    ap.error("--cik must be 10 digits")

spark = SparkSession.builder.appName("probe_submissions_fields").getOrCreate()
root = a.root or "gs://%s/lakehouse" % a.bucket
src = root + "/bronze/edgar_submissions"
df = spark.read.format(a.format).load(src).where(F.col("_fetched_date") == SCOPE)

# 1) size (reads only the small _json_bytes column)
t0 = time.time()
size = df.agg(F.count("*").alias("rows"), F.sum("_json_bytes").alias("bytes")).first()
print("PROBE scope %s: %s JSON rows, %.2f GB of JSON text (%.1f s to count)"
      % (SCOPE, size["rows"], (size["bytes"] or 0) / 1e9, time.time() - t0), flush=True)

# 2) how long does it take to read ALL the JSON text? (forces a full read of the _json column)
t0 = time.time()
total_chars = df.agg(F.sum(F.length("_json")).alias("chars")).first()["chars"]
print("PROBE full scan of _json: %.1f s for %s characters" % (time.time() - t0, total_chars), flush=True)

# 3) one company
rows = df.where(F.col("cik") == a.cik).select("_member", "_json_bytes", "_json").collect()
print("PROBE company %s: %d Bronze row(s): %s" % (a.cik, len(rows), [(r["_member"], r["_json_bytes"]) for r in rows]), flush=True)
for r in rows:
    member = r["_member"] or ""
    obj = json.loads(r["_json"])
    if "-submissions-" in member:                      # overflow file: just the filing lists
        recent = obj
        print("PROBE %s (overflow) keys: %s" % (member, sorted(obj.keys())), flush=True)
    else:
        print("PROBE %s top-level keys: %s" % (member, sorted(obj.keys())), flush=True)
        print("PROBE name=%r sic=%r sicDescription=%r tickers=%r" % (obj.get("name"), obj.get("sic"), obj.get("sicDescription"),
                                                                 obj.get("tickers")), flush=True)
        print("PROBE website=%r investorWebsite=%r fiscalYearEnd=%r business address=%r"
              % (obj.get("website"), obj.get("investorWebsite"), obj.get("fiscalYearEnd"),
                 (obj.get("addresses") or {}).get("business")), flush=True)
        recent = (obj.get("filings") or {}).get("recent") or {}
    print("PROBE filing-list keys: %s" % sorted(recent.keys()), flush=True)
    n = len(recent.get("accessionNumber", []))
    print("PROBE filings in this file: %d; has items=%s, primaryDocDescription=%s"
          % (n, "items" in recent, "primaryDocDescription" in recent), flush=True)
    shown = 0
    for i in range(n):
        form = (recent.get("form") or [None] * n)[i]
        if form in ("8-K", "8-K/A") and shown < 5:
            print("PROBE 8-K example: accession=%s form=%s items=%r primaryDocDescription=%r"
                  % (recent["accessionNumber"][i], form, (recent.get("items") or [None] * n)[i],
                     (recent.get("primaryDocDescription") or [None] * n)[i]), flush=True)
            shown += 1
    if shown == 0:
        print("PROBE no 8-K found in this file", flush=True)

print("PROBE DONE (nothing was written)", flush=True)
spark.stop()
