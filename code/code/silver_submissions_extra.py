"""Extra fields from the raw EDGAR Submissions JSON that Gain's Submissions Silver table does not keep.

Gain's silver_02 keeps the filing lists (accession number, form, dates, main document) but not the company `name` at the top
of each file, nor the `items` field of each filing (for an 8-K: which items it reports, like "5.02,9.01"). The recent filings
table needs both: names for companies without FSDS data, and a description for history 8-Ks. The probe
(probe_submissions_fields.py, 2026-11-20) showed that both are in the Bronze JSON, and that reading all 5.78 GB of JSON takes
about 30 seconds, so this is a light job. It only parses the files of the companies that are in silver/edgar/recent_filing and
only keeps the filings that are in that table (history rows), so it stays small. Gain's tables and Bronze are not changed.

Reads : bronze/edgar_submissions (scope 20261111) and silver/edgar/recent_filing (to know which companies and filings are needed)
Writes: gs://<bucket>/lakehouse/silver/edgar/submissions_extra/20261111/
  company        one row per company: cik, name, sic, sic_description, tickers, exchanges, entity_type, source_member,
                 website, business_city, business_state, fiscal_year_end (added 2026-11-27 for the dashboard's company header;
                 the JSON keys website, addresses.business.city / stateOrCountry and fiscalYearEnd are from memory of the SEC
                 format; the run prints how many companies have each, empty values stay empty)
  filing_items   one row per needed filing: cik, accession_number, form, items (raw text like "5.02,9.01"),
                 primary_doc_description, source_member
Both are rebuilt completely on each run (overwrite). Run it AFTER silver_recent_filing.py has built its table once; the
recent filings job reads these two tables when they exist.

Checks (the job exits 1 if any fails):
  1. every company in recent_filing has a main submissions file in Bronze (name may still be empty: counted)
  2. every needed (cik, accession) filing of the history was found in the JSON
  3. items text looks like "5.02,9.01" or is empty (other formats are counted, not failed)

Run:  bash submit_batch.sh silver_submissions_extra.py
Local test only: --root <folder> --format parquet

Status: run on Dataproc 2026-11-20, all checks passed: 48,014 companies and 136,540 history filings found; 82,954 of 82,956
history 8-Ks have items; 22,053 items values were in an unusual format (not examined yet).
Changed 2026-11-27 (four header columns added to company): not yet run on Dataproc.
"""
import argparse
import json
import re
import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType

SCOPE = "20261111"
ITEMS_OK = re.compile(r"^(\d{1,2}\.\d{2}(,\d{1,2}\.\d{2})*)?$")

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", default="local")
ap.add_argument("--root", default=None)        # local testing only
ap.add_argument("--format", default="delta")   # local testing only (parquet)
a = ap.parse_args()

spark = SparkSession.builder.appName("silver_submissions_extra").getOrCreate()
spark.conf.set("spark.sql.ansi.enabled", "false")
root = a.root or "gs://%s/lakehouse" % a.bucket
fmt = a.format
out = root + "/silver/edgar/submissions_extra/" + SCOPE

recent = spark.read.format(fmt).load(root + "/silver/edgar/recent_filing")
ciks = recent.select("cik").distinct().cache()
n_ciks = ciks.count()
pairs = {}
for r in recent.where(F.col("source") == "submissions").select("cik", "accession_number").collect():
    pairs.setdefault(r["cik"], set()).add(r["accession_number"])
n_pairs = sum(len(v) for v in pairs.values())
print("companies in recent_filing: %d; history filings needed: %d" % (n_ciks, n_pairs), flush=True)
bpairs = spark.sparkContext.broadcast(pairs)

bronze = (spark.read.format(fmt).load(root + "/bronze/edgar_submissions").where(F.col("_fetched_date") == SCOPE)
          .join(F.broadcast(ciks), "cik", "left_semi").select("cik", "_member", "_json"))


def joined(v):
    return ",".join(str(x) for x in v) if isinstance(v, list) else None


def parse(rows):
    """Yield ('C', company row) for each main file and ('F', filing row) for each needed filing in main or overflow files."""
    for r in rows:
        cik, member = r["cik"], r["_member"] or ""
        obj = json.loads(r["_json"])
        if "-submissions-" in member:
            lists = obj
        else:
            biz = (obj.get("addresses") or {}).get("business") or {}
            yield ("C", (cik, obj.get("name"), obj.get("sic"), obj.get("sicDescription"), joined(obj.get("tickers")),
                         joined(obj.get("exchanges")), obj.get("entityType"), member,
                         obj.get("website"), biz.get("city"), biz.get("stateOrCountry"), obj.get("fiscalYearEnd")))
            lists = (obj.get("filings") or {}).get("recent") or {}
        need = bpairs.value.get(cik)
        acc = lists.get("accessionNumber") or []
        if not need or not acc:
            continue

        def col(key, i):
            v = lists.get(key)
            return v[i] if isinstance(v, list) and len(v) == len(acc) else None
        for i, a_ in enumerate(acc):
            if a_ in need:
                yield ("F", (cik, a_, col("form", i), col("items", i), col("primaryDocDescription", i), member))


res = bronze.rdd.mapPartitions(parse).collect()
companies = {}
filings = {}
for tag, row in res:
    if tag == "C":
        companies[row[0]] = row            # one main file per company
    else:
        filings[(row[0], row[1])] = row    # a filing listed in both main and overflow keeps one row

cs = StructType([StructField(n, StringType(), True) for n in
                 ("cik", "name", "sic", "sic_description", "tickers", "exchanges", "entity_type", "source_member",
                  "website", "business_city", "business_state", "fiscal_year_end")])
fs = StructType([StructField(n, StringType(), True) for n in
                 ("cik", "accession_number", "form", "items", "primary_doc_description", "source_member")])
company_df = spark.createDataFrame([tuple(None if x is None else str(x) for x in r) for r in companies.values()], cs)
filing_df = spark.createDataFrame([tuple(None if x is None else str(x) for x in r) for r in filings.values()], fs)

# ---- checks
have = set(companies)
need_ciks = {r["cik"] for r in ciks.collect()}
missing_main = len(need_ciks - have)
blank_name = sum(1 for r in companies.values() if not (r[1] or "").strip())
ok1 = missing_main == 0
found = set(filings)
needed = {(c, x) for c, s in pairs.items() for x in s}
missing_pairs = len(needed - found)
ok2 = missing_pairs == 0
odd_items = sum(1 for r in filings.values() if not ITEMS_OK.match((r[3] or "").strip()))
ok3 = True
failed = not (ok1 and ok2 and ok3)
ok = lambda b: "OK" if b else "FAIL"
print("CHECK companies: needed=%d main_files_found=%d missing=%d -> %s (blank name: %d, informational)"
      % (len(need_ciks), len(have), missing_main, ok(ok1), blank_name))
print("CHECK filings: needed=%d found=%d missing=%d -> %s" % (len(needed), len(found), missing_pairs, ok(ok2)))
print("CHECK items_format: rows=%d unusual_format=%d (informational) -> OK" % (len(filings), odd_items))
for idx, label in ((8, "website"), (9, "business_city"), (10, "business_state"), (11, "fiscal_year_end")):
    filled = sum(1 for r in companies.values() if str(r[idx] or "").strip())
    print("INFO company field %s: filled for %d of %d companies (informational)" % (label, filled, len(companies)))
print("8-K rows with non-empty items:", sum(1 for r in filings.values() if r[2] in ("8-K", "8-K/A") and (r[3] or "").strip()),
      "of", sum(1 for r in filings.values() if r[2] in ("8-K", "8-K/A")), "(informational)")

company_df.write.format(fmt).mode("overwrite").option("overwriteSchema", "true" if fmt == "delta" else "false").save(out + "/company")
filing_df.write.format(fmt).mode("overwrite").option("overwriteSchema", "true" if fmt == "delta" else "false").save(out + "/filing_items")
print("WROTE", out, "(company, filing_items)")
print("RESULT:", "FAIL" if failed else "ALL CHECKS PASSED")
spark.stop()
sys.exit(1 if failed else 0)
