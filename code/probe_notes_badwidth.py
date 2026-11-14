"""Diagnostic for the Notes Bronze field-width failures (full load 2026-11-13, batch b5c80792608942f489800dc1c3d1067f).

That run loaded every row (bronze_rows = tsv_lines everywhere) but 69 rows in 4 tables had a different field
count than the header: tag 17 rows in 9 periods, ren 19 in 15, pre 28 in 16, num 5 in 4. This job reads the raw
TSV of the chosen table and period straight from the landed ZIP, and prints the lines whose field count differs,
under two readings: a plain split on tabs, and the CSV-aware reading bronze_notes.py uses when a line has a quote.
That shows which reading breaks and what the offending text looks like, so the parse rule can be fixed from facts.

Run:  bash submit_batch.sh probe_notes_badwidth.py --cases=tag:2014q1,ren:2014q1,pre:2014q1,num:2016q2
Then: read the lines after "==== case".  Nothing is written to the lakehouse.
Status: written 2026-11-13, NOT yet run.
"""
import argparse, csv, io, zipfile
from pyspark.sql import SparkSession

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", required=True)
ap.add_argument("--cases", default="tag:2014q1,ren:2014q1,pre:2014q1,num:2016q2")   # table:period, comma separated
ap.add_argument("--max", type=int, default=6)                                         # lines printed per case
a = ap.parse_args()

spark = SparkSession.builder.appName("probe_notes_badwidth").getOrCreate()
sc = spark.sparkContext
cases = [tuple(c.split(":")) for c in a.cases.split(",")]
periods = sorted({p for _, p in cases})
zips = sc.binaryFiles(",".join(f"gs://{a.bucket}/landing/notes/{p}_notes.zip" for p in periods), minPartitions=len(periods))
want = {}
for t, p in cases:
    want.setdefault(p, []).append(t)
MAXN = a.max

def scan(kv):
    path, data = kv
    p = path.rsplit("/", 1)[-1][:-len("_notes.zip")]
    out = []
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        for t in want[p]:
            name = next(n for n in z.namelist() if n.lower() == f"{t}.tsv")
            hdr_n, found, total = None, [], 0
            with z.open(name) as f:
                for i, raw in enumerate(f):
                    ln = raw.decode("utf-8", "replace").rstrip("\r\n")
                    if i == 0:
                        hdr_n = ln.count("\t") + 1
                        continue
                    plain = ln.count("\t") + 1
                    csvn = len(next(csv.reader([ln], delimiter="\t", quotechar='"'))) if '"' in ln else plain
                    if plain != hdr_n or csvn != hdr_n:
                        total += 1
                        if len(found) < MAXN:
                            found.append((i + 1, plain, csvn, ln[:160], ln[-100:]))
            out.append((t, p, hdr_n, total, found))
    return out

for t, p, hdr_n, total, found in sorted(zips.flatMap(scan).collect()):
    print(f"\n==== case {t} {p}: header has {hdr_n} fields, {total} lines differ under plain split or csv reading")
    for ln_no, plain, csvn, start, end in found:
        print(f"  line {ln_no}: plain split={plain} fields, csv reading={csvn} fields")
        print(f"    start: {start!r}")
        print(f"    end:   {end!r}")
print("PROBE DONE")
