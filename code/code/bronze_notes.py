"""Bronze job for the SEC Financial Statement and Notes data sets (option B), PILOT version.

Same pattern as bronze_fsds.py: one Spark task per ZIP, every column stays text, lineage columns
_period, _source_file, _ingested_at, _n_fields. Rerunning replaces only the periods being loaded.

Differences from FSDS (all from the 2009q4 peek on 2026-11-12, one quarter only, not yet checked on others):
  - tables are .tsv, and there are 8: sub, tag, dim, ren, cal, pre, num, txt (readme.htm and the
    metadata json in each ZIP are skipped)
  - txt.tsv holds note text as its LAST column, and that text contains raw tabs (23 of 12,611 lines in
    2009q4 had 21 to 225 fields instead of 20). Rule for txt: the first (n_columns - 1) tabs separate
    columns, everything after them is the value. All other tables use a plain split on tabs, except
    `dim`, which keeps the CSV-aware rule: from 2022q4 on its `segments` field is genuinely quoted and
    contains tabs (the plain-split reload of 2026-11-13 failed width on 19 of 80 dim periods, the CSV rule
    passed all 80 in the first full load).
    (The first full load, 2026-11-13, used the FSDS CSV-aware rule on lines with a double quote. The probe
    probe_notes_badwidth.py showed that stray quotes inside text fields made it split 69 rows wrongly,
    that a plain split gave the header's field count on all 5 sampled lines, and the CSV rule also removes
    quote characters, so values were not "as delivered". The width check below still catches any line
    that a plain split gets wrong.)
  - a period is a quarter ("2009q4") or a month ("2026_10"). The SEC later rolls monthly files into
    quarterly ones, so do not load both a month and the quarter that contains it (open item).

Checks printed at the end (the job exits 1 if any fails):
  1. rows loaded per table and period = lines in the TSV minus the header (counted independently)
  2. every row has as many fields as its header (a note with an embedded line break would show up here)
  3. every requested file is listed in the Notes manifest

Run:  bash submit_batch.sh bronze_notes.py --files=2009q4,2026_10
      bash submit_batch.sh bronze_notes.py --files=2021q1        (810 MiB ZIP: tests executor memory)
      bash submit_batch.sh bronze_notes.py --files=all
      bash submit_batch.sh bronze_notes.py --files=all --tables=num,pre   (only some tables; can run two batches at once)
Status: pilot (3 files) passed 2026-11-12. Full load 2026-11-13 loaded every row but failed the width check on
69 rows because of the CSV rule (see above). Plain-split version written 2026-11-13, NOT yet run on all 80 files.
"""
import argparse, csv, io, sys, zipfile
from itertools import chain
from pyspark.sql import SparkSession, functions as F

TABLES = ["sub", "tag", "dim", "ren", "cal", "pre", "num", "txt"]
ap = argparse.ArgumentParser()
ap.add_argument("--bucket", required=True)
ap.add_argument("--files", default="2009q4,2026_10")     # periods without "_notes.zip", or "all"
ap.add_argument("--fmt", default="delta")
ap.add_argument("--tables", default=",".join(TABLES))   # e.g. --tables=num,pre to load only some tables
a = ap.parse_args()
TABLES = a.tables.split(",")

spark = SparkSession.builder.appName("bronze_notes").getOrCreate()
spark.conf.set("spark.sql.ansi.enabled", "false")
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
sc = spark.sparkContext
LAND = f"gs://{a.bucket}/landing/notes"
OUT = f"gs://{a.bucket}/lakehouse/bronze"

man = spark.read.csv(f"gs://{a.bucket}/manifest/notes_manifest.csv", header=True)
in_manifest = sorted(r[0][:-len("_notes.zip")] for r in man.select("file").collect())
periods = in_manifest if a.files == "all" else a.files.split(",")
missing = [p for p in periods if p not in in_manifest]
failed = bool(missing)
print("CHECK manifest:", "all requested files are in the manifest -> OK" if not missing
      else f"not in manifest: {missing} -> FAIL")
if missing:
    sys.exit(1)

zips = sc.binaryFiles(",".join(f"{LAND}/{p}_notes.zip" for p in periods), minPartitions=len(periods))
pname = lambda path: path.rsplit("/", 1)[-1][:-len("_notes.zip")]

def member(z, t):
    return next(n for n in z.namelist() if n.lower() == f"{t}.tsv")

def scan(kv):
    """One task per ZIP: header of each table + an independent newline count."""
    path, data = kv
    out = {}
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        for t in TABLES:
            with z.open(member(z, t)) as f:
                hdr = [h.strip().lower() for h in f.readline().decode("utf-8", "replace").rstrip("\r\n").split("\t")]
                n = 1
                last = b"\n"
                while True:
                    chunk = f.read(1 << 20)
                    if not chunk: break
                    n += chunk.count(b"\n"); last = chunk[-1:]
                if last != b"\n": n += 1
                out[t] = (hdr, n)
    return pname(path), out

info = dict(zips.map(scan).collect())      # {period: {table: (header, line_count)}}

def lines(t):
    def fn(kv):
        path, data = kv
        p = pname(path)
        ncols = None
        with zipfile.ZipFile(io.BytesIO(data)) as z:
            with z.open(member(z, t)) as f:
                for i, raw in enumerate(f):
                    ln = raw.decode("utf-8", "replace").rstrip("\r\n")
                    if i == 0:
                        ncols = ln.count("\t") + 1
                        parts = ln.split("\t")
                    elif t == "txt":                      # note text is the last column and may contain tabs
                        parts = ln.split("\t", ncols - 1)
                    elif t == "dim" and '"' in ln:        # dim has real quoted fields that contain tabs (2022q4 onward)
                        parts = next(csv.reader([ln], delimiter="\t", quotechar='"'))
                    else:
                        parts = ln.split("\t")
                    yield (p, i, parts)
    return fn

for t in TABLES:
    hdr = {p: info[p][t][0] for p in periods}
    expected = {p: info[p][t][1] - 1 for p in periods}          # lines minus header
    cols = []
    for p in periods:
        for c in hdr[p]:
            if c not in cols: cols.append(c)

    df = (spark.createDataFrame(zips.flatMap(lines(t)),
                                "period string, line_no long, parts array<string>")
               .where("line_no > 0"))
    parts = F.col("parts")
    sel = []
    for c in cols:
        idx = F.create_map(*chain.from_iterable(
            (F.lit(p), F.lit(hdr[p].index(c) + 1)) for p in periods if c in hdr[p]))
        sel.append(F.element_at(parts, idx[F.col("period")]).alias(c))   # every column stays text
    out = (df.select(*sel, F.size(parts).alias("_n_fields"), F.col("period").alias("_period"))
             .withColumn("_source_file", F.concat(F.col("_period"), F.lit("_notes.zip")))
             .withColumn("_ingested_at", F.current_timestamp()))

    path = f"{OUT}/notes_{t}"
    w = out.write.format(a.fmt).mode("overwrite").partitionBy("_period")
    if a.fmt == "delta":
        w = w.option("replaceWhere", "_period IN (" + ",".join(f"'{p}'" for p in periods) + ")")
    w.save(path)

    width = F.create_map(*chain.from_iterable((F.lit(p), F.lit(len(hdr[p]))) for p in periods))
    back = (spark.read.format(a.fmt).load(path).where(F.col("_period").isin(periods))
              .groupBy("_period")
              .agg(F.count("*").alias("rows"),
                   F.sum((F.col("_n_fields") != width[F.col("_period")]).cast("int")).alias("bad_width"))
              .collect())
    got = {r["_period"]: r for r in back}
    for p in periods:
        rows = got[p]["rows"] if p in got else 0
        bad = got[p]["bad_width"] if p in got else -1
        ok = (rows == expected[p]) and (bad == 0 or (expected[p] == 0 and p not in got))
        failed |= not ok
        print(f"CHECK notes_{t} {p}: tsv_lines={expected[p]} bronze_rows={rows} bad_width={bad} -> {'OK' if ok else 'FAIL'}")
    empty_p = [p for p in periods if expected[p] == 0]
    if empty_p:
        print(f"NOTE notes_{t}: periods with no data rows (header only or empty): {empty_p}")
    print(f"TABLE notes_{t}: loaded_periods={len(got)}/{len(periods)} total_rows={sum(r['rows'] for r in got.values())}")

print("RESULT:", "FAIL" if failed else "ALL CHECKS PASSED")
sys.exit(1 if failed else 0)
