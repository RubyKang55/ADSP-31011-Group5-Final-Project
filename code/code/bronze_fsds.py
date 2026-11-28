"""Bronze job: parse every SEC FSDS quarterly ZIP in parallel into Delta tables.

One Spark task per ZIP. Every column stays text. Adds _quarter, _source_file,
_ingested_at and _n_fields. Reruns are safe: only the quarters being loaded are replaced.

Checks printed at the end (the job exits 1 if any fails):
  1. rows loaded per quarter = lines in the TSV minus the header (counted independently)
  2. every row has as many fields as its header (catches tabs/quotes inside fields)

Run:  bash submit_batch.sh bronze_fsds.py --quarters=all
Tested 2026-11-11: pilot (2009q2, 2016q3, 2026q3) and full load (71 ZIPs) both passed.
"""
import argparse, csv, io, sys, zipfile
from itertools import chain
from pyspark.sql import SparkSession, functions as F

TABLES = ["sub", "num", "tag", "pre"]
ap = argparse.ArgumentParser()
ap.add_argument("--bucket", required=True)
ap.add_argument("--quarters", default="2009q2,2016q3,2026q3")   # or "all"
ap.add_argument("--fmt", default="delta")                        # "parquet" if Delta setup fails
a = ap.parse_args()

spark = SparkSession.builder.appName("bronze_fsds").getOrCreate()
spark.conf.set("spark.sql.ansi.enabled", "false")
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
sc = spark.sparkContext
LAND = f"gs://{a.bucket}/landing/fsds"
OUT = f"gs://{a.bucket}/lakehouse/bronze"

if a.quarters == "all":
    m = spark.read.csv(f"gs://{a.bucket}/manifest/fsds_manifest.csv", header=True)
    quarters = sorted(r[0].replace(".zip", "") for r in m.select("file").collect())
else:
    quarters = a.quarters.split(",")

zips = sc.binaryFiles(",".join(f"{LAND}/{q}.zip" for q in quarters), minPartitions=len(quarters))
qname = lambda path: path.rsplit("/", 1)[-1][:-4]

def member(z, t):
    return next(n for n in z.namelist() if n.lower() == f"{t}.txt")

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
    return qname(path), out

info = dict(zips.map(scan).collect())      # {quarter: {table: (header, line_count)}}

def lines(t):
    def fn(kv):
        path, data = kv
        q = qname(path)
        with zipfile.ZipFile(io.BytesIO(data)) as z:
            with z.open(member(z, t)) as f:
                for i, raw in enumerate(f):
                    ln = raw.decode("utf-8", "replace").rstrip("\r\n")
                    if '"' in ln:      # quoted fields may contain tabs (seen in num 2026q3)
                        parts = next(csv.reader([ln], delimiter="\t", quotechar='"'))
                    else:
                        parts = ln.split("\t")
                    yield (q, i, parts)
    return fn

failed = False
for t in TABLES:
    hdr = {q: info[q][t][0] for q in quarters}
    expected = {q: info[q][t][1] - 1 for q in quarters}          # lines minus header
    cols = []
    for q in quarters:
        for c in hdr[q]:
            if c not in cols: cols.append(c)

    df = (spark.createDataFrame(zips.flatMap(lines(t)),
                                "quarter string, line_no long, parts array<string>")
               .where("line_no > 0"))
    parts = F.col("parts")
    sel = []
    for c in cols:
        idx = F.create_map(*chain.from_iterable(
            (F.lit(q), F.lit(hdr[q].index(c) + 1)) for q in quarters if c in hdr[q]))
        sel.append(F.element_at(parts, idx[F.col("quarter")]).alias(c))   # every column stays text
    out = (df.select(*sel, F.size(parts).alias("_n_fields"), F.col("quarter").alias("_quarter"))
             .withColumn("_source_file", F.concat(F.col("_quarter"), F.lit(".zip")))
             .withColumn("_ingested_at", F.current_timestamp()))

    path = f"{OUT}/{t}"
    w = out.write.format(a.fmt).mode("overwrite").partitionBy("_quarter")
    if a.fmt == "delta":
        w = w.option("replaceWhere", "_quarter IN (" + ",".join(f"'{q}'" for q in quarters) + ")")
    w.save(path)

    width = F.create_map(*chain.from_iterable((F.lit(q), F.lit(len(hdr[q]))) for q in quarters))
    back = (spark.read.format(a.fmt).load(path).where(F.col("_quarter").isin(quarters))
              .groupBy("_quarter")
              .agg(F.count("*").alias("rows"),
                   F.sum((F.col("_n_fields") != width[F.col("_quarter")]).cast("int")).alias("bad_width"))
              .collect())
    got = {r["_quarter"]: r for r in back}
    for q in quarters:
        rows = got[q]["rows"] if q in got else 0
        bad = got[q]["bad_width"] if q in got else -1
        ok = (rows == expected[q]) and (bad == 0 or (expected[q] == 0 and q not in got))
        failed |= not ok
        print(f"CHECK {t} {q}: tsv_lines={expected[q]} bronze_rows={rows} bad_width={bad} -> {'OK' if ok else 'FAIL'}")
    print(f"TABLE {t}: loaded_quarters={len(got)}/{len(quarters)} total_rows={sum(r['rows'] for r in got.values())}")

print("RESULT:", "FAIL" if failed else "ALL CHECKS PASSED")
sys.exit(1 if failed else 0)
