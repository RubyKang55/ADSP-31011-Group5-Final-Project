"""Bronze job for the EDGAR bulk files: companyfacts, submissions, company_tickers.

Bronze keeps everything as delivered: one row per JSON file, with the raw JSON text in `_json`.
Parsing the nested JSON happens later in Silver, where Spark can do it in parallel across the cluster.

Why the unzip runs on the driver: a ZIP can only be read in order, and these two archives are
about 1.4 and 1.6 GB, too big to hand to one executor. The driver copies each ZIP to its local
disk, streams the members out in batches of about 96 MB, and Spark writes each batch to Delta
in parallel. Rerunning replaces only that source file's rows (replaceWhere), so it is idempotent.

Tables written under gs://<bucket>/lakehouse/bronze/:
  edgar_companyfacts      cik, _member, _json, _json_bytes, _source_file, _fetched_date, _ingested_at
  edgar_submissions       same columns (includes the extra CIK#-submissions-00N.json overflow files)
  edgar_company_tickers   _json (one row, whole file), _source_file, _fetched_date, _ingested_at

Checks printed at the end (the job exits 1 if any fails):
  1. rows in Bronze = JSON members in the ZIP
  2. sum of stored bytes = sum of uncompressed member sizes in the ZIP
  3. every _json starts with "{"
  4. the file-name CIK matches the CIK at the start of the JSON (companyfacts, and main submissions files).
     Read with a regex on the first 300 characters, because "cik" is the first key in both file types.
     (A first version used get_json_object, which returned null for 70 very large companyfacts files.)
  5. every file listed in the EDGAR manifest was loaded exactly once

Run:        bash submit_batch.sh bronze_edgar.py --date=20261111
Recheck:    bash submit_batch.sh bronze_edgar.py --date=20261111 --check-only   (no reload, checks only)

History: first run loaded all three sources. submissions and tickers passed. companyfacts passed
rows, bytes, bad_start and cik_mismatch, but 70 files had no CIK. A recheck showed 62 are empty JSON
objects, just {} (2 bytes), and 8 are small non-empty files that start with "entityName" and have no
"cik" key at the start (names suggest investment funds and variable accounts). Both are quirks of the
source, not parser problems. The check counts them as `empty_json` and `no_cik_key` (notes, not failures).
Everything stays in Bronze as delivered. Silver should skip empty files and take the CIK from the file name.
"""
import argparse, math, os, re, sys, zipfile
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", required=True)
ap.add_argument("--date", default=None)     # YYYYMMDD in the landed file names; default = latest in the manifest
ap.add_argument("--check-only", action="store_true")   # skip loading, only run the checks on existing Bronze
a = ap.parse_args()

spark = SparkSession.builder.appName("bronze_edgar").getOrCreate()
spark.conf.set("spark.sql.ansi.enabled", "false")
sc = spark.sparkContext
LAND = f"gs://{a.bucket}/landing"
OUT = f"gs://{a.bucket}/lakehouse/bronze"

man = spark.read.csv(f"gs://{a.bucket}/manifest/edgar_manifest.csv", header=True)
mfiles = [r[0] for r in man.select("file").collect()]
dates = sorted({m.group(1) for m in (re.search(r"_(\d{8})\.", f) for f in mfiles) if m})
D = a.date or dates[-1]
ZIPS = {"edgar_companyfacts": f"companyfacts_{D}.zip", "edgar_submissions": f"submissions_{D}.zip"}
TICKERS = f"company_tickers_{D}.json"
for f in list(ZIPS.values()) + [TICKERS]:
    assert f in mfiles, f"{f} is not in the EDGAR manifest"
print(f"Loading EDGAR files dated {D}" + (" (check-only)" if a.check_only else ""))

SCHEMA = StructType([StructField("cik", StringType()), StructField("_member", StringType()),
                     StructField("_json", StringType()), StructField("_json_bytes", LongType())])

def copy_to_local(gs_path, local_path):
    """Copy a Cloud Storage object to the driver's local disk with the Hadoop file system."""
    jvm = spark._jvm
    src = jvm.org.apache.hadoop.fs.Path(gs_path)
    fs = src.getFileSystem(spark._jsc.hadoopConfiguration())
    fs.copyToLocalFile(False, src, jvm.org.apache.hadoop.fs.Path("file://" + local_path), True)

def flush(batch, nbytes, src, path, first):
    slices = max(1, math.ceil(nbytes / (24 << 20)))        # keep each Spark task under about 24 MB
    df = (spark.createDataFrame(sc.parallelize(batch, slices), SCHEMA)
               .withColumn("_source_file", F.lit(src))
               .withColumn("_fetched_date", F.lit(D))
               .withColumn("_ingested_at", F.current_timestamp()))
    w = df.write.format("delta").mode("overwrite" if first else "append")
    if first:
        w = w.option("replaceWhere", f"_source_file = '{src}'")
    w.save(path)

failed = False
loaded_sources = []

for table, src in ZIPS.items():
    path = f"{OUT}/{table}"
    local = f"/tmp/{src}"
    print(f"\n=== {table}: copying {src} to the driver ===")
    copy_to_local(f"{LAND}/edgar/{src}", local)

    first, batch, bsize = True, [], 0
    with zipfile.ZipFile(local) as z:
        infos = [i for i in z.infolist() if i.filename.lower().endswith(".json")]
        expected_rows = len(infos)
        expected_bytes = sum(i.file_size for i in infos)
        print(f"{src}: {expected_rows} JSON members, {expected_bytes} uncompressed bytes")
        if not a.check_only:
            for n, info in enumerate(infos, 1):
                data = z.read(info)
                m = re.search(r"CIK(\d{10})", info.filename)
                batch.append((m.group(1) if m else None, info.filename,
                              data.decode("utf-8", "replace"), len(data)))
                bsize += len(data)
                if bsize >= (96 << 20):
                    flush(batch, bsize, src, path, first)
                    first, batch, bsize = False, [], 0
                    print(f"  wrote through member {n} of {expected_rows}")
            if batch:
                flush(batch, bsize, src, path, first)
                first = False
            if first:
                raise SystemExit(f"{src} had no JSON members")
    os.remove(local)

    back = spark.read.format("delta").load(path).where(F.col("_source_file") == src)
    head = F.substring("_json", 1, 300)
    top = F.regexp_extract(head, r'^\s*\{\s*"cik"\s*:\s*"?(\d+)"?', 1)   # "" when there is no match
    main = ~F.col("_member").contains("-submissions-")
    r = back.agg(
        F.count("*").alias("rows"),
        F.sum("_json_bytes").alias("bytes"),
        F.sum((~F.ltrim(F.col("_json")).startswith("{")).cast("int")).alias("bad_start"),
        F.sum(F.col("cik").isNull().cast("int")).alias("cik_missing"),
        F.sum((F.trim(F.col("_json")) == "{}").cast("int")).alias("empty_json"),
        F.sum((main & (F.trim(F.col("_json")) != "{}") & (top == "")).cast("int")).alias("no_cik_key"),
        F.sum((main & (top != "") & (F.lpad(top, 10, "0") != F.col("cik"))).cast("int")).alias("cik_mismatch"),
    ).collect()[0]
    ok = (r["rows"] == expected_rows and r["bytes"] == expected_bytes and r["bad_start"] == 0
          and r["cik_missing"] == 0 and r["cik_mismatch"] == 0)
    failed |= not ok
    print(f"CHECK {table} {src}: zip_members={expected_rows} bronze_rows={r['rows']} "
          f"zip_bytes={expected_bytes} bronze_bytes={r['bytes']} bad_start={r['bad_start']} "
          f"cik_missing={r['cik_missing']} empty_json={r['empty_json']} no_cik_key={r['no_cik_key']} "
          f"cik_mismatch={r['cik_mismatch']} -> {'OK' if ok else 'FAIL'}")
    if r["empty_json"]:
        print("  NOTE: " + str(r["empty_json"]) + " files are empty JSON objects, just {}. They are probably "
              "entities with no facts. They are kept as delivered; Silver should skip them.")
    if r["no_cik_key"]:
        print("  NOTE: " + str(r["no_cik_key"]) + " non-empty files have no cik key at the start of the JSON. "
              "Silver should take the CIK from the file name (column cik), not from inside the JSON.")
    if r["no_cik_key"] or r["cik_mismatch"]:
        print("  sample of files without a cik key at the start, or with a mismatched cik:")
        (back.where(main & (F.trim(F.col("_json")) != "{}") & ((top == "") | (F.lpad(top, 10, "0") != F.col("cik"))))
             .select("_member", "_json_bytes", F.col("_json").contains('"cik"').alias("cik_key_anywhere"),
                     F.substring("_json", 1, 100).alias("start_of_json"))
             .show(10, truncate=False))
    total = spark.read.format("delta").load(path).count()
    print(f"TABLE {table}: source_files_in_table_rows={total}")
    loaded_sources.append(src)

# company_tickers.json: one row, whole file
tpath = f"{OUT}/edgar_company_tickers"
if not a.check_only:
    (spark.read.text(f"{LAND}/reference/{TICKERS}", wholetext=True).withColumnRenamed("value", "_json")
          .withColumn("_source_file", F.lit(TICKERS)).withColumn("_fetched_date", F.lit(D))
          .withColumn("_ingested_at", F.current_timestamp())
          .write.format("delta").mode("overwrite")
          .option("replaceWhere", f"_source_file = '{TICKERS}'").save(tpath))
tb = spark.read.format("delta").load(tpath).where(F.col("_source_file") == TICKERS)
entries = tb.select(F.size(F.from_json("_json", "map<string,struct<cik_str:long,ticker:string,title:string>>")).alias("n")).collect()
nrows = tb.count()
tok = nrows == 1 and bool(entries) and entries[0]["n"] is not None and entries[0]["n"] > 0
failed |= not tok
print(f"CHECK edgar_company_tickers {TICKERS}: rows={nrows} ticker_entries={entries[0]['n'] if entries else None} -> {'OK' if tok else 'FAIL'}")
loaded_sources.append(TICKERS)

# check 5: every file in the manifest for this date loaded exactly once
expected_sources = sorted(f for f in mfiles if f"_{D}." in f)
dup = len(loaded_sources) != len(set(loaded_sources))
mok = sorted(loaded_sources) == expected_sources and not dup
failed |= not mok
print(f"CHECK manifest: expected={expected_sources} loaded={sorted(loaded_sources)} -> {'OK' if mok else 'FAIL'}")

print("RESULT:", "FAIL" if failed else "ALL CHECKS PASSED")
sys.exit(1 if failed else 0)
