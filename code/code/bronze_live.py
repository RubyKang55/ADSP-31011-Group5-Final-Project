"""Bronze job for the live 10-K / 10-Q poller (professor's option C): runs once a day.

The poller (live_poller.py) lands raw files all day and keeps a manifest. This job turns them into two Bronze tables.
Like all Bronze tables, everything stays as delivered: text columns plus lineage, no parsing of the filings.

Tables written under gs://<bucket>/lakehouse/bronze/:
  live_filings         one row per manifest row (every filing the poller has seen, including the ones only "seeded"):
                       adsh, cik, form, filing_date, period, sic, fiscal_year_end, accepted, zip_url, zip_gcs_path,
                       zip_bytes, zip_sha256, first_seen_utc, cf_status, cf_gcs_path, cf_ready_utc,
                       _source_file, _ingested_at.  Rewritten completely each run (the manifest is small).
  live_companyfacts    one row per landed companyfacts file: cik, _json (raw text), _json_bytes, _source_file, _ingested_at.
                       Only files not loaded before are appended, so a rerun adds nothing.

The filing zips themselves are not unpacked: the numbers sit inside inline XBRL in the .htm, which Silver does not parse.
Silver gets the numbers from live_companyfacts (same shape as edgar_companyfacts) and uses live_filings to know which
filings have numbers ready (cf_status = ready), which are pending, and which gave up.

Checks printed at the end (the job exits 1 if any fails):
  1. live_filings rows = manifest data lines (counted separately from the raw text)
  2. every manifest line has the header's field count, adsh is never empty and never repeated
  3. every landed zip is in the manifest with the same size, and every manifest zip exists (no strays, no missing)
  4. every ready filing's companyfacts file is loaded exactly once, starts with "{", has the same CIK as the manifest,
     and contains that filing's accession number

Run (once a day, early morning, never at the same time as another Spark batch):  bash submit_batch.sh bronze_live.py
Recheck without loading:                                                         bash submit_batch.sh bronze_live.py --check-only
Local test only (not used on Google Cloud): --root <folder> --format parquet

The manifest is read once at the start and the same snapshot is used for every check, because the poller may rewrite it
while this job runs.

Status: scheduled daily by Cloud Scheduler job live-bronze-daily; scheduled and hand-run loads passed all checks on
2026-11-19 and 2026-11-20. The one-snapshot change was added on 2026-11-18. On 2026-11-20 the field-width check was changed
to count fields with a CSV reader, because the manifest now has quoted company names that contain commas (run on Dataproc
the same day, all checks passed with 8-K rows in the manifest).
"""
import argparse, csv, sys
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.utils import AnalysisException

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", default="local")
ap.add_argument("--check-only", action="store_true")
ap.add_argument("--root", default=None)            # local testing only
ap.add_argument("--format", default="delta")       # local testing only (parquet)
a = ap.parse_args()

spark = SparkSession.builder.appName("bronze_live").getOrCreate()
spark.conf.set("spark.sql.ansi.enabled", "false")
ROOT = a.root or f"gs://{a.bucket}"
MANIFEST = f"{ROOT}/manifest/live_manifest.csv"
LAND = f"{ROOT}/landing"
OUT = f"{ROOT}/lakehouse/bronze"
FMT = a.format
failed = False


def try_read(fn):
    """Run a read; return None when the folder has nothing in it yet."""
    try:
        return fn()
    except AnalysisException:
        return None


# ---- manifest -> live_filings
# Read the manifest ONCE and keep that snapshot for the whole run. The poller can rewrite the file while this job runs
# (it runs every 10 minutes), and reading it several times gave different versions in one run (2026-11-18).
snapshot = [r[0] for r in spark.read.text(MANIFEST).collect() if len(r[0]) > 0]
header = snapshot[0]
cols = header.split(",")
ncols = len(cols)
data_lines = len(snapshot) - 1
print(f"Manifest: {data_lines} data lines, {ncols} columns (one snapshot used for the whole run)")

man = spark.read.csv(spark.sparkContext.parallelize(snapshot, 1), header=True, inferSchema=False).fillna("").cache()
man.count()
FPATH = f"{OUT}/live_filings"
if not a.check_only:
    (man.withColumn("_source_file", F.lit(MANIFEST)).withColumn("_ingested_at", F.current_timestamp())
        .write.format(FMT).mode("overwrite").option("overwriteSchema", "true" if FMT == "delta" else "false").save(FPATH))
back = spark.read.format(FMT).load(FPATH)
n_rows = back.count()

# Count fields the way a CSV reader does: a quoted company name such as "Aether Holdings, Inc." is one field, not two.
bad_width = sum(1 for row in csv.reader(snapshot[1:]) if len(row) != ncols)
empty_adsh = back.where(F.col("adsh") == "").count()
dup_adsh = n_rows - back.select("adsh").distinct().count()
ok1 = n_rows == data_lines and bad_width == 0 and empty_adsh == 0 and dup_adsh == 0
failed |= not ok1
print(f"CHECK live_filings: manifest_lines={data_lines} bronze_rows={n_rows} bad_width={bad_width} "
      f"empty_adsh={empty_adsh} duplicate_adsh={dup_adsh} -> {'OK' if ok1 else 'FAIL'}")
print("STATUS counts:")
back.groupBy("cf_status").count().orderBy("cf_status").show(truncate=False)

# ---- zips: landed vs manifest
want = man.where(F.col("zip_gcs_path") != "").select("adsh", F.col("zip_gcs_path").alias("path"),
                                                      F.col("zip_bytes").cast("long").alias("bytes"))
have = try_read(lambda: spark.read.format("binaryFile").option("recursiveFileLookup", "true")
                .option("pathGlobFilter", "*.zip").load(f"{LAND}/live").select("path", F.col("length").alias("have_bytes")))
n_want = want.count()
if have is None:
    n_have, stray, size_bad = 0, 0, 0
    missing = n_want
else:
    n_have = have.count()
    j = want.join(have, "path", "full_outer")
    missing = j.where(F.col("have_bytes").isNull()).count()
    stray = j.where(F.col("adsh").isNull()).count()
    size_bad = j.where(F.col("adsh").isNotNull() & F.col("have_bytes").isNotNull() & (F.col("bytes") != F.col("have_bytes"))).count()
ok2 = missing == 0 and stray == 0 and size_bad == 0
failed |= not ok2
print(f"CHECK live_zips: manifest_zips={n_want} landed_zips={n_have} missing={missing} stray={stray} "
      f"size_mismatch={size_bad} -> {'OK' if ok2 else 'FAIL'}")

# ---- companyfacts files -> live_companyfacts (append only the new ones)
CPATH = f"{OUT}/live_companyfacts"
landed = try_read(lambda: spark.read.option("recursiveFileLookup", "true").option("pathGlobFilter", "*.json")
                  .option("wholetext", "true").text(f"{LAND}/live_companyfacts"))
if landed is None:
    print("live_companyfacts: no companyfacts files landed yet")
elif not a.check_only:
    landed = (landed.withColumnRenamed("value", "_json")
              .withColumn("_source_file", F.input_file_name())
              .withColumn("cik", F.regexp_extract("_source_file", r"CIK(\d{10})_", 1))
              .withColumn("_json_bytes", F.expr("octet_length(_json)").cast("long"))
              .withColumn("_ingested_at", F.current_timestamp())
              .select("cik", "_json", "_json_bytes", "_source_file", "_ingested_at"))
    known = try_read(lambda: spark.read.format(FMT).load(CPATH).select("_source_file"))
    if known is not None:
        landed = landed.join(known, "_source_file", "left_anti")
    n_new = landed.count()
    if n_new:
        landed.write.format(FMT).mode("append").save(CPATH)
    print(f"live_companyfacts: {n_new} new files appended")

ready = man.where(F.col("cf_status") == "ready").select("adsh", "cik", F.col("cf_gcs_path").alias("_source_file"))
n_ready = ready.count()
try:
    cf = spark.read.format(FMT).load(CPATH)
    n_cf = cf.count()
    dup_files = n_cf - cf.select("_source_file").distinct().count()
    bad_start = cf.where(~F.ltrim("_json").startswith("{")).count()
    j = ready.join(cf.select("_source_file", F.col("cik").alias("cf_cik"), "_json"), "_source_file", "left")
    not_loaded = j.where(F.col("_json").isNull()).count()
    cik_bad = j.where(F.col("_json").isNotNull() & (F.col("cf_cik") != F.col("cik"))).count()
    no_accn = j.where(F.col("_json").isNotNull() & ~F.expr("instr(_json, concat('\"accn\":\"', adsh, '\"')) > 0")).count()
except AnalysisException:
    n_cf = dup_files = bad_start = cik_bad = no_accn = 0
    not_loaded = n_ready
ok3 = dup_files == 0 and bad_start == 0 and not_loaded == 0 and cik_bad == 0 and no_accn == 0
failed |= not ok3
print(f"CHECK live_companyfacts: ready_filings={n_ready} table_files={n_cf} duplicate_files={dup_files} "
      f"bad_start={bad_start} ready_but_not_loaded={not_loaded} cik_mismatch={cik_bad} "
      f"accession_not_in_json={no_accn} -> {'OK' if ok3 else 'FAIL'}")

print("RESULT:", "FAIL" if failed else "ALL CHECKS PASSED")
sys.exit(1 if failed else 0)
