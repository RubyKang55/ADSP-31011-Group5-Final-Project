"""EDA on the Notes Bronze tables (bronze/notes_*). Same style as eda_bronze.py: one Spark query per
question over all 80 files, results printed and saved as CSV in gs://<bucket>/eda_notes/<name>/.

Questions (what Gain and Misa need to know before building on the Notes):
  n0  every Notes table holds exactly the 80 manifest files, with row counts per table
  n1  rows per year, for sub, num and txt
  n2  most common note tags in txt (by number of filings)
  n3  coverage of segment, debt and lease notes by year (share of 10-K and 10-Q filings)
      The tag patterns are guesses (a regex on the tag name). n3b prints the tags each pattern caught,
      so check them before quoting a number.
  n4  length of note text (median, 90th, 99th percentile, max, in characters)
  n5  empty note text, and rows where srclen > txtlen (possible truncation; what these two columns mean
      is NOT confirmed. Check readme.htm inside any Notes ZIP before quoting n5b)
  n6  share of notes_num facts that carry a dimension (a segment or other breakdown), by year,
      plus the most common dimension strings in notes_dim
  n7  how many Notes filings also exist in the FSDS sub table (can the two sources be joined on adsh?)
  n8  filings that appear in more than one Notes file (monthly files overlapping quarterly ones)

Status: run 2026-11-13 (batch e89816cc7c97447681f282e526000b27), results in README. Known flaws: n0 originally printed
ok=false because 2009q1 is header-only (now prints periods_without_rows; 1 is expected, 0 for dim), and n6b ranks
ties of 2 to 3 (better: count facts by axis name).
Run:  bash submit_batch.sh eda_notes.py
Then: bash get_batch_output.sh <BATCH_ID> | awk '/^==== /{p=1} p'
"""
import argparse
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", required=True)
a = ap.parse_args()

spark = SparkSession.builder.appName("eda_notes").getOrCreate()
spark.conf.set("spark.sql.ansi.enabled", "false")
B = f"gs://{a.bucket}/lakehouse/bronze"
OUT = f"gs://{a.bucket}/eda_notes"
T = {t: spark.read.format("delta").load(f"{B}/notes_{t}") for t in ["sub", "num", "txt", "dim", "ren", "pre", "tag", "cal"]}
fsds_sub = spark.read.format("delta").load(f"{B}/sub")
nsub, nnum, ntxt, ndim = T["sub"], T["num"], T["txt"], T["dim"]
pct = lambda part, whole: F.round(100.0 * F.col(part) / F.col(whole), 2)
year = lambda c: F.substring(c, 1, 4)

def emit(name, df, show=60):
    rows = df.collect()
    small = spark.createDataFrame(rows, df.schema)
    small.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{OUT}/{name}")
    print(f"\n==== {name} ====")
    if show:
        small.show(show, truncate=False)

# n0: files and rows per table, against the manifest
man_files = spark.read.csv(f"gs://{a.bucket}/manifest/notes_manifest.csv", header=True).count()
parts = []
for t, df in T.items():
    parts.append(df.agg(F.lit(t).alias("table"), F.count("*").alias("rows"),
                        F.countDistinct("_source_file").alias("source_files"))
                   .withColumn("manifest_files", F.lit(man_files))
                   .withColumn("periods_without_rows", F.lit(man_files) - F.col("source_files")))   # 1 is expected: 2009q1 is header-only
n0 = parts[0]
for p in parts[1:]:
    n0 = n0.unionByName(p)
emit("n0_files_and_rows_per_table", n0, show=10)

# n1: rows per year (year of the period name, e.g. 2021q1 -> 2021, 2026_10 -> 2026)
def per_year(df, label):
    return df.groupBy(year("_period").alias("year")).agg(F.count("*").alias(label))
n1 = (per_year(nsub, "sub_rows").join(per_year(nnum, "num_rows"), "year", "outer")
        .join(per_year(ntxt, "txt_rows"), "year", "outer").orderBy("year"))
emit("n1_rows_per_year", n1, show=30)

# n2: most common note tags in txt, by number of filings
emit("n2_top_note_tags",
     ntxt.groupBy("tag").agg(F.countDistinct("adsh").alias("filings"), F.count("*").alias("rows"))
         .orderBy(F.desc("filings")).limit(40), show=40)

# n3: coverage of segment, debt and lease notes, share of 10-K and 10-Q filings, by year
patterns = {"segment": r"(?i)segment", "debt": r"(?i)(debt|borrowing|creditfacilit|notespayable)", "lease": r"(?i)lease"}
main = nsub.where(F.col("form").isin("10-K", "10-Q")).select("adsh", year("_period").alias("year")).distinct()
den = main.groupBy("year").agg(F.count("*").alias("filings"))
cov = den
for k, rx in patterns.items():
    has = (ntxt.where(F.col("tag").rlike(rx)).select("adsh").distinct().join(main, "adsh")
               .groupBy("year").agg(F.count("*").alias(f"{k}_filings")))
    cov = cov.join(has, "year", "left")
for k in patterns:
    cov = cov.withColumn(f"pct_{k}", pct(f"{k}_filings", "filings"))
emit("n3_coverage_by_year", cov.orderBy("year"), show=30)
n3b = None
for k, rx in patterns.items():
    d = (ntxt.where(F.col("tag").rlike(rx)).groupBy("tag").agg(F.countDistinct("adsh").alias("filings"))
             .withColumn("pattern", F.lit(k)).orderBy(F.desc("filings")).limit(15))
    n3b = d if n3b is None else n3b.unionByName(d)
emit("n3b_tags_matched_by_each_pattern", n3b, show=50)

# n4: note text length in characters
ln = F.length("value")
emit("n4_text_length",
     ntxt.agg(F.count("*").alias("rows"), F.percentile_approx(ln, 0.5).alias("median_chars"),
              F.percentile_approx(ln, 0.9).alias("p90_chars"), F.percentile_approx(ln, 0.99).alias("p99_chars"),
              F.max(ln).alias("max_chars")), show=5)

# n5: empty text, and possible truncation (meaning of srclen / txtlen unconfirmed)
n5 = ntxt.agg(F.count("*").alias("rows"),
              F.sum((F.coalesce(F.trim(F.col("value")), F.lit("")) == "").cast("int")).alias("empty_value")
              ).withColumn("pct_empty", pct("empty_value", "rows"))
emit("n5_empty_text", n5, show=5)
if "srclen" in ntxt.columns and "txtlen" in ntxt.columns:
    emit("n5b_srclen_gt_txtlen",
         ntxt.agg(F.count("*").alias("rows"),
                  F.sum((F.col("srclen").cast("long") > F.col("txtlen").cast("long")).cast("int")).alias("srclen_gt_txtlen"))
             .withColumn("pct", pct("srclen_gt_txtlen", "rows")), show=5)

# n6: facts with a dimension, by year; most common dimension strings
zero = "0x00000000"
emit("n6_dimensioned_facts_by_year",
     nnum.groupBy(year("_period").alias("year"))
         .agg(F.count("*").alias("facts"), F.sum((F.col("dimh") != zero).cast("int")).alias("with_dimension"))
         .withColumn("pct_with_dimension", pct("with_dimension", "facts")).orderBy("year"), show=30)
emit("n6b_top_dimension_strings",
     ndim.groupBy("segments").agg(F.countDistinct("dimhash").alias("dimension_hashes"))
         .orderBy(F.desc("dimension_hashes")).limit(25), show=25)

# n7: do Notes filings join to FSDS filings on adsh?
a_n = nsub.select("adsh").distinct()
a_f = fsds_sub.select("adsh").distinct()
emit("n7_overlap_with_fsds",
     a_n.agg(F.count("*").alias("notes_filings"))
        .crossJoin(a_n.join(a_f, "adsh").agg(F.count("*").alias("also_in_fsds")))
        .withColumn("pct_also_in_fsds", pct("also_in_fsds", "notes_filings")), show=5)

# n8: filings in more than one Notes file
multi = nsub.groupBy("adsh").agg(F.countDistinct("_period").alias("periods")).where("periods > 1")
emit("n8_filings_in_multiple_files",
     multi.agg(F.count("*").alias("filings_in_multiple_files"), F.max("periods").alias("max_periods")), show=5)
print("EDA DONE")
