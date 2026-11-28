"""Is the note text in bronze.notes_txt cut short? Reads only bronze/notes_txt (small output, nothing written).

From the Notes readme.htm: srclen = "Number of bytes in the original, unprocessed value" and txtlen = "The original
length of the whitespace normalized value" (the rest of that sentence was cut off in our paste, so it may say more).
In the 2009q4 sample row, srclen = 24956 and txtlen = 10177, consistent with markup being removed.
So srclen > txtlen alone is not truncation. The real test is whether the STORED text is shorter than txtlen:

  1. rows where txtlen > length(value)   -> stored text is shorter than the normalized original (possibly cut)
  2. the most common stored lengths among those rows -> a repeated length means a size cap

Run:  bash submit_batch.sh probe_notes_truncation.py
Status: written 2026-11-13, NOT yet run.
"""
import argparse
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", required=True)
a = ap.parse_args()
spark = SparkSession.builder.appName("probe_notes_truncation").getOrCreate()
spark.conf.set("spark.sql.ansi.enabled", "false")
txt = spark.read.format("delta").load(f"gs://{a.bucket}/lakehouse/bronze/notes_txt")
d = (txt.select(F.col("txtlen").cast("long").alias("txtlen"), F.length("value").alias("stored"), "_period")
        .where(F.col("txtlen").isNotNull()))
d = d.withColumn("short", (F.col("txtlen") > F.col("stored")).cast("int"))

print("\n==== p1_rows_where_stored_text_is_shorter_than_txtlen ====")
d.agg(F.count("*").alias("rows"), F.sum("short").alias("stored_shorter"),
      F.round(100.0 * F.sum("short") / F.count("*"), 3).alias("pct")).show(truncate=False)

print("==== p2_most_common_stored_lengths_among_those_rows ====")
(d.where("short = 1").groupBy("stored").count().orderBy(F.desc("count")).limit(10).show(truncate=False))

print("==== p3_by_year ====")
(d.groupBy(F.substring("_period", 1, 4).alias("year"))
   .agg(F.count("*").alias("rows"), F.sum("short").alias("stored_shorter"))
   .orderBy("year").show(30, truncate=False))

# Samples: look at the actual text. Columns: tag, escaped flag, srclen, txtlen, stored length, first 120 characters
cols = [c for c in ["adsh", "tag", "escaped", "srclen", "txtlen"] if c in txt.columns]
s = (txt.withColumn("stored", F.length("value")).withColumn("txtlen_n", F.col("txtlen").cast("long"))
        .withColumn("start", F.substring("value", 1, 120)))
shown = cols + ["stored", "start"]
for title, cond in [("p4_sample_stored_length_9", F.col("stored") == 9),
                    ("p5_sample_stored_length_0_but_txtlen_positive", (F.col("stored") == 0) & (F.col("txtlen_n") > 0)),
                    ("p6_sample_stored_length_372", (F.col("stored") == 372) & (F.col("txtlen_n") > 372))]:
    print(f"\n==== {title} ====")
    s.where(cond).select(*shown).limit(10).show(10, truncate=False)

# p7: how much shorter is the stored text? Small gaps (a few characters) point to whitespace handling, big gaps to cut text
print("\n==== p7_how_much_shorter ====")
g = (s.where(F.col("txtlen_n") > F.col("stored")).withColumn("gap", F.col("txtlen_n") - F.col("stored")))
(g.select(F.when(F.col("gap") <= 5, "a_1-5").when(F.col("gap") <= 20, "b_6-20").when(F.col("gap") <= 100, "c_21-100")
           .when(F.col("gap") <= 1000, "d_101-1000").otherwise("e_over_1000").alias("gap_chars"))
   .groupBy("gap_chars").count().orderBy("gap_chars").show(truncate=False))
g.agg(F.max("gap").alias("max_gap_chars")).show()
print("PROBE DONE")
