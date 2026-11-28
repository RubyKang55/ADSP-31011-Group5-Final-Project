"""EDA on Bronze: answers the professor's slide-9 questions that Bronze alone can answer,
with one Spark query each over the full 2009-2026 history. Results are printed and also
saved as CSV in gs://<bucket>/eda/<name>/ so every slide number traces back to a file.

Run 2026-11-11, batch ddaa2d4eac194d0d9c50554cbe23e09a. Results are in README section 6.
Run:  bash submit_batch.sh eda_bronze.py
Then: bash get_batch_output.sh <BATCH_ID> | awk '/^==== /{p=1} p'

Deferred (needs other layers): revenue per pilot company and quarter (Silver + pilot industry),
companyfacts vs NUM for the same accn (EDGAR files), the full Assets = Liabilities + Equity test (Silver).
"""
import argparse
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", required=True)
a = ap.parse_args()

spark = SparkSession.builder.appName("eda_bronze").getOrCreate()
spark.conf.set("spark.sql.ansi.enabled", "false")
B = f"gs://{a.bucket}/lakehouse/bronze"
OUT = f"gs://{a.bucket}/eda"
sub = spark.read.format("delta").load(f"{B}/sub")
num = spark.read.format("delta").load(f"{B}/num")
subk = F.broadcast(sub.select("adsh", "cik"))

def emit(name, df, show=60):
    rows = df.collect()
    small = spark.createDataFrame(rows, df.schema)
    small.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{OUT}/{name}")
    print(f"\n==== {name} ====")
    if show:
        small.show(show, truncate=False)

empty = lambda c: F.coalesce(F.col(c), F.lit("")) == ""
cons = empty("coreg") & (empty("segments") if "segments" in num.columns else F.lit(True))
pct = lambda part, whole: F.round(100.0 * F.col(part) / F.col(whole), 2)

# Q1 filers and filings per year, by form
s = sub.withColumn("year", F.substring("filed", 1, 4))
q1 = s.groupBy("year", "form").agg(F.countDistinct("cik").alias("filers"), F.count("*").alias("filings"))
emit("q1_filings_by_year_form_all", q1.orderBy("year", "form"), show=0)
emit("q1_filings_by_year_main_forms",
     q1.where(F.col("form").isin("10-K", "10-Q", "10-K/A", "10-Q/A")).orderBy("year", "form"), show=200)
emit("q1_filings_by_year_total",
     s.groupBy("year").agg(F.countDistinct("cik").alias("filers"), F.count("*").alias("filings")).orderBy("year"), show=30)

# Q2 top tags by number of companies
emit("q2_top_tags_by_companies",
     num.join(subk, "adsh").groupBy("tag").agg(F.countDistinct("cik").alias("companies"))
        .orderBy(F.desc("companies")).limit(25), show=25)

# Q3 share of facts on custom tags (version = adsh)
cust = (F.col("version") == F.col("adsh")).cast("int")
emit("q3_custom_tag_share",
     num.agg(F.count("*").alias("facts"), F.sum(cust).alias("custom_facts"))
        .withColumn("pct_custom", pct("custom_facts", "facts")), show=5)
emit("q3_custom_tag_share_by_year",
     num.withColumn("year", F.substring("_quarter", 1, 4)).groupBy("year")
        .agg(F.count("*").alias("facts"), F.sum(cust).alias("custom_facts"))
        .withColumn("pct_custom", pct("custom_facts", "facts")).orderBy("year"), show=30)

# Q4 duplicate facts per (cik, tag, ddate, qtrs, uom) - consolidated facts, no segments
g = (num.where(cons).join(subk, "adsh")
        .groupBy("cik", "tag", "ddate", "qtrs", "uom").agg(F.count("*").alias("n")))
emit("q4_duplicate_facts",
     g.agg(F.count("*").alias("distinct_keys"), F.sum("n").alias("rows"),
           F.sum((F.col("n") > 1).cast("int")).alias("keys_with_dups"),
           F.sum(F.when(F.col("n") > 1, F.col("n") - 1).otherwise(0)).alias("excess_rows"))
      .withColumn("pct_excess_rows", pct("excess_rows", "rows")), show=5)

# Q5 share of filings later amended (prevrpt = 1) and amendment forms (/A)
emit("q5_amended_share",
     sub.agg(F.count("*").alias("filings"),
             F.sum((F.col("prevrpt") == "1").cast("int")).alias("superseded_filings"),
             F.sum(F.col("form").endswith("/A").cast("int")).alias("amendment_forms"))
        .withColumn("pct_superseded", pct("superseded_filings", "filings")), show=5)

# Q6 balance sheet identity: Assets vs LiabilitiesAndStockholdersEquity (simple version)
tags = ["Assets", "LiabilitiesAndStockholdersEquity"]
bs = (num.where(F.col("tag").isin(tags) & (F.col("uom") == "USD") & (F.col("qtrs") == "0") & cons)
         .groupBy("adsh", "ddate").pivot("tag", tags).agg(F.max(F.col("value").cast("double")))
         .where(F.col("Assets").isNotNull() & F.col("LiabilitiesAndStockholdersEquity").isNotNull()))
emit("q6_balance_identity",
     bs.agg(F.count("*").alias("balance_sheets"),
            F.sum((F.abs(F.col("Assets") - F.col("LiabilitiesAndStockholdersEquity"))
                   <= 0.01 * F.abs(F.col("Assets"))).cast("int")).alias("pass_within_1pct"))
       .withColumn("pct_pass", pct("pass_within_1pct", "balance_sheets")), show=5)
print("EDA DONE")
