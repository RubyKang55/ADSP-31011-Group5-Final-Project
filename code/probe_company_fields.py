"""Read-only probe: what do the new company header fields look like, including for non-US companies?

Why: silver_submissions_extra.py added business_city, business_state and fiscal_year_end to
silver/edgar/submissions_extra/20261111/company (2026-11-28). The state column is the SEC's "stateOrCountry" value, so it may hold
US state codes, Canadian province codes and other country codes. Before the dashboard header uses it, look at the real values.
It writes nothing.

Prints lines that start with PROBE:
  - rows, and how many have city / state / fiscal year end filled
  - the 15 most common business_state values, and how many distinct values there are
  - values that are not two upper-case letters (these are the odd ones the header must handle) with counts and a sample company
  - fiscal_year_end: how many match the MMDD format (four digits, valid month and day) and the 10 most common values
  - city: how many are all upper case, and a few examples

Run:  bash submit_batch.sh probe_company_fields.py
Local test only: --root <folder> --format parquet

Status: written 2026-11-28, not yet run on Dataproc.
"""
import argparse

from pyspark.sql import SparkSession, functions as F

SCOPE = "20261111"

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", default="local")
ap.add_argument("--root", default=None)        # local testing only
ap.add_argument("--format", default="delta")   # local testing only (parquet)
a = ap.parse_args()

spark = SparkSession.builder.appName("probe_company_fields").getOrCreate()
root = a.root or "gs://%s/lakehouse" % a.bucket
df = spark.read.format(a.format).load(root + "/silver/edgar/submissions_extra/" + SCOPE + "/company")


def filled(c):
    return F.col(c).isNotNull() & (F.trim(F.col(c)) != "")


n = df.count()
print("PROBE rows: %d | city filled: %d | state filled: %d | fiscal_year_end filled: %d"
      % (n, df.where(filled("business_city")).count(), df.where(filled("business_state")).count(),
         df.where(filled("fiscal_year_end")).count()), flush=True)

st = df.where(filled("business_state")).groupBy("business_state").count()
print("PROBE distinct business_state values: %d" % st.count(), flush=True)
print("PROBE 15 most common business_state values:", flush=True)
for r in st.orderBy(F.desc("count")).limit(15).collect():
    print("PROBE   %r: %d" % (r["business_state"], r["count"]), flush=True)

odd = df.where(filled("business_state") & ~F.col("business_state").rlike("^[A-Z]{2}$"))
print("PROBE business_state values that are not two upper-case letters: %d rows" % odd.count(), flush=True)
for r in (odd.groupBy("business_state").agg(F.count("*").alias("n"), F.first("name").alias("example"))
          .orderBy(F.desc("n")).limit(15).collect()):
    print("PROBE   %r: %d rows, e.g. %s" % (r["business_state"], r["n"], r["example"]), flush=True)

# two-letter values that are not US states or Canadian provinces (SEC uses X0, X1 ... for some countries; counted here as the
# non two-letter-alphabetic ones above). Show a few examples of two-letter codes outside the 50 states + DC.
US = ("AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND OH OK OR PA RI "
      "SC SD TN TX UT VT VA WA WV WI WY").split()
non_us = df.where(filled("business_state") & ~F.col("business_state").isin(US))
print("PROBE rows whose business_state is not one of the 50 US states or DC: %d (of %d)"
      % (non_us.count(), df.where(filled("business_state")).count()), flush=True)
for r in (non_us.groupBy("business_state").agg(F.count("*").alias("n"), F.first("name").alias("example"))
          .orderBy(F.desc("n")).limit(25).collect()):
    print("PROBE   non-US/other %r: %d rows, e.g. %s" % (r["business_state"], r["n"], r["example"]), flush=True)

fy = df.where(filled("fiscal_year_end"))
ok = fy.where(F.col("fiscal_year_end").rlike(r"^(0[1-9]|1[0-2])(0[1-9]|[12][0-9]|3[01])$")).count()
print("PROBE fiscal_year_end: %d filled, %d match MMDD (valid month and day)" % (fy.count(), ok), flush=True)
for r in fy.groupBy("fiscal_year_end").count().orderBy(F.desc("count")).limit(10).collect():
    print("PROBE   %r: %d" % (r["fiscal_year_end"], r["count"]), flush=True)

city = df.where(filled("business_city"))
upper = city.where(F.col("business_city") == F.upper(F.col("business_city"))).count()
print("PROBE city: %d filled, %d all upper case" % (city.count(), upper), flush=True)
for r in city.limit(5).collect():
    print("PROBE   example: %s | %s | %s" % (r["name"], r["business_city"], r["business_state"]), flush=True)

print("PROBE DONE (nothing was written)", flush=True)
spark.stop()
