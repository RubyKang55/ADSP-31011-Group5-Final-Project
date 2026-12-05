"""Recent filings enriched with the company's industry and a simple event category (feed for the dashboard's filings section).

The group decided (2026-11-20) that live data stays out of the financial metrics and the health score. This job does not touch
numbers. It only adds three things to each row of silver/edgar/recent_filing so the dashboard can group and flag filings:
  sic, industry   the SEC's industry code and description of the company (from silver/edgar/submissions_extra/.../company, which
                  covers every company in the table, including those without FSDS data)
  event_category  one plain label per filing: "Annual report", "Quarterly report" for 10-K / 10-Q (and amendments); for an 8-K
                  the first matching group of its item numbers, in this order:
                    Acquisition completed  3.01 together with 2.01 or 5.01 (a buyout also files a delisting notice) and none
                                           of 1.03, 1.05, 4.02; added 2026-12-04, not flagged
                    Financial problem      1.03 bankruptcy, 1.05 cybersecurity incident, 3.01 delisting notice,
                                           4.02 earlier financials not reliable
                    Earnings results       2.02
                    Leadership change      5.02
                    Deals and agreements   1.01, 1.02, 2.01
                    Financing and securities 2.03, 2.04, 3.02, 3.03
                    Governance             4.01, 5.01, 5.03, 5.04, 5.05, 5.06, 5.07, 5.08
                    Other disclosure       7.01, 8.01, 6.xx and anything else
                    Exhibits only          9.01 alone
                    Details not available  8-K without usable item numbers (old filings, or none listed)
  needs_attention true for the "Financial problem" group, so the dashboard can flag it next to a company's health score
  (it is a flag on the filing, not a verdict on the company; show it only for recent filing dates)
  attention_recent true when needs_attention is true AND the filing was filed within --recent-days (default 90) of the build
                  date; the dashboard should use this one (most flagged filings are years old)
Also carries every column of recent_filing, including company_last_filing_date and is_active.
The item numbers are read from the description text ("8-K: Item 5.02: ..."), which both live and history rows have. When a
description was cut ("+3 more items") only the shown items are used. The grouping is my own simple choice, not an SEC standard;
Misa can change it in Gold.

Reads : silver/edgar/recent_filing, silver/edgar/submissions_extra/20261111/company
Writes: gs://<bucket>/lakehouse/silver_enriched/recent_filing_enriched (all recent_filing columns plus sic, industry,
        event_category, needs_attention, _enriched_at; rebuilt completely each run)

Checks (the job exits 1 if any fails):
  1. same number of rows as recent_filing, one row per (cik, accession_number)
  2. event_category set on every row and only from the allowed list; needs_attention set on every row
  3. needs_attention is true exactly when event_category is "Financial problem"
  4. every 10-K / 10-Q row has the category Annual report / Quarterly report
  5. attention_recent is set on every row and is never true when needs_attention is false
Informational: rows and companies without an industry, rows per category, rows needing attention.

Run (after recent_filing, never with another Spark batch):  bash submit_batch.sh silver_recent_filing_enriched.py
Recheck without writing:  bash submit_batch.sh silver_recent_filing_enriched.py --check-only  (added 2026-11-21 so a workflow can
test all five morning steps safely; it still reads the tables and runs the five checks)
Local test only: --root <folder> --format parquet

Status: run on Dataproc 2026-11-20, all four checks passed (136,856 rows, 7,047 flagged, 5,606 rows without an industry).
Rerun 2026-11-21 with the narrower flag (batch 4b9fbea1): 136,891 rows, all four checks passed, 6,493 flagged (39 live).
Rerun with attention_recent (batch 865e3c03): 136,891 rows, all five checks passed, 235 rows (210 companies) flagged within 90 days.
Rerun 2026-12-04 with the Acquisition completed category (batch 45d278c5): 136,923 rows, all five checks passed, Financial problem
3,609 rows, Acquisition completed 2,908, 210 rows (189 companies) flagged within 90 days.
Scheduled 2026-11-21 as Cloud Scheduler job live-recent-filing-enriched-daily (5:20 AM Chicago, Tuesday to Saturday).
"""
import argparse
import re
import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, BooleanType

SCOPE = "20261111"
# 2.04 (obligation accelerated) and 2.06 (impairment) are not flagged: they also appear on ordinary acquisitions and
# refinancing (checked on sample rows 2026-11-21), so flagging them made the flag too noisy.
PROBLEM = {"1.03", "1.05", "3.01", "4.02"}
GROUPS = [("Financial problem", PROBLEM), ("Earnings results", {"2.02"}), ("Leadership change", {"5.02"}),
          ("Deals and agreements", {"1.01", "1.02", "2.01"}), ("Financing and securities", {"2.03", "2.04", "3.02", "3.03"}),
          ("Governance", {"4.01", "5.01", "5.03", "5.04", "5.05", "5.06", "5.07", "5.08"}),
          ("Other disclosure", {"7.01", "8.01"})]
CATEGORIES = ["Annual report", "Quarterly report", "Financial problem", "Acquisition completed", "Earnings results", "Leadership change",
              "Deals and agreements", "Financing and securities", "Governance", "Other disclosure", "Exhibits only",
              "Details not available"]
ITEM = re.compile(r"Item (\d{1,2}\.\d{2})")


def categorize(form, description):
    """(event_category, needs_attention) from the form and the description text."""
    if form in ("10-K", "10-K/A"):
        return ("Annual report", False)
    if form in ("10-Q", "10-Q/A"):
        return ("Quarterly report", False)
    codes = set(ITEM.findall(description or ""))
    if not codes:
        return ("Details not available", False)
    # A company that was bought stops trading and files the same delisting notice (3.01) as one in trouble, but the same filing
    # also lists 2.01 (acquisition completed) or 5.01 (change in control). Ellena Ko found this on 2026-12-04: 2,313 of the 3,986
    # flagged 8-Ks were buyouts. So 3.01 together with 2.01 or 5.01 is labelled a completed acquisition and is not flagged.
    # Other flagged items in the same filing (1.03 bankruptcy, 1.05, 4.02) still win, because a real problem should stay visible.
    if "3.01" in codes and codes & {"2.01", "5.01"} and not codes & (PROBLEM - {"3.01"}):
        return ("Acquisition completed", False)
    for name, members in GROUPS:
        if codes & members:
            return (name, name == "Financial problem")
    if codes == {"9.01"}:
        return ("Exhibits only", False)
    return ("Other disclosure", False)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", default="local")
    ap.add_argument("--recent-days", type=int, default=90, help="attention_recent: flagged filing no older than this many days")
    ap.add_argument("--check-only", action="store_true", help="run the checks on the result, write nothing")
    ap.add_argument("--root", default=None)       # local testing only
    ap.add_argument("--format", default="delta")  # local testing only (parquet)
    a = ap.parse_args()

    spark = SparkSession.builder.appName("silver_recent_filing_enriched").getOrCreate()
    spark.conf.set("spark.sql.ansi.enabled", "false")
    root = a.root or "gs://%s/lakehouse" % a.bucket
    fmt = a.format
    out = root + "/silver_enriched/recent_filing_enriched"

    rf = spark.read.format(fmt).load(root + "/silver/edgar/recent_filing")
    comp = (spark.read.format(fmt).load(root + "/silver/edgar/submissions_extra/" + SCOPE + "/company")
            .select("cik",
                    F.when(F.trim(F.col("sic")) == "", None).otherwise(F.trim(F.col("sic"))).alias("sic"),
                    F.when(F.trim(F.col("sic_description")) == "", None).otherwise(F.trim(F.col("sic_description"))).alias("industry"))
            .dropDuplicates(["cik"]))
    cat_udf = F.udf(categorize, StructType([StructField("c", StringType()), StructField("a", BooleanType())]))
    enriched = (rf.join(comp, "cik", "left")
                .withColumn("_cat", cat_udf(F.col("form"), F.col("description")))
                .withColumn("event_category", F.col("_cat.c")).withColumn("needs_attention", F.col("_cat.a")).drop("_cat")
                .withColumn("attention_recent", F.col("needs_attention") &
                            (F.col("filing_date") >= F.date_sub(F.current_date(), a.recent_days)))
                .withColumn("_enriched_at", F.current_timestamp()).cache())
    rows = enriched.count()
    base = rf.count()

    # ---- checks
    dup = rows - enriched.select("cik", "accession_number").distinct().count()
    ok1 = rows == base and dup == 0
    bad_cat = enriched.where(F.col("event_category").isNull() | ~F.col("event_category").isin(CATEGORIES) |
                             F.col("needs_attention").isNull()).count()
    ok2 = bad_cat == 0
    mismatch = enriched.where(F.col("needs_attention") != (F.col("event_category") == "Financial problem")).count()
    ok3 = mismatch == 0
    wrong_fin = enriched.where(((F.col("form").isin("10-K", "10-K/A")) & (F.col("event_category") != "Annual report")) |
                               ((F.col("form").isin("10-Q", "10-Q/A")) & (F.col("event_category") != "Quarterly report"))).count()
    ok4 = wrong_fin == 0
    bad_recent = enriched.where(F.col("attention_recent").isNull() | (F.col("attention_recent") & ~F.col("needs_attention"))).count()
    ok5 = bad_recent == 0
    failed = not (ok1 and ok2 and ok3 and ok4 and ok5)
    ok = lambda b: "OK" if b else "FAIL"
    print("CHECK rows: recent_filing=%d enriched=%d duplicates=%d -> %s" % (base, rows, dup, ok(ok1)))
    print("CHECK categories: missing_or_unknown=%d -> %s" % (bad_cat, ok(ok2)))
    print("CHECK attention_flag: rows_where_flag_and_category_disagree=%d -> %s" % (mismatch, ok(ok3)))
    print("CHECK financial_forms: wrong_category_on_10K_10Q_rows=%d -> %s" % (wrong_fin, ok(ok4)))
    print("CHECK attention_recent: rows_flagged_recent_but_not_flagged_or_missing=%d -> %s" % (bad_recent, ok(ok5)))
    print("rows with attention_recent (flagged and filed within %d days):" % a.recent_days,
          enriched.where("attention_recent").count(), "| companies:", enriched.where("attention_recent").select("cik").distinct().count(),
          "(informational)")
    no_ind = enriched.where(F.col("industry").isNull())
    print("rows without an industry:", no_ind.count(), "of", rows, "| companies without an industry:",
          no_ind.select("cik").distinct().count(), "(informational)")
    print("rows needing attention:", enriched.where("needs_attention").count(),
          "| of those, live:", enriched.where("needs_attention and source = 'live'").count(), "(informational)")
    enriched.groupBy("event_category").count().orderBy(F.desc("count")).show(20, truncate=False)
    enriched.where(F.col("industry").isNotNull()).groupBy("industry").agg(F.countDistinct("cik").alias("companies")) \
        .orderBy(F.desc("companies")).show(10, truncate=False)

    if not a.check_only:
        enriched.write.format(fmt).mode("overwrite").option("overwriteSchema", "true" if fmt == "delta" else "false").save(out)
        print("WROTE", out)
    else:
        print("check-only: nothing was written")
    print("RESULT:", "FAIL" if failed else "ALL CHECKS PASSED")
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
