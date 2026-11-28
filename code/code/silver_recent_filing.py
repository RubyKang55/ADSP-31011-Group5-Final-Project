"""Recent SEC filings per company, for the dashboard's "Recent SEC filings" section (the live-polling use agreed with the group).

Builds ONE small table with each company's newest filings (default 3) from two sources:
  history  Gain's EDGAR Submissions Silver table (silver/edgar/submissions/20261111/filing): every filing up to the
           2026-11-11 snapshot. It has no company name and no description, so history rows get a plain label
           ("Annual report", "Quarterly report", "8-K (see filing for details)") and the company name comes from
           Gain's company history table (current row) when the live data has none.
  live     silver/edgar/live/filing (the live poller): filings since 2026-11-17, with the company name and, for 8-Ks, a
           description built from the SEC's own item label (for example "8-K: Item 5.02: Departure of Directors ...").

Only 10-K, 10-Q, 8-K and their amendments are used. The financial numbers are NOT used here; the health score stays on the
validated FSDS data. A filing present in both sources is kept once, as the live row (it has the better description).
The SEC filing-page link is built the same way for both sources (the poller takes it from the feed; same address).

Output (rebuilt completely on each run): gs://<bucket>/lakehouse/silver/edgar/recent_filing
  cik, accession_number, form, filing_date, report_date, acceptance_datetime_raw, company_name, ticker,
  has_financial_data (the company is in Gain's company history, i.e. it has FSDS financial statements), description,
  description_source (sec_items / form_label), filing_link, source (live / submissions), recent_rank (1 = newest),
  company_last_filing_date (date of the company's newest filing in this table), is_active (that date is within
  --active-days, default 548 = 18 months, of the build date; inactive companies keep filings from years ago), _built_at
Company name: newest live name, else the name in the raw submissions JSON (table submissions_extra/.../company, built by
silver_submissions_extra.py), else Gain's current name, else the title in the SEC's company_tickers.json.
History 8-Ks: when submissions_extra/.../filing_items exists, the description is built from the SEC item numbers
("8-K: Item 5.02: <label>", item 9.01 dropped when other items exist, "Amended 8-K:" for 8-K/A, description_source sec_items);
an empty or missing items value keeps the plain label. Both extra tables are optional (the job runs without them).
Order on a fresh setup: this job, then silver_submissions_extra.py (it reads this table), then this job again.
Ticker: from company_tickers.json (the first one listed when a company has several); empty for companies not in that file.

Checks (the job exits 1 if any fails):
  1. one row per (cik, accession_number)
  2. at most N rows per company, ranks 1..k without gaps, dates not increasing with rank
  3. forms only from the allowed list, accession numbers well formed, filing_link and description never blank, filing_date set
  4. every company that has a live filing shows a filing at least as new as its newest live filing
  5. every company with financial data has a name
  6. no row is newer than its company_last_filing_date and is_active is set on every row

Run (after the live Silver job, never at the same time as another Spark batch):  bash submit_batch.sh silver_recent_filing.py
Recheck without writing:  bash submit_batch.sh silver_recent_filing.py --check-only
Local test only: --root <folder> --format parquet

Status: run on Dataproc 2026-11-20. First version: 136,856 rows, 48,014 companies, all checks passed, 68% of companies had no
name. With the ticker, name-fallback and has_financial_data change (five checks): same rows, all checks passed; all 15,307
companies with financial data have a name, 5,741 companies have a ticker, 32,320 companies (none with financial data) still have
no name. Scheduled daily by Cloud Scheduler job live-recent-filing-daily (4:50 AM Chicago, Tuesday to Saturday); a
scheduler-started run on 2026-11-20 passed all five checks.
2026-11-21: added company_last_filing_date, is_active (--active-days) and the sixth check. Run on Dataproc after the gap backfill
(batch 6930d851): 136,891 rows, 48,019 companies, all six checks passed, 7,804 active companies. Older note: tested on made-up data, not yet
rebuilt on Dataproc. The history ends with filings of 2026-11-10 and live starts 2026-11-16: backfill_gap.py fills 11-11 to 11-13.
"""
import argparse
import json
import re
import sys

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType

FORMS = ["10-K", "10-K/A", "10-Q", "10-Q/A", "8-K", "8-K/A"]
LABEL = {"10-K": "Annual report", "10-K/A": "Amended annual report", "10-Q": "Quarterly report",
         "10-Q/A": "Amended quarterly report", "8-K": "8-K (see filing for details)",
         "8-K/A": "Amended 8-K (see filing for details)"}
ACC = r"^\d{10}-\d{2}-\d{6}$"
# SEC 8-K item labels (written from memory of the SEC's item list; the live descriptions use the SEC's own text from the
# filing page, so compare a few after the first run). An item that is not listed is shown as "Item X.XX" alone.
ITEM_LABEL = {
    "1.01": "Entry into a Material Definitive Agreement", "1.02": "Termination of a Material Definitive Agreement",
    "1.03": "Bankruptcy or Receivership", "1.04": "Mine Safety - Reporting of Shutdowns and Patterns of Violations",
    "1.05": "Material Cybersecurity Incidents", "2.01": "Completion of Acquisition or Disposition of Assets",
    "2.02": "Results of Operations and Financial Condition",
    "2.03": "Creation of a Direct Financial Obligation or an Obligation under an Off-Balance Sheet Arrangement of a Registrant",
    "2.04": "Triggering Events That Accelerate or Increase a Direct Financial Obligation or an Obligation under an Off-Balance Sheet Arrangement",
    "2.05": "Costs Associated with Exit or Disposal Activities", "2.06": "Material Impairments",
    "3.01": "Notice of Delisting or Failure to Satisfy a Continued Listing Rule or Standard; Transfer of Listing",
    "3.02": "Unregistered Sales of Equity Securities", "3.03": "Material Modifications to Rights of Security Holders",
    "4.01": "Changes in Registrant's Certifying Accountant",
    "4.02": "Non-Reliance on Previously Issued Financial Statements or a Related Audit Report or Completed Interim Review",
    "5.01": "Changes in Control of Registrant",
    "5.02": "Departure of Directors or Certain Officers; Election of Directors; Appointment of Certain Officers: Compensatory Arrangements of Certain Officers",
    "5.03": "Amendments to Articles of Incorporation or Bylaws; Change in Fiscal Year",
    "5.04": "Temporary Suspension of Trading Under Registrant's Employee Benefit Plans",
    "5.05": "Amendments to the Registrant's Code of Ethics, or Waiver of a Provision of the Code of Ethics",
    "5.06": "Change in Shell Company Status", "5.07": "Submission of Matters to a Vote of Security Holders",
    "5.08": "Shareholder Director Nominations", "6.01": "ABS Informational and Computational Material",
    "7.01": "Regulation FD Disclosure", "8.01": "Other Events", "9.01": "Financial Statements and Exhibits"}


def items_description(form, items):
    """'8-K' + '5.02,9.01' -> '8-K: Item 5.02: <label>'. Item 9.01 (exhibits only) is dropped when other items exist.
    Returns None when there is nothing usable (the caller keeps the plain label)."""
    codes = [c.strip() for c in (items or "").split(",") if c.strip()]
    # Filings before August 2004 use old single-number items ("5,7") with different meanings: keep the plain label for them.
    if any(not re.match(r"^\d{1,2}\.\d{2}$", c) for c in codes):
        return None
    if len(codes) > 1:
        codes = [c for c in codes if c != "9.01"]
    if not codes:
        return None
    parts = ["Item %s: %s" % (c, ITEM_LABEL[c]) if c in ITEM_LABEL else "Item %s" % c for c in codes]
    # Cut at whole items (never in the middle of a label): keep what fits in 300 characters, then say how many are left out.
    kept, size = [], 0
    for i, p in enumerate(parts):
        if kept and size + 2 + len(p) > 300:
            kept.append("+%d more items" % (len(parts) - i))
            break
        kept.append(p)
        size += len(p) + 2
    return ("Amended 8-K: " if form == "8-K/A" else "8-K: ") + "; ".join(kept)


def link(cik, acc):
    """Same address the poller takes from the SEC feed: /Archives/edgar/data/<cik without zeros>/<accession without dashes>/<accession>-index.htm"""
    return F.concat(F.lit("https://www.sec.gov/Archives/edgar/data/"), F.regexp_replace(cik, r"^0+", ""), F.lit("/"),
                    F.regexp_replace(acc, "-", ""), F.lit("/"), acc, F.lit("-index.htm"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", default="local")
    ap.add_argument("--per-company", type=int, default=3)
    ap.add_argument("--active-days", type=int, default=548, help="a company is active if its newest filing is this recent (18 months)")
    ap.add_argument("--check-only", action="store_true")
    ap.add_argument("--root", default=None)       # local testing only
    ap.add_argument("--format", default="delta")  # local testing only (parquet)
    a = ap.parse_args()
    n = a.per_company

    spark = SparkSession.builder.appName("silver_recent_filing").getOrCreate()
    spark.conf.set("spark.sql.ansi.enabled", "false")
    root = a.root or "gs://%s/lakehouse" % a.bucket
    fmt = a.format
    src_hist = root + "/silver/edgar/submissions/20261111/filing"
    src_live = root + "/silver/edgar/live/filing"
    src_names = root + "/silver_enriched/company_history_scd2_v1"
    src_tickers = root + "/bronze/edgar_company_tickers"
    out = root + "/silver/edgar/recent_filing"
    label_map = F.create_map(*[x for k, v in LABEL.items() for x in (F.lit(k), F.lit(v))])
    failed = False

    # ---- history: keep only each company's newest n allowed filings before the union (live rows are always newer)
    h = (spark.read.format(fmt).load(src_hist).where(F.col("form").isin(FORMS))
         .select("cik", "accession_number", "form", "filing_date", "report_date", "acceptance_datetime_raw"))
    wh = Window.partitionBy("cik").orderBy(F.col("filing_date").desc(), F.col("acceptance_datetime_raw").desc_nulls_last(),
                                           F.col("accession_number").desc())
    h = (h.withColumn("_r", F.row_number().over(wh)).where(F.col("_r") <= n).drop("_r")
         .withColumn("company_name", F.lit(None).cast("string"))
         .withColumn("description", label_map[F.col("form")])
         .withColumn("description_source", F.lit("form_label"))
         .withColumn("filing_link", link(F.col("cik"), F.col("accession_number")))
         .withColumn("source", F.lit("submissions")))

    # ---- live
    lv = spark.read.format(fmt).load(src_live).where(F.col("form").isin(FORMS))
    lv = (lv.select("cik", "accession_number", "form", "filing_date", "report_date", "acceptance_datetime_raw",
                    F.when(F.trim(F.col("company_name")) == "", None).otherwise(F.col("company_name")).alias("company_name"),
                    F.when(F.trim(F.col("description")) == "", label_map[F.col("form")]).otherwise(F.col("description")).alias("description"),
                    F.when(F.col("form").isin("8-K", "8-K/A") &
                           (F.col("description").startswith("8-K:") | F.col("description").startswith("Amended 8-K:")),
                           F.lit("sec_items")).otherwise(F.lit("form_label")).alias("description_source"),
                    F.when(F.trim(F.col("filing_link")) == "", link(F.col("cik"), F.col("accession_number")))
                     .otherwise(F.col("filing_link")).alias("filing_link"))
          .withColumn("source", F.lit("live")))

    both = h.unionByName(lv)
    pri = Window.partitionBy("cik", "accession_number").orderBy(F.when(F.col("source") == "live", 0).otherwise(1))
    both = both.withColumn("_p", F.row_number().over(pri)).where(F.col("_p") == 1).drop("_p")

    # ---- extra fields from the raw submissions JSON (silver_submissions_extra.py); optional, skipped if not built yet
    extra_root = root + "/silver/edgar/submissions_extra/20261111"
    try:
        sub_names = (spark.read.format(fmt).load(extra_root + "/company")
                     .select("cik", F.when(F.trim(F.col("name")) == "", None).otherwise(F.trim(F.col("name"))).alias("_sub_name"))
                     .where(F.col("_sub_name").isNotNull()).dropDuplicates(["cik"]))
        sub_items = (spark.read.format(fmt).load(extra_root + "/filing_items")
                     .select("cik", "accession_number", F.col("items").alias("_items")).dropDuplicates(["cik", "accession_number"]))
        sub_names.count()
        sub_items.count()
    except Exception as exc:
        print("submissions_extra not used (%s)" % type(exc).__name__)
        sub_names = spark.createDataFrame([], StructType([StructField("cik", StringType()), StructField("_sub_name", StringType())]))
        sub_items = spark.createDataFrame([], StructType([StructField("cik", StringType()), StructField("accession_number", StringType()),
                                                          StructField("_items", StringType())]))
    desc_udf = F.udf(items_description, StringType())
    both = (both.join(sub_items, ["cik", "accession_number"], "left")
            .withColumn("_new_desc", F.when((F.col("source") == "submissions") & F.col("form").isin("8-K", "8-K/A"),
                                            desc_udf(F.col("form"), F.col("_items"))))
            .withColumn("description_source", F.when(F.col("_new_desc").isNotNull(), F.lit("sec_items")).otherwise(F.col("description_source")))
            .withColumn("description", F.coalesce(F.col("_new_desc"), F.col("description")))
            .drop("_items", "_new_desc"))

    # ---- company name: live name, else current name from Gain's company history
    # One name per company on all its rows: the newest live name if there is one, otherwise Gain's current name.
    hist_names = (spark.read.format(fmt).load(src_names).where(F.col("is_current_observed"))
                  .select(F.col("cik_normalized").alias("cik"), F.col("company_name").alias("_hist_name"))
                  .dropDuplicates(["cik"]))
    wn = Window.partitionBy("cik").orderBy(F.col("filing_date").desc(), F.col("accession_number").desc())
    live_names = (both.where(F.col("company_name").isNotNull())
                  .withColumn("_r", F.row_number().over(wn)).where(F.col("_r") == 1)
                  .select("cik", F.col("company_name").alias("_live_name")))
    # SEC company_tickers.json (already in Bronze, one row holding the whole file): a ticker and a title per listed company.
    # Used as the last-resort name and to give the dashboard a ticker to match on. Optional: skipped if the table is missing.
    tick_rows = []
    try:
        raw = spark.read.format(fmt).load(src_tickers).select("_json").collect()
        entries = json.loads(raw[0]["_json"]) if raw else {}
        entries = entries.items() if isinstance(entries, dict) else enumerate(entries)
        for key, e in entries:
            try:
                tick_rows.append((str(int(e["cik_str"])).zfill(10), e.get("ticker"), e.get("title"), int(key)))
            except (KeyError, TypeError, ValueError):
                continue
    except Exception as exc:  # table missing or unreadable: carry on without tickers
        print("company tickers not used (%s)" % type(exc).__name__)
    print("company tickers read:", len(tick_rows))
    tick_schema = StructType([StructField("cik", StringType()), StructField("ticker", StringType()),
                              StructField("_tick_title", StringType()), StructField("_order", LongType())])
    tickers = (spark.createDataFrame(tick_rows, tick_schema)
               .withColumn("_r", F.row_number().over(Window.partitionBy("cik").orderBy("_order"))).where(F.col("_r") == 1)
               .select("cik", "ticker", "_tick_title"))   # several tickers per company: keep the first listed

    both = (both.drop("company_name").join(live_names, "cik", "left").join(sub_names, "cik", "left")
            .join(hist_names, "cik", "left").join(tickers, "cik", "left")
            .withColumn("has_financial_data", F.col("_hist_name").isNotNull())
            .withColumn("company_name", F.coalesce(F.col("_live_name"), F.col("_sub_name"), F.col("_hist_name"), F.col("_tick_title")))
            .drop("_live_name", "_sub_name", "_hist_name", "_tick_title"))

    wr = Window.partitionBy("cik").orderBy(F.col("filing_date").desc(), F.col("acceptance_datetime_raw").desc_nulls_last(),
                                           F.col("accession_number").desc())
    # Inactive companies keep their last filings forever (some are from 2005 or 2013). Say how old the newest one is, so the
    # dashboard can hide them or label them: company_last_filing_date and is_active (newest filing within --active-days).
    recent = (both.withColumn("recent_rank", F.row_number().over(wr)).where(F.col("recent_rank") <= n)
              .withColumn("company_last_filing_date", F.max("filing_date").over(Window.partitionBy("cik")))
              .withColumn("is_active", F.col("company_last_filing_date") >= F.date_sub(F.current_date(), a.active_days))
              .withColumn("_built_at", F.current_timestamp())
              .select("cik", "accession_number", "form", "filing_date", "report_date", "acceptance_datetime_raw",
                      "company_name", "ticker", "has_financial_data", "description", "description_source", "filing_link",
                      "source", "recent_rank", "company_last_filing_date", "is_active", "_built_at")
              .cache())
    rows = recent.count()

    # ---- checks
    dup = rows - recent.select("cik", "accession_number").distinct().count()
    too_many = recent.groupBy("cik").count().where(F.col("count") > n).count()
    wk = Window.partitionBy("cik").orderBy("recent_rank")
    chk = (recent.withColumn("_prev_rank", F.lag("recent_rank").over(wk))
           .withColumn("_prev_date", F.lag("filing_date").over(wk)))
    rank_jump = F.col("_prev_rank").isNotNull() & (F.col("recent_rank") != F.col("_prev_rank") + 1)
    date_up = F.col("_prev_date").isNotNull() & (F.col("filing_date") > F.col("_prev_date"))
    gaps = chk.where(rank_jump | date_up).count()
    first_not_one = recent.groupBy("cik").agg(F.min("recent_rank").alias("m")).where(F.col("m") != 1).count()
    ok1 = dup == 0
    ok2 = too_many == 0 and gaps == 0 and first_not_one == 0
    bad_form = recent.where(~F.col("form").isin(FORMS)).count()
    bad_acc = recent.where(~F.col("accession_number").rlike(ACC)).count()
    blank = recent.where(F.col("filing_link").isNull() | (F.trim("filing_link") == "") | F.col("description").isNull() |
                         (F.trim("description") == "") | F.col("filing_date").isNull()).count()
    ok3 = bad_form == 0 and bad_acc == 0 and blank == 0
    live_max = lv.groupBy("cik").agg(F.max("filing_date").alias("live_max"))
    out_max = recent.groupBy("cik").agg(F.max("filing_date").alias("out_max"))
    stale = live_max.join(out_max, "cik", "left").where(F.col("out_max").isNull() | (F.col("out_max") < F.col("live_max"))).count()
    ok4 = stale == 0
    unnamed_fin = recent.where(F.col("has_financial_data") & F.col("company_name").isNull()).count()
    ok5 = unnamed_fin == 0
    last_wrong = recent.where((F.col("filing_date") > F.col("company_last_filing_date")) | F.col("is_active").isNull()).count()
    ok6 = last_wrong == 0
    failed = not (ok1 and ok2 and ok3 and ok4 and ok5 and ok6)
    ok = lambda b: "OK" if b else "FAIL"
    print("CHECK unique: rows=%d duplicates=%d -> %s" % (rows, dup, ok(ok1)))
    print("CHECK ranks: companies_over_%d=%d rank_gaps_or_date_order=%d companies_without_rank_1=%d -> %s"
          % (n, too_many, gaps, first_not_one, ok(ok2)))
    print("CHECK fields: bad_form=%d bad_accession=%d blank_link_description_or_date=%d -> %s" % (bad_form, bad_acc, blank, ok(ok3)))
    print("CHECK live_is_newest: companies_where_a_live_filing_is_missing_or_newer=%d -> %s" % (stale, ok(ok4)))
    print("CHECK financial_companies_named: companies_with_financial_data_but_no_name=%d -> %s" % (unnamed_fin, ok(ok5)))
    print("CHECK activity_columns: rows_newer_than_company_last_filing_date_or_without_is_active=%d -> %s" % (last_wrong, ok(ok6)))
    act = recent.where("is_active")
    print("active companies (newest filing within %d days):" % a.active_days, act.select("cik").distinct().count(),
          "| of those with financial data:", act.where("has_financial_data").select("cik").distinct().count(), "(informational)")
    print("companies:", recent.select("cik").distinct().count(), "(informational)")
    fin = recent.where("has_financial_data")
    print("companies with financial data:", fin.select("cik").distinct().count(),
          "| with a ticker:", recent.where(F.col("ticker").isNotNull()).select("cik").distinct().count(), "(informational)")
    print("companies with financial data AND a ticker:", fin.where(F.col("ticker").isNotNull()).select("cik").distinct().count(),
          "| rows of companies with financial data:", fin.count(), "(informational)")
    print("rows without a company name:", recent.where(F.col("company_name").isNull()).count(),
          "of", rows, "| rows without a ticker:", recent.where(F.col("ticker").isNull()).count(), "(informational)")
    recent.groupBy("source", "form").count().orderBy("source", "form").show(50, truncate=False)
    print("without company name (informational):", recent.where(F.col("company_name").isNull()).select("cik").distinct().count(), "companies")
    print("descriptions from SEC items (informational):", recent.where(F.col("description_source") == "sec_items").count(), "rows")

    if not a.check_only:
        recent.write.format(fmt).mode("overwrite").option("overwriteSchema", "true" if fmt == "delta" else "false").save(out)
        print("WROTE", out)
    print("RESULT:", "FAIL" if failed else "ALL CHECKS PASSED")
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
