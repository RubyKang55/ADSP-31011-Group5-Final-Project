"""Silver for the live 10-K / 10-Q filings (Bronze live_filings + live_companyfacts -> two Silver tables).

Follows Gain's Silver design (silver_02_build_edgar_submissions.py and silver_03_build_edgar_companyfacts.py): raw text
fields keep a `_raw` suffix next to typed versions, one row per filing, one row per reported fact, nothing is
deduplicated by value, and the number is stored as text (`value_text`) exactly as the SEC wrote it.

Tables written under gs://<bucket>/lakehouse/silver/edgar/live/:
  filing   one row per accession number (adsh) the poller has seen. Columns match Gain's `filing` table where the
           feed has the field (cik, accession_number, form, filing_date_raw, report_date_raw, acceptance_datetime_raw,
           filing_date, report_date), plus sic, fiscal_year_end, company_name, filing_link (SEC filing page),
           description ("Annual report", "Quarterly report" or, for an 8-K, the SEC's item label such as
           "8-K: Item 5.02: ..."), cf_status (ready / pending / gave_up / seeded / not_applicable for 8-Ks),
           first_seen_utc, cf_ready_utc, is_amendment and superseded_by (the adsh of a later 10-K/A or 10-Q/A of the
           same company and period, when one has been seen; not used for 8-Ks).
  fact     one row per reported fact of each ready live filing. Columns are exactly the columns of Gain's
           companyfacts `fact` table, so the same code can read both. Only the entries whose accession number is a
           live filing are kept (a companyfacts file holds the whole company history).

Both tables are rebuilt completely on each run from Bronze (small, and cf_status changes as numbers arrive), so this
job overwrites, unlike Gain's one-off builds which refuse to overwrite.

When a company has several companyfacts files (one per live filing), only the newest file per CIK is used. It is
cumulative, so it also holds the older live filings' facts. This avoids the same fact being loaded twice.

Checks (the job exits 1 if any fails):
  1. filing rows = Bronze live_filings rows, adsh unique and in NNNNNNNNNN-NN-NNNNNN form, no blank form
  2. every ready filing has at least one fact row, and every fact row belongs to a filing in `filing`
  3. no fact is loaded twice (cik, taxonomy, tag, unit, fact_index), every value_text is numeric
  4. every ready filing's accession number is found in its CIK's newest companyfacts file

Run (after the daily Bronze load, never at the same time as another Spark batch):
    bash submit_batch.sh silver_live.py
Recheck without writing:  bash submit_batch.sh silver_live.py --check-only
Local test only: --root <folder> --format parquet

Status: written 2026-11-19, tested locally on made-up files, then run on Dataproc the same day (batch
fde1426fe48a406194fec7f46ca679e9): all checks passed, 168 filing rows (70 ready, 1 pending, 97 seeded) and 23,470 fact rows.
Scheduled daily by Cloud Scheduler job live-silver-daily (4:30 AM Chicago, Tuesday to Saturday); a scheduler-started
run on 2026-11-19 passed all checks.
"""
import argparse
import json
import re
import sys
from decimal import Decimal

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, BooleanType

ACC = re.compile(r"^\d{10}-\d{2}-\d{6}$")
DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# Same fields, same order and same types as silver_03_build_edgar_companyfacts.py (FIELDS).
FACT_FIELDS = [
    ("cik", StringType()), ("entity_name", StringType()), ("taxonomy", StringType()), ("tag", StringType()),
    ("tag_label", StringType()), ("tag_description", StringType()), ("unit", StringType()),
    ("fact_index", LongType()), ("value_text", StringType()), ("value_type", StringType()),
    ("start_date_raw", StringType()), ("end_date_raw", StringType()), ("accession_number", StringType()),
    ("form", StringType()), ("filed_date_raw", StringType()), ("fiscal_year_raw", StringType()),
    ("fiscal_period", StringType()), ("frame", StringType()), ("has_start_date", BooleanType()),
    ("embedded_cik_missing", BooleanType()), ("source_member", StringType()), ("source_file", StringType()),
    ("fetched_date", StringType()),
]
FACT_SCHEMA = StructType([StructField(n, t, True) for n, t in FACT_FIELDS])


def stringify(v):
    return None if v is None else str(v)


def expand(rows, wanted):
    """Yield fact rows (same shape as Gain's silver_03) for entries whose accn is in `wanted` (a dict cik -> set)."""
    for row in rows:
        cik = row["cik"]
        keep = wanted.get(cik, set())
        obj = json.loads(row["_json"], parse_float=Decimal, parse_int=int)
        facts = obj.get("facts") or {}
        embedded = obj.get("cik")
        missing_embedded = embedded is None or str(embedded).strip() == ""
        member = row["_source_file"].rsplit("/", 1)[-1]
        fetched = row["_source_file"].rsplit("/", 2)[-2].replace("-", "")  # landing/live_companyfacts/<date>/file
        for taxonomy, tags in facts.items():
            for tag, info in tags.items():
                for unit, entries in info.get("units", {}).items():
                    for idx, e in enumerate(entries):
                        if e.get("accn") not in keep:
                            continue
                        val = e.get("val")
                        if isinstance(val, bool) or not isinstance(val, (int, Decimal)):
                            raise ValueError("non-numeric value in %s %s/%s" % (member, taxonomy, tag))
                        for f in ("end", "filed"):
                            if not isinstance(e.get(f), str) or not DATE.fullmatch(e[f]):
                                raise ValueError("bad %s date in %s %s/%s" % (f, member, taxonomy, tag))
                        start = e.get("start")
                        yield (cik, stringify(obj.get("entityName")), taxonomy, tag, stringify(info.get("label")),
                               stringify(info.get("description")), unit, int(idx), str(val),
                               "integer" if isinstance(val, int) else "decimal", stringify(start),
                               stringify(e.get("end")), stringify(e.get("accn")), stringify(e.get("form")),
                               stringify(e.get("filed")), stringify(e.get("fy")), stringify(e.get("fp")),
                               stringify(e.get("frame")), start is not None, bool(missing_embedded),
                               member, row["_source_file"], fetched)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", default="local")
    ap.add_argument("--check-only", action="store_true")
    ap.add_argument("--root", default=None)       # local testing only
    ap.add_argument("--format", default="delta")  # local testing only (parquet)
    a = ap.parse_args()

    spark = SparkSession.builder.appName("silver_live").getOrCreate()
    spark.conf.set("spark.sql.ansi.enabled", "false")
    root = a.root or "gs://%s/lakehouse" % a.bucket
    fmt = a.format
    src_f, src_c = root + "/bronze/live_filings", root + "/bronze/live_companyfacts"
    out = root + "/silver/edgar/live"
    failed = False

    # ---- filing
    bf = spark.read.format(fmt).load(src_f)
    for c in ("company_name", "filing_link", "description"):  # Bronze written before these columns existed
        if c not in bf.columns:
            bf = bf.withColumn(c, F.lit(""))
    bf = bf.cache()
    n_bronze = bf.count()
    base = (bf.select(
        F.col("cik"), F.col("adsh").alias("accession_number"), F.col("form"),
        F.col("filing_date").alias("filing_date_raw"), F.col("period").alias("report_date_raw"),
        F.col("accepted").alias("acceptance_datetime_raw"), F.col("sic"), F.col("fiscal_year_end"),
        F.col("company_name"), F.col("filing_link"), F.col("description"),
        F.col("cf_status"), F.col("first_seen_utc"), F.col("cf_ready_utc"))
        .withColumn("filing_date", F.to_date("filing_date_raw", "yyyy-MM-dd"))
        .withColumn("report_date", F.coalesce(F.to_date("report_date_raw", "yyyyMMdd"),
                                              F.to_date("report_date_raw", "yyyy-MM-dd")))
        .withColumn("is_amendment", F.col("form").endswith("/A")))
    # An amendment supersedes the earlier filing of the same company, base form and period.
    base = base.withColumn("base_form", F.regexp_replace("form", "/A$", ""))
    later = (base.where(F.col("is_amendment") & F.col("base_form").isin("10-K", "10-Q"))  # 8-K/A does not replace an 8-K
             .select("cik", "base_form", "report_date_raw", F.col("accession_number").alias("_amend"),
                     F.col("acceptance_datetime_raw").alias("_amend_at")))
    newest_amend = (later.withColumn("r", F.row_number().over(
        Window.partitionBy("cik", "base_form", "report_date_raw").orderBy(F.col("_amend_at").desc_nulls_last())))
        .where("r = 1").drop("r", "_amend_at"))
    filing = (base.join(newest_amend, ["cik", "base_form", "report_date_raw"], "left")
              .withColumn("superseded_by", F.when(~F.col("is_amendment"), F.col("_amend")))
              .drop("_amend", "base_form").cache())
    n_filing = filing.count()
    dup = n_filing - filing.select("accession_number").distinct().count()
    bad_acc = filing.where(~F.col("accession_number").rlike(r"^\d{10}-\d{2}-\d{6}$")).count()
    blank_form = filing.where(F.col("form").isNull() | (F.trim("form") == "")).count()
    ok1 = n_filing == n_bronze and dup == 0 and bad_acc == 0 and blank_form == 0
    failed |= not ok1
    print("CHECK filing: bronze_rows=%d silver_rows=%d duplicate_adsh=%d bad_accession=%d blank_form=%d -> %s"
          % (n_bronze, n_filing, dup, bad_acc, blank_form, "OK" if ok1 else "FAIL"))
    print("date parsing (informational): unparsed filing_date=%d, unparsed report_date=%d"
          % (filing.where(F.col("filing_date").isNull()).count(),
             filing.where(F.col("report_date_raw") != "").where(F.col("report_date").isNull()).count()))
    filing.groupBy("cf_status").count().orderBy("cf_status").show(truncate=False)

    # ---- fact
    ready = [(r["cik"], r["accession_number"]) for r in
             filing.where(F.col("cf_status") == "ready").select("cik", "accession_number").collect()]
    wanted = {}
    for cik, adsh in ready:
        wanted.setdefault(cik, set()).add(adsh)
    cf = spark.read.format(fmt).load(src_c).select("cik", "_json", "_source_file")
    newest = (cf.withColumn("r", F.row_number().over(
        Window.partitionBy("cik").orderBy(F.col("_source_file").desc()))).where("r = 1").drop("r"))
    bc = spark.sparkContext.broadcast(wanted)
    facts = spark.createDataFrame(newest.rdd.mapPartitions(lambda rows: expand(rows, bc.value)), FACT_SCHEMA).cache()
    n_fact = facts.count()

    have_facts = {r["accession_number"] for r in facts.select("accession_number").distinct().collect()}
    no_facts = [x for _, x in ready if x not in have_facts]
    orphan = facts.join(filing.select(F.col("accession_number").alias("a")), facts.accession_number == F.col("a"),
                        "left_anti").count()
    ok2 = not no_facts and orphan == 0
    failed |= not ok2
    print("CHECK fact_coverage: ready_filings=%d fact_rows=%d ready_without_facts=%d orphan_fact_rows=%d -> %s"
          % (len(ready), n_fact, len(no_facts), orphan, "OK" if ok2 else "FAIL"))

    dup_facts = n_fact - facts.select("cik", "taxonomy", "tag", "unit", "fact_index").distinct().count()
    bad_val = facts.where(~F.col("value_text").rlike(r"^-?\d+(\.\d+)?([eE][-+]?\d+)?$")).count()
    ok3 = dup_facts == 0 and bad_val == 0
    failed |= not ok3
    print("CHECK fact_quality: duplicate_facts=%d non_numeric_value_text=%d -> %s" % (dup_facts, bad_val,
                                                                                    "OK" if ok3 else "FAIL"))

    in_newest = {(r["cik"], r["accession_number"]) for r in facts.select("cik", "accession_number").distinct().collect()}
    missing = [p for p in ready if p not in in_newest]
    ok4 = not missing
    failed |= not ok4
    print("CHECK accession_in_newest_file: ready_filings=%d not_found_in_newest_cik_file=%d -> %s"
          % (len(ready), len(missing), "OK" if ok4 else "FAIL"))

    if not a.check_only:
        (filing.write.format(fmt).mode("overwrite").option("overwriteSchema", "true" if fmt == "delta" else "false")
         .save(out + "/filing"))
        (facts.write.format(fmt).mode("overwrite").option("overwriteSchema", "true" if fmt == "delta" else "false")
         .save(out + "/fact"))
        print("WROTE", out + "/filing", "and", out + "/fact")
    print("RESULT:", "FAIL" if failed else "ALL CHECKS PASSED")
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
