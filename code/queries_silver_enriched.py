"""Read-only showcase Q9: Silver Enriched quarterly value quality by metric and method.
Reads an existing Delta table in GCS. Does not write lakehouse tables.
The team's Dataproc submission wrapper may upload this script to GCS and
Dataproc itself may create staging/log objects and incur compute charges.
"""
import argparse
from pyspark.sql import SparkSession

DEFAULT_BUCKET = "sec-fin-lakehouse-g5-lake"

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", default=DEFAULT_BUCKET)
    args, unknown = parser.parse_known_args()
    if unknown:
        raise ValueError(f"Unexpected arguments: {unknown}")

    path = (f"gs://{args.bucket}/lakehouse/silver_enriched/"
            "final_silver_enriched_v1")
    spark = SparkSession.builder.appName("queries_silver_enriched_readonly").getOrCreate()
    print(f"READ-ONLY DELTA SOURCE: {path}", flush=True)
    src = spark.read.format("delta").load(path)
    src.createOrReplaceTempView("silver_enriched_quality_src")

    result = spark.sql("""
        SELECT
            metric,
            selected_calculation_method,
            COUNT(*) AS total_candidates,
            COUNT_IF(metric_value IS NOT NULL) AS publishable_values,
            COUNT_IF(metric_value IS NULL) AS withheld_values,
            ROUND(100.0 * COUNT_IF(metric_value IS NULL) / COUNT(*), 2) AS pct_withheld,
            COUNT_IF(silver_quality_status LIKE 'provisional_%') AS provisional_values,
            COUNT(DISTINCT cik_normalized) AS companies
        FROM silver_enriched_quality_src
        GROUP BY metric, selected_calculation_method
        ORDER BY pct_withheld DESC, total_candidates DESC
    """)
    print("\n=== Q9 RESULTS: Quality by metric and calculation method ===", flush=True)
    result.show(100, truncate=False)

    overall = spark.sql("""
        SELECT COUNT(*) AS total_rows,
               COUNT_IF(metric_value IS NOT NULL) AS publishable_rows,
               COUNT_IF(metric_value IS NULL) AS withheld_rows,
               ROUND(100.0 * COUNT_IF(metric_value IS NULL) / COUNT(*), 2) AS pct_withheld
        FROM silver_enriched_quality_src
    """)
    print("\n=== OVERALL VALIDATION (historical v1 expected: 2368173 / 2064441 / 303732) ===", flush=True)
    overall.show(truncate=False)
    actual = overall.first()
    expected = (2368173, 2064441, 303732)
    observed = (actual['total_rows'], actual['publishable_rows'], actual['withheld_rows'])
    print(f"CHECKPOINT_MATCH={observed == expected}; observed={observed}; expected={expected}", flush=True)
    spark.stop()

if __name__ == "__main__":
    main()
