#!/usr/bin/env bash
# Upload a PySpark script to the bucket and run it on Dataproc Serverless (open-source Spark, us-central1).
#
# Usage:  bash submit_batch.sh bronze_fsds.py --quarters=2009q2,2016q3,2026q3     # pilot
#         bash submit_batch.sh bronze_fsds.py --quarters=all                      # full load
#         bash submit_batch.sh eda_bronze.py                                      # EDA on Bronze
# Everything after the script name is passed to the script (--bucket is added for you).
set -euo pipefail
PROJECT_ID=${PROJECT_ID:-sec-fin-lakehouse-g5}
BUCKET=${BUCKET:-sec-fin-lakehouse-g5-lake}
SCRIPT=${1:?usage: submit_batch.sh <script.py> [script args]}
shift

gcloud storage cp "$(dirname "$0")/$SCRIPT" "gs://$BUCKET/code/$SCRIPT"

gcloud dataproc batches submit pyspark "gs://$BUCKET/code/$SCRIPT" \
  --region=us-central1 --version=2.3 --subnet=default \
  --service-account="sec-fin-spark@$PROJECT_ID.iam.gserviceaccount.com" \
  --jars="gs://$BUCKET/jars/delta-spark_2.12-3.2.1.jar,gs://$BUCKET/jars/delta-storage-3.2.1.jar" \
  --properties=spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension,spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  -- --bucket="$BUCKET" "$@"
