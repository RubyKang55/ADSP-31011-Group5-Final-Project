#!/usr/bin/env bash
# Dataproc Serverless has no internet (only Private Google Access), so it cannot
# download Delta Lake from Maven. Download the jars here once and keep them in the bucket.
set -euo pipefail
BUCKET=${BUCKET:-sec-fin-lakehouse-g5-lake}
DELTA=3.2.1        # matches Spark 3.5 (Dataproc Serverless runtime 2.3). Change both together.

cd /tmp
curl -sLO "https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/$DELTA/delta-spark_2.12-$DELTA.jar"
curl -sLO "https://repo1.maven.org/maven2/io/delta/delta-storage/$DELTA/delta-storage-$DELTA.jar"
gcloud storage cp delta-*.jar "gs://$BUCKET/jars/"
gcloud storage ls "gs://$BUCKET/jars/"
