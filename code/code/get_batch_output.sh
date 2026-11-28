#!/usr/bin/env bash
# Print the saved driver output of a finished Dataproc batch (use when Cloud Shell scrollback is lost).
# Usage:  bash get_batch_output.sh <BATCH_ID> [grep-pattern]
#   bash get_batch_output.sh c6c3d34bd4dd4f2c9096461f66977626 "^TABLE|^RESULT"
set -euo pipefail
BATCH_ID=${1:?usage: get_batch_output.sh <BATCH_ID> [grep-pattern]}
PATTERN=${2:-.}
URI=$(gcloud dataproc batches describe "$BATCH_ID" --region=us-central1 --format="value(runtimeInfo.outputUri)")
gcloud storage cat "${URI}*" | grep -E "$PATTERN"
