#!/usr/bin/env bash
# Deploy the Streamlit dashboard to Cloud Run (service sec-dashboard, us-central1). Bash twin of deploy_dashboard.ps1
# (Cloud Shell or any machine with gcloud). Run from the repository root:
#   bash code/deploy_dashboard.sh            # UChicago accounts only, through Identity-Aware Proxy (IAP)
#   bash code/deploy_dashboard.sh --public   # anyone with the link, no sign-in (not what the group chose)
# See deploy_dashboard.ps1 for what each step does.
set -euo pipefail
PROJECT="${PROJECT_ID:-sec-fin-lakehouse-g5}"
BUCKET="${BUCKET:-sec-fin-lakehouse-g5-lake}"
REGION=us-central1
SERVICE=sec-dashboard
SA="sec-dashboard@${PROJECT}.iam.gserviceaccount.com"
AUTH=(--no-allow-unauthenticated --iap)
[ "${1:-}" = "--public" ] && AUTH=(--allow-unauthenticated --no-iap)
REPO="$(cd "$(dirname "$0")/.." && pwd)"

STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT
mkdir -p "$STAGE/app/data" "$STAGE/docs" "$STAGE/.streamlit"
cp "$REPO"/app/*.py "$REPO/app/requirements.txt" "$STAGE/app/"
cp -r "$REPO/app/views" "$REPO/app/deploy" "$STAGE/app/"
cp "$REPO/app/deploy/Dockerfile" "$STAGE/Dockerfile"
cp "$REPO"/docs/pilot_handcheck_*.csv "$STAGE/docs/"
cp "$REPO/.streamlit/config.toml" "$STAGE/.streamlit/"
find "$STAGE" -name __pycache__ -type d -prune -exec rm -rf {} +
printf '__pycache__/\n*.pyc\n.gcloudignore\n' > "$STAGE/.gcloudignore"
gcloud storage cp -r "gs://${BUCKET}/lakehouse/serving/app_v1" "$STAGE/app/data/"
find "$STAGE/app/data" -name _SUCCESS -delete

gcloud run deploy "$SERVICE" --project="$PROJECT" --region="$REGION" --source="$STAGE" --service-account="$SA" "${AUTH[@]}" \
  --memory=2Gi --cpu=1 --min-instances=0 --max-instances=2 --concurrency=20 --timeout=3600 \
  --session-affinity --cpu-boost --set-env-vars="SEC_DATA_BUCKET=${BUCKET}" --quiet
gcloud run services describe "$SERVICE" --project="$PROJECT" --region="$REGION" --format='value(status.url)'
