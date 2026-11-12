#!/usr/bin/env bash
# One-time Google Cloud setup for the SEC Financial Health pipeline.
# Already run once for project sec-fin-lakehouse-g5. Run it in Cloud Shell (bash).
# Mostly safe to rerun, except the budget at the bottom, which creates a duplicate.
set -uo pipefail

export PROJECT_ID=${PROJECT_ID:-sec-fin-lakehouse-g5}
export BUCKET=${BUCKET:-sec-fin-lakehouse-g5-lake}
export REGION=us-central1
export ZONE=us-central1-a
BILLING_ACCOUNT=${BILLING_ACCOUNT:-$(gcloud billing accounts list --filter=open=true --format="value(name)" | head -n1)}
SA=sec-fin-spark@$PROJECT_ID.iam.gserviceaccount.com

echo "Project: $PROJECT_ID  Bucket: $BUCKET  Billing: $BILLING_ACCOUNT"

# 1. Project and billing
gcloud projects create "$PROJECT_ID" --name="SEC Fin Lakehouse" || true
gcloud billing projects link "$PROJECT_ID" --billing-account="$BILLING_ACCOUNT"
gcloud config set project "$PROJECT_ID"
gcloud config set compute/region $REGION
gcloud config set compute/zone $ZONE

# 2. APIs
gcloud services enable storage.googleapis.com iam.googleapis.com compute.googleapis.com \
  secretmanager.googleapis.com dataproc.googleapis.com billingbudgets.googleapis.com

# 3. Dataproc Serverless needs Private Google Access on the subnet (no internet needed)
gcloud compute networks subnets update default --region=$REGION --enable-private-ip-google-access

# 4. Regional bucket (NOT multi-region)
gcloud storage buckets describe "gs://$BUCKET" >/dev/null 2>&1 || \
  gcloud storage buckets create "gs://$BUCKET" --location=$REGION --uniform-bucket-level-access

# 5. One service account for Spark, scoped to this bucket. No JSON keys.
gcloud iam service-accounts describe "$SA" >/dev/null 2>&1 || \
  gcloud iam service-accounts create sec-fin-spark --display-name="SEC Fin Spark"
gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" \
  --member="serviceAccount:$SA" --role=roles/storage.objectAdmin
gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:$SA" --role=roles/dataproc.worker

# 6. Folder layout (Cloud Storage has no empty folders, so add placeholders)
touch /tmp/.keep
for p in landing/fsds landing/edgar landing/reference landing/augment manifest lakehouse code jars eda; do
  gcloud storage cp -q /tmp/.keep "gs://$BUCKET/$p/.keep"
done

# 7. Verify
gcloud storage buckets describe "gs://$BUCKET" --format="value(location)"   # expect US-CENTRAL1
gcloud storage ls "gs://$BUCKET/"

# 8. Budget alert, $10 (warns only, does not stop spending). RUN ONCE.
# gcloud billing budgets create --billing-account="$BILLING_ACCOUNT" \
#   --display-name="sec-fin cap" --budget-amount=10USD \
#   --threshold-rule=percent=0.5 --threshold-rule=percent=1.0
