#!/usr/bin/env bash
# Land step: download every SEC Financial Statement Data Sets quarterly ZIP into
# gs://$BUCKET/landing/fsds/ and record each in gs://$BUCKET/manifest/fsds_manifest.csv.
# No Spark here: this is the "Land" box in the professor's architecture.
#
# Usage (Cloud Shell):  SEC_CONTACT_EMAIL=you@example.com bash 01_download_fsds.sh
# Safe to rerun: quarters already in the manifest are skipped.
# Result on 2026-11-11: 71 files, 5.32 GiB (5.71 GB), manifest 71 rows.
set -uo pipefail

: "${SEC_CONTACT_EMAIL:?Set SEC_CONTACT_EMAIL. The SEC asks for a contact in the User-Agent.}"
BUCKET=${BUCKET:-sec-fin-lakehouse-g5-lake}
UA="ADSP31011 Group5 Ruby Kang $SEC_CONTACT_EMAIL"
BASE=https://www.sec.gov/files/dera/data/financial-statement-data-sets
MAN=/tmp/fsds_manifest.csv

gcloud storage cp "gs://$BUCKET/manifest/fsds_manifest.csv" "$MAN" 2>/dev/null \
  || echo "file,source_url,bytes,sha256,fetched_at" > "$MAN"

for y in $(seq 2009 2026); do for q in 1 2 3 4; do
  Q=${y}q${q}
  [ "$y" -eq 2026 ] && [ "$q" -gt 3 ] && continue        # latest published: 2026 Q3
  grep -q "^$Q.zip," "$MAN" && { echo "have $Q"; continue; }

  URL=$BASE/$Q.zip
  code=$(curl -s -A "$UA" -o "/tmp/$Q.zip" -w "%{http_code}" "$URL")
  if [ "$code" != "200" ] || ! unzip -tq "/tmp/$Q.zip" >/dev/null 2>&1; then
    echo "FAILED $Q (http $code)"; rm -f "/tmp/$Q.zip"; sleep 2; continue
  fi

  bytes=$(stat -c%s "/tmp/$Q.zip")
  sha=$(sha256sum "/tmp/$Q.zip" | cut -d' ' -f1)
  gcloud storage cp -q "/tmp/$Q.zip" "gs://$BUCKET/landing/fsds/$Q.zip"
  echo "$Q.zip,$URL,$bytes,$sha,$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$MAN"
  gcloud storage cp -q "$MAN" "gs://$BUCKET/manifest/fsds_manifest.csv"
  rm -f "/tmp/$Q.zip"
  echo "done $Q ($bytes bytes)"
  sleep 1        # about 1 request per second, far below the SEC limit of 10 per second
done; done

echo "files in manifest: $(($(wc -l < "$MAN")-1))"        # expect 71
gcloud storage du --summarize --readable-sizes "gs://$BUCKET/landing/fsds/"
