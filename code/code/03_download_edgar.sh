#!/usr/bin/env bash
# Land step for the EDGAR APIs source: the nightly bulk archives plus the ticker file.
# No Spark here. Files land unchanged in Cloud Storage with a dated name, because the SEC
# rebuilds the archives every night (about 3 a.m. Eastern).
#
#   landing/edgar/companyfacts_<YYYYMMDD>.zip      XBRL company facts, nested JSON per company
#   landing/edgar/submissions_<YYYYMMDD>.zip       filing history, tickers, former names, SIC per company
#   landing/reference/company_tickers_<YYYYMMDD>.json
#   manifest/edgar_manifest.csv                    file, source_url, bytes, sha256, fetched_at
#
# Each big file is downloaded to Cloud Shell's home disk with a resumable curl (retries and
# resumes if the connection drops), size-checked, zip-tested, hashed, uploaded, size-checked
# again, then deleted locally. Needs about 1.6 GB of free home disk at a time.
#
# Usage (Cloud Shell):
#   SEC_CONTACT_EMAIL=you@example.com bash 03_download_edgar.sh check      # headers only, downloads nothing
#   SEC_CONTACT_EMAIL=you@example.com bash 03_download_edgar.sh            # download, verify, write manifest
#   EDGAR_DATE=20261111 ...                                                # reuse a date so names match an earlier run
#
# History: the first version streamed curl straight into gcloud and both big files stopped at
# about 110 MB. This version downloads locally with resume and prints curl's error.
# SEC rules: descriptive User-Agent, at most 10 requests per second (we make a few in total).
set -uo pipefail

: "${SEC_CONTACT_EMAIL:?Set SEC_CONTACT_EMAIL. The SEC asks for a contact in the User-Agent.}"
MODE=${1:-download}
BUCKET=${BUCKET:-sec-fin-lakehouse-g5-lake}
UA="ADSP31011 Group5 Ruby Kang $SEC_CONTACT_EMAIL"
D=${EDGAR_DATE:-$(date -u +%Y%m%d)}
MAN=/tmp/edgar_manifest.csv
TMPD="$HOME/edgar_tmp"
mkdir -p "$TMPD"

NAMES=(companyfacts submissions company_tickers)
URLS=(https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip
      https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip
      https://www.sec.gov/files/company_tickers.json)
DIRS=(landing/edgar landing/edgar landing/reference)
EXTS=(zip zip json)

# Resumable download: retry up to 15 times, resuming where the last attempt stopped.
fetch() {
  local url=$1 out=$2 attempt rc
  for attempt in $(seq 1 15); do
    curl -sSfL -A "$UA" -C - --connect-timeout 30 -o "$out" "$url"
    rc=$?
    [ $rc -eq 0 ] && return 0
    echo "  curl exit code $rc on attempt $attempt ($(stat -c%s "$out" 2>/dev/null || echo 0) bytes so far), retrying..."
    [ $rc -eq 33 ] && rm -f "$out"      # server cannot resume this file: start over
    sleep 5
  done
  return 1
}

if [ "$MODE" != "check" ]; then
  gcloud storage cp "gs://$BUCKET/manifest/edgar_manifest.csv" "$MAN" 2>/dev/null \
    || echo "file,source_url,bytes,sha256,fetched_at" > "$MAN"
fi

for i in 0 1 2; do
  name=${NAMES[$i]}; url=${URLS[$i]}; dir=${DIRS[$i]}; ext=${EXTS[$i]}
  file="${name}_${D}.${ext}"
  dest="gs://$BUCKET/$dir/$file"
  tmp="$TMPD/$file"

  hdr=$(curl -sIL -A "$UA" "$url" | tr -d '\r')
  code=$(echo "$hdr" | awk '/^HTTP/{c=$2} END{print c}')
  size=$(echo "$hdr" | awk 'tolower($1)=="content-length:"{v=$2} END{print v}')
  echo "$name: HTTP $code, size ${size:-unknown} bytes ($(awk -v s="${size:-0}" 'BEGIN{printf "%.2f", s/2^30}') GiB)"

  [ "$MODE" = "check" ] && { sleep 1; continue; }
  [ "$code" = "200" ] || { echo "FAILED $name (HTTP $code), skipping"; continue; }
  grep -q "^$file," "$MAN" && { echo "have $file"; continue; }

  if [ -n "$size" ]; then
    avail=$(df --output=avail -B1 "$HOME" | tail -1)
    if [ "$avail" -lt $((size + size / 10)) ]; then
      echo "FAILED $name: not enough free disk in $HOME (have $avail bytes, need about $size). Free space and rerun."; continue
    fi
  fi

  # A file with this name that is not in the manifest is a leftover partial upload: remove it.
  gcloud storage rm -q "$dest" 2>/dev/null || true

  echo "downloading $name (resumable; this can take 10+ minutes)..."
  if ! fetch "$url" "$tmp"; then
    echo "FAILED $name: download did not finish. Rerun the script and it will resume."; continue
  fi

  bytes=$(stat -c%s "$tmp")
  if [ -n "$size" ] && [ "$bytes" != "$size" ]; then
    echo "FAILED $name: expected $size bytes, got $bytes. Removing the local copy; rerun to start over."; rm -f "$tmp"; continue
  fi
  if [ "$ext" = "zip" ] && ! unzip -tq "$tmp" >/dev/null 2>&1; then
    echo "FAILED $name: zip test failed. Removing the local copy; rerun to start over."; rm -f "$tmp"; continue
  fi

  sha=$(sha256sum "$tmp" | cut -d' ' -f1)
  gcloud storage cp -q "$tmp" "$dest" || { echo "FAILED $name: upload error. Rerun."; continue; }
  gbytes=$(gcloud storage objects describe "$dest" --format="value(size)")
  if [ "$gbytes" != "$bytes" ]; then
    echo "FAILED $name: stored $gbytes bytes, expected $bytes. Delete $dest and rerun."; continue
  fi

  echo "$file,$url,$bytes,$sha,$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$MAN"
  gcloud storage cp -q "$MAN" "gs://$BUCKET/manifest/edgar_manifest.csv"
  rm -f "$tmp"
  echo "done $file ($bytes bytes)"
  sleep 1
done

[ "$MODE" = "check" ] || { echo; cat "$MAN"; gcloud storage ls -l "gs://$BUCKET/landing/edgar/" "gs://$BUCKET/landing/reference/"; }
