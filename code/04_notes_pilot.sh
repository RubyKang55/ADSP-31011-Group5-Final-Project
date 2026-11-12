#!/usr/bin/env bash
# Pilot for the optional SEC Financial Statement and Notes data sets (option B in the professor's feedback).
# Three modes, run in this order. Nothing is assumed: probe checks the URLs, download lands 3 files,
# peek shows what is inside so the Bronze job can be written from facts.
#
#   SEC_CONTACT_EMAIL=you@example.com bash 04_notes_pilot.sh probe      # HEAD requests only, downloads nothing
#   SEC_CONTACT_EMAIL=you@example.com bash 04_notes_pilot.sh download   # land the 3 pilot files + manifest
#   SEC_CONTACT_EMAIL=you@example.com bash 04_notes_pilot.sh peek [file_notes.zip]   # list members, headers, field counts
#   SEC_CONTACT_EMAIL=you@example.com bash 04_notes_pilot.sh all        # land all 80 files (about 26.9 GB, resumable, skips files in the manifest)
#
# Pilot files (sizes are from the SEC page, 2026-11-11): the tiny 2009 Q4, the biggest quarter 2021 Q1,
# and the most recent monthly file 2026 10. The URL folder and file names were confirmed by probe on
# 2026-11-12: each file's size matches the SEC page (whose "MB" is MiB).
# History: the folders "financial-statement-and-notes-data-sets" and "financial-statement-and-notes" both
# returned HTTP 404. The real link copied from the SEC page is
#   https://www.sec.gov/files/dera/data/financial-statement-notes-data-sets/2009q4_notes.zip
# so quarterly files are <yyyy>q<n>_notes.zip. The monthly link, also copied from the page, is
#   https://www.sec.gov/files/dera/data/financial-statement-notes-data-sets/2026_10_notes.zip
# (monthly files are <yyyy>_<mm>_notes.zip). 2021q1_notes.zip follows the quarterly pattern.
#
#   landing/notes/<file>                 raw zips, unchanged
#   manifest/notes_manifest.csv          file, source_url, bytes, sha256, fetched_at
set -uo pipefail

: "${SEC_CONTACT_EMAIL:?Set SEC_CONTACT_EMAIL. The SEC asks for a contact in the User-Agent.}"
MODE=${1:?usage: 04_notes_pilot.sh probe|download|peek [file]}
BUCKET=${BUCKET:-sec-fin-lakehouse-g5-lake}
UA="ADSP31011 Group5 Ruby Kang $SEC_CONTACT_EMAIL"
BASES=(https://www.sec.gov/files/dera/data/financial-statement-notes-data-sets)   # confirmed from the SEC page link for 2009q4
MAN=/tmp/notes_manifest.csv
TMPD="$HOME/notes_tmp"
mkdir -p "$TMPD"

# file | size listed on the SEC page. The page's "MB" is MiB (bytes / 1048576): 14,774,212 B = 14.09.
PILOT=("2009q4_notes.zip|14.09" "2021q1_notes.zip|810.44" "2026_10_notes.zip|87.47")

head_info() {   # prints: <http code> <content-length>
  local hdr
  hdr=$(curl -sIL -A "$UA" "$1" | tr -d '\r')
  echo "$(echo "$hdr" | awk '/^HTTP/{c=$2} END{print c}') $(echo "$hdr" | awk 'tolower($1)=="content-length:"{v=$2} END{print v}')"
}

size_ok() {     # size_ok <bytes> <expected MB>: within 3 percent of the SEC page figure
  awk -v b="$1" -v e="$2" 'BEGIN{m=b/1048576; d=(m-e)/e; if (d<0) d=-d; exit !(d<=0.03)}'
}

find_url() {    # find_url <file> <expected MB>: prints the first candidate URL that returns 200 with a matching size
  local f=$1 exp=$2 b code size
  for b in "${BASES[@]}"; do
    read -r code size <<<"$(head_info "$b/$f")"
    if [ "$code" = "200" ] && [ -n "$size" ] && size_ok "$size" "$exp"; then echo "$b/$f"; return 0; fi
    sleep 1
  done
  return 1
}

fetch() {       # resumable download, 15 attempts
  local url=$1 out=$2 attempt rc
  for attempt in $(seq 1 15); do
    curl -sSfL -A "$UA" -C - --connect-timeout 30 -o "$out" "$url"
    rc=$?
    [ $rc -eq 0 ] && return 0
    echo "  curl exit code $rc on attempt $attempt ($(stat -c%s "$out" 2>/dev/null || echo 0) bytes so far), retrying..."
    [ $rc -eq 33 ] && rm -f "$out"
    sleep 5
  done
  return 1
}

case "$MODE" in
probe)
  for item in "${PILOT[@]}"; do
    f=${item%%|*}; exp=${item##*|}
    for b in "${BASES[@]}"; do
      url="$b/$f"
      read -r code size <<<"$(head_info "$url")"
      mb=$(awk -v s="${size:-0}" 'BEGIN{printf "%.2f", s/1048576}')
      verdict="no match"
      [ "$code" = "200" ] && [ -n "$size" ] && size_ok "$size" "$exp" && verdict="MATCHES THE SEC PAGE"
      echo "$url: HTTP $code, ${size:-unknown} bytes (${mb} MiB), SEC page says $exp -> $verdict"
      sleep 1
    done
  done
  ;;

download)
  gcloud storage cp "gs://$BUCKET/manifest/notes_manifest.csv" "$MAN" 2>/dev/null \
    || echo "file,source_url,bytes,sha256,fetched_at" > "$MAN"
  for item in "${PILOT[@]}"; do
    f=${item%%|*}; exp=${item##*|}; tmp="$TMPD/$f"; dest="gs://$BUCKET/landing/notes/$f"
    grep -q "^$f," "$MAN" && { echo "have $f"; continue; }
    url=$(find_url "$f" "$exp") || { echo "FAILED $f: no candidate URL returned 200 with the size the SEC page lists ($exp MB). Run probe, or copy the real link from the SEC page."; continue; }
    read -r code size <<<"$(head_info "$url")"
    echo "$f: $url, HTTP $code, $size bytes"
    avail=$(df --output=avail -B1 "$HOME" | tail -1)
    [ -n "$size" ] && [ "$avail" -lt $((size + size / 10)) ] && { echo "FAILED $f: not enough free disk."; continue; }
    gcloud storage rm -q "$dest" 2>/dev/null || true
    echo "downloading $f (resumable)..."
    fetch "$url" "$tmp" || { echo "FAILED $f: download did not finish. Rerun to resume."; continue; }
    bytes=$(stat -c%s "$tmp")
    [ -n "$size" ] && [ "$bytes" != "$size" ] && { echo "FAILED $f: expected $size bytes, got $bytes."; rm -f "$tmp"; continue; }
    unzip -tq "$tmp" >/dev/null 2>&1 || { echo "FAILED $f: zip test failed."; rm -f "$tmp"; continue; }
    sha=$(sha256sum "$tmp" | cut -d' ' -f1)
    gcloud storage cp -q "$tmp" "$dest" || { echo "FAILED $f: upload error."; continue; }
    gbytes=$(gcloud storage objects describe "$dest" --format="value(size)")
    [ "$gbytes" != "$bytes" ] && { echo "FAILED $f: stored $gbytes bytes, expected $bytes."; continue; }
    echo "$f,$url,$bytes,$sha,$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$MAN"
    gcloud storage cp -q "$MAN" "gs://$BUCKET/manifest/notes_manifest.csv"
    rm -f "$tmp"
    echo "done $f ($bytes bytes)"
    sleep 1
  done
  echo; cat "$MAN"; gcloud storage ls -l "gs://$BUCKET/landing/notes/"
  ;;

all)
  # All 80 files listed on the SEC page (2026-11-11): 67 quarterly 2009q1..2025q3 and 13 monthly 2025_10..2026_10.
  # No size from the page per file, so the check is the HEAD content-length: size equal, zip test, upload size equal.
  # Files already in the manifest are skipped, so rerun after any interruption and it resumes.
  NAMES=()
  for y in $(seq 2009 2025); do for q in 1 2 3 4; do
    [ "$y" = 2025 ] && [ "$q" -gt 3 ] && continue
    NAMES+=("${y}q${q}_notes.zip")
  done; done
  for ym in 2025_10 2025_11 2025_12 2026_01 2026_02 2026_03 2026_04 2026_05 2026_06 2026_07 2026_08 2026_09 2026_10; do
    NAMES+=("${ym}_notes.zip")
  done
  echo "${#NAMES[@]} files expected"
  gcloud storage cp "gs://$BUCKET/manifest/notes_manifest.csv" "$MAN" 2>/dev/null \
    || echo "file,source_url,bytes,sha256,fetched_at" > "$MAN"
  missing=(); failed=(); n=0
  for f in "${NAMES[@]}"; do
    n=$((n+1)); url="${BASES[0]}/$f"; tmp="$TMPD/$f"; dest="gs://$BUCKET/landing/notes/$f"
    grep -q "^$f," "$MAN" && { echo "[$n/${#NAMES[@]}] have $f"; continue; }
    read -r code size <<<"$(head_info "$url")"
    if [ "$code" != "200" ] || [ -z "$size" ]; then echo "[$n/${#NAMES[@]}] $f: HTTP $code, not available"; missing+=("$f"); sleep 1; continue; fi
    avail=$(df --output=avail -B1 "$HOME" | tail -1)
    [ "$avail" -lt $((size + size / 10)) ] && { echo "FAILED $f: not enough free disk."; failed+=("$f"); continue; }
    gcloud storage rm -q "$dest" 2>/dev/null || true
    echo "[$n/${#NAMES[@]}] downloading $f ($size bytes)..."
    fetch "$url" "$tmp" || { echo "FAILED $f: download did not finish."; failed+=("$f"); continue; }
    bytes=$(stat -c%s "$tmp")
    [ "$bytes" != "$size" ] && { echo "FAILED $f: expected $size bytes, got $bytes."; rm -f "$tmp"; failed+=("$f"); continue; }
    unzip -tq "$tmp" >/dev/null 2>&1 || { echo "FAILED $f: zip test failed."; rm -f "$tmp"; failed+=("$f"); continue; }
    sha=$(sha256sum "$tmp" | cut -d' ' -f1)
    gcloud storage cp -q "$tmp" "$dest" 2>/dev/null || { echo "FAILED $f: upload error."; failed+=("$f"); continue; }
    gbytes=$(gcloud storage objects describe "$dest" --format="value(size)")
    [ "$gbytes" != "$bytes" ] && { echo "FAILED $f: stored $gbytes bytes, expected $bytes."; failed+=("$f"); continue; }
    echo "$f,$url,$bytes,$sha,$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$MAN"
    gcloud storage cp -q "$MAN" "gs://$BUCKET/manifest/notes_manifest.csv"
    rm -f "$tmp"
    echo "[$n/${#NAMES[@]}] done $f"
    sleep 1
  done
  echo; echo "in manifest: $(($(wc -l < "$MAN") - 1)) of ${#NAMES[@]}"
  echo "not available (HTTP not 200): ${missing[*]:-none}"
  echo "failed (rerun to retry): ${failed[*]:-none}"
  gcloud storage du --summarize --readable-sizes "gs://$BUCKET/landing/notes/"
  ;;

peek)
  f=${2:-2009q4_notes.zip}
  tmp="$TMPD/$f"
  gcloud storage cp -q "gs://$BUCKET/landing/notes/$f" "$tmp" || { echo "cannot copy $f from the bucket"; exit 1; }
  echo "=== members of $f ==="
  unzip -l "$tmp"
  for m in $(unzip -Z1 "$tmp" | grep -Ei '\.(tsv|txt)$'); do
    echo; echo "=== $m ==="
    unzip -p "$tmp" "$m" | awk -F'\t' '
      NR==1 {w=NF; print "  header: " substr($0,1,400); print "  header fields: " w}
      NR==2 {print "  row 2: " substr($0,1,400)}
      NR>1 && NF!=w {bad++}
      END {print "  lines (including header): " NR; print "  lines with a different field count: " bad+0}'
    echo "  lines containing a double quote: $(unzip -p "$tmp" "$m" | grep -c '"')"
  done
  rm -f "$tmp"
  ;;

*) echo "usage: 04_notes_pilot.sh probe|download|all|peek [file]"; exit 1 ;;
esac
