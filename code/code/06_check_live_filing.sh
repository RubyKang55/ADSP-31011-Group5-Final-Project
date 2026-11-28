#!/usr/bin/env bash
# Phase 1b of the live 10-K / 10-Q poller: what can we fetch for one new filing? Read-only, nothing is written to the bucket.
#
# From the XBRL feed it takes the NEWEST and the OLDEST 10-Q in the feed's latest 200 items and, for each one:
#   1. downloads that filing's -xbrl.zip and lists what is inside (size and file names)
#   2. asks the SEC companyfacts API for that company and checks if the new filing's accession number is already in it
# The newest vs oldest comparison shows how long the companyfacts API lags behind a filing.
#
# Run in Cloud Shell (after 05_check_live_feed.sh worked):
#   export SEC_CONTACT_EMAIL=<your email>      # used only in the User-Agent, never printed
#   bash 06_check_live_filing.sh
#
# Done when: for both filings it prints the zip contents and a line "companyfacts: HTTP 200 ... accession found: yes/no".
# Needs: curl, python3, unzip (all in Cloud Shell). Makes about 6 requests in total, well under the SEC's 10 per second.
# Status: written 2026-11-17, NOT yet run.
set -u
: "${SEC_CONTACT_EMAIL:?Set SEC_CONTACT_EMAIL first: export SEC_CONTACT_EMAIL=<your email>}"
UA="ADSP31011-Group5 ${SEC_CONTACT_EMAIL}"
WORK=/tmp/livecheck; rm -rf "$WORK"; mkdir -p "$WORK"

echo "== fetching the XBRL feed =="
curl -sS -A "$UA" -o "$WORK/feed2.xml" -w "HTTP %{http_code}  %{size_download} bytes\n" "https://www.sec.gov/Archives/edgar/usgaap.rss.xml" || exit 1

# Pick the newest and oldest 10-Q (items are listed newest first). Writes one line per pick:
# label|accession|cik10|form|filed|period|sic|fiscal_year_end|zip_url
python3 - "$WORK/feed2.xml" > "$WORK/picks.txt" <<'PY'
import sys, collections
import xml.etree.ElementTree as ET
E = "{https://www.sec.gov/Archives/edgar}"
items = ET.parse(sys.argv[1]).getroot().findall("./channel/item")
rows = []
for it in items:
    x = it.find(E + "xbrlFiling")
    if x is None:
        continue
    g = lambda t: (x.findtext(E + t) or "").strip()
    enc = it.find("enclosure")
    rows.append((g("formType"), g("accessionNumber"), g("cikNumber"), g("filingDate"), g("period"),
                 g("assignedSic"), g("fiscalYearEnd"), g("acceptanceDatetime"), enc.get("url") if enc is not None else ""))
forms = collections.Counter(r[0] for r in rows)
sys.stderr.write("items with xbrlFiling: %d; forms: %s\n" % (len(rows), dict(forms.most_common(6))))
q = [r for r in rows if r[0] == "10-Q"]
if not q:
    sys.stderr.write("no 10-Q in this feed window\n"); sys.exit(0)
for label, r in (("newest", q[0]), ("oldest", q[-1])):
    print("|".join([label, r[1], r[2], r[0], r[3], r[4], r[5], r[6], r[8]]))
    sys.stderr.write("%s 10-Q accepted %s\n" % (label, r[7]))
PY
[ -s "$WORK/picks.txt" ] || { echo "no 10-Q picked, stopping"; exit 1; }

while IFS='|' read -r LABEL ACC CIK FORM FILED PERIOD SIC FYE ZIPURL; do
  echo; echo "=================== $LABEL 10-Q: accession $ACC ==================="
  echo "cik=$CIK form=$FORM filed=$FILED period=$PERIOD sic=$SIC fiscal_year_end=$FYE"
  echo "--- 1. the filing's XBRL zip ---"
  sleep 1
  curl -sS -A "$UA" -L -o "$WORK/$ACC.zip" -w "HTTP %{http_code}  %{size_download} bytes\n" "$ZIPURL" || echo "curl failed"
  unzip -l "$WORK/$ACC.zip" 2>&1 | head -20
  echo "--- 2. companyfacts API for this company ---"
  sleep 1
  curl -sS -A "$UA" -o "$WORK/cf_$CIK.json" -w "companyfacts: HTTP %{http_code}  %{size_download} bytes\n" \
    "https://data.sec.gov/api/xbrl/companyfacts/CIK${CIK}.json" || echo "curl failed"
  N=$(grep -o "\"accn\":\"$ACC\"" "$WORK/cf_$CIK.json" 2>/dev/null | wc -l)
  if [ "$N" -gt 0 ]; then echo "accession found: yes ($N facts)"; else echo "accession found: no"; fi
done < "$WORK/picks.txt"

echo; echo "Files kept in $WORK. Paste this whole output back."
