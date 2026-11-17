#!/usr/bin/env bash
# Phase 1 of the live 10-K / 10-Q poller: look at the real feed format. Read-only, creates no cloud resources.
#
# Fetches two public SEC feeds to /tmp and prints the HTTP status, the start of each file, how many entries
# it holds and which form types appear. Nothing is written to the bucket. Nothing is uploaded.
#
# Run in Cloud Shell:
#   export SEC_CONTACT_EMAIL=<your email>      # the SEC asks for a contact in the User-Agent; never printed
#   bash 05_check_live_feed.sh
#
# Done when: both feeds print "HTTP 200" and readable XML entries (title, link, form type).
# Feed 2 (usgaap.rss.xml) is a guess at the address. A 404 there is not a failure: report it and we find the right one.
# SEC rules: descriptive User-Agent, at most 10 requests per second (this makes 2).
# Status: written 2026-11-17, NOT yet run.
set -u
: "${SEC_CONTACT_EMAIL:?Set SEC_CONTACT_EMAIL first: export SEC_CONTACT_EMAIL=<your email>}"
UA="ADSP31011-Group5 ${SEC_CONTACT_EMAIL}"

show() {  # name, url, file
  echo "=== $1 ==="
  curl -sS -A "$UA" -o "$3" -w "HTTP %{http_code}  %{content_type}  %{size_download} bytes\n" "$2" || echo "curl failed"
  echo "--- first 2500 characters ---"
  head -c 2500 "$3"; echo
}

show "FEED 1: latest filings, form 10-Q (Atom)" \
  "https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&type=10-Q&count=40&output=atom" /tmp/feed1.xml
echo "--- feed 1: entries and form types (category term) ---"
echo "entries: $(grep -c '<entry>' /tmp/feed1.xml)"
grep -o 'term="[^"]*"' /tmp/feed1.xml | sort | uniq -c | sort -rn | head

sleep 2
show "FEED 2: XBRL US-GAAP structured-data feed (RSS)" \
  "https://www.sec.gov/Archives/edgar/usgaap.rss.xml" /tmp/feed2.xml
echo "--- feed 2: items and form types ---"
echo "items: $(grep -c '<item>' /tmp/feed2.xml)"
grep -o '<edgar:formType>[^<]*' /tmp/feed2.xml | sed 's/<edgar:formType>//' | sort | uniq -c | sort -rn | head

echo
echo "Files kept in /tmp/feed1.xml and /tmp/feed2.xml. Paste this whole output back."
