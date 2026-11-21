"""One-off backfill of the filings missing between the history and the start of live polling.

Why: the history in Gain's Submissions Silver ends with filings of 2026-11-10 (snapshot fetched 2026-11-11), and live polling
only has filings since 2026-11-16 (the SEC feed holds only the latest 200). Filings of 2026-11-11, 12 and 13 are in neither, so
a company that filed then may miss one of its "latest 3" filings in silver/edgar/recent_filing.

What it does: reads the SEC's daily index for each weekday in a date range (form.YYYYMMDD.idx: one line per filing with form
type, company name, CIK, date and file name), keeps 10-K, 10-K/A, 10-Q, 10-Q/A, 8-K and 8-K/A, skips filings already in the live
manifest, and appends them to gs://<bucket>/manifest/live_manifest.csv in the SAME format as the poller:
  10-K / 10-Q (and /A): cf_status = seeded (listed only: no zip, no numbers, like the filings seen at the first poller run)
  8-K / 8-K/A:          cf_status = not_applicable, with the description built from the filing page's "Items" line
                        (one page request each, same parser as the poller)
company_name is left empty on purpose: the daily index writes names in upper case, and recent_filing takes the name from the raw
submissions JSON instead. After it ran, the normal chain picks the rows up (bronze_live, silver_live, silver_recent_filing).
Differences from the live poller: it also lists filings without XBRL (like the history does), and it has no period, acceptance
time, SIC or fiscal year end (those columns stay empty).

Safety: dry run by default (prints counts and a few parsed rows, requests only the index files, writes nothing). With --apply it
refuses to run Mon-Fri 4:45 AM-9:15 PM Chicago time (the poller rewrites the same manifest file; no lock with the gcloud store)
unless you add --force. SEC rules as in the poller: User-Agent with the contact from SEC_CONTACT_EMAIL, about 4 requests per
second, stop at 403 or a second 429 (progress is saved first, and a rerun continues because known filings are skipped).

Usage (Cloud Shell, in the folder that has live_poller.py, i.e. ~/poller):
  export SEC_CONTACT_EMAIL=<your email>
  python3 backfill_gap.py --bucket sec-fin-lakehouse-g5-lake                  # dry run
  python3 backfill_gap.py --bucket sec-fin-lakehouse-g5-lake --apply          # write the rows
Defaults: --from 2026-11-11 --to 2026-11-13.

Status: run on 2026-11-21 (dry run, then --apply): 1,856 rows added for 11-12 and 11-13 (11-11 was a holiday with no index),
manifest 516 -> 2,372 rows, no page missing. Note:
the first dry run got HTTP 403 for the 2026-11-11 index (Veterans Day, probably a missing file; the SEC answers 403 for some
missing files). The script now checks the SEC feed after such a 403 and skips the day only if the feed still answers.
The daily index layout (fixed-width lines ending in CIK, date, file name) is from memory and is parsed from the right of each
line; check the dry run's sample rows before using --apply.
"""
import argparse
import os
import re
import sys
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from live_poller import (FEED_URL, FIN_FORMS, EVENT_FORMS, FORMS, Blocked, Http, Store, describe, index_url, iso,  # noqa: E402
                         load_manifest, parse_items, save_manifest)

LINE_END = re.compile(r"(\d{1,10})\s+(\d{8})\s+(edgar/\S+)\s*$")


def idx_url(d):
    return "https://www.sec.gov/Archives/edgar/daily-index/%d/QTR%d/form.%s.idx" % (d.year, (d.month - 1) // 3 + 1, d.strftime("%Y%m%d"))


def parse_index(text):
    """Filings of one daily index: dicts with adsh, cik, form, filing_date, name. Only the six wanted forms. Never raises."""
    out = []
    started = False
    for line in text.splitlines():
        if line.startswith("-----"):
            started = True
            continue
        if not started or not line.strip():
            continue
        m = LINE_END.search(line)
        if not m:
            continue
        form = line.split()[0]
        if form not in FORMS:
            continue
        adsh = m.group(3).rsplit("/", 1)[-1]
        adsh = adsh[:-4] if adsh.endswith(".txt") else adsh
        if not re.fullmatch(r"\d{10}-\d{2}-\d{6}", adsh):
            continue
        out.append({"adsh": adsh, "cik": m.group(1).zfill(10), "form": form,
                    "filing_date": datetime.strptime(m.group(2), "%Y%m%d").strftime("%Y-%m-%d"),
                    "name": line[len(form):m.start()].strip()})
    return out


def get_index(http, url):
    """Daily index file, or None when it does not exist. The SEC answers 403 (not 404) for some missing files, for example on
    federal holidays, so after a 403 the SEC feed (known to work) is requested once: if it answers, the file is simply missing;
    if it is blocked too, the 403 is real and the run stops."""
    try:
        return http.get(url)
    except Blocked:
        http.get(FEED_URL)          # raises Blocked again when the SEC is really refusing us
        return None


def weekdays(a, b):
    d = a
    while d <= b:
        if d.weekday() < 5:
            yield d
        d += timedelta(days=1)


def row_for(f, now, status, description, link):
    return {"adsh": f["adsh"], "cik": f["cik"], "form": f["form"], "filing_date": f["filing_date"], "period": "", "sic": "",
            "fiscal_year_end": "", "accepted": "", "zip_url": "", "zip_gcs_path": "", "zip_bytes": "", "zip_sha256": "",
            "first_seen_utc": iso(now), "cf_status": status, "cf_gcs_path": "", "cf_ready_utc": "",
            "company_name": "", "filing_link": link, "description": description}


def run(a, http, store, now):
    mpath = "gs://%s/manifest/live_manifest.csv" % a.bucket
    rows = load_manifest(store, mpath)
    seen = {r["adsh"] for r in rows}
    cands = {}
    for d in weekdays(a.start, a.end):
        data = get_index(http, idx_url(d))
        if data is None:
            print("%s: no daily index (holiday or not published)" % d)
            continue
        found = parse_index(data.decode("utf-8", "replace"))
        for f in found:
            cands.setdefault(f["adsh"], f)
        by_form = {}
        for f in found:
            by_form[f["form"]] = by_form.get(f["form"], 0) + 1
        print("%s: %d wanted filings %s" % (d, len(found), dict(sorted(by_form.items()))))
    new = [f for f in cands.values() if f["adsh"] not in seen]
    new_fin = [f for f in new if f["form"] in FIN_FORMS]
    new_ev = sorted((f for f in new if f["form"] in EVENT_FORMS), key=lambda f: f["adsh"])
    print("%d wanted filings, %d already in the manifest, %d to add (%d 10-K/10-Q listed only, %d 8-K needing a page request); "
          "manifest has %d rows" % (len(cands), len(cands) - len(new), len(new), len(new_fin), len(new_ev), len(rows)))
    for f in new[:8]:
        print("  sample:", f["form"], f["adsh"], "cik", f["cik"], f["filing_date"], "|", f["name"][:40])
    if len(new_ev) > a.max_pages:
        print("only the first %d 8-K pages are read in this run (--max-pages); rerun for the rest" % a.max_pages)
        new_ev = new_ev[: a.max_pages]
    est = len(new_ev) * 0.3 / 60
    if not a.apply:
        print("dry run: nothing was written (about %.0f minutes of page requests with --apply)" % est)
        return {"added": 0}

    added = no_items = skipped = 0
    try:
        for f in new_fin:
            rows.append(row_for(f, now, "seeded", describe(f["form"]), index_url(f["cik"], f["adsh"])))
            added += 1
        for i, f in enumerate(new_ev, 1):
            link = index_url(f["cik"], f["adsh"])
            page = http.get(link)
            if page is None:
                skipped += 1
                print("  page not found, skipped: %s" % f["adsh"])
                continue
            items = parse_items(page)
            if not items:
                no_items += 1
            rows.append(row_for(f, now, "not_applicable", describe(f["form"], items), link))
            added += 1
            if i % 100 == 0:
                save_manifest(store, rows, mpath)
                print("  %d of %d 8-K pages read, progress saved" % (i, len(new_ev)))
    except Blocked:
        save_manifest(store, rows, mpath)
        print("saved progress to the manifest before stopping")
        raise
    save_manifest(store, rows, mpath)
    print("summary: added %d rows (%d 8-K without an Items line, %d pages not found); manifest now has %d rows"
          % (added, no_items, skipped, len(rows)))
    return {"added": added, "no_items": no_items, "skipped": skipped}


def chicago_busy(now):
    """True Mon-Fri 4:45 AM-9:15 PM Chicago: the poller or the batches may be touching the manifest."""
    try:
        from zoneinfo import ZoneInfo
        t = now.astimezone(ZoneInfo("America/Chicago"))
    except Exception:
        t = now - timedelta(hours=6)
    minutes = t.hour * 60 + t.minute
    return t.weekday() < 5 and 4 * 60 + 45 <= minutes <= 21 * 60 + 15


def main():
    ap = argparse.ArgumentParser(description="Backfill the filings between the history snapshot and live polling.")
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--from", dest="start", type=date.fromisoformat, default=date(2026, 11, 11))
    ap.add_argument("--to", dest="end", type=date.fromisoformat, default=date(2026, 11, 13))
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--force", action="store_true", help="allow --apply while the poller may be running")
    ap.add_argument("--max-pages", type=int, default=3000)
    a = ap.parse_args()
    email = os.environ.get("SEC_CONTACT_EMAIL")
    if not email:
        sys.exit("Set SEC_CONTACT_EMAIL first: export SEC_CONTACT_EMAIL=<your email>")
    now = datetime.now(timezone.utc)
    if a.apply and chicago_busy(now) and not a.force:
        sys.exit("Refusing to write: it is Mon-Fri daytime in Chicago and the poller may be running. Run it on a weekend or at night.")
    try:
        run(a, Http("ADSP31011-Group5 " + email), Store(), now)
    except Blocked as e:
        sys.exit("STOPPED: %s. Wait before trying again." % e)


if __name__ == "__main__":
    main()
