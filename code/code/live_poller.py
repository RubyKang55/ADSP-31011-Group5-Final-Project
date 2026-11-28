"""Live poller for new 10-K / 10-K/A / 10-Q / 10-Q/A filings (professor's option C). Phase 2: run by hand.

What one run does:
  1. Reads the SEC XBRL feed (usgaap.rss.xml: the latest 200 filings with financial statements, refreshed every 10 min).
  2. Keeps the four forms above and skips any filing already in the live manifest.
  3. Downloads each new filing's -xbrl.zip and lands it unchanged in
       gs://<bucket>/landing/live/<filing date>/<adsh>-xbrl.zip
     with one row in gs://<bucket>/manifest/live_manifest.csv (this file is also the "already seen" list).
  4. For filings whose numbers are still pending, asks the SEC companyfacts API for that company. When the filing's
     accession number appears in it, lands the JSON in gs://<bucket>/landing/live_companyfacts/<date>/ and records when
     the numbers first became available (this measures the lag). After --give-up-hours it stops asking.

Nothing is written unless you pass --apply. Without it, the run only prints what it would do.

Usage (Cloud Shell, after `gcloud auth login` and `export SEC_CONTACT_EMAIL=<your email>`):
  python3 live_poller.py --bucket sec-fin-lakehouse-g5-lake                 # dry run, writes nothing
  python3 live_poller.py --bucket sec-fin-lakehouse-g5-lake --seed-only --apply   # ONCE: mark what is in the feed now as seen
  python3 live_poller.py --bucket sec-fin-lakehouse-g5-lake --apply --max-new 3   # land up to 3 new filings

Done when: the summary shows new filings landed, `gcloud storage ls gs://<bucket>/landing/live/**` lists the zips, and
the manifest has a row for each with a sha256.

SEC rules: descriptive User-Agent with a contact (read from SEC_CONTACT_EMAIL, never printed), at most 10 requests per
second (this makes about 5), stop at once on HTTP 403; on HTTP 429 wait 30 seconds and retry once per run, then stop. By default it uses the gcloud CLI for storage (Cloud Shell).
With the environment variable STORE=lib it uses the google-cloud-storage library instead (Cloud Run), and then also takes a
lock object (manifest/live_poller.lock, taken over after 20 minutes) so two runs at the same time cannot overwrite each
other's manifest. With the gcloud store there is no lock: run one copy at a time by hand.
Status: running on Cloud Run every 10 minutes since 2026-11-17 (LibStore and the lock included). On 2026-11-20 it was extended
to 8-K and 8-K/A: for those it keeps only the details (company name, filing page link, and a description built from the
filing page's "Items" line, with Item 9.01 dropped when another item is listed), downloads no zip, asks for no numbers and
sets cf_status = not_applicable; --max-8k (default 30) caps the page requests per run. The first run on the new code
recorded 30 8-Ks and the rest of the backlog followed over the next runs.
"""
import argparse, csv, hashlib, html, io, os, re, subprocess, sys, tempfile, time, urllib.error, urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone

FEED_URL = "https://www.sec.gov/Archives/edgar/usgaap.rss.xml"
CF_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
FIN_FORMS = {"10-K", "10-K/A", "10-Q", "10-Q/A"}   # financial reports: land the zip, then ask companyfacts for the numbers
EVENT_FORMS = {"8-K", "8-K/A"}                      # news notices: keep only the details (no zip, no numbers)
FORMS = FIN_FORMS | EVENT_FORMS
EDGAR_NS = "{https://www.sec.gov/Archives/edgar}"
COLS = ["adsh", "cik", "form", "filing_date", "period", "sic", "fiscal_year_end", "accepted", "zip_url",
        "zip_gcs_path", "zip_bytes", "zip_sha256", "first_seen_utc", "cf_status", "cf_gcs_path", "cf_ready_utc",
        "company_name", "filing_link", "description"]
# cf_status: pending (asking companyfacts), ready (landed), gave_up (not seen in time), seeded (in feed at first run, not landed),
#            not_applicable (8-K: no financial statements, details only)
ITEMS_RE = re.compile(r'<div class="infoHead">Items</div>\s*<div class="info">(.*?)</div>', re.S | re.I)
FORM_LABEL = {"10-K": "Annual report", "10-K/A": "Amended annual report",
              "10-Q": "Quarterly report", "10-Q/A": "Amended quarterly report"}


def parse_items(html_bytes):
    """Text of the 'Items' box on a filing's index page, e.g. 'Item 5.02: Departure of Directors or Certain Officers; ...'.
    Returns '' when the box is missing or the page looks different: never raises."""
    try:
        m = ITEMS_RE.search(html_bytes.decode("utf-8", "replace"))
        if not m:
            return ""
        text = re.sub(r"<br\s*/?>", "; ", m.group(1), flags=re.I)
        text = html.unescape(re.sub(r"<[^>]+>", "", text))
        text = re.sub(r"\s+", " ", text).strip(" ;")
        # Item 9.01 only says that exhibits are attached: drop it when another item is listed, keep it when it is the only one.
        parts = [p for p in re.split(r";\s*(?=Item \d)", text) if p.strip()]
        kept = [p for p in parts if not p.startswith("Item 9.01")]
        text = "; ".join(kept or parts)
        return text if len(text) <= 300 else text[:297].rstrip(" ;") + "..."
    except Exception:
        return ""


def index_url(cik, adsh):
    return "https://www.sec.gov/Archives/edgar/data/%d/%s/%s-index.htm" % (int(cik), adsh.replace("-", ""), adsh)


def describe(form, items=""):
    """Short plain-language description for the feed. Never empty."""
    if form in FORM_LABEL:
        return FORM_LABEL[form]
    prefix = "Amended 8-K" if form == "8-K/A" else "8-K"
    return "%s: %s" % (prefix, items) if items else "%s (see filing for details)" % prefix


class Blocked(Exception):
    """The SEC answered 403, or 429 twice in one run. Stop; the next scheduled run tries again."""


class Http:
    def __init__(self, user_agent, pause=0.25, wait429=30):
        self.ua, self.pause, self.wait429 = user_agent, pause, wait429
        self.retried_429 = False  # one 429 retry per run in total, so we never hammer a throttled address

    def get(self, url, tries=3):
        for i in range(tries):
            time.sleep(self.pause)
            req = urllib.request.Request(url, headers={"User-Agent": self.ua, "Accept-Encoding": "identity"})
            try:
                with urllib.request.urlopen(req, timeout=60) as r:
                    return r.read()
            except urllib.error.HTTPError as e:
                if e.code == 429 and not self.retried_429:
                    # 2026-11-19: 2 of 180 runs got a 429 on the first request. Wait once, then try again.
                    self.retried_429 = True
                    print("  HTTP 429: waiting %ds, then one retry" % self.wait429, file=sys.stderr)
                    time.sleep(self.wait429)
                    continue
                if e.code in (403, 429):
                    raise Blocked("HTTP %d from the SEC for %s" % (e.code, url))
                if e.code == 404:
                    return None
                err = "HTTP %d" % e.code
            except Exception as e:  # network trouble: retry with back-off
                err = str(e)
            wait = 2 ** (i + 1)
            print("  retry in %ds (%s)" % (wait, err), file=sys.stderr)
            time.sleep(wait)
        raise RuntimeError("giving up on " + url)


class Store:
    """Bucket access through the gcloud CLI."""
    def exists(self, path):
        r = subprocess.run(["gcloud", "storage", "ls", path], capture_output=True, text=True)
        if r.returncode == 0:
            return True
        if "matched no objects" in r.stderr or "not found" in r.stderr.lower():
            return False
        raise RuntimeError("gcloud storage ls failed: " + r.stderr.strip())

    def read(self, path):
        r = subprocess.run(["gcloud", "storage", "cat", path], capture_output=True, text=True, check=True)
        return r.stdout

    def put_file(self, local, path):
        subprocess.run(["gcloud", "storage", "cp", local, path], capture_output=True, text=True, check=True)

    def put_bytes(self, data, path):
        with tempfile.NamedTemporaryFile(delete=False) as f:
            f.write(data)
        try:
            self.put_file(f.name, path)
        finally:
            os.unlink(f.name)

    def acquire_lock(self, path, stale_minutes=20):
        return True  # no lock with the gcloud store: run one copy at a time by hand

    def release_lock(self, path):
        pass


class LibStore:
    """Bucket access through the google-cloud-storage library (used on Cloud Run: STORE=lib). Adds a run lock."""
    def __init__(self):
        from google.cloud import storage, exceptions  # imported here so Cloud Shell runs need no extra package
        self.client = storage.Client()
        self.exc = exceptions

    def _blob(self, path):
        bucket, name = path[len("gs://"):].split("/", 1)
        return self.client.bucket(bucket).blob(name)

    def exists(self, path):
        return self._blob(path).exists()

    def read(self, path):
        return self._blob(path).download_as_text()

    def put_bytes(self, data, path):
        self._blob(path).upload_from_string(data)

    def acquire_lock(self, path, stale_minutes=20):
        """Create the lock object only if it does not exist. A lock older than stale_minutes is taken over."""
        blob = self._blob(path)
        for _ in range(2):
            try:
                blob.upload_from_string(iso(datetime.now(timezone.utc)), if_generation_match=0)
                return True
            except self.exc.PreconditionFailed:
                try:
                    blob.reload()
                except self.exc.NotFound:
                    continue  # released between the two calls: try again
                age = datetime.now(timezone.utc) - blob.time_created
                if age <= timedelta(minutes=stale_minutes):
                    return False
                try:
                    blob.delete(if_generation_match=blob.generation)  # stale: remove it, then try once more
                except (self.exc.PreconditionFailed, self.exc.NotFound):
                    pass
        return False

    def release_lock(self, path):
        try:
            self._blob(path).delete()
        except self.exc.NotFound:
            pass


def parse_feed(xml_bytes):
    """Return one dict per filing in the feed (newest first), all forms."""
    out = []
    for it in ET.fromstring(xml_bytes).findall("./channel/item"):
        x = it.find(EDGAR_NS + "xbrlFiling")
        if x is None:
            continue
        g = lambda t: (x.findtext(EDGAR_NS + t) or "").strip()
        enc = it.find("enclosure")
        try:
            filed = datetime.strptime(g("filingDate"), "%m/%d/%Y").strftime("%Y-%m-%d")
        except ValueError:
            filed = ""
        out.append({"adsh": g("accessionNumber"), "cik": g("cikNumber").zfill(10), "form": g("formType"),
                    "filing_date": filed, "period": g("period"), "sic": g("assignedSic"),
                    "fiscal_year_end": g("fiscalYearEnd"), "accepted": g("acceptanceDatetime"),
                    "zip_url": enc.get("url") if enc is not None else "",
                    "company_name": g("companyName"), "filing_link": (it.findtext("link") or "").strip()})
    return out


def load_manifest(store, path):
    if not store.exists(path):
        return []
    return list(csv.DictReader(io.StringIO(store.read(path))))


def save_manifest(store, rows, path):
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=COLS, lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    store.put_bytes(buf.getvalue().encode(), path)


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def run(a, http, store, now):
    base = "gs://%s" % a.bucket
    mpath = base + "/manifest/live_manifest.csv"
    rows = load_manifest(store, mpath)
    seen = {r["adsh"] for r in rows}
    feed = parse_feed(http.get(FEED_URL))
    wanted = [f for f in feed if f["form"] in FORMS]
    new = [f for f in wanted if f["adsh"] not in seen]
    new_fin = [f for f in new if f["form"] in FIN_FORMS]
    new_ev = [f for f in new if f["form"] in EVENT_FORMS]
    print("feed: %d filings, %d are 10-K/10-Q/8-K forms, %d not seen before (%d financial, %d 8-K); manifest has %d rows"
          % (len(feed), len(wanted), len(new), len(new_fin), len(new_ev), len(rows)))
    summary = {"new_landed": 0, "events_added": 0, "seeded": 0, "cf_ready": 0, "cf_pending": 0, "cf_gave_up": 0}

    # Same format for every row: fill the new columns of rows written before they existed (nothing is downloaded).
    for r in rows:
        if not r.get("description") and r["form"] in FORM_LABEL:
            r["description"] = describe(r["form"])
        if not r.get("filing_link") and r.get("cik") and r.get("adsh"):
            r["filing_link"] = index_url(r["cik"], r["adsh"])

    if a.seed_only:
        for f in new:
            rows.append(dict(f, zip_gcs_path="", zip_bytes="", zip_sha256="", first_seen_utc=iso(now),
                             cf_status="seeded", cf_gcs_path="", cf_ready_utc="", description=describe(f["form"])))
        summary["seeded"] = len(new)
        print("seed-only: %d filings marked as seen, nothing downloaded" % len(new))
        if a.apply:
            save_manifest(store, rows, mpath)
        return summary

    try:
        # 1) land new filings (newest first, at most max_new)
        for f in new_fin[: a.max_new]:
            path = "%s/landing/live/%s/%s-xbrl.zip" % (base, f["filing_date"] or "unknown", f["adsh"])
            print("new: %s %s cik=%s filed=%s" % (f["form"], f["adsh"], f["cik"], f["filing_date"]))
            if not a.apply:
                continue
            data = http.get(f["zip_url"])
            if not data:
                print("  zip not available yet, will try on the next run")
                continue
            store.put_bytes(data, path)
            rows.append(dict(f, zip_gcs_path=path, zip_bytes=str(len(data)), zip_sha256=hashlib.sha256(data).hexdigest(),
                             first_seen_utc=iso(now), cf_status="pending", cf_gcs_path="", cf_ready_utc="",
                             description=describe(f["form"])))
            summary["new_landed"] += 1
        if len(new_fin) > a.max_new:
            print("%d more new filings wait for the next run (--max-new %d)" % (len(new_fin) - a.max_new, a.max_new))

        # 1b) new 8-Ks: no zip and no numbers; read the 'Items' line from the filing's index page for the description
        for f in new_ev[: a.max_8k]:
            link = f.get("filing_link") or index_url(f["cik"], f["adsh"])
            print("new 8-K: %s %s cik=%s filed=%s" % (f["form"], f["adsh"], f["cik"], f["filing_date"]))
            if not a.apply:
                continue
            page = http.get(link)
            if page is None:
                print("  filing page not available yet, will try on the next run")
                continue
            items = parse_items(page)
            if not items:
                print("  no Items line found on the page; using the plain label")
            rows.append(dict(f, filing_link=link, zip_gcs_path="", zip_bytes="", zip_sha256="", first_seen_utc=iso(now),
                             cf_status="not_applicable", cf_gcs_path="", cf_ready_utc="", description=describe(f["form"], items)))
            summary["events_added"] += 1
        if len(new_ev) > a.max_8k:
            print("%d more new 8-Ks wait for the next run (--max-8k %d)" % (len(new_ev) - a.max_8k, a.max_8k))

        # 2) pending filings: ask companyfacts, one request per company per run
        by_cik = {}
        for r in rows:
            if r["cf_status"] == "pending":
                by_cik.setdefault(r["cik"], []).append(r)
        for cik, group in by_cik.items():
            data = None
            if a.apply:
                data = http.get(CF_URL.format(cik=cik))
            text = data.decode("utf-8", "replace") if data else ""
            for r in group:
                if a.apply and ('"accn":"%s"' % r["adsh"]) in text:
                    cpath = "%s/landing/live_companyfacts/%s/CIK%s_%s.json" % (base, now.strftime("%Y-%m-%d"), cik, now.strftime("%H%M%S"))
                    store.put_bytes(data, cpath)
                    r.update(cf_status="ready", cf_gcs_path=cpath, cf_ready_utc=iso(now))
                    summary["cf_ready"] += 1
                    print("numbers ready: %s (cik %s)" % (r["adsh"], cik))
                elif a.apply:
                    age = now - datetime.strptime(r["first_seen_utc"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
                    if age > timedelta(hours=a.give_up_hours):
                        r["cf_status"] = "gave_up"
                        summary["cf_gave_up"] += 1
                        print("gave up waiting for numbers: %s" % r["adsh"])
                    else:
                        summary["cf_pending"] += 1
                else:
                    summary["cf_pending"] += 1
            # companyfacts fetch for the same company can land one file that covers several filings; that is fine
    except Blocked:
        # The SEC said 403 or 429: keep what was already landed in the manifest, then stop.
        if a.apply:
            save_manifest(store, rows, mpath)
            print("saved progress to the manifest before stopping")
        raise

    if a.apply:
        save_manifest(store, rows, mpath)
    else:
        print("dry run: nothing was written (add --apply to land files)")
    print("summary:", summary)
    return summary


def main():
    ap = argparse.ArgumentParser(description="Poll the SEC XBRL feed for new 10-K / 10-Q filings and land them in the bucket.")
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--apply", action="store_true", help="write to the bucket (without it: dry run)")
    ap.add_argument("--seed-only", action="store_true", help="mark filings now in the feed as seen, download nothing")
    ap.add_argument("--max-new", type=int, default=3, help="land at most this many new 10-K/10-Q filings per run")
    ap.add_argument("--max-8k", type=int, default=30, help="record at most this many new 8-Ks per run (one page request each)")
    ap.add_argument("--give-up-hours", type=float, default=48, help="stop asking companyfacts after this long")
    a = ap.parse_args()
    email = os.environ.get("SEC_CONTACT_EMAIL")
    if not email:
        sys.exit("Set SEC_CONTACT_EMAIL first: export SEC_CONTACT_EMAIL=<your email>")
    store = LibStore() if os.environ.get("STORE") == "lib" else Store()
    lock = "gs://%s/manifest/live_poller.lock" % a.bucket
    if a.apply and not store.acquire_lock(lock):
        print("another run is in progress (lock %s is fresh); exiting without doing anything" % lock)
        return
    try:
        run(a, Http("ADSP31011-Group5 " + email), store, datetime.now(timezone.utc))
    except Blocked as e:
        sys.exit("STOPPED: %s. Wait before trying again and check the User-Agent." % e)
    finally:
        if a.apply:
            store.release_lock(lock)


if __name__ == "__main__":
    main()
