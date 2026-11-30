"""Tests for the live polling code (Ruby's part). Plain Python, no Spark and no internet needed.

Run from the repo root:  python -m pytest tests/test_live_polling.py -q

They cover the pieces that decide what ends up in the live manifest: the 8-K "Items" parser and description, the feed parser,
the SEC daily-index parser used by the gap backfill, and the rule that a 403 for a missing index file is not treated as a block.
"""
import os
import sys
from datetime import date

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "code"))
import backfill_gap as bg  # noqa: E402
import live_poller as lp  # noqa: E402

PAGE = (b'<div class="infoHead">Items</div><div class="info">Item 5.02: Departure of Directors or Certain Officers<br />'
        b'Item 9.01: Financial Statements and Exhibits<br /></div>')


def test_parse_items_drops_9_01_when_other_items_exist():
    assert lp.parse_items(PAGE) == "Item 5.02: Departure of Directors or Certain Officers"


def test_parse_items_keeps_9_01_when_it_is_the_only_item():
    page = b'<div class="infoHead">Items</div><div class="info">Item 9.01: Financial Statements and Exhibits<br /></div>'
    assert lp.parse_items(page).startswith("Item 9.01")


def test_parse_items_never_raises_on_a_page_without_items():
    assert lp.parse_items(b"<html>nothing here</html>") == ""
    assert lp.parse_items(b"\xff\xfe broken bytes") == ""


def test_parse_items_cuts_long_text():
    many = "".join("Item %d.01: %s<br />" % (i, "x" * 60) for i in range(1, 9))
    page = ('<div class="infoHead">Items</div><div class="info">%s</div>' % many).encode()
    assert len(lp.parse_items(page)) <= 300


def test_describe_is_never_empty():
    assert lp.describe("10-K") == "Annual report"
    assert lp.describe("10-Q/A") == "Amended quarterly report"
    assert lp.describe("8-K", "Item 8.01: Other Events") == "8-K: Item 8.01: Other Events"
    assert lp.describe("8-K/A", "Item 8.01: Other Events").startswith("Amended 8-K: ")
    assert lp.describe("8-K") == "8-K (see filing for details)"


def test_index_url_removes_leading_zeros_and_dashes():
    assert lp.index_url("0000320193", "0000320193-26-000024") == \
        "https://www.sec.gov/Archives/edgar/data/320193/000032019326000024/0000320193-26-000024-index.htm"


def test_parse_feed_reads_name_link_and_dates():
    xml = b"""<rss xmlns:edgar="https://www.sec.gov/Archives/edgar"><channel><item>
      <link>https://www.sec.gov/Archives/edgar/data/1/000000000126000001/0000000001-26-000001-index.htm</link>
      <enclosure url="https://example/x.zip"/>
      <edgar:xbrlFiling><edgar:companyName>Acme, Inc.</edgar:companyName><edgar:formType>8-K</edgar:formType>
      <edgar:filingDate>11/20/2026</edgar:filingDate><edgar:cikNumber>1</edgar:cikNumber>
      <edgar:accessionNumber>0000000001-26-000001</edgar:accessionNumber></edgar:xbrlFiling></item></channel></rss>"""
    f = lp.parse_feed(xml)[0]
    assert (f["company_name"], f["form"], f["filing_date"], f["cik"]) == ("Acme, Inc.", "8-K", "2026-11-20", "0000000001")


IDX = """Description: Master Index of EDGAR Dissemination Feed by Form Type

Form Type   Company Name                                                  CIK         Date Filed  File Name
---------------------------------------------------------------------------------------------------------------------------------------------
10-Q        ACME CORP                                                     1234        20261113    edgar/data/1234/0001234567-26-000001.txt
8-K         Beta, Inc.                                                    5678        20261112    edgar/data/5678/0005678901-26-000002.txt
4           Insider X                                                     1           20261112    edgar/data/1/0000000001-26-000003.txt
10-K        Odd Name Co                                                   9           20261112    edgar/data/9/notanaccession.txt
"""


def test_parse_index_keeps_only_wanted_forms_and_valid_accessions():
    rows = bg.parse_index(IDX)
    assert [(r["form"], r["adsh"], r["cik"]) for r in rows] == [
        ("10-Q", "0001234567-26-000001", "0000001234"), ("8-K", "0005678901-26-000002", "0000005678")]
    assert rows[1]["name"] == "Beta, Inc." and rows[1]["filing_date"] == "2026-11-12"


def test_idx_url_uses_the_right_quarter():
    assert bg.idx_url(date(2026, 11, 12)).endswith("/2026/QTR4/form.20261112.idx")
    assert bg.idx_url(date(2026, 2, 3)).endswith("/2026/QTR1/form.20260203.idx")


class FakeHttp:
    def __init__(self, feed_ok):
        self.feed_ok = feed_ok

    def get(self, url, tries=3):
        if url == lp.FEED_URL:
            if not self.feed_ok:
                raise lp.Blocked("403 feed")
            return b"<rss/>"
        raise lp.Blocked("403 " + url)


def test_a_403_for_a_missing_index_is_skipped_when_the_feed_still_answers():
    assert bg.get_index(FakeHttp(feed_ok=True), bg.idx_url(date(2026, 11, 11))) is None


def test_a_real_block_still_stops():
    with pytest.raises(lp.Blocked):
        bg.get_index(FakeHttp(feed_ok=False), bg.idx_url(date(2026, 11, 11)))


def test_weekdays_skip_weekends():
    days = list(bg.weekdays(date(2026, 11, 13), date(2026, 11, 17)))
    assert days == [date(2026, 11, 13), date(2026, 11, 16), date(2026, 11, 17)]
