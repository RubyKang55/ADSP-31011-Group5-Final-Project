"""Tests for app/header.py: company-page header text from Ruby's company table (rules from her email, 2026-11-28).
No Spark or Streamlit needed.  Run:  python -m pytest tests/test_app_header.py -q
"""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'app'))

import header as H  # noqa: E402


@pytest.mark.parametrize('city,state,region,want', [
    ('SAN JOSE', 'CA', 'California', 'San Jose, California'),
    ('TORONTO', 'A6', 'Ontario', 'Toronto, Ontario'),
    ('LONDON', 'X0', 'United Kingdom', 'London, United Kingdom'),
    ('AUSTIN', None, 'United States', 'Austin'),             # state unknown: city only
    ('WINSTON-SALEM', 'NC', None, 'Winston-Salem, NC'),       # no region: fall back to the state code
    ("O'FALLON", 'MO', 'Missouri', "O'Fallon, Missouri"),
    ('ST. LOUIS', 'MO', 'Missouri', 'St. Louis, Missouri'),
    (None, None, 'Texas', 'Texas'),
    ('  ', None, None, None),
    (float('nan'), None, None, None),
])
def test_place(city, state, region, want):
    assert H.place(city, state, region) == want


@pytest.mark.parametrize('mmdd,want', [
    ('0926', 'Sept 26'), ('1231', 'Dec 31'), ('0331', 'March 31'), ('0229', 'Feb 29'), ('630', 'June 30'),
    ('0630.0', 'June 30'), ('1332', None), ('0230', None), ('0000', None), ('abcd', None), ('', None), (None, None),
])
def test_fiscal_year_end(mmdd, want):
    assert H.fiscal_year_end(mmdd) == want


# ---- Ruby's 8-K summaries on filing rows (theme.summary_html)
from collections import namedtuple  # noqa: E402

import theme as T  # noqa: E402

Row = namedtuple('Row', 'summary_text summary_status filing_link')


def test_summary_is_labeled_ai_generated_with_sec_link():
    h = T.summary_html(Row('Alpha disclosed a <cyber> incident.', 'summarized', 'https://www.sec.gov/x'))
    assert 'AI-generated' in h and 'https://www.sec.gov/x' in h
    assert '&lt;cyber&gt;' in h                       # filing text is escaped, never raw HTML


def test_other_statuses_show_ruby_text_without_ai_label():
    h = T.summary_html(Row('No summary available. This 8-K only attaches exhibits.', 'exhibits_only', 'l'))
    assert 'No summary available' in h and 'AI-generated' not in h


@pytest.mark.parametrize('row', [Row(None, None, 'l'), Row(float('nan'), None, None), Row('', 'summarized', None)])
def test_no_summary_row_shows_nothing(row):
    assert T.summary_html(row) == ''


def test_long_8k_labels_are_cut_with_full_text_on_hover():
    long = '8-K: Item 5.02: Departure of Directors or Certain Officers; Election of Directors; Appointment of ' \
           'Certain Officers; Compensatory Arrangements of Certain Officers'
    h = T.short_label(long)
    assert h.endswith('…</span>') and 'title="%s"' % long.replace("'", '&#x27;') in h
    shown = h.split('">', 1)[1].rsplit('…', 1)[0]
    assert len(shown) <= 80 and not shown.endswith(' ')
    assert T.short_label('8-K: Item 2.02: Results') == '8-K: Item 2.02: Results'   # short labels unchanged
    assert T.short_label(None) == '' and T.short_label('<b>') == '&lt;b&gt;'


def test_live_badge_only_for_live_poller_rows():
    R = namedtuple('R', 'source')
    assert 'Live' in T.live_badge(R('live')) and T.live_badge(R('submissions')) == ''
    assert T.live_badge(namedtuple('Old', 'form')('8-K')) == ''


def test_old_extract_without_summary_columns_shows_nothing():
    assert T.summary_html(namedtuple('Old', 'form filing_link')('8-K', 'l')) == ''
