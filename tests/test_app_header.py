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
