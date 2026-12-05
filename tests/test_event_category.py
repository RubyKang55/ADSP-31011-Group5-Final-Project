"""Checks the 8-K event category rule in code/silver_recent_filing_enriched.py (run: pytest tests/test_event_category.py)."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "code"))
from silver_recent_filing_enriched import categorize, CATEGORIES  # noqa: E402

CASES = [
    ("8-K", "8-K: Item 3.01: Notice of Delisting", ("Financial problem", True)),
    ("8-K", "8-K: Item 2.01: Completion of Acquisition; Item 3.01: Notice of Delisting", ("Acquisition completed", False)),
    ("8-K", "8-K: Item 3.01: Notice of Delisting; Item 5.01: Changes in Control", ("Acquisition completed", False)),
    ("8-K", "8-K: Item 1.03: Bankruptcy; Item 3.01: Notice of Delisting; Item 2.01: Completion", ("Financial problem", True)),
    ("8-K", "8-K: Item 4.02: Non-Reliance; Item 3.01: Notice of Delisting; Item 5.01: Changes in Control", ("Financial problem", True)),
    ("8-K", "8-K: Item 2.01: Completion of Acquisition", ("Deals and agreements", False)),
    ("8-K", "8-K: Item 5.02: Departure of Directors", ("Leadership change", False)),
    ("8-K", "8-K: Item 9.01: Exhibits", ("Exhibits only", False)),
    ("8-K", "", ("Details not available", False)),
    ("10-K", "", ("Annual report", False)),
]


@pytest.mark.parametrize("form, desc, want", CASES)
def test_categorize(form, desc, want):
    got = categorize(form, desc)
    assert got == want
    assert got[0] in CATEGORIES
