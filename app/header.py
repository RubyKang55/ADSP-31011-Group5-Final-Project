"""Company-page header text from Ruby's company table (rules from her email of 2026-11-28). Pure functions, so the
unit tests (and Ellena's CI) can check them without Streamlit.

  city      business_city is upper case -> title case ("SAN JOSE" -> "San Jose")
  region    business_region is a readable state, province or country; "United States" means the state is unknown,
            so only the city is shown
  fiscal    fiscal_year_end is MMDD ("0926" -> "Sept 26"); invalid values are hidden
  website   not used: the SEC leaves it blank for every company
"""
import math

# AP-style month names (Ruby's example: "Sept 26").
MONTHS = ['Jan', 'Feb', 'March', 'April', 'May', 'June', 'July', 'Aug', 'Sept', 'Oct', 'Nov', 'Dec']
DAYS = [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]   # 29 for Feb: a 52/53-week year can end on Feb 29


def text(v):
    """Clean text value, or None for missing / blank."""
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    try:
        if v != v:   # pandas NA / NaT compare unequal to themselves
            return None
    except (TypeError, ValueError):
        return None
    s = str(v).strip()
    return s or None


def title_city(city):
    c = text(city)
    return None if c is None else ' '.join(w[:1].upper() + w[1:].lower() if w.isalpha() else w.title()
                                           for w in c.split())


def place(city, state=None, region=None):
    """"San Jose, California", "Toronto, Ontario", "London, United Kingdom", or just "Austin" when the region is
    "United States" (state unknown). Falls back to the state code when there is no region."""
    c, r, s = title_city(city), text(region), text(state)
    if r and r.lower() == 'united states':
        r = None
        s = None
    other = r or s
    parts = [x for x in (c, other) if x]
    return ', '.join(parts) or None


def fiscal_year_end(mmdd):
    """'0926' -> 'Sept 26'; None for anything that is not a real month and day."""
    v = text(mmdd)
    if v is None:
        return None
    if v.endswith('.0'):          # read as a number somewhere upstream
        v = v[:-2]
    v = v.zfill(4)
    if len(v) != 4 or not v.isdigit():
        return None
    m, d = int(v[:2]), int(v[2:])
    if not 1 <= m <= 12 or not 1 <= d <= DAYS[m - 1]:
        return None
    return '%s %d' % (MONTHS[m - 1], d)
