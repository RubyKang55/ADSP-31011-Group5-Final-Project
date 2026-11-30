"""Extra fields from the raw EDGAR Submissions JSON that Gain's Submissions Silver table does not keep.

Gain's silver_02 keeps the filing lists (accession number, form, dates, main document) but not the company `name` at the top
of each file, nor the `items` field of each filing (for an 8-K: which items it reports, like "5.02,9.01"). The recent filings
table needs both: names for companies without FSDS data, and a description for history 8-Ks. The probe
(probe_submissions_fields.py, 2026-11-20) showed that both are in the Bronze JSON, and that reading all 5.78 GB of JSON takes
about 30 seconds, so this is a light job. It only parses the files of the companies that are in silver/edgar/recent_filing and
only keeps the filings that are in that table (history rows), so it stays small. Gain's tables and Bronze are not changed.

Reads : bronze/edgar_submissions (scope 20261111) and silver/edgar/recent_filing (to know which companies and filings are needed)
Writes: gs://<bucket>/lakehouse/silver/edgar/submissions_extra/20261111/
  company        one row per company: cik, name, sic, sic_description, tickers, exchanges, entity_type, source_member,
                 website, business_city, business_state, fiscal_year_end (added 2026-11-27 for the dashboard's company header;
                 the JSON keys website, addresses.business.city / stateOrCountry and fiscalYearEnd are from memory of the SEC
                 format; the run prints how many companies have each, empty values stay empty), and business_region (the
                 readable name of the state, province or country for the code in business_state, from the SEC's code list;
                 for example F4 -> China, A6 -> Ontario, Canada, X1 -> United States)
  filing_items   one row per needed filing: cik, accession_number, form, items (raw text like "5.02,9.01"),
                 primary_doc_description, source_member
Both are rebuilt completely on each run (overwrite). Run it AFTER silver_recent_filing.py has built its table once; the
recent filings job reads these two tables when they exist.

Checks (the job exits 1 if any fails):
  1. every company in recent_filing has a main submissions file in Bronze (name may still be empty: counted)
  2. every needed (cik, accession) filing of the history was found in the JSON
  3. items text looks like "5.02,9.01" or is empty (other formats are counted, not failed)

Run:  bash submit_batch.sh silver_submissions_extra.py
Local test only: --root <folder> --format parquet

Status: run on Dataproc 2026-11-20, all checks passed: 48,014 companies and 136,540 history filings found; 82,954 of 82,956
history 8-Ks have items; 22,053 items values were in an unusual format (not examined yet).
Changed 2026-11-27 (four header columns added to company): run on Dataproc 2026-11-28, all checks passed; city, state and fiscal
year end filled for 98.9%, 98.1% and 94.2% of 48,021 companies; website empty for all (the SEC leaves it blank, checked on
Apple's raw file). Changed 2026-11-28 (business_region added from the SEC code list): not yet run on Dataproc.
"""
import argparse
import json
import re
import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType

SCOPE = "20261111"
ITEMS_OK = re.compile(r"^(\d{1,2}\.\d{2}(,\d{1,2}\.\d{2})*)?$")

# SEC "EDGAR State and Country Codes" (https://www.sec.gov/submit-filings/filer-support-resources/edgar-state-country-codes,
# page last reviewed 2024-06-05, copied 2026-11-28). The JSON field addresses.business.stateOrCountry holds one of these codes.
# business_region = the readable name. XX (UNKNOWN) and codes not in this list stay empty.
_CODES = """AL ALABAMA
AK ALASKA
AZ ARIZONA
AR ARKANSAS
CA CALIFORNIA
CO COLORADO
CT CONNECTICUT
DE DELAWARE
DC DISTRICT OF COLUMBIA
FL FLORIDA
GA GEORGIA
HI HAWAII
ID IDAHO
IL ILLINOIS
IN INDIANA
IA IOWA
KS KANSAS
KY KENTUCKY
LA LOUISIANA
ME MAINE
MD MARYLAND
MA MASSACHUSETTS
MI MICHIGAN
MN MINNESOTA
MS MISSISSIPPI
MO MISSOURI
MT MONTANA
NE NEBRASKA
NV NEVADA
NH NEW HAMPSHIRE
NJ NEW JERSEY
NM NEW MEXICO
NY NEW YORK
NC NORTH CAROLINA
ND NORTH DAKOTA
OH OHIO
OK OKLAHOMA
OR OREGON
PA PENNSYLVANIA
RI RHODE ISLAND
SC SOUTH CAROLINA
SD SOUTH DAKOTA
TN TENNESSEE
TX TEXAS
X1 UNITED STATES
UT UTAH
VT VERMONT
VA VIRGINIA
WA WASHINGTON
WV WEST VIRGINIA
WI WISCONSIN
WY WYOMING
A0 ALBERTA, CANADA
A1 BRITISH COLUMBIA, CANADA
A2 MANITOBA, CANADA
A3 NEW BRUNSWICK, CANADA
A4 NEWFOUNDLAND, CANADA
A5 NOVA SCOTIA, CANADA
A6 ONTARIO, CANADA
A7 PRINCE EDWARD ISLAND, CANADA
A8 QUEBEC, CANADA
A9 SASKATCHEWAN, CANADA
B0 YUKON, CANADA
Z4 CANADA (FEDERAL LEVEL)
B2 AFGHANISTAN
Y6 ALAND ISLANDS
B3 ALBANIA
B4 ALGERIA
B5 AMERICAN SAMOA
B6 ANDORRA
B7 ANGOLA
1A ANGUILLA
B8 ANTARCTICA
B9 ANTIGUA AND BARBUDA
C1 ARGENTINA
1B ARMENIA
1C ARUBA
C3 AUSTRALIA
C4 AUSTRIA
1D AZERBAIJAN
C5 BAHAMAS
C6 BAHRAIN
C7 BANGLADESH
C8 BARBADOS
1F BELARUS
C9 BELGIUM
D1 BELIZE
G6 BENIN
D0 BERMUDA
D2 BHUTAN
D3 BOLIVIA
1E BOSNIA AND HERZEGOVINA
B1 BOTSWANA
D4 BOUVET ISLAND
D5 BRAZIL
D6 BRITISH INDIAN OCEAN TERRITORY
D9 BRUNEI DARUSSALAM
E0 BULGARIA
X2 BURKINA FASO
E2 BURUNDI
E3 CAMBODIA
E4 CAMEROON
E8 CAPE VERDE
E9 CAYMAN ISLANDS
F0 CENTRAL AFRICAN REPUBLIC
F2 CHAD
F3 CHILE
F4 CHINA
F6 CHRISTMAS ISLAND
F7 COCOS (KEELING) ISLANDS
F8 COLOMBIA
F9 COMOROS
G0 CONGO
Y3 CONGO, THE DEMOCRATIC REPUBLIC OF THE
G1 COOK ISLANDS
G2 COSTA RICA
L7 COTE D'IVOIRE
1M CROATIA
G3 CUBA
G4 CYPRUS
2N CZECH REPUBLIC
G7 DENMARK
1G DJIBOUTI
G9 DOMINICA
G8 DOMINICAN REPUBLIC
H1 ECUADOR
H2 EGYPT
H3 EL SALVADOR
H4 EQUATORIAL GUINEA
1J ERITREA
1H ESTONIA
H5 ETHIOPIA
H7 FALKLAND ISLANDS (MALVINAS)
H6 FAROE ISLANDS
H8 FIJI
H9 FINLAND
I0 FRANCE
I3 FRENCH GUIANA
I4 FRENCH POLYNESIA
2C FRENCH SOUTHERN TERRITORIES
I5 GABON
I6 GAMBIA
2Q GEORGIA (COUNTRY)
2M GERMANY
J0 GHANA
J1 GIBRALTAR
J3 GREECE
J4 GREENLAND
J5 GRENADA
J6 GUADELOUPE
GU GUAM
J8 GUATEMALA
Y7 GUERNSEY
J9 GUINEA
S0 GUINEA-BISSAU
K0 GUYANA
K1 HAITI
K4 HEARD ISLAND AND MCDONALD ISLANDS
X4 HOLY SEE (VATICAN CITY STATE)
K2 HONDURAS
K3 HONG KONG
K5 HUNGARY
K6 ICELAND
K7 INDIA
K8 INDONESIA
K9 IRAN, ISLAMIC REPUBLIC OF
L0 IRAQ
L2 IRELAND
Y8 ISLE OF MAN
L3 ISRAEL
L6 ITALY
L8 JAMAICA
M0 JAPAN
Y9 JERSEY
M2 JORDAN
1P KAZAKSTAN
M3 KENYA
J2 KIRIBATI
M4 KOREA, DEMOCRATIC PEOPLE'S REPUBLIC OF
M5 KOREA, REPUBLIC OF
M6 KUWAIT
1N KYRGYZSTAN
M7 LAO PEOPLE'S DEMOCRATIC REPUBLIC
1R LATVIA
M8 LEBANON
M9 LESOTHO
N0 LIBERIA
N1 LIBYAN ARAB JAMAHIRIYA
N2 LIECHTENSTEIN
1Q LITHUANIA
N4 LUXEMBOURG
N5 MACAU
1U MACEDONIA, THE FORMER YUGOSLAV REPUBLIC OF
N6 MADAGASCAR
N7 MALAWI
N8 MALAYSIA
N9 MALDIVES
O0 MALI
O1 MALTA
1T MARSHALL ISLANDS
O2 MARTINIQUE
O3 MAURITANIA
O4 MAURITIUS
2P MAYOTTE
O5 MEXICO
1K MICRONESIA, FEDERATED STATES OF
1S MOLDOVA, REPUBLIC OF
O9 MONACO
P0 MONGOLIA
Z5 MONTENEGRO
P1 MONTSERRAT
P2 MOROCCO
P3 MOZAMBIQUE
E1 MYANMAR
T6 NAMIBIA
P5 NAURU
P6 NEPAL
P7 NETHERLANDS
P8 NETHERLANDS ANTILLES
1W NEW CALEDONIA
Q2 NEW ZEALAND
Q3 NICARAGUA
Q4 NIGER
Q5 NIGERIA
Q6 NIUE
Q7 NORFOLK ISLAND
1V NORTHERN MARIANA ISLANDS
Q8 NORWAY
P4 OMAN
R0 PAKISTAN
1Y PALAU
1X PALESTINIAN TERRITORY, OCCUPIED
R1 PANAMA
R2 PAPUA NEW GUINEA
R4 PARAGUAY
R5 PERU
R6 PHILIPPINES
R8 PITCAIRN
R9 POLAND
S1 PORTUGAL
PR PUERTO RICO
S3 QATAR
S4 REUNION
S5 ROMANIA
1Z RUSSIAN FEDERATION
S6 RWANDA
Z0 SAINT BARTHELEMY
U8 SAINT HELENA
U7 SAINT KITTS AND NEVIS
U9 SAINT LUCIA
Z1 SAINT MARTIN
V0 SAINT PIERRE AND MIQUELON
V1 SAINT VINCENT AND THE GRENADINES
Y0 SAMOA
S8 SAN MARINO
S9 SAO TOME AND PRINCIPE
T0 SAUDI ARABIA
T1 SENEGAL
Z2 SERBIA
T2 SEYCHELLES
T8 SIERRA LEONE
U0 SINGAPORE
2B SLOVAKIA
2A SLOVENIA
D7 SOLOMON ISLANDS
U1 SOMALIA
T3 SOUTH AFRICA
1L SOUTH GEORGIA AND THE SOUTH SANDWICH ISLANDS
U3 SPAIN
F1 SRI LANKA
V2 SUDAN
V3 SURINAME
L9 SVALBARD AND JAN MAYEN
V6 SWAZILAND
V7 SWEDEN
V8 SWITZERLAND
V9 SYRIAN ARAB REPUBLIC
F5 TAIWAN
2D TAJIKISTAN
W0 TANZANIA, UNITED REPUBLIC OF
W1 THAILAND
Z3 TIMOR-LESTE
W2 TOGO
W3 TOKELAU
W4 TONGA
W5 TRINIDAD AND TOBAGO
W6 TUNISIA
W8 TURKEY
2E TURKMENISTAN
W7 TURKS AND CAICOS ISLANDS
2G TUVALU
W9 UGANDA
2H UKRAINE
C0 UNITED ARAB EMIRATES
X0 UNITED KINGDOM
2J UNITED STATES MINOR OUTLYING ISLANDS
X3 URUGUAY
2K UZBEKISTAN
2L VANUATU
X5 VENEZUELA
Q1 VIET NAM
D8 VIRGIN ISLANDS, BRITISH
VI VIRGIN ISLANDS, U.S.
X8 WALLIS AND FUTUNA
U5 WESTERN SAHARA
T7 YEMEN
Y4 ZAMBIA
Y5 ZIMBABWE"""


def _pretty(name):
    s = name.title()
    for a_, b_ in ((" Of ", " of "), (" And ", " and "), (" The ", " the "), ("D'Ivoire", "d'Ivoire"), ("Mcdonald", "McDonald")):
        s = s.replace(a_, b_)
    return s


REGION = {line.split(" ", 1)[0]: _pretty(line.split(" ", 1)[1]) for line in _CODES.splitlines()}

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", default="local")
ap.add_argument("--root", default=None)        # local testing only
ap.add_argument("--format", default="delta")   # local testing only (parquet)
a = ap.parse_args()

spark = SparkSession.builder.appName("silver_submissions_extra").getOrCreate()
spark.conf.set("spark.sql.ansi.enabled", "false")
root = a.root or "gs://%s/lakehouse" % a.bucket
fmt = a.format
out = root + "/silver/edgar/submissions_extra/" + SCOPE

recent = spark.read.format(fmt).load(root + "/silver/edgar/recent_filing")
ciks = recent.select("cik").distinct().cache()
n_ciks = ciks.count()
pairs = {}
for r in recent.where(F.col("source") == "submissions").select("cik", "accession_number").collect():
    pairs.setdefault(r["cik"], set()).add(r["accession_number"])
n_pairs = sum(len(v) for v in pairs.values())
print("companies in recent_filing: %d; history filings needed: %d" % (n_ciks, n_pairs), flush=True)
bpairs = spark.sparkContext.broadcast(pairs)

bronze = (spark.read.format(fmt).load(root + "/bronze/edgar_submissions").where(F.col("_fetched_date") == SCOPE)
          .join(F.broadcast(ciks), "cik", "left_semi").select("cik", "_member", "_json"))


def joined(v):
    return ",".join(str(x) for x in v) if isinstance(v, list) else None


def parse(rows):
    """Yield ('C', company row) for each main file and ('F', filing row) for each needed filing in main or overflow files."""
    for r in rows:
        cik, member = r["cik"], r["_member"] or ""
        obj = json.loads(r["_json"])
        if "-submissions-" in member:
            lists = obj
        else:
            biz = (obj.get("addresses") or {}).get("business") or {}
            yield ("C", (cik, obj.get("name"), obj.get("sic"), obj.get("sicDescription"), joined(obj.get("tickers")),
                         joined(obj.get("exchanges")), obj.get("entityType"), member,
                         obj.get("website"), biz.get("city"), biz.get("stateOrCountry"), obj.get("fiscalYearEnd"),
                         REGION.get((biz.get("stateOrCountry") or "").strip())))
            lists = (obj.get("filings") or {}).get("recent") or {}
        need = bpairs.value.get(cik)
        acc = lists.get("accessionNumber") or []
        if not need or not acc:
            continue

        def col(key, i):
            v = lists.get(key)
            return v[i] if isinstance(v, list) and len(v) == len(acc) else None
        for i, a_ in enumerate(acc):
            if a_ in need:
                yield ("F", (cik, a_, col("form", i), col("items", i), col("primaryDocDescription", i), member))


res = bronze.rdd.mapPartitions(parse).collect()
companies = {}
filings = {}
for tag, row in res:
    if tag == "C":
        companies[row[0]] = row            # one main file per company
    else:
        filings[(row[0], row[1])] = row    # a filing listed in both main and overflow keeps one row

cs = StructType([StructField(n, StringType(), True) for n in
                 ("cik", "name", "sic", "sic_description", "tickers", "exchanges", "entity_type", "source_member",
                  "website", "business_city", "business_state", "fiscal_year_end", "business_region")])
fs = StructType([StructField(n, StringType(), True) for n in
                 ("cik", "accession_number", "form", "items", "primary_doc_description", "source_member")])
company_df = spark.createDataFrame([tuple(None if x is None else str(x) for x in r) for r in companies.values()], cs)
filing_df = spark.createDataFrame([tuple(None if x is None else str(x) for x in r) for r in filings.values()], fs)

# ---- checks
have = set(companies)
need_ciks = {r["cik"] for r in ciks.collect()}
missing_main = len(need_ciks - have)
blank_name = sum(1 for r in companies.values() if not (r[1] or "").strip())
ok1 = missing_main == 0
found = set(filings)
needed = {(c, x) for c, s in pairs.items() for x in s}
missing_pairs = len(needed - found)
ok2 = missing_pairs == 0
odd_items = sum(1 for r in filings.values() if not ITEMS_OK.match((r[3] or "").strip()))
ok3 = True
failed = not (ok1 and ok2 and ok3)
ok = lambda b: "OK" if b else "FAIL"
print("CHECK companies: needed=%d main_files_found=%d missing=%d -> %s (blank name: %d, informational)"
      % (len(need_ciks), len(have), missing_main, ok(ok1), blank_name))
print("CHECK filings: needed=%d found=%d missing=%d -> %s" % (len(needed), len(found), missing_pairs, ok(ok2)))
print("CHECK items_format: rows=%d unusual_format=%d (informational) -> OK" % (len(filings), odd_items))
for idx, label in ((8, "website"), (9, "business_city"), (10, "business_state"), (11, "fiscal_year_end")):
    filled = sum(1 for r in companies.values() if str(r[idx] or "").strip())
    print("INFO company field %s: filled for %d of %d companies (informational)" % (label, filled, len(companies)))
no_region = sum(1 for r in companies.values() if str(r[10] or "").strip() not in ("", "XX") and r[12] is None)
print("INFO company field business_region: filled for %d companies; state code present but not in the SEC list: %d (informational)"
      % (sum(1 for r in companies.values() if r[12]), no_region))
print("8-K rows with non-empty items:", sum(1 for r in filings.values() if r[2] in ("8-K", "8-K/A") and (r[3] or "").strip()),
      "of", sum(1 for r in filings.values() if r[2] in ("8-K", "8-K/A")), "(informational)")

company_df.write.format(fmt).mode("overwrite").option("overwriteSchema", "true" if fmt == "delta" else "false").save(out + "/company")
filing_df.write.format(fmt).mode("overwrite").option("overwriteSchema", "true" if fmt == "delta" else "false").save(out + "/filing_items")
print("WROTE", out, "(company, filing_items)")
print("RESULT:", "FAIL" if failed else "ALL CHECKS PASSED")
spark.stop()
sys.exit(1 if failed else 0)
