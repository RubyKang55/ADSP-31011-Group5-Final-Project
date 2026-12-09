# Data quality, EDA and data quirks

Every Spark job checks its output before writing and exits with an error if a check fails. This page collects the exploratory data analysis on Bronze, the Notes EDA, and the data quirks that later layers handle. Layer-specific checks are on each layer's page; the hand check against sec.gov (75 of 75 values) is in [05_gold_platinum_snowflake_app.md](05_gold_platinum_snowflake_app.md), section 5a.

## At a glance

**EDA: coverage, missing values and outliers.** Coverage is thin before 2011 (477 filers in 2009 against about 6,900 to 8,500 a year from 2011), so few companies are scored before 2011. The chart shows the share of values withheld for review by metric: cash-flow values most often (22.2%), because they are reported year to date; balance-sheet values least (3.4% to 6.0%). Note texts have extreme outliers (median 10 characters, longest 590,563), so long notes are split into search chunks.

![EDA: coverage, missing values and outliers](images/1796846847738_image.png)

**How the findings shaped Silver.** 8.5% of facts use company-specific tags, so many XBRL tags are mapped to 8 standard metrics; 48.1% of facts repeat across filings, so one value is kept per company, period and metric; 3.4% of filings are later amended, so values follow the filing version. Year-to-date figures become quarters (Q4 = FY minus 9M) only when the reporting periods align, and 99.93% of balance sheets pass the identity check.

![From data quality issues to cleaning rules](images/1796846883586_image.png)

## 1. Bronze EDA results, full history 2009-2026

Run 2026-11-11 with `code/eda_bronze.py`. One Spark query per question over all of Bronze. CSVs are in `gs://sec-fin-lakehouse-g5-lake/eda/`.

| Question | Result | What it means |
|---|---|---|
| Filers and filings per year, by form | 2009: 477 filers, 941 filings. 2010: 1,504 and 3,903. From 2011 on: about 6,900 to 8,500 filers and 20,000 to 32,700 filings a year. 2026 is partial (Q1-Q3): 7,059 filers, 20,399 filings | **2009-2010 are thin**, and coverage jumps in 2011. Compare peers only from 2011 on. The jump is probably the XBRL phase-in for smaller companies (not verified) |
| Top tags by number of companies | Assets 17,065; LiabilitiesAndStockholdersEquity 16,123; NetIncomeLoss 15,912; operating cash flow 15,893; StockholdersEquity 15,453. No revenue tag appears in the top 25 | Balance sheet, net income and cash flow tags are comparable across companies. **Revenue is spread over many tags**, so the `metric_map` with priority is needed |
| % of facts on custom tags (`version = adsh`) | 16,000,979 of 188,865,277 facts = **8.47%**. By year: highest 12.69% (2009), lowest 6.96% (2017) | About 1 in 12 facts cannot be compared across companies |
| Duplicate facts per (cik, tag, ddate, qtrs, uom), consolidated facts without segments | 99,478,438 rows collapse to 51,624,980 distinct keys. 27,771,538 keys repeat. **47,853,458 excess rows = 48.1%** | Nearly half of consolidated facts are repeats (each 10-K repeats prior-year figures). Silver's "latest filing wins" rule is essential. Whether the repeats have different values was not measured |
| Share of filings later amended | 15,125 of 440,233 filings superseded (`prevrpt = 1`) = **3.44%**. 26,009 filings are amendment forms (/A) = 5.91% | Numbers change after filing for a small but real share of filings |
| Balance sheet identity: Assets vs LiabilitiesAndStockholdersEquity within 1% | 849,954 of 850,556 balance sheets pass = **99.93%** (602 fail) | Bronze data is internally consistent. This is a simple version. The full Assets = Liabilities + Equity check belongs in Silver |

Notes: the duplicate and balance-sheet queries use consolidated facts only (`coreg` empty and no `segments`).


## 2. Notes EDA results (run 2026-11-13, `code/eda_notes.py`; CSVs in `gs://sec-fin-lakehouse-g5-lake/eda_notes/`)

| Question | Result | What it means, and limits |
|---|---|---|
| Volume | 891,713 filings; about 887.9 M rows over 8 tables (`num` 411,097,501; `pre` 284,802,844; `txt` 52,223,180) | Filings per year grow from about 1 K in 2009 to about 100 K in 2023 to 2025. 2026 is partial (to October) |
| Do monthly files overlap quarterly ones? | 0 filings appear in more than one file | No duplicates today. Recheck when the SEC rolls monthly files into a new quarter |
| Do Notes filings join to FSDS on `adsh`? | Only 49.37% (440,223 of 891,713) are also in FSDS `sub` | Likely because the Notes data also holds other filing types with cover-page data (for example, the most common tags are cover-page tags such as `EntityRegistrantName`, in 891,330 filings). **Not yet verified by form type**; join on `adsh` and expect about half to match |
| Note types in `txt` | Most common text blocks by number of filings: Commitments and Contingencies 300,663; Income Taxes 270,525; Accounting Pronouncements 274,747; Debt 219,276 | Use text-block tags (names ending in `TextBlock`) for note search, because most `txt` rows are short cover-page values |
| Text length | Median 10 characters; 90th percentile 1,909; 99th 13,295; maximum 590,563 | The median is tiny for the reason above. Long notes are the exception, so plan chunking |
| Empty text | 87,792 rows (0.17%) | Negligible |
| Stored text length vs `srclen` and `txtlen` | `srclen` > `txtlen` in 36.17% of rows. The stored text is shorter than `txtlen` in 22.98% of rows (12,001,847), a flat 20% to 30% every year | Per the Notes data dictionary, `srclen` is the byte size of the original value and `txtlen` the length of the whitespace-normalized value. Samples show gaps of only 1 to 6 characters for long notes, blank originals for the 8,114 empty rows, and no size cap, so this looks like whitespace handling, not truncation. That is a reading of samples, not proof. Use `value` as delivered and do not assume `length(value) = txtlen`. |
| Facts with a dimension (segment or other breakdown) | 16% in 2009, about 58% to 60% in 2012 to 2023, 63.93% in 2026 | Most Notes numbers are breakdowns, which is what segment, debt and lease questions need |
| Coverage of 10-K and 10-Q filings by note type (guessed tag patterns) | Segment: 51% to 57% in 2011 to 2024, then 87.69% (2025) and 92.91% (2026). Lease: 4.14% (2009), 24.82% (2012), 75.15% (2019), about 61% to 64% since 2021. Debt: 72% to 85% | The 2025 segment jump and the 2019 lease jump probably follow new accounting rules (segment expense disclosures, lease standard). **That is an interpretation, not verified.** The debt figure is overstated: the pattern also catches debt-securities investment notes (61,620 filings) |



## 3. Data quirks found (use these in EDA)

1. **2009q1 contains only header lines.** All four tables have 0 data rows, so the SEC data effectively starts in 2009 Q2. The ZIP is kept so the file count is complete.
2. **Quoted fields can contain tabs.** In `num` 2026q3, 22 lines from one filing (`0001628280-26-051793`, an investment company) have quoted text fields with embedded tabs. A plain tab split shifted the columns. Bronze now uses a CSV-aware parse for any line containing a quote.
3. **Columns change over time.** Some `num` and `sub` columns exist only in later quarters (for example `segments`), so Bronze unions columns by name and leaves older quarters empty there.
4. **62 EDGAR `companyfacts` files are empty (`{}`).** They are probably entities with no facts. Bronze keeps them as delivered. Silver should skip them.
5. **8 `companyfacts` files have no `cik` key** (small files for investment funds and variable accounts, such as Pruco Life and John Hancock funds). The CIK is in the file name. Silver should take the CIK from the file name (the `cik` column in Bronze), not from inside the JSON.
6. **Notes `txt`: the note text is the last column and contains raw tabs** (tables inside notes). Bronze splits on the first (columns minus 1) tabs and keeps the rest as the value.
7. **Notes: other tables have stray, unclosed quote characters in text fields.** A CSV-aware parse would swallow tabs and strip quotes, so Bronze uses a plain split on tabs. The exception is `dim`: from 2022q4 its `segments` field is genuinely quoted and holds tabs, so `dim` keeps the CSV-aware rule.
8. **Notes file names and sizes.** Quarterly files are `<yyyy>q<n>_notes.zip` (2009q1 to 2025q3) and monthly files are `<yyyy>_<mm>_notes.zip` (Oct 2025 onward). The SEC page lists sizes in MiB. The SEC may later roll monthly files into quarterly ones. Today no filing appears in two files.
9. **Only about half (49.37%) of Notes filings join to FSDS on `adsh`.** Most Notes tags are cover-page values. Filter `txt` to `TextBlock` tags for note text.

