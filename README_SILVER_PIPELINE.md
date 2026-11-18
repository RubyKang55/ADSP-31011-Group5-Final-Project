# SEC Financial Health Pipeline — Bronze → Silver → Silver Enriched

> **Historical scope:** SEC Financial Statement Data Sets (FSDS), publication quarters **2009 Q1–2026 Q3** (71 ZIP quarters); SEC EDGAR Submissions and Company Facts bulk snapshot dated **2026-11-11**.  
> **Platform:** Google Cloud Storage (GCS), Dataproc Serverless, PySpark, Delta Lake.  
> **GCP project:** `sec-fin-lakehouse-g5` · **Bucket:** `sec-fin-lakehouse-g5-lake`.  
> **Build status (2026-11-18):** Silver and the published Silver Enriched v3 snapshot were built; the final Silver Enriched job passed its prewrite and postwrite QA. **All enriched financial values are provisional, not accounting-approved or Gold-approved.**

## 1. Overview

This document describes both transformations:

1. **Bronze → Silver:** Convert FSDS SUB/NUM records and EDGAR JSON snapshots into structured, validated Delta tables, preserving original evidence and separating exceptions.
2. **Silver → Silver Enriched:** Map a limited set of US-GAAP concepts, derive candidate fiscal quarters, choose filing observations, construct direct/instant/YTD quarterly candidates, reconcile differences, and publish **one provisional candidate per company × fiscal year × fiscal quarter × metric**.

**Do not confuse `source_quarter` with a company's fiscal quarter.** An FSDS source quarter indicates the SEC ZIP's publication quarter. Silver Enriched derives *candidate* fiscal periods separately from filing metadata.

### Architecture and current lineage

```text
BRONZE (Delta)
├── bronze/sub ───────────────┐
├── bronze/num ───────────────┤
│                             ▼
│                        SILVER /fsds/<publication-year-scope>/
│                        ├── filing
│                        ├── fact_reported ────────────────┐
│                        ├── fact_missing_values           │
│                        ├── fact_invalid_dates             │
│                        ├── fact_unmatched_filings          │
│                        └── fact_segmented                  │
│                                                             │
├── bronze/edgar_submissions → SILVER /edgar/submissions/20261111/filing
└── bronze/edgar_companyfacts → SILVER /edgar/companyfacts/20261111/fact
                                                              │
                                config/metric_map.csv ────────┤
                                                              ▼
SILVER ENRICHED (FSDS-derived, all Delta)
  source_history_v1 → fiscal_calendar_v1 → observation_selection_v1
      → quarterly_candidates_v1 → reconciled_candidates_v1
      → quarterly_silver_enriched_v3

EDGAR Silver is built and validated as a separate reference source. The present
Enriched 01–06 jobs DO NOT JOIN EDGAR Submissions/Company Facts Silver.
```

The current snapshot is **not** a continuously updated EDGAR monitoring product. It is a historical build; incremental/live filings, Notes, and Gold analytics are separate workstreams.

## 2. Repository layout

This README uses the **final renamed script filenames**. Keep the existing Dataproc wrapper and configuration alongside them.

```text
ADSP-31011-Group5-Final-Project/
├── code/
│   ├── submit_batch.sh
│   ├── silver_01_build_fsds.py
│   ├── silver_02_build_edgar_submissions.py
│   ├── silver_02_verify_submissions.py
│   ├── silver_03_build_edgar_companyfacts.py
│   ├── silver_03_verify_companyfacts.py
│   ├── silver_run_fsds.py
│   ├── enriched_01_source_history.py
│   ├── enriched_02_fiscal_calendar.py
│   ├── enriched_02_verify_calendar.py
│   ├── enriched_03_observation_selection.py
│   ├── enriched_04_quarterly_candidates.py
│   ├── enriched_05_reconciliation.py
│   └── enriched_06_publish.py
├── config/
│   ├── metric_map.csv                   # REQUIRED by enriched_01
│   └── metric_selection_policy.yaml     # if retained: documentation, not executed
└── README_SILVER_PIPELINE.md
```

`silver_run_fsds.py` must contain `Path('code/silver_01_build_fsds.py')`, rather than the pre-rename filename. `submit_batch.sh` must support the documented syntax, upload the named script, and provide its `--bucket` argument. Older filenames in *historical derivation* comments are references, not runtime dependencies.

**Dependencies:** This repository assumes already-ingested Bronze Delta data, GCP credentials, `gcloud`, access to the bucket, and a Dataproc Serverless Spark runtime with Delta Lake support. Python syntax checks on a local computer do not substitute for a Dataproc execution test. The wrapper/cluster configuration is managed separately.

## 3. GCS directory layout

The current retained Lakehouse directories are:

```text
gs://sec-fin-lakehouse-g5-lake/lakehouse/
├── bronze/
├── config/
│   └── metric_map.csv
├── silver/
│   ├── fsds/
│   │   ├── 2009q1__2009q2__2009q3__2009q4/
│   │   │   ├── filing/
│   │   │   ├── fact_reported/
│   │   │   ├── fact_missing_values/
│   │   │   ├── fact_invalid_dates/
│   │   │   ├── fact_unmatched_filings/
│   │   │   └── fact_segmented/
│   │   ├── ...
│   │   └── 2026q1__2026q2__2026q3/
│   └── edgar/
│       ├── submissions/20261111/filing/
│       └── companyfacts/20261111/fact/
└── silver_enriched/
    ├── source_history_v1/
    ├── fiscal_calendar_v1/
    ├── observation_selection_v1/
    ├── quarterly_candidates_v1/
    ├── reconciled_candidates_v1/
    └── quarterly_silver_enriched_v3/
```

These are **GCS Delta table paths**, not Python filenames. Renaming Python scripts does not rename or migrate these locations. Previous experimental candidate/pilot/staging directories have been removed from the documented current layout; never rely on those paths.

## 4. Bronze → Silver: three build jobs

### 4.1 FSDS SUB + NUM → Silver (`silver_01_build_fsds.py`)

**Inputs:** `lakehouse/bronze/sub` and `lakehouse/bronze/num` (Delta). The builder filters `_quarter` to each requested **source publication year**, from 2009 through 2026 (2026 Q1–Q3 only). Each run creates a separate year-scope directory, such as `silver/fsds/2025q1__2025q2__2025q3__2025q4/`.

**Transformations**

1. **Extract SUB filings:** Select accession number (`adsh`), CIK, company name, form, filed/accepted dates, report period, fiscal-year metadata, and source provenance; parse dates/timestamps.
2. **Type NUM facts:** Parse fact end date (`ddate`), duration in quarters (`qtrs`), and numeric value into `Decimal(38,12)` while retaining raw strings and provenance.
3. **Link NUM to SUB:** Left-join on **both** `adsh` and `source_quarter`. An `adsh`-only join could produce incorrect cross-quarter matches.
4. **Validate:** Test filing uniqueness in the annual scope, join cardinality against Bronze NUM, required identifiers, valid dates/durations, numeric conversion, and decimal precision.
5. **Separate main facts from exceptions:** Exclude segmented/co-registrant data from the primary `fact_reported` table, while retaining it in `fact_segmented` and leaving original Bronze untouched.
6. **Write six independent Delta tables:** Write only on explicit request, verify the stored row counts, and refuse to overwrite pre-existing committed tables.

| Silver FSDS table | Purpose |
|---|---|
| `filing` | Filing-level metadata from SUB; used again for fiscal-calendar inference |
| `fact_reported` | Non-segmented, linked, populated numeric facts; **primary input for Enriched** |
| `fact_missing_values` | NUM rows with missing values |
| `fact_invalid_dates` | Invalid/implausible fact-end-date exceptions |
| `fact_unmatched_filings` | NUM rows without a matching SUB filing |
| `fact_segmented` | Segmented/co-registrant facts, separated from the main analysis fact set |

Exception categories can **overlap** and must not be summed as though they were disjoint partitions. The FSDS builder does **not** globally deduplicate reported facts, determine a company's fiscal quarter, or approve accounting values.

**Read-only example** (does not create Delta tables):

```bash
bash code/submit_batch.sh silver_01_build_fsds.py --year=2025
```

**Historical build orchestration** (`silver_run_fsds.py`): checks year scopes, submits missing work using the FSDS builder and `submit_batch.sh`, validates six committed Delta tables per year, and checks schema consistency. It is a *snapshot/first-commit-oriented* runner, not a general-purpose Delta version manager.

```bash
python code/silver_run_fsds.py --year 2025
python code/silver_run_fsds.py --all
```

The runner skips complete existing years. Its `--write-silver` mode can create missing scopes, **so do not use it casually on the completed bucket**. It can submit billable Dataproc jobs. Do not manually delete a partially committed year to force an automatic rerun; investigate and use the builder's guarded `--resume` only when appropriate.

### 4.2 EDGAR Submissions JSON → Silver (`silver_02_build_edgar_submissions.py`)

**Input:** `lakehouse/bronze/edgar_submissions`, filtered to `_fetched_date = '20261111'`.  
**Output:** `lakehouse/silver/edgar/submissions/20261111/filing`.

**Transformations**

1. Expand each company JSON's `filings.recent` arrays and its optional historical overflow JSON into individual filing records.
2. Validate alignment of accession number, form, filing date, and report date arrays; validate accession number and issuer CIK.
3. Group by `(cik, accession_number)`, examine duplicates and material metadata conflicts.
4. Choose **one deterministic record per key** where duplicate metadata passes checks: prefer the main source over overflow, then apply stable tie-breakers; retain candidate counts, duplicate flags, and source provenance.
5. Parse filing/report dates, save a standalone Delta snapshot only if explicitly authorized, and independently validate the result using `silver_02_verify_submissions.py`.

| Snapshot QA | Observed count |
|---|---:|
| Bronze JSON rows | 997,849 |
| Expanded filing entries | 27,399,605 |
| Duplicate `(CIK, accession)` keys | 26 |
| Persisted unique filings | **27,399,579** |

Numbers above are **2026-11-11 snapshot-specific assertions** embedded in the builder and QA script; this is not a date-agnostic/incremental writer.

**Read-only inspection and postwrite QA:**

```bash
bash code/submit_batch.sh silver_02_build_edgar_submissions.py
bash code/submit_batch.sh silver_02_verify_submissions.py
```

### 4.3 EDGAR Company Facts JSON → Silver (`silver_03_build_edgar_companyfacts.py`)

**Input:** `lakehouse/bronze/edgar_companyfacts`, for the inspected 2026-11-11 bulk snapshot.  
**Output:** `lakehouse/silver/edgar/companyfacts/20261111/fact`.

**Transformations**

1. Parse each JSON and verify issuer CIK consistency, expected JSON structure and relevant source dates.
2. Traverse `facts → taxonomy → tag → units → unit → [fact entries]`.
3. Emit **one row for each original numeric fact entry**, including repeated reports of the same financial period. Keep taxonomy, tag, unit, optional start date, end date, filing accession, filed date, frame, and source file/member provenance.
4. Parse JSON floats as `Decimal`; store `value_text` as a string, rather than converting through Spark `double`. It preserves the parsed decimal value, **not necessarily the raw JSON number's byte-for-byte spelling**.
5. Check structural integrity and snapshot-specific expected counts; create a new Delta dataset only with explicit write flags. Run the independent postwrite verifier for dates, uniqueness of source fact indices, source fields, and other semantic integrity checks.

| Snapshot QA | Observed count |
|---|---:|
| Source JSON documents | 20,571 |
| Flattened numerical fact rows | **126,843,581** |
| Facts with a start date | 75,766,785 |
| Facts without a start date | 51,076,796 |

**Read-only inspection and postwrite QA:**

```bash
bash code/submit_batch.sh silver_03_build_edgar_companyfacts.py
bash code/submit_batch.sh silver_03_verify_companyfacts.py
```

The EDGAR Silver tables retain valuable source history, but are **not** automatically merged into FSDS-driven Silver Enriched in the current pipeline.

## 5. Silver → Silver Enriched: metric selection and normalization

### 5.1 Metric map prerequisite

`enriched_01_source_history.py` reads:

```text
gs://sec-fin-lakehouse-g5-lake/lakehouse/config/metric_map.csv
```

The current CSV defines **8 metrics using 10 US-GAAP tags** (USD, `approval_status = pending_validation`). The builder validates the expected metric/tag counts and status.

| Metric | US-GAAP tag(s) |
|---|---|
| `revenue` | `Revenues`; `RevenueFromContractWithCustomerExcludingAssessedTax`; `SalesRevenueNet` |
| `net_income` | `NetIncomeLoss` |
| `operating_income` | `OperatingIncomeLoss` |
| `total_assets` | `Assets` |
| `total_liabilities` | `Liabilities` |
| `stockholders_equity` | `StockholdersEquity` |
| `operating_cash_flow` | `NetCashProvidedByUsedInOperatingActivities` |
| `capital_expenditures` | `PaymentsToAcquirePropertyPlantAndEquipment` |

The three revenue tags are **not inherently interchangeable**; their overlap and numeric conflicts require review. A policy YAML file, if retained in `config/`, is documentation and **is not read by the current builders**. Do not overwrite the already reviewed GCS metric-map CSV while reorganizing GitHub.

### 5.2 The six Enriched stages

Each script defaults to **read-only preflight**. On a new, isolated output path, write mode requires a stage-specific `--write-*` flag and `--confirm-scope=full_2009__2026q3`. Existing output paths intentionally refuse writes.

| Stage | Script | Input | Output under `silver_enriched/` | Persisted rows / groups |
|---|---|---|---|---:|
| 1. Source history (6A) | `enriched_01_source_history.py` | Annual FSDS Silver `fact_reported` + metric map | `source_history_v1` | 8,085,224 rows |
| 2. Fiscal calendar (6B) | `enriched_02_fiscal_calendar.py` | Source history + annual FSDS Silver `filing` | `fiscal_calendar_v1` | 8,085,224 rows |
| 3. Observation selection (6C) | `enriched_03_observation_selection.py` | Fiscal-calendar candidates | `observation_selection_v1` | 5,097,890 strict groups |
| 4. Quarterly calculation (6D) | `enriched_04_quarterly_candidates.py` | Selected observations | `quarterly_candidates_v1` | 5,086,292 candidates |
| 5. Reconciliation (6E) | `enriched_05_reconciliation.py` | Quarterly candidates | `reconciled_candidates_v1` | 5,086,292 candidates |
| 6. Publish (6F v3) | `enriched_06_publish.py` | Reconciled candidates | **`quarterly_silver_enriched_v3`** | **2,368,173 metric-quarter groups** |

#### Stage 1 — Map reported source history

Read each FSDS annual `fact_reported` Delta table, union the 18 source-year scopes, join the metric map by `(tag, uom)`, retain exact filing/source provenance, and classify invalid duration or missing source fields. No fiscal normalization, deduplication, or accounting approval is performed. Output: `source_history_v1`.

#### Stage 2 — Derive provisional fiscal calendar

Read the 6A table and annual FSDS `filing` data. Derive a candidate fiscal-year-end anchor from a **unique 10-K / fiscal period FY** annual end date for each `(CIK, fiscal year)`. Project quarterly end dates backwards in three-month increments, with **±15 days** of date tolerance. Flag missing/multiple anchors or filing identity mismatches. Output remains provisional and retains all source rows. Use `enriched_02_verify_calendar.py` for an additional independent read-only postwrite check.

#### Stage 3 — Select filing observations

Group facts by strict identity including CIK, metric, XBRL Tag, taxonomy version, unit, period type/date/duration and candidate fiscal year/quarter. Within each strict group, select the **latest periodic filing** (`10-K`, `10-Q`, `10-K/A`, `10-Q/A`) when available; otherwise, use the **latest other-form fallback**. Preserve source counts, timestamps, and conflicts; no cross-tag accounting equivalence is asserted.

#### Stage 4 — Build quarterly values

For period-end **balance-sheet** metrics, generate `instant_balance` candidates. For flow metrics, use direct one-quarter facts (`direct_quarter`) and construct Q2–Q4 candidates by subtracting adjacent cumulative YTD values (`ytd_difference = current YTD − previous YTD`). Preserve rows even when YTD cannot be computed, mark missing prior values and other anomalies, and do not mistake arithmetic for an accounting audit.

#### Stage 5 — Reconcile candidates

Compare Direct and YTD candidates using **exact CIK, metric, Tag, taxonomy, unit, candidate fiscal period, and period end**. Flag arithmetic matches, mismatches, missing comparison candidates, and possible cross-tag collisions. No input rows are silently removed; all 5,086,292 candidates remain traceable.

#### Stage 6 (v3) — Publish a single quarterly metric candidate

For each `(cik_normalized, fiscal_year, fiscal_quarter, metric)`:

- For balance-sheet metrics, prefer **instant** values.
- For flow metrics, prefer a **direct quarter**; use a **YTD difference** as fallback only if the script's narrow source/calculation/reconciliation conditions permit.
- Select a deterministic, source-traceable proposed candidate. If different preferred values, Tags, fiscal-period ends, or source quality checks raise material uncertainty, leave the published `metric_value` **NULL** and label the record `review_*`.
- Taxonomy-version-only variation may remain provisional where preferred Tag/value/end agree and other safeguards pass.
- Keep the selected source filing and calculation method. **Never mark a row Gold-approved.**

### 5.3 Published schema: columns to use carefully

| Column | Interpretation |
|---|---|
| `cik_normalized`, `fiscal_year`, `fiscal_quarter`, `metric` | Output grouping key; one row per combination |
| `metric_value` | **Provisional** value available for analysis; NULL when withheld for review |
| `proposed_candidate_value` | Proposed source-backed value even in review cases; **do not substitute blindly** for `metric_value` |
| `silver_quality_status` | `provisional_*` vs `review_*` quality decision |
| `selected_calculation_method` | `direct_quarter`, `instant_balance`, `ytd_difference` |
| `selected_tag`, `selected_taxonomy` | Selected XBRL source concept and version |
| `source_accession_number`, `source_filing_form`, `source_filing_date` | Source filing provenance |
| `taxonomy_version_variation` | Indicates more than one preferred taxonomy version |
| `gold_approved`, `accounting_basis_verified`, `asof_consistency_verified` | All `false` in the published v3 snapshot |

## 6. Build results and quality evidence

### 6.1 Final Silver Enriched snapshot

**Persisted Delta path:**

```text
gs://sec-fin-lakehouse-g5-lake/lakehouse/silver_enriched/quarterly_silver_enriched_v3/
```

**Confirmed Dataproc publish batch:** `926fdb5ff3764453823e9cedb5ccecba` on **2026-11-18**. The job reported `PASS: STEP 6F v3 SILVER ENRICHED PUBLISHED; ALL VALUES PROVISIONAL.` with matching prewrite and postwrite summaries.

| Postwrite QA | Count |
|---|---:|
| Total company × fiscal-year × fiscal-quarter × metric groups | **2,368,173** |
| Non-NULL `metric_value` (provisional) | **2,064,441 (87.2%)** |
| NULL `metric_value` (review held) | **303,732 (12.8%)** |
| Missing `proposed_candidate_value` | 0 |
| `gold_approved = true` | 0 |

| Chosen calculation method | Provisional non-NULL | Review NULL |
|---|---:|---:|
| Direct quarter | 739,915 | 129,609 |
| Instant balance | 928,941 | 43,951 |
| YTD difference | 395,585 | 130,172 |
| **Total** | **2,064,441** | **303,732** |

Review-held records: conflicting preferred values **141,807**, selected calculation quality **119,894**, Direct/YTD mismatch **30,146**, multiple XBRL tags **11,885** (totals: **303,732**).

**Interpretation:** The **87.2%** figure measures the proportion of published groups with a *non-NULL provisional candidate*, **not** 87.2% accounting accuracy. The source's exact XBRL start-date/context alignment, taxonomy comparability, amendments and point-in-time consistency still require independent validation.

### 6.2 Important distinctions

- **FSDS 71 publication quarters** describe the bulk ZIP archive coverage, not 71 fiscal quarters for each issuer.
- **EDGAR Submissions 27.4M filing rows** are a deduplicated snapshot of filing records, not 27.4M companies.
- **EDGAR Company Facts 126.8M rows** are individual numerical observations, not 126.8M unique financial metrics.
- **Enriched 2.37M groups** are company/fiscal-period/metric candidates, not 2.37M verified accounting facts.
- The EDGAR source and the FSDS historical source may overlap but **have not been independently reconciled at exact XBRL context level in 6A–6F**.

## 7. Commands and operational safety

Run from the repository root. The existing `code/submit_batch.sh` accepts a script basename, uploads it to GCS, and passes the target bucket to Dataproc.

### 7.1 Static syntax check (local, no Spark job)

```bash
python -m py_compile code/silver_*.py code/enriched_*.py
```

This checks syntax but **not** GCS access, Spark schema compatibility, data quality or stored results.

### 7.2 Read-only Dataproc verification (optional, billable)

```bash
# Silver: existing snapshot verification
bash code/submit_batch.sh silver_02_verify_submissions.py
bash code/submit_batch.sh silver_03_verify_companyfacts.py

# Silver Enriched: preflight uses the stored previous-stage inputs
bash code/submit_batch.sh enriched_01_source_history.py
bash code/submit_batch.sh enriched_02_fiscal_calendar.py
bash code/submit_batch.sh enriched_02_verify_calendar.py
bash code/submit_batch.sh enriched_03_observation_selection.py
bash code/submit_batch.sh enriched_04_quarterly_candidates.py
bash code/submit_batch.sh enriched_05_reconciliation.py
bash code/submit_batch.sh enriched_06_publish.py
```

These scripts run without write flags; they **do not** recreate existing tables. The 6A–6F preflights can be resource-intensive because they recompute the candidate lineage. They are examples for targeted validation, **not a recommendation to rerun all steps now**.

### 7.3 Write flags (documentation only — do not rerun on the present paths)

| Script | Write controls |
|---|---|
| `silver_01_build_fsds.py` | `--year=YYYY --write-silver`; special guarded `--resume` for a *manually investigated* partial year |
| `silver_02_build_edgar_submissions.py` | `--write-silver --confirm-scope=20261111` |
| `silver_03_build_edgar_companyfacts.py` | `--write-silver --confirm-scope=20261111` |
| `enriched_01_source_history.py` | `--write-enriched-candidates --confirm-scope=full_2009__2026q3` |
| `enriched_02_fiscal_calendar.py` | `--write-calendar --confirm-scope=full_2009__2026q3` |
| `enriched_03_observation_selection.py` | `--write-selection --confirm-scope=full_2009__2026q3` |
| `enriched_04_quarterly_candidates.py` | `--write-candidates --confirm-scope=full_2009__2026q3` |
| `enriched_05_reconciliation.py` | `--write-reconciled --confirm-scope=full_2009__2026q3` |
| `enriched_06_publish.py` | `--write-published --confirm-scope=full_2009__2026q3` |

**Existing destinations must be preserved.** Writers use explicit authorization and `mode('errorifexists')` (and/or target checks). A new backfill, date snapshot, live feed, or revised policy requires deliberately versioned targets and corresponding code changes—not just running these write flags again. GCS Console deletions/overwrites bypass Python safeguards.

### 7.4 Quick read-only path checks

```bash
gcloud storage ls gs://sec-fin-lakehouse-g5-lake/lakehouse/silver/
gcloud storage ls gs://sec-fin-lakehouse-g5-lake/lakehouse/silver_enriched/
gcloud storage ls gs://sec-fin-lakehouse-g5-lake/lakehouse/silver_enriched/quarterly_silver_enriched_v3/_delta_log/
```

Listing files verifies their presence, **not Delta row counts or accounting correctness**.

## 8. Known limitations and future work

- **Provisional fiscal calendar:** Fiscal-quarter mapping is inferred from 10-K annual anchors and a tolerance window. Certain calendar shifts, 52/53-week years, amendments and mismatched context periods need further validation.
- **FSDS duration granularity:** FSDS `qtrs` is not an exact period start. Adjacent YTD subtraction can be arithmetically valid without matching the issuer's actual reported quarter; independently check start/end contexts for representative issuers.
- **Accounting definitions and Tags:** Alternative revenue tags, taxonomy versions, source amendments and filing timing can change interpretation. Quality labels flag many—not necessarily all—ambiguities.
- **Fixed snapshot assumptions:** Both EDGAR builders and their independent verification scripts use hard-coded **2026-11-11** expectations; FSDS historical and Enriched stages use a fixed **2009–2026 Q3** range.
- **Gold layer:** Derive growth, margin, leverage and financial-health measures only after an explicit verification/approval policy. No row is currently Gold-approved.
- **Future live integration:** EDGAR Silver is separately built and verified; the Enriched pipeline does not yet union or reconcile the team's live EDGAR polling data, bulk Company Facts, Notes, or their exact XBRL context metadata.

**Recommended next validation:** Compare a bounded sample (e.g., Apple and other issuers) against the original SEC 10-K/10-Q statements, focusing on fiscal quarter boundaries, Q4 derivation, YTD fallback, amendments and tagged concept meanings. Review status/coverage by issuer and year before using the data in downstream financial-health dashboards.
