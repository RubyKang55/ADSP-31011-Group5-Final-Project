# SEC Financial Health Pipeline

**Historical SEC filings → structured Silver tables → quarterly financial metrics with traceable sources**

This project builds a financial-data lakehouse using public filings from the U.S. Securities and Exchange Commission (SEC). It combines historical **Financial Statement Data Sets (FSDS)** with **EDGAR Submissions** and **EDGAR Company Facts** to produce a consistent, company-by-company view of quarterly financial performance.

The primary deliverable is a Delta table called **`final_silver_enriched_v1`**: one row per **company (CIK) × fiscal year × fiscal quarter × financial metric**, with the selected value, calculation method, filing information, company attributes, and data-quality diagnostics.

> **Scope of this README:** The original, published Silver / Silver Enriched **v1 pipeline** represented by the Python scripts in this repository. Experimental AS-OF / v2 scripts are not part of the production path described here.

## 1. Data sources

| Source | What it contains | How we use it |
|---|---|---|
| **SEC FSDS** | Reported numeric facts (`NUM`) and filing metadata (`SUB`) from historical quarterly data sets | Main source for financial values, XBRL tags, report periods, filing identifiers, and company metadata |
| **EDGAR Submissions** | Filing history, including accession number, form type, filing/report dates, and source document metadata | Link FSDS filings to EDGAR records and check filing provenance |
| **EDGAR Company Facts** | Company-reported XBRL facts organized by taxonomy, tag, unit, period, value, and filing | Cross-check the *selected source observation* against another SEC data representation; report matching and period diagnostics |
| **`config/metric_map.csv`** | Project-defined mapping of SEC US-GAAP tags into business metrics | Limits the enriched output to **8 financial metrics represented by 10 XBRL tags** |

**Time coverage:** FSDS source quarters **2009 Q1–2026 Q3** (71 source-quarter files, processed in 18 annual groups). EDGAR Submissions and Company Facts are based on the **2026-11-11 bulk snapshot**. These are historical snapshots, **not a continuously updating live feed**. The quarter in an FSDS download filename is the *publication/source quarter*, not necessarily the fiscal quarter of every fact inside it.

The metric scope covers revenue, net income, operating income, operating cash flow, capital expenditures, total assets, total liabilities, and stockholders' equity. The mapping file controls the exact XBRL tags associated with each metric; different tags are not silently treated as interchangeable.

## 2. Pipeline at a glance

```text
SEC FSDS (SUB + NUM)       EDGAR Submissions JSON       EDGAR Company Facts JSON
        |                         |                             |
        v                         v                             v
   Bronze Delta              Bronze Delta                 Bronze Delta
        |                         |                             |
        v                         v                             v
 Silver FSDS tables      Silver EDGAR filings       Silver Company Facts
        |                         |                             |
        +-----------+-------------+-----------------------------+
                    |
                    v
          SILVER ENRICHED (steps 01–09)
          01 Source history / metric mapping
          02 Fiscal-calendar candidates
          03 Representative source observations
          04 Quarterly calculation candidates
          05 Direct-vs-YTD reconciliation
          06 One representative metric per company / FY / FQ
          07 Company history and EDGAR filing links  <-- FSDS + EDGAR Submissions
          08 Company Facts validation             <-- EDGAR Company Facts
          09 Final join and quality checks
                    |
                    v
        final_silver_enriched_v1  (Delta)
```

All tables are stored in Google Cloud Storage (GCS) as **Delta Lake** tables and processed with **PySpark on Google Cloud Dataproc Serverless**.

**Storage root:** `gs://sec-fin-lakehouse-g5-lake/lakehouse/`

## 3. Silver layer: standardize each data source

Silver keeps the original evidence accessible while making the data easier to query and join.

| Script | Reads | Creates |
|---|---|---|
| `silver_01_build_fsds.py` | `bronze/sub`, `bronze/num` | Six year-scoped FSDS Delta tables: `filing`, `fact_reported`, `fact_missing_values`, `fact_invalid_dates`, `fact_unmatched_filings`, `fact_segmented` |
| `silver_run_fsds.py` | Existing FSDS Silver outputs and their Delta logs | **Orchestrator only**: runs/checks each annual FSDS build; does not define a new analytical table |
| `silver_02_build_edgar_submissions.py` | `bronze/edgar_submissions` | `silver/edgar/submissions/20261111/filing` |
| `silver_03_build_edgar_companyfacts.py` | `bronze/edgar_companyfacts` | `silver/edgar/companyfacts/20261111/fact` |


### Google Cloud Storage lineage: Silver scripts

The following paths are **GCS directories containing Delta tables**, not ordinary CSV files. A committed Delta table contains a `_delta_log/` directory alongside its data files. Paths below are relative to `gs://sec-fin-lakehouse-g5-lake/lakehouse/` unless shown as full `gs://` URIs. A path listed as an output is created **only when the corresponding write mode succeeds**; a read-only preflight creates nothing.

#### `silver_01_build_fsds.py` — Bronze FSDS → year-scoped Silver FSDS

- **Reads:** `bronze/sub` (SEC filing metadata) and `bronze/num` (numeric XBRL facts), filtered to the source quarters in the requested `--year`.
- **Processing:** Parses dates and decimals; joins facts to filings on **`(adsh, source_quarter)`**; separates standard unsegmented facts from missing-value, invalid-date, unmatched-filing, and segmented/co-registrant cases.
- **Creates:** Six Delta table folders **inside each annual source-scope folder**:

  ```text
  silver/fsds/2025q1__2025q2__2025q3__2025q4/
  ├── filing/                  # Filing metadata parsed from SUB
  ├── fact_reported/           # Unsegmented reported numeric facts used by Enriched 01
  ├── fact_missing_values/     # Facts with missing reported amounts
  ├── fact_invalid_dates/      # Facts with anomalous early dates
  ├── fact_unmatched_filings/  # NUM facts without matching SUB filing metadata
  └── fact_segmented/          # Segment or co-registrant facts kept separately
  ```

- **Scope:** 18 annual source groups covering source quarters `2009q1` through `2026q3` (2026 has Q1–Q3 only). The path's `2025q1` etc. identify **FSDS source/publication quarters**, not necessarily a company's fiscal quarters.
- **Example:** `bash code/submit_batch.sh silver_01_build_fsds.py --year=2025` performs the read-only check; adding `--write-silver` requests creation of the six tables if that scope does not already exist.

#### `silver_run_fsds.py` — local orchestration of the FSDS annual jobs

- **Reads/checks:** Existing `silver/fsds/<annual_source_scope>/` folders, the six expected subfolders, and each table's `_delta_log/00000000000000000000.json` metadata; calls the existing `code/submit_batch.sh` wrapper when an annual scope is absent.
- **Creates:** **No additional lakehouse table or output folder of its own.** With `--write-silver`, it submits `silver_01_build_fsds.py` for missing annual scopes; those jobs create the six FSDS Silver tables listed above.
- **Example:** `python code/silver_run_fsds.py --year 2025` checks one year; `python code/silver_run_fsds.py --all --write-silver` can submit up to 18 billable jobs if the scopes are not already present.

#### `silver_02_build_edgar_submissions.py` — Bronze EDGAR Submissions → filing table

- **Reads:** `bronze/edgar_submissions`, restricted to `_fetched_date = 20261111` (the November 11, 2026 snapshot).
- **Processing:** Expands `filings.recent` and overflow filing arrays, checks duplicate accession keys and source metadata, and chooses one record per **`(CIK, accession_number)`** using a deterministic policy.
- **Creates:** `silver/edgar/submissions/20261111/filing/` — a Delta table of **27,399,579 unique filing records** for that snapshot.
- **Used next by:** `enriched_07_build_company_history_and_links.py`, to check FSDS accessions against EDGAR filing history.
- **Write command:** `bash code/submit_batch.sh silver_02_build_edgar_submissions.py --write-silver --confirm-scope=20261111` (only if the destination does not already exist).

#### `silver_03_build_edgar_companyfacts.py` — Bronze Company Facts → fact table

- **Reads:** `bronze/edgar_companyfacts` (the audited `20261111` bulk snapshot).
- **Processing:** Expands nested `facts → taxonomy → tag → units → individual entries`; preserves reported value as **`value_text`** along with CIK, accession, form, unit, and raw start/end dates. It does **not** pick a final quarterly value.
- **Creates:** `silver/edgar/companyfacts/20261111/fact/` — a Delta table with **126,843,581 individual fact records**.
- **Used next by:** `enriched_08_validate_companyfacts_datesafe.py` to cross-check the source observation selected by the FSDS-based calculation pipeline.
- **Write command:** `bash code/submit_batch.sh silver_03_build_edgar_companyfacts.py --write-silver --confirm-scope=20261111` (only if the destination does not already exist).

### FSDS Silver

For each source year, `silver_01_build_fsds.py` joins NUM facts to their SUB filing metadata using **both accession number (`adsh`) and `source_quarter`**, preventing accidental cross-quarter duplication. It parses dates and decimal values, retains raw source fields, separates problematic records into diagnostic tables, and keeps **segmented / co-registrant** facts separate from the unsegmented `fact_reported` table used downstream.

Example annual path:

```text
gs://sec-fin-lakehouse-g5-lake/lakehouse/silver/fsds/2025q1__2025q2__2025q3__2025q4/fact_reported
```

The `filing` table supplies filing metadata; `fact_reported` is the primary input to the enriched metric calculations. The remaining fact tables preserve records requiring special treatment rather than silently discarding them.

### EDGAR Silver

- **Submissions:** Expands main and overflow JSON filing arrays into rows. The published snapshot contains **27,399,579 distinct `(CIK, accession_number)` filing records**; duplicated source entries are checked and resolved deterministically.
- **Company Facts:** Flattens nested JSON into **126,843,581 fact records**, retaining taxonomy, tag, unit, reported value text, period start/end, accession number, and original source identifiers. This build **does not select a preferred financial value** or globally deduplicate reported observations.

## 4. Silver Enriched: build quarterly financial metrics

The enrichment stages are numbered `enriched_01` through `enriched_09`. Their internal log labels may also call them **Steps 6A–6I**.

| Step / script | Main input | Output Delta table | What it does |
|---|---|---|---|
| **01** `enriched_01_source_history.py` | FSDS `fact_reported` across 2009–2026, plus `metric_map.csv` | `source_history_v1` | Collects the mapped US-GAAP financial observations while preserving filing, tag, time, and source provenance |
| **02** `enriched_02_fiscal_calendar.py` | `source_history_v1` and FSDS `filing` | `fiscal_calendar_v1` | Assigns *candidate* fiscal years and quarters using unique annual 10-K anchors and a ±15-day period-end tolerance; ambiguous mappings are flagged |
| **02 QA** `enriched_02_verify_calendar.py` | `source_history_v1`, `fiscal_calendar_v1` | No new table | Checks that calendar mapping preserved row counts and did not introduce inconsistent period assignments |
| **03** `enriched_03_observation_selection.py` | `fiscal_calendar_v1` | `observation_selection_v1` | Groups identical observation contexts and selects the latest regular filing (10-K/Q or amendment); falls back to another form if necessary; retains conflict counts |
| **04** `enriched_04_quarterly_candidates.py` | `observation_selection_v1` | `quarterly_candidates_v1` | Produces three candidate methods: balance-sheet **instant**, directly reported **quarter**, and **YTD difference** |
| **05** `enriched_05_reconciliation.py` | `quarterly_candidates_v1` | `reconciled_candidates_v1` | Compares direct and calculated YTD values for matching tag/version/period-end; records arithmetic differences and cross-tag diagnostics |
| **06** `enriched_06_publish.py` | `reconciled_candidates_v1` | `quarterly_silver_enriched_v3` | Chooses one representative candidate per company × FY × FQ × metric, with selected value, proposed value, and review/provisional status |
| **07** `enriched_07_build_company_history_and_links.py` | FSDS `filing` + EDGAR Submissions Silver | `company_history_scd2_v1`, `company_filing_links_v1` | Builds observed company attribute history and links FSDS filings to EDGAR accessions |
| **08** `enriched_08_validate_companyfacts_datesafe.py` | `quarterly_silver_enriched_v3` + Company Facts Silver | `companyfacts_validation_v2` | Checks selected **source facts** against Company Facts and records value/end-date/start-date evidence and anomalies |
| **09** `enriched_09_publish_final_silver_enriched.py` | Outputs of steps 06, 07, 08 | **`final_silver_enriched_v1`** | Integrates selected quarterly metrics, company history, filing links, and Company Facts diagnostics; validates cardinality and provenance |

All these outputs live under:

```text
gs://sec-fin-lakehouse-g5-lake/lakehouse/silver_enriched/<table_name>
```


### Google Cloud Storage lineage: Silver Enriched scripts

Every output below is stored under `gs://sec-fin-lakehouse-g5-lake/lakehouse/silver_enriched/`. The input paths make clear **which earlier table feeds each script and which folder that script creates**. These are separately committed Delta tables; intermediate outputs are not temporary folders inside `final_silver_enriched_v1`.

#### `enriched_01_source_history.py` — map FSDS facts to financial metrics

- **Reads:** The `fact_reported/` table from **all 18** annual `silver/fsds/<source_scope>/` folders, plus `config/metric_map.csv` in GCS.
- **Processing:** Joins US-GAAP fact tags and units to the project mapping (**10 mapped tags for 8 metrics**), normalizes CIK, and retains source filing, fact period, and publication-year provenance; mapping approval remains pending.
- **Creates:** `silver_enriched/source_history_v1/`.
- **Next consumer:** `enriched_02_fiscal_calendar.py`.

#### `enriched_02_fiscal_calendar.py` — attach provisional fiscal periods

- **Reads:** `silver_enriched/source_history_v1/` **and** `silver/fsds/<source_scope>/filing/` for all annual scopes.
- **Processing:** Uses unique annual 10-K filing period ends as anchors and assigns *candidate* FY/FQ labels with a **±15-day** tolerance; records missing/ambiguous anchors and filing-identity checks.
- **Creates:** `silver_enriched/fiscal_calendar_v1/`.
- **Next consumer:** `enriched_03_observation_selection.py`.

#### `enriched_02_verify_calendar.py` — verify the calendar table

- **Reads:** `silver_enriched/source_history_v1/` and `silver_enriched/fiscal_calendar_v1/`.
- **Processing:** Verifies input/output row-count preservation, expected metric coverage, and provisional calendar-identity invariants.
- **Creates:** **No GCS table or folder.** This is a **read-only QA script** that prints validation results to the Dataproc job logs.

#### `enriched_03_observation_selection.py` — select traceable source observations

- **Reads:** `silver_enriched/fiscal_calendar_v1/`.
- **Processing:** Groups observations by company/metric/tag/taxonomy/unit/fact date/duration/fiscal period. Picks the latest eligible **10-K/10-Q (including amendments)** when present; otherwise uses the latest other form. Preserves alternative-value/conflict counts.
- **Creates:** `silver_enriched/observation_selection_v1/`.
- **Next consumer:** `enriched_04_quarterly_candidates.py`.

#### `enriched_04_quarterly_candidates.py` — calculate quarterly candidates

- **Reads:** `silver_enriched/observation_selection_v1/`.
- **Processing:** Produces `instant_balance` (balance sheet), `direct_quarter` (reported one-quarter flow), and `ytd_difference` (current YTD minus preceding fiscal-quarter YTD) candidate rows; keeps original values, accession numbers, and calculation-quality flags.
- **Creates:** `silver_enriched/quarterly_candidates_v1/`.
- **Next consumer:** `enriched_05_reconciliation.py`.

#### `enriched_05_reconciliation.py` — compare direct and YTD methods

- **Reads:** `silver_enriched/quarterly_candidates_v1/`.
- **Processing:** Compares direct and YTD values on strict matching company, metric, XBRL tag, taxonomy version, unit, fiscal period, and **period end**; records differences, missing pairs, and cross-tag discrepancies. It retains all candidate rows.
- **Creates:** `silver_enriched/reconciled_candidates_v1/`.
- **Next consumer:** `enriched_06_publish.py`.

#### `enriched_06_publish.py` — select one candidate per company-quarter-metric

- **Reads:** `silver_enriched/reconciled_candidates_v1/`.
- **Processing:** Chooses a representative value for `(CIK, fiscal_year, fiscal_quarter, metric)`, preferring instant for balance-sheet metrics and direct quarters for flow metrics (YTD difference when needed). Sets **`proposed_candidate_value`** to the chosen numeric candidate; publishes **`metric_value` only when `silver_quality_status` does not start with `review_`**.
- **Creates:** `silver_enriched/quarterly_silver_enriched_v3/` — the primary quarterly financial-metric table **before** EDGAR validation/company-history integration.
- **Next consumers:** `enriched_08_validate_companyfacts_datesafe.py` and `enriched_09_publish_final_silver_enriched.py`.

#### `enriched_07_build_company_history_and_links.py` — add company identity and filing provenance

- **Reads:** The `filing/` tables in all annual `silver/fsds/<source_scope>/` folders **and** `silver/edgar/submissions/20261111/filing/`.
- **Processing:** Builds observed SCD2-like company-history intervals from FSDS company name, **SIC industry code**, and fiscal-year-end metadata. Separately joins FSDS accessions to the EDGAR Submissions snapshot using **CIK + accession**.
- **Creates two distinct tables:**
  - `silver_enriched/company_history_scd2_v1/` — company-history versions; later supplies `observed_company_name`, **`observed_sic`**, and `observed_fiscal_year_end`.
  - `silver_enriched/company_filing_links_v1/` — filing-level EDGAR match status and timestamps.
- **Next consumer:** `enriched_09_publish_final_silver_enriched.py` reads **both** outputs. Step 07 is a parallel source-integration branch, **not** a rewrite of `quarterly_silver_enriched_v3`.

#### `enriched_08_validate_companyfacts_datesafe.py` — cross-check selected source values

- **Reads:** `silver_enriched/quarterly_silver_enriched_v3/` **and** `silver/edgar/companyfacts/20261111/fact/`.
- **Processing:** Compares the selected **source observation** with Company Facts by CIK, accession, tag, unit, taxonomy family, amount and period-end evidence. Adds source-match statuses, nearby-date diagnostics, and ancient-date safeguards. **Does not replace or repair `metric_value`.**
- **Creates:** `silver_enriched/companyfacts_validation_v2/` (full publish mode; the default bounded sample is read-only).
- **Next consumer:** `enriched_09_publish_final_silver_enriched.py`.

#### `enriched_09_publish_final_silver_enriched.py` — integrate final dataset

- **Reads four tables:**
  1. `silver_enriched/quarterly_silver_enriched_v3/` — selected quarterly metrics and review statuses.
  2. `silver_enriched/companyfacts_validation_v2/` — Company Facts validation evidence.
  3. `silver_enriched/company_filing_links_v1/` — FSDS-to-EDGAR accession links.
  4. `silver_enriched/company_history_scd2_v1/` — time-appropriate observed company attributes, **including SIC**.
- **Processing:** Left-joins validation by `(CIK, FY, FQ, metric)`, filing links by CIK/accession, then company-history intervals by issuer and observation time. Preserves metric values, checks join cardinality, and prefixes imported Company Facts diagnostics with `cf_`.
- **Creates:** **`silver_enriched/final_silver_enriched_v1/`**, the final long-format Delta table used for downstream analytics and dashboards.
- **Important:** `observed_sic` is present **in the final Delta table**. A separately exported CSV may omit it if the CSV-export script selects only a subset of columns.

### GCS folder tree: how the parts fit together

This tree reflects the folders in the provided GCS screenshot and the corresponding paths defined in the scripts. The source scope names are shortened where they repeat across all 18 FSDS years.

```text
gs://sec-fin-lakehouse-g5-lake/
└── lakehouse/
    ├── config/
    │   └── metric_map.csv                          # Read by enriched_01
    ├── bronze/                                    # Existing upstream Delta source tables
    │   ├── sub/                                   # Historical FSDS SUB
    │   ├── num/                                   # Historical FSDS NUM
    │   ├── edgar_submissions/                     # EDGAR submissions bulk JSON records
    │   └── edgar_companyfacts/                    # EDGAR Company Facts bulk JSON records
    ├── silver/
    │   ├── fsds/
    │   │   ├── 2009q1__2009q2__2009q3__2009q4/ # Six Delta subfolders per source year
    │   │   ├── ...                                # 2010–2025 annual source scopes
    │   │   ├── 2025q1__2025q2__2025q3__2025q4/
    │   │   │   ├── filing/
    │   │   │   ├── fact_reported/
    │   │   │   ├── fact_missing_values/
    │   │   │   ├── fact_invalid_dates/
    │   │   │   ├── fact_unmatched_filings/
    │   │   │   └── fact_segmented/
    │   │   └── 2026q1__2026q2__2026q3/        # 2026 source has three quarters
    │   └── edgar/
    │       ├── submissions/20261111/filing/      # Created by silver_02
    │       └── companyfacts/20261111/fact/       # Created by silver_03
    └── silver_enriched/
        ├── source_history_v1/                    # enriched_01
        ├── fiscal_calendar_v1/                   # enriched_02
        ├── observation_selection_v1/             # enriched_03
        ├── quarterly_candidates_v1/              # enriched_04
        ├── reconciled_candidates_v1/             # enriched_05
        ├── quarterly_silver_enriched_v3/         # enriched_06
        ├── company_history_scd2_v1/              # enriched_07 (output 1)
        ├── company_filing_links_v1/               # enriched_07 (output 2)
        ├── companyfacts_validation_v2/           # enriched_08
        └── final_silver_enriched_v1/              # enriched_09 (FINAL)
```

**Practical navigation:** The GCS Console lists folders and objects, but does not present an entire Delta directory as a queryable table. Use Spark's `spark.read.format("delta").load("gs://.../table_folder")` to view rows. Each published table has its own `_delta_log/` and Parquet data files. The paths describe the published **historical** pipeline; the screenshot alone does not establish that a new rerun has occurred or that every row is accounting-approved.

### How a quarterly metric is calculated (step 04)

A financial *metric* may appear in several filing contexts, so the pipeline keeps different calculation candidates before choosing a representative:

- **`instant_balance`** — use the reported value at the fiscal period end (e.g., total assets).
- **`direct_quarter`** — use an explicitly reported one-quarter value (e.g., quarterly revenue).
- **`ytd_difference`** — derive a quarter from adjacent fiscal-year-to-date observations (e.g., Q2 = Q2 YTD − Q1 YTD).

**Example (illustrative):** A Q1 operating cash flow YTD of $100M and Q2 YTD of $250M imply a Q2 calculation candidate of **$150M**. This is an arithmetic candidate, not automatic proof that the filing contexts are equivalent.

The published v1 code pairs YTD observations by company, metric, tag, taxonomy version, fiscal year and adjacent fiscal quarters, then flags missing predecessors, conflicting values, multiple fact dates, non-monotonic filing dates, or other source-quality concerns. It **does not implement the experimental v2 AS-OF predecessor reselection or ±7-day YTD-start matching rule**.

### How a representative value is chosen (steps 05–06)

The publisher generally prioritizes:

1. **Balance-sheet metrics:** instant values. **Flow metrics:** direct-quarter values, falling back to YTD differences.
2. Within the preferred method, candidates without flagged calculation/reconciliation issues, then the most recent filing, with deterministic tie-breakers.
3. Before exposing `metric_value`, checks for multiple period ends, different amounts, multiple XBRL tags, and other unresolved quality flags.

**Crucially, a chosen representative candidate is not automatically a usable metric:**

| Field | Meaning |
|---|---|
| `proposed_candidate_value` | Selected numeric candidate, retained even when it is flagged for review |
| `metric_value` | Value exposed by the **existing v1 Silver quality policy**; `NULL` when a hard review condition applies |
| `silver_quality_status` | Why a candidate is provisional or withheld (for example, conflicting preferred values or calculation-quality concerns) |
| `selected_calculation_method` | `instant_balance`, `direct_quarter`, or `ytd_difference` |
| `source_accession_number` / `selected_tag` / `selected_taxonomy` | Provenance of the chosen observation |

`metric_value IS NOT NULL` is the **practical starting filter for downstream analysis**, but means the value passed the *implemented v1 policy*, **not** that all accounting contexts have been independently certified. Some non-null results are explicitly marked *provisional*.

### Company identity and source verification (steps 07–08)

**Step 07** creates:

- `company_history_scd2_v1`: observed changes in company name, SIC classification and fiscal-year-end metadata, with `valid_from_observed` and `valid_to_observed`. These reflect **first-observed filing timestamps**, not verified legal effective dates.
- `company_filing_links_v1`: matches FSDS filings to EDGAR Submissions by normalized CIK and accession number. A missing EDGAR snapshot link is recorded, not treated as proof that the FSDS filing is invalid.

**Step 08** checks that the **selected FSDS source observation** can be found in the Company Facts snapshot with corresponding CIK, accession, US-GAAP tag, unit, amount and date evidence. It also records approximate period-duration diagnostics and quarantines anomalously old dates. **It does not independently validate both legs of every YTD subtraction or change an existing NULL into a value.**

## 5. Final deliverable: `final_silver_enriched_v1`

**Delta location**

```text
gs://sec-fin-lakehouse-g5-lake/lakehouse/silver_enriched/final_silver_enriched_v1
```

The final dataset is a **long-format** quarterly financial table. Each row represents one company, one fiscal year, one fiscal quarter, and one financial metric. There are up to eight metric types per company-quarter; a metric is not guaranteed to exist for every period.

**Unique business key:** `(cik_normalized, fiscal_year, fiscal_quarter, metric)`.

| Published v1 checkpoint | Count |
|---|---:|
| Total rows | **2,368,173** |
| Distinct business keys | **2,368,173** |
| Rows with a non-NULL `metric_value` | **2,064,441** |
| Rows with `metric_value = NULL` | **303,732** |

These are the verified *historical v1* snapshot counts, not live metrics. Step 09 checks business-key uniqueness, source/validation value equality, join cardinality, and company-history intervals. **The final table does not overwrite review decisions made in Step 06.**

### 5.1 The two value columns — read this first

**`proposed_candidate_value` and `metric_value` have intentionally different meanings.** A candidate may be selected even if a quality rule prevents its publication as a usable metric.

| Column | Definition | Expected behavior |
|---|---|---|
| **`proposed_candidate_value`** | Numeric value of the **single representative calculation candidate** chosen in Step 06, after method preference and deterministic source selection. | Retained even when the selected candidate requires review. In this published v1 dataset, every row has a proposed value. |
| **`metric_value`** | The chosen numeric value **exposed under the existing Silver quality policy**. It equals the proposed value unless the quality status begins with `review_`. | **NULL** for a review-flagged row; otherwise populated. Not a guarantee of fully verified accounting contexts. |
| **`silver_quality_status`** | Reason the selected candidate was published provisionally or withheld for review. | `provisional_*` statuses permit a non-NULL metric; `review_*` statuses result in a NULL metric. |

The actual Step 06 rule is equivalent to:

```python
proposed_candidate_value = quarterly_candidate_value
metric_value = (
    proposed_candidate_value
    if not silver_quality_status.startswith("review_")
    else None
)
```

**Illustrative example (not an actual company record):**

| Company / period / metric | `proposed_candidate_value` | `metric_value` | `silver_quality_status` | Interpretation |
|---|---:|---:|---|---|
| Example Co. / FY2024 Q2 / revenue | 150,000,000 | 150,000,000 | `provisional_direct` | Selected candidate passes the implemented Silver publish policy |
| Example Co. / FY2024 Q4 / revenue | 180,000,000 | **NULL** | `review_selected_calculation_quality` | A representative was selected and its arithmetic value preserved, but a source/calculation check requires review |

A **NULL `metric_value` does not necessarily mean that no financial observation or candidate could be found**. In this published table, it usually means the pipeline found a candidate but withheld the publishable value under a review rule. For example, a YTD-derived Q4 candidate can be withheld when its prior-quarter filing date is later than the selected annual filing date (`review_nonmonotonic_filing_dates` in `calculation_quality`).

**Downstream guidance:**

- **Default analysis:** filter `metric_value IS NOT NULL`; keep `silver_quality_status` and provenance available for interpretation.
- **Exploratory inspection only:** `COALESCE(metric_value, proposed_candidate_value)` supplies a value for review rows, but **mixes publishable values with flagged candidates**. Preserve a fallback indicator and review status; do not silently relabel these candidates as verified.
- **Never use `gold_approved = True` as the filter:** the legacy v1 column is always `False`, because this code does not run a separate Gold/accounting approval process. It remains physically present in the published v1 schema for reproducibility.

### 5.2 Data dictionary: key columns and financial values

The published table retains many intermediate source and diagnostic columns (92 in the verified v1 schema). The tables below document the **main consumer-facing columns and the most useful lineage/QA fields**, grouped by purpose; they are not a replacement for `df.printSchema()` when an exhaustive physical-schema listing is required.

| Column | Meaning |
|---|---|
| `cik_normalized` | SEC Central Index Key, stored as a **zero-padded 10-character string**; identifier for a company |
| `fiscal_year` | Candidate fiscal year assigned using the company's annual filing anchor |
| `fiscal_quarter` | Candidate fiscal quarter (`1`–`4`), **not** the source ZIP publication quarter |
| `metric` | Standardized metric name; one of the eight metrics listed in Section 5.3 |
| `observed_company_name` | Company name from the time-appropriate **observed filing-history** record, not necessarily today's name |
| `observed_sic` | SIC industry classification from observed filing history |
| `observed_fiscal_year_end` | Fiscal-year-end information from observed filing history |
| `uom` | XBRL unit of measure; the published selected metric candidates are restricted to `USD` |
| `proposed_candidate_value` | **Selected numerical candidate**, including review-flagged candidates (see 5.1) |
| `metric_value` | **Published Silver numerical value**, withheld as NULL if `silver_quality_status` starts with `review_` |
| `silver_quality_status` | Overall selected-value quality/status classification from Step 06 |
| `selected_calculation_method` | `instant_balance`, `direct_quarter`, or `ytd_difference` |

### 5.3 The eight standardized financial metrics

All amounts below are in **USD** in the selected output. The exact XBRL-to-metric mapping is configured by `lakehouse/config/metric_map.csv`; the pipeline accepts **10 mapped US-GAAP tags** across these eight metrics.

| `metric` value | Financial meaning | Typical preferred method |
|---|---|---|
| `revenue` | Revenue / sales for the reporting quarter | Direct quarterly fact; YTD difference fallback |
| `net_income` | Net income or loss for the quarter | Direct quarterly fact; YTD difference fallback |
| `operating_income` | Income from operations for the quarter | Direct quarterly fact; YTD difference fallback |
| `operating_cash_flow` | Net cash provided by / used in operating activities for the quarter | Direct quarterly fact; YTD difference fallback |
| `capital_expenditures` | Capital expenditures for the quarter, as defined by the mapped tag | Direct quarterly fact; YTD difference fallback |
| `total_assets` | Total assets **at the period end** | Instant balance |
| `total_liabilities` | Total liabilities **at the period end** | Instant balance |
| `stockholders_equity` | Stockholders' equity **at the period end** | Instant balance |

**Instant versus flow:** Balance-sheet values describe a point in time, while revenues, income, cash flow, and capex describe activity over an interval. A fiscal Q4 flow may require `FY YTD − Q3 YTD`; this is distinct from taking the annual amount as the Q4 amount.

### 5.4 Data dictionary: calculation and candidate-selection lineage

| Column | Meaning |
|---|---|
| `selected_tag` | XBRL tag selected for the representative metric |
| `selected_taxonomy` | Selected XBRL taxonomy/version identifier (e.g., `us-gaap/...`) |
| `period_end_date` | Period end of the selected source observation |
| `source_duration_quarters` | Number of quarters represented by the source fact; `0` for an instant and `1`–`4` for duration facts |
| `current_source_value` | Original selected source fact value **before** any YTD subtraction |
| `previous_ytd_value` | Previous quarter's selected YTD value used in a `ytd_difference`; NULL for direct/instant values |
| `previous_filing` | Accession identifier of the previous YTD observation, if applicable |
| `previous_fact_date` | Report end date of the previous YTD observation, if applicable |
| `quarterly_candidate_value` | Original Step 04 numerical calculation candidate retained in the selected row |
| `calculation_quality` | Step 04 quality classification, including YTD-specific problems such as `review_nonmonotonic_filing_dates` |
| `reconciliation_status` | Step 05 numeric comparison status (`arithmetic_match`, `review_direct_ytd_mismatch`, missing comparison candidate, etc.) |
| `reconciliation_quality` | Step 05 combined diagnostic of calculation issues, direct/YTD comparison, and cross-tag issues |
| `direct_value` / `ytd_value` | Candidate amounts used for the direct-quarter versus YTD comparison when available |
| `direct_minus_ytd` / `absolute_difference` | Signed and absolute differences between the two comparison values; may be NULL when no pair exists |
| `current_selection_rule` | How the current source observation was selected (typically `latest_periodic`, otherwise `latest_other_fallback`) |
| `current_selection_quality` | Original representative-observation quality status |
| `preferred_method_candidates` | Number of candidates competing within the preferred calculation method |
| `preferred_distinct_tags` | Count of distinct XBRL tags in the preferred-method candidate set |
| `preferred_distinct_taxonomy_versions` | Count of taxonomy versions in that candidate set |
| `preferred_distinct_end_dates` | Count of distinct period-end dates among preferred-method candidates |
| `preferred_distinct_values` | Count of distinct numeric amounts among preferred-method candidates |
| `preferred_distinct_filings` | Count of distinct accession numbers among preferred-method candidates |
| `taxonomy_version_variation` | Whether competing preferred-method candidates differ by taxonomy version |

**A direct/YTD `arithmetic_match` means the two computed numbers agree under the Step 05 comparison keys. It does not independently prove matching period-start contexts.** Distinct tags and historical revisions may also produce review statuses. The published v1 predecessor selection is **not** an AS-OF-consistent restatement engine.

### 5.5 Data dictionary: SEC filing provenance and company history

| Column | Meaning |
|---|---|
| `source_accession_number` | SEC accession number of the chosen **current/source** filing; corresponds to `current_filing` |
| `source_filing_form` | Filing type, such as `10-Q`, `10-K`, or an amended form |
| `source_filing_date` | Filing submission date for the selected source |
| `current_accepted_at` | Acceptance timestamp for the selected observation, when available |
| `filing_link_status` | Whether this FSDS accession was matched in the 2026-11-11 EDGAR Submissions Silver snapshot (`matched_edgar_submissions` / `missing_in_edgar_snapshot`) |
| `fsds_accepted_at` | FSDS filing acceptance timestamp from the filing-links table |
| `history_asof_at` | Timestamp used to attach the appropriate **observed** company-history version |
| `valid_from_observed` / `valid_to_observed` | Beginning/end of the observed-history version interval (not legal effective dates) |
| `company_has_timestamp_conflict` | Whether this company has conflicting observed attributes at any identical filing-acceptance timestamp |
| `history_semantics` | Explicit warning that observed history timing reflects first-observed filings |

### 5.6 Data dictionary: EDGAR Company Facts verification

Step 08 matches the **selected FSDS source observation** to Company Facts using company CIK, accession number, taxonomy family, XBRL tag, unit, value and date evidence. Step 09 imports the following diagnostics with a **`cf_` prefix** to avoid confusing them with the selected financial amount.

| Column | Meaning |
|---|---|
| `cf_validation_id` | Deterministic hash of `(CIK, fiscal_year, fiscal_quarter, metric)` identifying the validation row |
| `cf_source_match_status` | Whether the selected source value was found in the Company Facts snapshot at the exact report end, at a nearby end, or not found/mismatched |
| `cf_period_diagnostic` | Plausibility / review classification of the **source-observation period**, not independent verification of calculated quarterly earnings or cash flow |
| `cf_nearest_matching_value_day_gap` | Smallest end-date gap (days) for a nearby matching value, when applicable |
| `cf_matching_min_start` / `cf_matching_max_start` | Earliest/latest matched Company Facts start-date evidence; **not** necessarily a unique, certified original period start |
| `cf_has_ancient_date` | Whether the validation found an implausibly ancient date that requires quarantine/review |
| `has_ancient_date` | Final-table convenience copy of the above anomaly flag |
| `cf_matching_min_start_ancient_raw` | Original string of an anomalously old matched start date, retained for traceability |
| `cf_validation_version` | Version label of the Company Facts validation output |
| `accounting_approval_status` | Legacy integration status; `not_verified` here (not a per-row Gold eligibility decision) |

**Important validation boundary:** Company Facts verification does not independently validate **both legs of a YTD subtraction**, does not rewrite selected values, and does not turn a NULL `metric_value` into a non-NULL value. `cf_source_match_status = exact_source_value_found` confirms source-value evidence, **not** correctness of the derived quarter.

### 5.7 How to query the final table

The table is a **Delta path**, not automatically a registered SQL table name. Query it using Spark/Delta or register it in a supported catalog first.

```python
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.getOrCreate()
path = (
    "gs://sec-fin-lakehouse-g5-lake/lakehouse/"
    "silver_enriched/final_silver_enriched_v1"
)
df = spark.read.format("delta").load(path)

# Main analysis: only values exposed under the v1 quality policy
analysis = df.where(F.col("metric_value").isNotNull())

# Inspect review rows without changing the Delta table
review = df.where(F.col("metric_value").isNull()).select(
    "cik_normalized", "fiscal_year", "fiscal_quarter", "metric",
    "proposed_candidate_value", "silver_quality_status",
    "calculation_quality", "reconciliation_status",
    "source_accession_number"
)

# Optional exploratory fallback: keep a clear warning flag
inspection = df.withColumn(
    "inspection_value",
    F.coalesce("metric_value", "proposed_candidate_value")
).withColumn(
    "uses_review_candidate",
    F.col("metric_value").isNull()
)

# Inspect every physical column (including technical diagnostics)
df.printSchema()
```

**Recommendation to downstream consumers:** Start with `metric_value`; for review or coverage analysis, inspect `proposed_candidate_value` and `silver_quality_status` together. If you choose the fallback, carry `uses_review_candidate` throughout charts, models and exports so reviewers can distinguish it from the standard publishable series.

### Important limitations

- **Historical, not live:** FSDS ends at 2026 Q3; EDGAR bulk inputs are fixed at 2026-11-11.
- **Provisional fiscal labels:** Calendar assignments use unique 10-K anchors and period-end tolerance; ambiguous cases are withheld upstream.
- **Restatements and later comparative facts:** The v1 representative-selection rule favors the latest eligible regular filing, not a fully point-in-time, as-of-consistent restated financial series.
- **YTD arithmetic:** Adjacent YTD subtraction does not by itself establish consistent original XBRL period starts or accounting treatment.
- **Multiple US-GAAP tags:** Competing tags or conflicting numbers may be flagged rather than automatically combined.
- **Company Facts diagnostics:** Source-value matching supplies supporting evidence but is not independent certification of the derived quarterly metric.
- **Quality status matters:** Non-null values are usable under the project's documented Silver policy, but remain provisional where the code says so.

## 6. Repository scripts and running the pipeline

Place the scripts under `code/` using their original repository names, **without upload suffixes such as `(3)`**. The examples below assume the repository's existing `code/submit_batch.sh` wrapper, which passes the configured GCS bucket to Dataproc. The wrapper itself and Bronze ingestion scripts are **not included in this README's attached-source set**.

The build scripts default to **read-only preflight** and include input-quality checks before writing. A successful preflight does not create a new Delta table. Build scripts generally require an explicit write flag and scope confirmation and **refuse to overwrite an existing destination**.

Example checks:

```bash
# Inspect the FSDS source year without writing
bash code/submit_batch.sh silver_01_build_fsds.py --year=2025

# Check the mapped fiscal calendar
bash code/submit_batch.sh enriched_02_verify_calendar.py

# Read-only preflight for the final integration
bash code/submit_batch.sh enriched_09_publish_final_silver_enriched.py
```

The logical build order is **Silver FSDS / EDGAR → 01 → 02 → 03 → 04 → 05 → 06; build 07 from Silver sources; validate 08 using 06 and Company Facts; then integrate 09**. Step 07 is a parallel support branch rather than a transformation of Step 06.

**Do not rerun write flags against already-published v1 paths.** The code is designed to reject overwrite attempts, and all final-table counts are tied to the specific verified historical snapshot.

---

**In one sentence:** This pipeline turns raw SEC filing records into a traceable quarterly financial dataset, while preserving source history and explicitly marking values that require additional review.
