# SEC Financial Health Pipeline — Notes Silver & Silver Enriched

**Project:** ADSP 31011, Group 5 — SEC Financial Health Monitoring Pipeline  
**Platform:** Google Cloud Storage (GCS), Dataproc Serverless, PySpark, Delta Lake  
**Published snapshot status (December 1, 2026):** Notes Silver historical Delta tables complete; Notes **Text-derived Silver Enriched Documents and Chunks** created and post-write QA passed.  
**Scope:** SEC Financial Statement and Notes (FSN/Notes) bulk datasets. The Notes Silver Enriched output here is a **disclosure-retrieval dataset**, not the separate FSDS Silver Enriched quarterly-financial-metrics layer or a deployed MCP service.

## 1. Purpose

The Notes Silver layer turns SEC Notes Bronze records into structured, typed, traceable Delta tables while **preserving source observations**. It provides three complementary datasets:

1. **Filings:** filing-level identifiers, company metadata, SEC filing dates and EDGAR linkage.
2. **Text:** the complete set of reported textual facts/disclosures, including NULL, empty, short, and non-TextBlock values.
3. **Numeric:** the complete set of reported numeric facts, parsed into a consistent decimal type and enriched with filing, tag, and dimension metadata.

The **Notes Silver** tables do **not** calculate standalone quarterly revenue, financial ratios, representative filing values, health scores, or peer rankings. Those financial-metric transformations belong to the separate FSDS downstream pipeline. **Notes Silver Enriched**, documented in Sections 9–14, instead selects eligible textual disclosures and provides source-traceable Documents and Chunks for retrieval; it does not validate table-cell arithmetic.

## 2. Data sources and dependencies

All source locations are under the GCS bucket `sec-fin-lakehouse-g5-lake`.

| Input (Delta) | Role |
| --- | --- |
| `lakehouse/bronze/notes_sub` | Filing-level Notes submissions (`adsh`, `cik`, `form`, `filed`, `period`, etc.) |
| `lakehouse/bronze/notes_txt` | Original textual facts and their filing/tag/context identifiers |
| `lakehouse/bronze/notes_num` | Original numeric facts, raw values, dates, units, dimensions |
| `lakehouse/bronze/notes_tag` | Per-source-period tag names and human-readable metadata |
| `lakehouse/bronze/notes_dim` | Per-source-period dimensions and segment metadata |
| `lakehouse/silver/edgar/submissions/20261111/filing` | EDGAR filing metadata used by Notes Filings |
| `lakehouse/silver/notes/filings/` | Notes Filings output, subsequently used by Text and Numeric builders |

The earlier Bronze inventory covered **80 SEC source ZIP periods**. Numeric data has rows in **79 source periods** (from `2009q2` through `2026_10`); the `2009q1` period has no numeric records. Historical quarters through `2025q3` and monthly releases from `2025_10` through `2026_10` are represented. Importantly, **`source_period` identifies the source SEC ZIP/release, not a company's fiscal quarter**.

## 3. Processing flow

```text
Bronze notes_sub + EDGAR Silver filings
              │
              ▼
04  Notes Filings Silver ────────────────────────────┐
              │                                      │
    ┌─────────┴─────────┐                            │
    ▼                   ▼                            │
Bronze notes_txt    Bronze notes_num                 │
+ notes_tag         + notes_tag + notes_dim           │
    │                   │                            │
    ▼                   ▼                            │
05  Notes Text       06  Numeric initialization       │
    │                   │                            │
    ▼                   ▼                            │
Notes Text Delta     07  Numeric sequential resume    │
                        │                            │
                        ▼                            │
                    Notes Numeric Delta ◄────────────┘
```

### 04 — `silver_04_build_notes_filings.py`

**Input:** `notes_sub` and the immutable EDGAR Submissions Silver snapshot (`20261111`).  
**Output:** `silver/notes/filings/`.

- Trims/normalizes source identifiers and metadata; pads valid CIKs to **10 digits**.
- Converts SEC date strings to typed `date`/`timestamp` fields using tolerant parsing.
- Requires nonmissing filing identifiers and unique `(cik_normalized, accession_number)` keys; **does not remove or silently deduplicate source filings**.
- LEFT JOINs Notes to EDGAR on **normalized CIK + accession number**, after confirming EDGAR key uniqueness.
- Keeps Notes dates as the first preference; fills missing filing/report dates from EDGAR where available, with explicit `filing_date_source` and `report_date_source` lineage.
- Records `edgar_link_status`, `form_alignment_status`, report-date differences and date-alignment categories (`exact`, `within_7_calendar_days`, `review_gt_7_calendar_days`, etc.). The ±7-day category is a diagnostic tolerance, **not** proof of fiscal-quarter equivalence.
- Checks source-to-output row counts, nonmissing provenance, and post-write readback. New-table creation uses `errorifexists` and will not overwrite an existing final table.

### 05 — `silver_05_build_notes_text.py`

**Input:** `notes_txt`, `notes_tag`, and final Notes Filings Silver.  
**Output:** `silver/notes/text/`.

- **Preserves all 52,223,180 source text observations**: no minimum length, TextBlock-only filter, deduplication, HTML cleanup, or chunking.
- Converts source fact dates and quarter counts to typed fields, while preserving the original full text as `text_value`.
- Derives `text_length`, `trimmed_text_length`, `text_value_status`, `is_textblock`, and `legacy_search_candidate`. The last flag records which observations would have passed the *older* TextBlock/length filter; it is **not** used to exclude rows.
- LEFT JOINs filing metadata by accession number and tag metadata on **(`source_period`, `tag`, `version`)**. Tag metadata is deterministically reduced to one row per lookup key so that duplicates in metadata do not multiply observations.
- Tracks `filing_link_status` / `tag_link_status`; keeps source lineage and constructs a link to the SEC filing archive.
- Validates row preservation and post-write counts by source period. In the historical approved snapshot, **13 text facts had unmatched tag metadata**; they were retained and flagged, not dropped.
- Writes one **new-only**, `source_period`-partitioned Delta table. It will not overwrite an existing final table.

### 06 — `silver_06_build_notes_numeric_init.py`

**Input:** one requested `notes_num` SEC source ZIP period, matching `notes_tag`, `notes_dim`, and final Notes Filings Silver.  
**Output:** initialization of `silver/notes/numeric/`.

- Processes exactly **one source ZIP period** per invocation; the original historical initialization used `2009q2`.
- Preserves every numeric observation, including duplicate source rows, missing numeric values, and original raw fields (`value_raw`, `fact_date_raw`, `duration_quarters_raw`, `source_file`, etc.). No aggregation or zero-filling.
- Parses `value_raw` with `try_cast(trim(value_raw) as decimal(38,12))` and assigns `value_parse_status` (`parsed`, `missing_value`, `invalid_or_out_of_range`).
- Parses `fact_date`, integer quarter duration and dimension count; distinguishes `instant`, `duration` and `unknown` period types.
- LEFT JOINs filing information by accession number; joins dimension metadata by **(`source_period`, normalized dimension hash)** and tag metadata by **(`tag`, `version`)**, reducing metadata to one match per key before joining.
- Explicitly identifies `no_dimension`, `matched_dimension`, `dimension_not_found`, and `ambiguous_dimension` cases. Preserves original SEC source provenance and filing URL.
- Validates no row loss/multiplication, no invalid numeric parsing, no unmatched filings, no invalid dimension matches, and no missing source-file lineage before a new Delta commit; verifies post-write readback.

### 07 — `silver_07_build_notes_numeric.py`

**Input:** remaining Notes Numeric Bronze source periods and an **existing** Delta table created by 06.  
**Output:** additional `source_period` partitions in the **same** `silver/notes/numeric/` Delta table.

- Reads the committed Delta partition manifest and determines which of the **79 expected nonempty periods** have not yet been written.
- Sequentially appends up to **six periods per batch**; parallel writers and blind retries are prohibited.
- Reuses the Numeric transformation, source-row and JOIN quality gates from 06.
- Uses Spark's Parquet `CORRECTED` date rebase mode to preserve very early source dates instead of silently changing or nulling them.
- Checks the existing table schema against each prospective append, and checks both metric counts and anomalous-date counts after each committed period.
- Fails if an already committed period is targeted, or if a quality gate/readback check fails. No `overwrite`, `MERGE`, `VACUUM`, or deletion is performed.

The Numeric Silver history was completed with **79/79 nonempty source periods** on November 20, 2026.

## 4. GCS output structure

The following are **Delta table roots**, not individual `.csv` or `.parquet` files to copy independently.

```text
gs://sec-fin-lakehouse-g5-lake/
└── lakehouse/
    ├── bronze/
    │   ├── notes_sub/           # source filing records
    │   ├── notes_txt/           # source text observations
    │   ├── notes_num/           # source numeric observations
    │   ├── notes_tag/           # tag metadata
    │   └── notes_dim/           # dimension metadata
    └── silver/
        ├── edgar/
        │   └── submissions/20261111/filing/  # external metadata lookup
        └── notes/
            ├── filings/        # final Notes filings Delta table
            │   └── _delta_log/ # Delta transaction metadata (plus data files)
            ├── text/           # final Notes text Delta table
            │   ├── _delta_log/
            │   └── source_period=.../  # partitioned source ZIP releases
            └── numeric/        # final Notes numeric Delta table
                ├── _delta_log/
                ├── source_period=2009q2/
                ├── ...
                └── source_period=2026_10/
```

**Full output URIs**

```text
gs://sec-fin-lakehouse-g5-lake/lakehouse/silver/notes/filings/
gs://sec-fin-lakehouse-g5-lake/lakehouse/silver/notes/text/
gs://sec-fin-lakehouse-g5-lake/lakehouse/silver/notes/numeric/
```

These are independent from the separate FSDS Silver, EDGAR Silver, and Silver Enriched outputs. They do not overwrite earlier pilot datasets or legacy staging areas.

## 5. Historical dataset sizes and validation

| Final table | Rows | Grain / preservation policy | Validation status |
| --- | ---: | --- | --- |
| **Notes Filings** | **891,713** | One Notes submission per unique company/accession key | Built with uniqueness, EDGAR join-cardinality, source-count and provenance checks |
| **Notes Text** | **52,223,180** | Every original text observation, including NULL/empty/short values | Built with full-source row-preservation, metadata-join, per-period and readback checks |
| **Notes Numeric** | **411,097,501** | Every original numeric observation, including duplicates/NULL values | **Full-history Bronze ↔ Silver final QA: PASS** |

### Numeric final audit — November 20, 2026

The independent read-only audit `notes_25_numeric_full_final_qa.py` scanned the entire Bronze and Silver numeric history. Final logged results:

| Check | Result |
| --- | ---: |
| Nonempty source ZIP periods present | 79 / 79 |
| Bronze numeric rows | 411,097,501 |
| Silver numeric rows | 411,097,501 |
| Successfully parsed numeric values | 400,022,496 |
| Preserved missing numeric values | 11,075,005 |
| Invalid / out-of-range numeric values | 0 |
| Recomputed numeric-value mismatches | 0 |
| Recomputed fact-date mismatches | 0 |
| Unmatched filing links | 0 |
| Unmatched/ambiguous nonzero dimensions | 0 |
| Unmatched tag metadata (retained) | 160 |
| Dates before 1582-10-15 (retained) | 11 |
| Dates after 2026-12-31 (retained) | 16,966 |
| Per-period row totals and paired source-field fingerprints | Match |

**Audit conclusion:** `FINAL RESULT: PASS — ALL 79 PERIODS, 411,097,501 ROWS, SOURCE FINGERPRINTS, PARSE, DATE, JOIN AND PROVENANCE CHECKS.`

Tag lookup gaps and unusual source dates are **reported and preserved**, not silently removed. Fingerprints plus totals are strong preservation checks but are **not a cryptographic proof of exact full-row multiset equality**; the audit does not independently rebuild all 411 million joins.

## 6. Build order and safe operation

The numbered code files reside under `code/` and assume the repository's `code/submit_batch.sh` Dataproc wrapper injects `--bucket`.

| Stage | Script | Prerequisite | Write behavior |
| --- | --- | --- | --- |
| 04 | `silver_04_build_notes_filings.py` | Bronze `notes_sub`, EDGAR Submissions Silver | New-only table; refuses an existing destination |
| 05 | `silver_05_build_notes_text.py` | Stage 04 plus Bronze `notes_txt`, `notes_tag` | New-only table; refuses an existing destination |
| 06 | `silver_06_build_notes_numeric_init.py` | Stage 04 plus Bronze `notes_num`, `notes_tag`, `notes_dim` | Initializes Numeric Delta for one period |
| 07 | `silver_07_build_notes_numeric.py` | Existing Numeric Delta from 06 | Sequential append of missing periods only |

The sources have **already been built** in the team GCS bucket. **Do not rerun write modes against these completed tables.** The commands below document the historical build procedure for a *new, empty and independently authorized destination*; they are **not** instructions to rebuild in the current bucket.

```bash
# Historical, fresh-destination examples only — NOT for the completed bucket.
bash code/submit_batch.sh silver_04_build_notes_filings.py --write-new --confirm-destination=filings
bash code/submit_batch.sh silver_05_build_notes_text.py --write-new --confirm-destination=text
bash code/submit_batch.sh silver_06_build_notes_numeric_init.py --period=2009q2 --write-period --confirm-period=2009q2
bash code/submit_batch.sh silver_07_build_notes_numeric.py --write-batch --confirm-target=numeric --allow-ancient-dates --max-periods=4
```

Read-only inventory for the *already completed* Numeric table:

```bash
bash code/submit_batch.sh silver_07_build_notes_numeric.py
```

The 04 and 05 builders intentionally refuse to execute at all when their final destinations exist, including in read-only mode. This guards against accidental rebuilding. Although Python runs can be read-only with respect to lakehouse tables, `submit_batch.sh` still uploads the submitted script to GCS `code/` and Dataproc generates staging/job logs (and compute cost).

The cleaned 04–07 scripts **do not require any Notes `*_pilot_2025q3` Delta tables**. Historical pilot removal should nevertheless be decided separately after checking *other* scripts and notebooks for dependencies.

## 7. Downstream interpretation

- **Use `source_period` for ingestion lineage/partition pruning, not as a business fiscal period.**
- All text and numeric observations are preserved; downstream consumers decide which tags, filing forms, contexts, and dates are analytically eligible.
- A filing's `notes_fiscal_year_raw` or `notes_fiscal_period_raw` is source metadata, **not** a validated fiscal-quarter assignment.
- The ±7-day Notes/EDGAR report-date diagnostic does not establish an equivalent fiscal quarter.
- Numeric `duration_quarters` and the raw fact date describe observations; **YTD-to-quarter calculations are not performed in this Notes Silver layer**.
- **The FSDS financial-metrics Silver Enriched** requires its own representative-value selection, quarter derivation, reconciliation and approval checks before publication to Gold. **The Notes disclosure Silver Enriched** is a separate text-retrieval layer and does not perform these numeric derivations.

## 8. Reproducibility notes

- The historical build assumes the November 11, 2026 EDGAR Silver submissions snapshot and the audited Notes Bronze snapshot. Updates to upstream data may change row counts and should trigger new QA rather than force old expected counts.
- The Numeric initializer/resumer use the same transformation definitions but separate execution strategies. Never run concurrent Delta append jobs.
- Keep the audit evidence/logs (including the final 411,097,501-row QA) even if only the four `silver_04`–`silver_07` build scripts are included in the production `code/` directory.
- Do not manually delete `_delta_log`, Delta data objects, or historical partitions to “reset” a job. Inspect Delta commits first.


---

## 9. Notes Silver → Silver Enriched: purpose, inputs, and scope

The **Notes Silver Enriched** build creates two searchable, source-traceable Delta datasets from **Notes Silver Text**. This is the upstream data-engineering handoff to the teammate implementing MCP retrieval; the builder does **not** run an MCP server or create embeddings/vector indexes.

| Component | Input / output | Meaning |
| --- | --- | --- |
| Input | `lakehouse/silver/notes/text/` | Complete Silver Text observations, **52,223,180 rows**; source Delta version **0** in the completed build |
| Output 1 | `lakehouse/silver_enriched/notes/documents/` | One source-logical disclosure Document with original text, filing/tag metadata, provenance, and observed multiplicity |
| Output 2 | `lakehouse/silver_enriched/notes/chunks/` | Character-offset-preserving retrieval chunks referencing `documents.document_id` |

**Approved eligibility predicate** (the actual build implements this):

```python
(form IN ('10-K', '10-Q'))
AND (is_textblock = True)
AND (trimmed_text_length >= 100)
AND (text_value_status = 'nonempty')
AND (text_value IS NOT NULL)
```

- This **excludes** `10-K/A` and `10-Q/A` amendments from the published Enriched snapshot; it does not remove amendments from Silver.
- It excludes short, non-TextBlock, blank, and NULL text **only downstream**; all 52,223,180 original Text rows remain in Silver.
- `source_period` remains the SEC ZIP/release identifier, **not** the fiscal reporting quarter. `fact_date`, `report_date`, and `duration_quarters` must not be treated as independently validated quarter-assignment rules.
- The current Enriched build derives **only from Notes Text**. Notes Silver Numeric and Filings remain available separately; it is **not** a Notes Numeric Enriched transformation.
- Scope is the pinned historical Silver Delta **version 0**. This is a **snapshot build**, not an incremental updater or live ingestion pipeline.

### 9.1 Processing flow

```text
SEC Notes Bronze: notes_sub / notes_txt / notes_num / notes_tag / notes_dim
                              |
             +----------------+----------------+
             |                |                |
      Silver filings     Silver text     Silver numeric
         891,713         52,223,180      411,097,501
                              |
            10-K/10-Q TextBlock, trimmed length >=100
                              |
                    Source + Variant identity
                              |
             Group exact repeats; preserve counts
                              |
           Notes Silver Enriched documents (Delta)
                          14,195,899
                              |
         Reversible chunking, original table intact
                              |
             Notes Silver Enriched chunks (Delta)
                          41,513,181
                              |
                   MCP retrieval teammate
             (indexing/ranking/service not in scope)
```

## 10. Production implementation and identity contract

**Production build code:** `code/enriched_10_notes_mcp_build.py`.

1. Pins the source Silver Text Delta table version and validates approved destination absence, source schema, required non-NULL provenance (except `filing_date`), and a canonical SEC filing **directory** URL.
2. Selects the eligible rows, computes SHA-256 of the unmodified text, and forms a **logical source identity** from the exact key fields plus the text hash. A separate **variant identity** distinguishes reported/normalized source-length metadata. Both are stable, deterministic versioned SHA-256 IDs.
3. Groups by `(logical_source_id, source_variant_id)`. If different complete Silver rows share that composite key, the build aborts. Identical repeats are not silently forgotten: their count is aggregated into `source_observation_count`. Multiple length-metadata variants remain traceable via `source_variant_ids`.
4. Creates one Document per logical ID and includes the **full original text**. Chunks are generated from the persisted Documents table, not from a second independent source transformation.
5. For ordinary text, splits near paragraph, newline, sentence, semicolon, or word boundaries with a target of approximately 1,000 characters and a lower search window beginning at 750 characters. It uses a hard cut only when a suitable break is unavailable. Chunks have original-text character offsets. `*TableTextBlock` content is kept as **one whole chunk**, even when longer than 1,000 characters.
6. Writes each Delta table **new-only** and then runs read-back QA against the saved tables. No deletion, overwrite, `MERGE`, or automated recovery is performed.

**Exact ID serialization:** `sha256(utf8(json.dumps([version, *values], ensure_ascii=False, separators=(',', ':'), allow_nan=False)))`. Source key columns are converted to strings (with JSON `null` for NULL); ID versions are `notes-source-v1`, `notes-variant-v1`, `notes-document-v1`, and `notes-chunk-v1`. Re-implementations must reproduce the **same JSON bytes**, not just equivalent-looking field values.

Logical-source key components (in this order): `cik_normalized`, `accession_number`, `tag`, `version`, `fact_date`, `context_id`, `dimension_hash`, `language`, `source_period`, `source_file`, `duration_quarters`, **SHA-256(text_value)**. Variant key fields: `source_length_reported`, `normalized_length_reported`. `document_id` is derived from `logical_source_id`; `chunk_id` is derived from `(document_id, chunk_index)`.

**Interpretation:** these are deterministic pipeline identifiers, **not SEC-issued physical observation IDs**. Source multiplicity is represented by counts rather than multiple identical Document rows. The full-history *component* audit covered all 52,223,180 Silver Text rows (79 nonempty source periods) with **zero different stored rows sharing a composite key**. Final JSON ID generation was validated within the build scope and the production build's own QA; no claim is made of SEC-native observation identity.

### 10.1 Documents schema (important columns)

| Column(s) | Use / interpretation |
| --- | --- |
| `document_id` | Unique Document key; referenced by chunks |
| `logical_source_id` | Deterministic logical disclosure-source identity |
| `source_variant_ids` | Array of source-length-metadata variant IDs |
| `source_observation_count` | Number of contributing eligible Silver Text observations, including exact repeats |
| `cik_normalized`, `company_name`, `accession_number`, `form` | Company and filing identifiers |
| `filing_date`, `report_date`, `fact_date`, `duration_quarters` | Different date/period fields; do not conflate |
| `tag`, `tag_label`, `tag_datatype`, `version`, `context_id`, `dimension_hash`, `language` | Disclosure/tag and XBRL context metadata |
| `source_period`, `source_file`, `source_delta_version` | Historical ingestion, file, and immutable Delta-snapshot lineage |
| `source_sec_filing_url` | SEC filing **archive-directory URL**, not a paragraph/cell anchor |
| `text_value`, `text_length`, `text_sha256`, `is_table` | Original text and content integrity; table classification |
| `filing_date_provenance_status` | `PRESENT_IN_SILVER` or `MISSING_IN_SILVER_NOT_INFERRED` |
| `numeric_semantics_status` | `UNVERIFIED_NO_TABLE_ARITHMETIC` for tables; `NOT_APPLICABLE` otherwise |
| `amendment_relationship_status`, `evidence_precedence_status` | Cautious status: originals are **not** automatically superseded |
| `identity_contract_version` | Source identity version (`notes-source-v1`) |

### 10.2 Chunks schema (important columns)

| Column(s) | Use / interpretation |
| --- | --- |
| `chunk_id` | Unique Chunk key |
| `document_id` | Foreign key to `documents.document_id` |
| `logical_source_id` | Parent source identity, copied for lineage |
| `chunk_index`, `chunk_count` | Zero-based position and total chunks in the Document |
| `char_start`, `char_end` | Half-open Python character offsets `[start, end)` into original `text_value` |
| `chunk_text`, `chunk_sha256` | Exact text slice and SHA-256 integrity fingerprint |
| `boundary_kind` | Split-type label (`paragraph`, `sentence`, `word`, `hard_cut`, `table_kept_whole`, etc.) |
| `is_table`, `oversized_table` | Whole-table retention and length warning |
| `cik_normalized`, `accession_number`, `tag`, `source_sec_filing_url` | Search filters and citation metadata |
| `amendment_relationship_status`, `evidence_precedence_status` | Non-supersession policy propagated to chunks |

The actual source code is authoritative for the complete saved column order and data types. **These are Delta roots**, and should be loaded with `spark.read.format('delta')`, not by reading Parquet files without Delta transaction metadata.

## 11. Output locations and completed-build results (December 1, 2026)

```text
gs://sec-fin-lakehouse-g5-lake/lakehouse/
├── silver/notes/
│   ├── filings/                        # 891,713
│   ├── text/                           # 52,223,180
│   └── numeric/                        # 411,097,501
└── silver_enriched/notes/
    ├── documents/                      # 14,195,899   (Delta)
    └── chunks/                         # 41,513,181   (Delta)
```

| Build measure | Result |
| --- | ---: |
| Eligible Silver Text input observations | **14,199,112** |
| Distinct published Documents | **14,195,899** |
| Published Chunks | **41,513,181** |
| Excess repeated source observations represented by multiplicity | **3,213** |
| Eligible observations with missing `filing_date` | **237** |
| Published Documents with missing `filing_date` | **237** |
| Post-write QA checks | **11/11 passed** |

**Build evidence:** Dataproc Serverless batch `086efe771d0f40b4b6d12efbc7e5d7bd`, December 1, 2026. Logs showed `WRITE 1/2 COMPLETE`, `WRITE 2/2 COMPLETE`, and `PASS: NOTES SILVER ENRICHED DOCUMENTS+CHUNKS CREATE-ONLY BUILD AND QA COMPLETED.`

A separate read-only diagnostic identified exactly **237 missing `filing_date` observations**, with **zero** missing CIKs, accession numbers, source SEC URLs, or non-NULL SEC URL mismatches in the eligible scope. The final build keeps these 237 with NULL date and explicit provenance status; it does **not** invent filing dates, exclude valid disclosures, or claim the date has been resolved.

**Post-write QA asserted:** Document count matches pre-write; every Document has Chunks; no orphan Chunks; chunk indices contiguous; unique Chunk IDs; chunk-text SHA-256 valid; chunk offset lengths valid; whole tables unsplit; nonempty Chunks; filing-date-NULL flag consistent; no automatic amendment supersession. Pre-write QA reconciled `source_observation_count` to all 14,199,112 eligible input rows and checked composite-key payload consistency. These are the **implemented checks**; full post-write text-by-text reassembly was demonstrated during the bounded preflight, not separately asserted across all 14.2M Documents in the final post-write log.

## 12. Safe operation: historical commands, not current rerun instructions

The following commands describe the **historical build interface** and explain the repository code; **do not run WRITE again against the already populated final GCS destination**.

```bash
# Documentation only — final destination already exists; do not re-run.
bash code/submit_batch.sh enriched_10_notes_mcp_build.py --write-new --confirm-destination=notes
```

The script was **executed successfully on December 1, 2026 under its original filename** `notes_mcp_build_silver_enriched_v2.py` (batch `086efe771d0f40b4b6d12efbc7e5d7bd`). It was **renamed for GitHub documentation** to `enriched_10_notes_mcp_build.py` without changing its data-processing logic; the example above shows the renamed interface, not the historical command actually run.

The builder checks for absence of the complete `silver_enriched/notes/` prefix before writing and uses `mode('errorifexists')` on each new Delta root. The two writes **are not atomic as a pair**. If a future fresh-path build fails after Documents are created, partial state may exist: **do not retry blindly, overwrite, or delete**. Review both Delta logs/commits and agree on recovery. The wrapper still uploads the script into the bucket's `code/` prefix (possibly replacing a same-named code object), and Dataproc writes temporary/staging/log files and incurs cloud-compute and storage costs.

This particular implementation is pinned to `sec-fin-lakehouse-g5-lake`; reproducing it in another project/bucket requires a reviewed code/path change and **new explicit authorization**. No incremental update mode is provided: changes to source Silver/EDGAR are **not** automatically reflected in these Enriched tables.

## 13. Downstream usage: MCP data contract and limitations

### 13.1 Reading and joining Delta tables (read-only example)

```python
base = 'gs://sec-fin-lakehouse-g5-lake/lakehouse/silver_enriched/notes/'
documents = spark.read.format('delta').load(base + 'documents/')
chunks = spark.read.format('delta').load(base + 'chunks/')

# Example only: filter before display; do not collect the entire 41.5M-row dataset.
(chunks.where(chunks.cik_normalized == '0001108524')
       .select('chunk_id', 'document_id', 'tag', 'chunk_text',
               'source_sec_filing_url')
       .limit(5).show(truncate=100))

# Join using the declared parent ID when richer filing/date metadata are needed.
# Depending on volume, filter by CIK/tag/accession before joining.
joined = (chunks.alias('c')
    .join(documents.alias('d'), 'document_id', 'inner')
    .select('document_id', 'c.chunk_id', 'c.chunk_text', 'd.company_name',
            'd.form', 'd.report_date', 'd.source_sec_filing_url'))
```

**Data access contract:** use `documents.document_id = chunks.document_id`; `chunk_id` is unique, and each Document can have multiple Chunks. Use `cik_normalized`, `accession_number`, `tag`, and other filing metadata to narrow search. **41,513,181 Chunks** is too large to transfer to a local process in one call; index construction, embeddings, semantic ranking, pagination, and serving are responsibilities of the downstream MCP/retrieval implementation.

### 13.2 Required cautions for consumers

- **Table safety:** a table can be preserved byte-for-byte as text without its HTML row/column/cell associations being verified. The approved mode is **quote/excerpt with source**, not automatic numeric arithmetic, comparative aggregation, unit conversion, or inference from flattened table cells. `numeric_semantics_status` communicates the restriction on Documents.
- **Dates:** do not derive precise filing chronology from a NULL `filing_date`; 237 Documents are labeled `MISSING_IN_SILVER_NOT_INFERRED`. Do not replace `source_period` with a fiscal-quarter label.
- **Citations:** `source_sec_filing_url` is a SEC filing archive **directory**; it is not a confirmed HTML paragraph or table-cell link. A consuming application must not claim paragraph-level verification.
- **Amendments:** `10-K/A` and `10-Q/A` are **outside the selected Enriched scope**. They remain in Silver. Published Documents contain conservative, non-supersession statuses, not a verified amendment relationship graph or precedence ranking.
- **Search relevance:** existence of debt/revenue-related Tag matches is not evidence of correct end-to-end ranking. For example, an investment in another entity's debt securities is **not** necessarily the company's own borrowing. Search/ranking acceptance belongs to the MCP teammate.
- **No generated financial explanations:** a disclosure may supply evidence, but explanations of why a metric changed require corroboration. Numeric/ratio/quarter calculations should use separately verified financial-metric data.
- **No live refresh:** this is a frozen initial historical snapshot, not an auto-updating CDC or polling pipeline.

## 14. GitHub repository handoff: production code vs. audit evidence

Recommended final repository structure:

```text
code/
  silver_04_build_notes_filings.py
  silver_05_build_notes_text.py
  silver_06_build_notes_numeric_init.py
  silver_07_build_notes_numeric.py
  enriched_10_notes_mcp_build.py

docs/
  README_NOTES.md

audit/                         # optional: retain for evidence, not scheduled production
  notes_mcp_full_history_composite_identity_audit.py
  notes_mcp_final_integrated_preflight.py
  notes_mcp_provenance_failure_diagnostic.py
```

The four numbered scripts are **Bronze → Silver**; the `enriched_10_notes_mcp_build.py` script is **Silver Text → Silver Enriched Documents/Chunks**. Avoid uploading superseded build v1 and exploratory preflights as active production scripts. Keep their logs/archive separately if an audit trail is needed. Source tables are already populated: publishing this code is a handoff/documentation step, **not authorization to re-run**.

### Handoff checklist

- Share both Enriched Delta root paths and this README with the MCP teammate.
- Confirm downstream runtime has **Delta Lake-compatible read permissions** for both tables.
- Use `document_id` for joins, and `chunk_id` for per-chunk identity; never use source ZIP release labels as fiscal quarters.
- Convey the 237 missing filing dates, directory-level SEC links, no amendment inclusion, no embedding/index, no table arithmetic, and no incremental update capability.
- Store or link the successful Dataproc batch ID and any important QA evidence; **avoid re-executing completed write jobs**.
