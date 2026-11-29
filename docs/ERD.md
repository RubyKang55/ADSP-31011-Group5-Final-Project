# Data model: ERD and schema snapshot (Gold, Platinum, Snowflake)

Misa's part of the submission's "relational modeling artifacts including EER diagrams and schema snapshots".
Column names and keys are taken from `code/gold_01_build_star_schema.py` and `code/platinum_01_financial_health.py`
(the code that wrote the published v1 tables); row counts are the Dataproc POST-WRITE counts, which Snowflake
matched exactly (README_GOLD_PLATINUM.md sections 5a and 6). GitHub renders the diagrams below; `docs/erd.html`
shows the same diagrams full-screen for slides or printing.

## 1. Where this sits (OLTP-style Silver -> OLAP star schema -> analytics)

```mermaid
flowchart LR
    S["Silver Enriched (Gain)<br/>final_silver_enriched_v1<br/>one row per company, fiscal quarter, metric<br/>+ company_history_scd2_v1, filing links"]
    G["Gold v1 (Misa)<br/>star schema: 1 fact + 6 dimensions<br/>surrogate keys, SCD2 company"]
    P["Platinum v1 (Misa)<br/>TTM financials, 14 ratios,<br/>peer percentiles, health score"]
    X["serving/app_v1<br/>small Parquet extract"]
    D["Streamlit dashboard<br/>(Cloud Run, UChicago sign-in)"]
    SF["Snowflake (zero copy)<br/>12 Iceberg tables -> 4 marts<br/>-> semantic view SEC_HEALTH_SV"]
    M["Claude over MCP<br/>SEC_HEALTH_MCP"]
    S --> G --> P --> X --> D
    G --> SF
    P --> SF --> M
```

Design logic: Silver keeps one row per reported fact with all quality flags, close to how the SEC data arrives
(write-optimized, natural keys, many columns per row). Gold reshapes it for analysis (OLAP): one narrow fact table
at a declared grain, descriptive attributes moved to dimensions, integer surrogate keys for fast joins, and a
type-2 company dimension so a value always joins to the company name and industry that were true when it was
filed. Platinum adds derived, analysis-ready tables (wide, one row per company and quarter) for the score.

## 2. Gold v1 star schema

Grain of the fact: **one row per company (cik), fiscal year, fiscal quarter and metric** (8 metrics), exactly the
grain of Gain's Silver Enriched table, so no value is lost or duplicated (checked: 2,368,173 rows in both).
Surrogate keys are deterministic 64-bit xxhash64 hashes of the natural key (same keys on every rebuild).
`-1` means "unknown": `dim_industry` has a real `-1` row ("Unclassified", SIC `0000`); in the fact,
`period_end_date_sk = -1` marks a period end outside 2000-2027 (counted by a check), and `company_sk` is never `-1`
(checked).

```mermaid
erDiagram
    DIM_COMPANY ||--o{ FACT_FINANCIAL : "company_sk (version valid at filing)"
    DIM_INDUSTRY ||--o{ FACT_FINANCIAL : "industry_sk"
    DIM_METRIC ||--o{ FACT_FINANCIAL : "metric_sk"
    DIM_FISCAL_PERIOD ||--o{ FACT_FINANCIAL : "fiscal_period_sk"
    DIM_DATE ||--o{ FACT_FINANCIAL : "period_end_date_sk"
    DIM_FILING ||--o{ FACT_FINANCIAL : "filing_sk"
    DIM_INDUSTRY ||--o{ DIM_COMPANY : "industry_sk / current_industry_sk"

    FACT_FINANCIAL {
        string cik "natural key part"
        int fiscal_year "natural key part"
        int fiscal_quarter "natural key part"
        string metric "natural key part"
        bigint company_sk FK
        bigint industry_sk FK
        int metric_sk FK
        int fiscal_period_sk FK
        int period_end_date_sk FK
        bigint filing_sk FK
        decimal metric_value "NULL = withheld for review"
        decimal proposed_candidate_value
        boolean is_publishable
        string silver_quality_status
        string value_tier
        date period_end_date
        int aligned_calendar_year
        int aligned_calendar_quarter
        int aligned_quarter_index
        int source_duration_quarters
        string selected_calculation_method
        string selected_tag
        string source_accession_number "degenerate dim"
        string cf_source_match_status
        string gold_version
    }
    DIM_COMPANY {
        bigint company_sk PK "hash(cik, valid_from)"
        string cik "natural key"
        int version_number
        string company_name_observed "type 2"
        string sic_code "type 2"
        bigint industry_sk FK "type 2"
        string fiscal_year_end_mmdd
        timestamp valid_from
        timestamp valid_to
        boolean is_current
        string display_name "type 1"
        string ticker "type 1"
        string current_sic_code "type 1"
        bigint current_industry_sk FK "type 1"
        string first_observed_accession
        string history_semantics
    }
    DIM_INDUSTRY {
        bigint industry_sk PK "hash(sic_code); -1 Unclassified"
        string sic_code "4-digit SIC"
        string sic_description
        string industry_label
        string sic_major_group "2-digit"
        string sic_major_group_name
        string sic_division "letter"
        string sic_division_name
        string description_source
    }
    DIM_METRIC {
        int metric_sk PK
        string metric "e.g. revenue"
        string metric_name
        string statement "income, cash flow, balance"
        string measure_type "duration or instant"
        string unit
        string preferred_method
        string xbrl_tags
        string description
    }
    DIM_FISCAL_PERIOD {
        int fiscal_period_sk PK "fiscal_year*10+quarter"
        int fiscal_year
        int fiscal_quarter
        string fiscal_period_label "FY2025 Q3"
        int fiscal_period_index
    }
    DIM_DATE {
        int date_sk PK "yyyymmdd"
        date calendar_date
        int calendar_year
        int calendar_quarter
        int calendar_month
        boolean is_month_end
        int aligned_calendar_year
        int aligned_calendar_quarter
        string aligned_calendar_label "CY2025 Q4"
        int aligned_quarter_index
    }
    DIM_FILING {
        bigint filing_sk PK "hash(cik, accession)"
        string cik
        string accession_number "natural key"
        string form
        boolean is_amendment
        string form_label
        timestamp accepted_at
        date filed_date
        date report_period_end
        string company_name_at_filing
        string sic_at_filing
        string sec_filing_url
    }
```

## 3. Platinum v1 (derived, one table per question)

```mermaid
erDiagram
    COMPANY_QUARTER_FINANCIALS ||--o| COMPANY_QUARTER_HEALTH : "cik + cal_index"
    COMPANY_QUARTER_HEALTH ||--o{ PEER_RANK : "cik + cal_index"
    INDUSTRY_BENCHMARK ||--o{ PEER_RANK : "peer_level + peer_group_code + cal_index + ratio"
    METRIC_CATALOG ||--o{ PEER_RANK : "ratio = name"

    COMPANY_QUARTER_FINANCIALS {
        string cik PK
        int fiscal_year PK
        int fiscal_quarter PK
        int cal_index "aligned calendar quarter"
        date period_end_date
        double revenue "8 quarterly metrics"
        double revenue_ttm "TTM sums, 4 consecutive quarters"
        double free_cash_flow_ttm
        double net_margin
        double revenue_growth_yoy
        double liabilities_to_assets
        int metrics_reported
    }
    COMPANY_QUARTER_HEALTH {
        string cik PK
        int cal_index PK
        string cal_label "CY2025 Q4"
        string peer_level "sic2, division or all"
        string peer_group_code
        int peer_count
        double profitability_score "5 pillar scores 0-100"
        double health_score "0-100, at least 3 pillars"
        string health_band "Strong, Moderate, Weak"
        double health_change_4q
        string trend_label "Improving, Steady, Declining"
        string main_driver
        double net_margin_pctile "percentile per ratio"
    }
    PEER_RANK {
        string cik PK
        int cal_index PK
        string ratio PK "14 ratios"
        string pillar
        string direction "higher or lower is better"
        double value
        bigint peer_n
        double percentile
        bigint rank_best
        double score
        double peer_median
    }
    INDUSTRY_BENCHMARK {
        string peer_level PK
        string peer_group_code PK
        int cal_index PK
        string ratio PK
        string peer_group_name
        bigint n
        double p10
        double p25
        double p50
        double p75
        double p90
        double mean
    }
    METRIC_CATALOG {
        string name PK
        string display_name
        string kind "base_metric, ttm, ratio, pillar_score, health_score"
        string pillar
        string direction
        string formula
        string caveats
    }
```

`company_quarter_financials` is built from the Gold fact (publishable values only) joined to the current company
and industry; `company_quarter_health` adds the peer percentiles, pillars and score for the same company and
aligned calendar quarter.

## 4. Snowflake layer (zero copy, read in place)

```mermaid
flowchart LR
    B["GCS bucket<br/>gold/v1, platinum/v1 (Delta)"] -->|"external volume SEC_LAKE_VOL<br/>+ Delta catalog integration"| L["SEC_HEALTH.LAKE<br/>12 Iceberg tables<br/>(7 Gold + 5 Platinum)"]
    L --> MC["MART_COMPANY<br/>1 row per company"]
    L --> MQ["MART_COMPANY_QUARTER_HEALTH<br/>score per company-quarter"]
    L --> MF["MART_FINANCIAL_FACT<br/>every metric with provenance"]
    L --> MB["MART_INDUSTRY_BENCHMARK<br/>peer quartiles"]
    MQ --> SV["Semantic view SEC_HEALTH_SV<br/>2 tables, 5 facts, 11 dimensions, 7 metrics"]
    MC --> SV
    SV --> CA["Cortex Analyst"] --> MCP["MCP server SEC_HEALTH_MCP<br/>(Claude, read-only role)"]
```

## 5. Schema snapshot (published v1)

| Layer | Table | Primary key (grain) | Foreign keys | Rows |
|---|---|---|---|---|
| Gold | `fact_financial` | cik, fiscal_year, fiscal_quarter, metric | company_sk, industry_sk, metric_sk, fiscal_period_sk, period_end_date_sk, filing_sk | 2,368,173 (2,064,441 publishable) |
| Gold | `dim_company` (SCD2) | company_sk (cik + valid_from) | industry_sk, current_industry_sk | 28,350 versions / 17,176 current |
| Gold | `dim_industry` | industry_sk (sic_code) | | 442 (including the Unclassified row) |
| Gold | `dim_metric` | metric_sk | | 8 metrics |
| Gold | `dim_fiscal_period` | fiscal_period_sk | | one per fiscal year-quarter in Silver |
| Gold | `dim_date` | date_sk (yyyymmdd) | | 10,227 days (2000-01-01 to 2027-12-31) |
| Gold | `dim_filing` | filing_sk (cik + accession) | | 440,233 |
| Platinum | `company_quarter_financials` | cik, fiscal_year, fiscal_quarter | cik -> dim_company (current) | 370,821 |
| Platinum | `company_quarter_health` | cik, cal_index | cik -> dim_company (current) | 370,778 |
| Platinum | `peer_rank` | cik, cal_index, ratio | -> health, -> industry_benchmark | 1,757,061 |
| Platinum | `industry_benchmark` | peer_level, peer_group_code, cal_index, ratio | | 66,189 |
| Platinum | `metric_catalog` | name | | 35 |

Rules enforced by the build checks (`RESULT: ALL CHECKS PASSED` before anything is published): every dimension key
is unique, every fact foreign key finds its dimension row (dates outside 2000-2027 use `-1` and are counted), the
fact keeps every Silver
row and its per-metric totals, exactly one current version per company, and the Platinum keys above are unique.
