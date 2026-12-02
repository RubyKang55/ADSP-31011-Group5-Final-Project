-- Group 5 showcase queries on Gold and Platinum (Misa). The professor asked for at least 5 substantial queries in the
-- repo, with a few shown with results in the presentation. Ruby adds queries on the live and filings tables, and Gain
-- adds Silver ones.
-- All four run in Snowflake on the zero-copy Iceberg tables in SEC_HEALTH.LAKE (Gold v1 and Platinum v1, read in
-- place from Cloud Storage). They are read-only. Run them as ACCOUNTADMIN or as any role that can read SEC_HEALTH.LAKE;
-- the read-only role SEC_HEALTH_ANALYST sees only the marts, not LAKE.
-- RESULTS: see the "Result" line under each query (run 2026-12-02 in JAVQZEO/GF06439).
USE WAREHOUSE SEC_HEALTH_WH;
USE SCHEMA SEC_HEALTH.LAKE;

-- ---------------------------------------------------------------------------------------------------------------
-- Q1. Which industries are getting stronger or weaker? (Platinum)
--     Industry scoreboard for CY2025 Q4: companies scored, how many improved or declined (score moved 10+ points
--     against a year earlier), the median score, how many are Weak, and a rank by net improvement.
--     Concepts: CTE, conditional aggregation (COUNT_IF), MEDIAN, HAVING, and a window function (RANK) over aggregates.
WITH q AS (
  SELECT SIC_MAJOR_GROUP, SIC_MAJOR_GROUP_NAME, HEALTH_SCORE, HEALTH_BAND, TREND_LABEL
  FROM PLAT_COMPANY_QUARTER_HEALTH
  WHERE CAL_LABEL = 'CY2025 Q4' AND HEALTH_SCORE IS NOT NULL)
SELECT SIC_MAJOR_GROUP_NAME                                          AS industry_group,
       COUNT(*)                                                      AS companies_scored,
       COUNT_IF(TREND_LABEL = 'Improving')                           AS improving,
       COUNT_IF(TREND_LABEL = 'Declining')                           AS declining,
       ROUND(100 * COUNT_IF(TREND_LABEL = 'Improving') / COUNT(*), 1) AS pct_improving,
       ROUND(100 * COUNT_IF(TREND_LABEL = 'Declining') / COUNT(*), 1) AS pct_declining,
       ROUND(MEDIAN(HEALTH_SCORE), 1)                                AS median_score,
       COUNT_IF(HEALTH_BAND = 'Weak')                                AS weak,
       RANK() OVER (ORDER BY (COUNT_IF(TREND_LABEL = 'Improving') - COUNT_IF(TREND_LABEL = 'Declining'))
                             / COUNT(*) DESC)                        AS net_improvement_rank
FROM q
GROUP BY SIC_MAJOR_GROUP, SIC_MAJOR_GROUP_NAME
HAVING COUNT(*) >= 50
ORDER BY companies_scored DESC;
-- Result (13 industry groups with 50+ scored companies; the first 8 match the deck's industry chart):
--   industry_group                                   scored  impr  decl  %impr  %decl  median  weak  rank
--   Chemicals and Allied Products                      316    38    47   12.0   14.9    47.1    60     9
--   Business Services                                  273    33    28   12.1   10.3    48.9    55     6
--   Holding and Other Investment Offices               168    15    22    8.9   13.1    50.6    29    10
--   Measuring/Analyzing Instruments; Medical, Optical  154    17    27   11.0   17.5    48.3    22    11
--   Electronic and Other Electrical Equipment          110    27    13   24.5   11.8    48.0    18     1
--   Insurance Carriers                                  69     8     9   11.6   13.0    50.6    18     8
--   Industrial and Commercial Machinery, Computers      64    13    10   20.3   15.6    52.5    13     4
--   Depository Institutions                             55     8     8   14.5   14.5    48.8    12     7
--   Health Services                                     53     3     7    5.7   13.2    44.4    12    12
--   Transportation Equipment                            51    11     8   21.6   15.7    50.9     8     3
--   Oil and Gas Extraction                              51     6    11   11.8   21.6    48.1    10    13
--   Security and Commodity Brokers, Dealers, Exch.      51    11     7   21.6   13.7    45.5    14     2
--   Electric, Gas and Sanitary Services                 50    10     8   20.0   16.0    47.0    10     5
--   Reading: electronic equipment improves most (net rank 1); oil and gas extraction declines most (rank 13).

-- ---------------------------------------------------------------------------------------------------------------
-- Q2. Which companies have been getting weaker every quarter? (Platinum + Gold)
--     Watchlist: the health score fell from each quarter to the next, with no gap in the data, for at least 3
--     quarters in a row, ending in CY2025 Q4. This is the same rule as the dashboard's Watchlist page.
--     Concepts: window functions (LAG), "gaps and islands" (a running SUM marks each unbroken streak), MIN_BY /
--     MAX_BY, and a join to the current version of the type-2 company dimension.
WITH target AS (
  SELECT MAX(CAL_INDEX) AS ci FROM PLAT_COMPANY_QUARTER_HEALTH WHERE CAL_LABEL = 'CY2025 Q4'),
s AS (
  SELECT h.CIK, h.CAL_INDEX, h.CAL_LABEL, h.HEALTH_SCORE,
         LAG(h.HEALTH_SCORE) OVER (PARTITION BY h.CIK ORDER BY h.CAL_INDEX) AS prev_score,
         LAG(h.CAL_INDEX)    OVER (PARTITION BY h.CIK ORDER BY h.CAL_INDEX) AS prev_index
  FROM PLAT_COMPANY_QUARTER_HEALTH h, target t
  WHERE h.HEALTH_SCORE IS NOT NULL AND h.CAL_INDEX <= t.ci),
d AS (
  SELECT *, COALESCE(prev_index = CAL_INDEX - 1 AND HEALTH_SCORE < prev_score, FALSE) AS fell FROM s),
g AS (
  SELECT *, SUM(IFF(fell, 0, 1)) OVER (PARTITION BY CIK ORDER BY CAL_INDEX) AS streak_id FROM d),
runs AS (
  SELECT CIK, streak_id,
         COUNT_IF(fell)                  AS quarters_falling,
         MIN_BY(CAL_LABEL, CAL_INDEX)    AS falling_since,
         MIN_BY(HEALTH_SCORE, CAL_INDEX) AS score_before,
         MAX_BY(HEALTH_SCORE, CAL_INDEX) AS score_now,
         MAX(CAL_INDEX)                  AS last_index
  FROM g GROUP BY CIK, streak_id)
SELECT c.DISPLAY_NAME AS company, c.TICKER, i.SIC_MAJOR_GROUP_NAME AS industry_group,
       r.quarters_falling, r.falling_since,
       ROUND(r.score_before, 1) AS score_before, ROUND(r.score_now, 1) AS score_now,
       ROUND(r.score_now - r.score_before, 1) AS total_change, h.HEALTH_BAND AS band_now
FROM runs r
JOIN target t ON r.last_index = t.ci
JOIN PLAT_COMPANY_QUARTER_HEALTH h ON h.CIK = r.CIK AND h.CAL_INDEX = r.last_index
JOIN GOLD_DIM_COMPANY c ON c.CIK = r.CIK AND c.IS_CURRENT
JOIN GOLD_DIM_INDUSTRY i ON i.INDUSTRY_SK = c.CURRENT_INDUSTRY_SK
WHERE r.quarters_falling >= 3
ORDER BY r.quarters_falling DESC, total_change;
-- Result: 217 companies, the same count as the dashboard's Watchlist page (built separately in DuckDB from the
--   Parquet extract). 59 of them are now Weak; median drop over the streak -14.3 points. Streak lengths:
--   3 quarters 81, 4: 86, 5: 28, 6: 14, 7: 2, 8: 1, 9: 3, 10: 2. Top rows:
--   company                      ticker  quarters  since      before  now   change  band now
--   Orthofix Medical Inc.        OFIX    10        CY2023 Q2  66.4    44.4  -22.0   Moderate
--   VICI PROPERTIES INC.         VICI    10        CY2023 Q2  84.7    69.3  -15.4   Strong
--   SEMPREON, INC                CASK     9        CY2023 Q3  90.0    40.8  -49.2   Moderate
--   Lodging Fund REIT III, Inc.  -        9        CY2023 Q3  48.0    10.0  -38.0   Weak
--   ON SEMICONDUCTOR CORP        ON       9        CY2023 Q3  69.0    45.2  -23.8   Moderate
--   PARSONS CORP                 PSN      8        CY2023 Q4  73.2    47.8  -25.5   Moderate
--   TENNANT CO                   TNC      7        CY2024 Q1  67.7    34.3  -33.4   Weak
--   Crimson Wine Group, Ltd      CWGL     7        CY2024 Q1  68.1    49.1  -19.0   Moderate
--   ("since" is the last quarter before the first drop.)

-- ---------------------------------------------------------------------------------------------------------------
-- Q3. How complete and trustworthy is the data behind the scores? (Gold)
--     Data profile of the Gold fact: per financial statement and metric, how many values there are, how many are
--     publishable (passed Gain's quality rules), how many are withheld for review, how many companies report the
--     metric, and the years covered. ROLLUP adds a subtotal per statement and a grand total.
--     Concepts: star-schema joins on surrogate keys, GROUP BY ROLLUP, GROUPING(), conditional aggregation.
SELECT IFF(GROUPING(m.STATEMENT) = 1, 'ALL STATEMENTS', m.STATEMENT)  AS statement,
       IFF(GROUPING(m.METRIC_NAME) = 1,
           IFF(GROUPING(m.STATEMENT) = 1, 'all metrics', 'subtotal'), m.METRIC_NAME) AS metric,
       COUNT(*)                                                       AS facts,
       COUNT_IF(f.IS_PUBLISHABLE)                                     AS publishable,
       ROUND(100 * COUNT_IF(f.IS_PUBLISHABLE) / COUNT(*), 2)          AS pct_publishable,
       COUNT_IF(f.METRIC_VALUE IS NULL)                               AS withheld_for_review,
       COUNT(DISTINCT f.CIK)                                          AS companies,
       MIN(p.FISCAL_YEAR)                                             AS first_fiscal_year,
       MAX(p.FISCAL_YEAR)                                             AS last_fiscal_year
FROM GOLD_FACT_FINANCIAL f
JOIN GOLD_DIM_METRIC m         ON m.METRIC_SK = f.METRIC_SK
JOIN GOLD_DIM_FISCAL_PERIOD p  ON p.FISCAL_PERIOD_SK = f.FISCAL_PERIOD_SK
GROUP BY ROLLUP (m.STATEMENT, m.METRIC_NAME)
ORDER BY GROUPING(m.STATEMENT), m.STATEMENT, GROUPING(m.METRIC_NAME), facts DESC;
-- Result (fiscal years 2009-2026 for every metric):
--   statement            metric                  facts      publishable  %pub   withheld  companies
--   Balance sheet        Total assets            353,957    339,904      96.03  14,053    13,909
--   Balance sheet        Stockholders' equity    331,230    311,252      93.97  19,978    13,217
--   Balance sheet        Total liabilities       287,705    277,785      96.55   9,920    12,368
--   Balance sheet        subtotal                972,892    928,941      95.48  43,951    13,959
--   Cash flow statement  Operating cash flow     312,046    242,709      77.78  69,337    13,274
--   Cash flow statement  Capital expenditures    213,393    171,542      80.39  41,851     8,641
--   Cash flow statement  subtotal                525,439    414,251      78.84 111,188    13,512
--   Income statement     Net income              340,939    295,212      86.59  45,727    13,515
--   Income statement     Operating income        277,418    227,126      81.87  50,292    10,995
--   Income statement     Revenue                 251,485    198,911      79.09  52,574    10,100
--   Income statement     subtotal                869,842    721,249      82.92 148,593    13,783
--   ALL STATEMENTS       all metrics           2,368,173  2,064,441      87.17 303,732    13,970
--   Reading: the grand total equals the Gold row count and the publishable count on the slides. Balance-sheet values
--   pass the quality rules most often (point-in-time values need no year-to-date subtraction); cash-flow values least.

-- ---------------------------------------------------------------------------------------------------------------
-- Q4. Does history change the picture? (Gold, type-2 company dimension)
--     Every fact joins to the company version that was valid when it was filed. This query finds companies whose
--     industry at filing time differs from their industry today, and how many publishable values sit in each older
--     classification. Without SCD2, those values would silently move to the new industry's peer group.
--     Concepts: point-in-time join through the fact's surrogate key, two role-playing joins to the same dimension
--     (industry then and industry now), and filtering on a type-2 vs type-1 attribute.
SELECT v.DISPLAY_NAME                         AS company_today,
       v.COMPANY_NAME_OBSERVED                AS name_at_filing,
       i_then.SIC_DESCRIPTION                 AS industry_at_filing,
       i_now.SIC_DESCRIPTION                  AS industry_today,
       COUNT(*)                               AS publishable_values,
       MIN(p.FISCAL_YEAR) || '-' || MAX(p.FISCAL_YEAR) AS fiscal_years,
       COUNT(*) OVER ()                       AS company_versions_in_result
FROM GOLD_FACT_FINANCIAL f
JOIN GOLD_DIM_COMPANY v          ON v.COMPANY_SK = f.COMPANY_SK            -- the version valid at filing
JOIN GOLD_DIM_INDUSTRY i_then    ON i_then.INDUSTRY_SK = v.INDUSTRY_SK     -- type 2: industry then
JOIN GOLD_DIM_INDUSTRY i_now     ON i_now.INDUSTRY_SK = v.CURRENT_INDUSTRY_SK  -- type 1: industry now
JOIN GOLD_DIM_FISCAL_PERIOD p    ON p.FISCAL_PERIOD_SK = f.FISCAL_PERIOD_SK
WHERE f.IS_PUBLISHABLE AND v.INDUSTRY_SK <> v.CURRENT_INDUSTRY_SK
GROUP BY v.DISPLAY_NAME, v.COMPANY_NAME_OBSERVED, i_then.SIC_DESCRIPTION, i_now.SIC_DESCRIPTION
ORDER BY publishable_values DESC
LIMIT 15;
-- Result: 3,324 company versions whose industry at filing differs from today. Top rows:
--   company today            name at filing         industry at filing                    industry today                  values  years
--   PIXELWORKS, INC          PIXELWORKS, INC        Semiconductors & Related Devices      Services-Prepackaged Software     423  2011-2025
--   PRICE T ROWE GROUP INC   PRICE T ROWE GROUP INC Security & Commodity Brokers, ...     Investment Advice                 418  2009-2024
--   PC CONNECTION INC        PC CONNECTION INC      Retail-Catalog & Mail-Order Houses    Wholesale-Computers & Peripherals 394  2011-2025
--   Iridium Communications   IRIDIUM COMMUNICATIONS Communications Equipment, NEC         Communications Services, NEC      382  2011-2025
--   NPK International Inc.   NEWPARK RESOURCES INC  Oil & Gas Field Machinery & Equipment Services-Misc. Equipment Rental    366  2011-2024
--   Strategy Inc             MICROSTRATEGY INC      Services-Prepackaged Software         Finance Services                  357  2011-2024
--   (name changes show up too: MicroStrategy is now Strategy Inc, Newpark Resources is now NPK International.)

-- Q4b. The size of the effect (same join, no grouping by company).
SELECT COUNT(DISTINCT v.CIK) AS companies, COUNT(*) AS publishable_values,
       ROUND(100 * COUNT(*) / (SELECT COUNT_IF(IS_PUBLISHABLE) FROM GOLD_FACT_FINANCIAL), 2) AS pct_of_publishable
FROM GOLD_FACT_FINANCIAL f
JOIN GOLD_DIM_COMPANY v ON v.COMPANY_SK = f.COMPANY_SK
WHERE f.IS_PUBLISHABLE AND v.INDUSTRY_SK <> v.CURRENT_INDUSTRY_SK;
-- Result: 2,116 companies; 136,804 publishable values (6.63% of all publishable values) were filed while the company
--   was in a different industry than today. The type-2 dimension keeps each of them with the industry it had then.
