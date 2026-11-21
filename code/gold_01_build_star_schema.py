"""Gold step 1 (Misa): Silver Enriched -> star schema (6 dimensions + fact_financial).

Reads (all committed Delta tables, never modified):
  silver_enriched/final_silver_enriched_v1     Gain's final table: one row per (cik, fiscal year, fiscal quarter, metric)
  silver_enriched/company_history_scd2_v1      Gain's observed company history (SCD2 intervals)
  silver_enriched/company_filing_links_v1      Gain's FSDS filing -> EDGAR Submissions links (one row per cik + accession)
  config/metric_map.csv                        the 8 metrics / 10 US-GAAP tags used by Silver Enriched
  silver/edgar/submissions_extra/20261111/company   (optional) Ruby's SEC industry descriptions (sic_description)
  silver/edgar/recent_filing                   (optional) Ruby's table: display name and ticker per company

Writes NEW Delta tables under gs://<bucket>/lakehouse/gold/v1/ (only with --publish; never overwrites):
  dim_company        SCD2 company versions (surrogate company_sk), as observed by Gain, plus type-1 current attributes
                     (display name, ticker, current SIC) so the dashboard can search and filter on today's values
  dim_industry       one row per 4-digit SIC code: SEC description, 2-digit major group, division, peer group
  dim_metric         the 8 standardized metrics with statement, flow/instant type and the mapped XBRL tags
  dim_fiscal_period  one row per (fiscal_year, fiscal_quarter)
  dim_date           calendar dates 2000-2027 with the aligned calendar quarter used for peer comparison
  dim_filing         one row per (cik, accession) FSDS filing with form, dates, EDGAR link status and sec.gov link
  fact_financial     SAME grain and row count as final_silver_enriched_v1, with surrogate keys to every dimension

Policy (follows README_SILVER_PIPELINE.md, section 5.1):
  - Every Silver row is kept, including review rows whose metric_value is NULL. Gold never turns a NULL into a value and
    never changes a value. is_publishable = metric_value IS NOT NULL is the filter for analysis (Platinum uses it).
  - gold_approved is NOT used anywhere (it is always False in Silver). Values stay provisional, as in Silver.
  - company_sk points at the company-history version Gain attached to the row (same valid_from_observed), so the
    as-of name and SIC are exactly the ones Silver Enriched chose.
  - Surrogate keys are deterministic 64-bit hashes of the natural key (xxhash64), so a rebuild gives the same keys.
    Every dimension is checked for duplicate keys, which also catches hash collisions.
  - Aligned calendar quarter: quarter of (period_end_date - 7 days). Companies with 52/53-week years end quarters a few
    days into the next month (e.g. 2024-10-03 is calendar Q3 2024). Used only to line up peers, never to change a value.

Checks (all must pass before anything is written; the job exits with an error otherwise):
  inputs     Gain's published v1 counts: 2,368,173 rows / keys, 2,064,441 publishable, 28,350 history versions,
             440,233 filing links (use --expect=none only for local tests on made-up data)
  dims       every surrogate key and natural key unique; every metric in Silver is in dim_metric and the metric map
  fact       rows = Silver rows; business key unique; publishable count, review count and per-metric value sums equal
             Silver exactly; count per silver_quality_status equal Silver
  keys       every foreign key resolves (company, industry, metric, fiscal period, filing); out-of-range dates only on
             rows that Silver flagged with an ancient date
  as-of      the company version of every fact row contains its history_asof_at timestamp
  provenance Company Facts match counts equal Gain's (2,187,692 exact, 175,041 near-date)

Run (Cloud Shell, never at the same time as another Spark batch, never 4:00-5:00 AM Chicago):
  bash code/submit_batch.sh gold_01_build_star_schema.py                                    # read-only preflight
  bash code/submit_batch.sh gold_01_build_star_schema.py --publish --confirm-scope=gold_v1  # write NEW Delta tables
Local test only: --root <folder> --format parquet --expect=none
"""
import argparse
import re
import sys
from functools import reduce

from pyspark.sql import SparkSession, Window, functions as F, types as T

GOLD_VERSION = 'v1'
SCOPE = 'gold_v1'
KEY = ['cik_normalized', 'fiscal_year', 'fiscal_quarter', 'metric']
# Gain's verified checkpoints for final_silver_enriched_v1 and its inputs (README_SILVER_PIPELINE.md section 5,
# enriched_09_publish_final_silver_enriched.py). If Silver is republished, update these on purpose.
EXPECTED = dict(rows=2368173, publishable=2064441, history_versions=28350, filing_links=440233,
                cf_exact=2187692, cf_near=175041)
DATE_MIN, DATE_MAX = '2000-01-01', '2027-12-31'
ALIGN_DAYS = 7
UNKNOWN_SK = -1
UNKNOWN_SIC = '0000'

# The 8 metrics of Silver Enriched (README_SILVER_PIPELINE.md 5.3). Attributes here are presentation metadata only;
# the XBRL tags come from config/metric_map.csv so the two can never drift apart silently (checked below).
METRICS = [
    # metric, sort, display name, statement, measure type, description
    ('revenue', 1, 'Revenue', 'Income statement', 'flow', 'Revenue / sales for the fiscal quarter'),
    ('operating_income', 2, 'Operating income', 'Income statement', 'flow', 'Income from operations for the quarter'),
    ('net_income', 3, 'Net income', 'Income statement', 'flow', 'Net income or loss for the quarter'),
    ('operating_cash_flow', 4, 'Operating cash flow', 'Cash flow statement', 'flow',
     'Net cash provided by (used in) operating activities for the quarter'),
    ('capital_expenditures', 5, 'Capital expenditures', 'Cash flow statement', 'flow',
     'Capital expenditures for the quarter, as defined by the mapped tag'),
    ('total_assets', 6, 'Total assets', 'Balance sheet', 'instant', 'Total assets at the period end'),
    ('total_liabilities', 7, 'Total liabilities', 'Balance sheet', 'instant', 'Total liabilities at the period end'),
    ('stockholders_equity', 8, "Stockholders' equity", 'Balance sheet', 'instant',
     "Stockholders' equity at the period end"),
]

# SIC divisions and 2-digit major groups (Standard Industrial Classification manual, 1987, as used by the SEC).
DIVISIONS = [  # (first major group, last major group, code, name)
    (1, 9, 'A', 'Agriculture, Forestry and Fishing'), (10, 14, 'B', 'Mining'), (15, 17, 'C', 'Construction'),
    (20, 39, 'D', 'Manufacturing'),
    (40, 49, 'E', 'Transportation, Communications, Electric, Gas and Sanitary Services'),
    (50, 51, 'F', 'Wholesale Trade'), (52, 59, 'G', 'Retail Trade'),
    (60, 67, 'H', 'Finance, Insurance and Real Estate'), (70, 89, 'I', 'Services'),
    (91, 99, 'J', 'Public Administration'),
]
MAJOR_GROUPS = {
    '01': 'Agricultural Production - Crops', '02': 'Agricultural Production - Livestock', '07': 'Agricultural Services',
    '08': 'Forestry', '09': 'Fishing, Hunting and Trapping', '10': 'Metal Mining', '12': 'Coal Mining',
    '13': 'Oil and Gas Extraction', '14': 'Mining and Quarrying of Nonmetallic Minerals',
    '15': 'Building Construction - General Contractors', '16': 'Heavy Construction, Except Building',
    '17': 'Construction - Special Trade Contractors', '20': 'Food and Kindred Products', '21': 'Tobacco Products',
    '22': 'Textile Mill Products', '23': 'Apparel and Other Finished Fabric Products',
    '24': 'Lumber and Wood Products, Except Furniture', '25': 'Furniture and Fixtures', '26': 'Paper and Allied Products',
    '27': 'Printing, Publishing and Allied Industries', '28': 'Chemicals and Allied Products',
    '29': 'Petroleum Refining and Related Industries', '30': 'Rubber and Miscellaneous Plastics Products',
    '31': 'Leather and Leather Products', '32': 'Stone, Clay, Glass and Concrete Products',
    '33': 'Primary Metal Industries', '34': 'Fabricated Metal Products',
    '35': 'Industrial and Commercial Machinery and Computer Equipment',
    '36': 'Electronic and Other Electrical Equipment', '37': 'Transportation Equipment',
    '38': 'Measuring, Analyzing and Controlling Instruments; Medical and Optical Goods',
    '39': 'Miscellaneous Manufacturing Industries', '40': 'Railroad Transportation',
    '41': 'Local and Suburban Transit', '42': 'Motor Freight Transportation and Warehousing',
    '43': 'United States Postal Service', '44': 'Water Transportation', '45': 'Transportation by Air',
    '46': 'Pipelines, Except Natural Gas', '47': 'Transportation Services', '48': 'Communications',
    '49': 'Electric, Gas and Sanitary Services', '50': 'Wholesale Trade - Durable Goods',
    '51': 'Wholesale Trade - Nondurable Goods', '52': 'Building Materials, Hardware and Garden Supply',
    '53': 'General Merchandise Stores', '54': 'Food Stores', '55': 'Automotive Dealers and Gasoline Service Stations',
    '56': 'Apparel and Accessory Stores', '57': 'Home Furniture, Furnishings and Equipment Stores',
    '58': 'Eating and Drinking Places', '59': 'Miscellaneous Retail', '60': 'Depository Institutions',
    '61': 'Nondepository Credit Institutions', '62': 'Security and Commodity Brokers, Dealers and Exchanges',
    '63': 'Insurance Carriers', '64': 'Insurance Agents, Brokers and Service', '65': 'Real Estate',
    '67': 'Holding and Other Investment Offices', '70': 'Hotels and Other Lodging Places', '72': 'Personal Services',
    '73': 'Business Services', '75': 'Automotive Repair, Services and Parking', '76': 'Miscellaneous Repair Services',
    '78': 'Motion Pictures', '79': 'Amusement and Recreation Services', '80': 'Health Services', '81': 'Legal Services',
    '82': 'Educational Services', '83': 'Social Services', '84': 'Museums, Art Galleries and Gardens',
    '86': 'Membership Organizations', '87': 'Engineering, Accounting, Research and Management Services',
    '88': 'Private Households', '89': 'Miscellaneous Services', '91': 'Executive, Legislative and General Government',
    '92': 'Justice, Public Order and Safety', '93': 'Public Finance, Taxation and Monetary Policy',
    '94': 'Administration of Human Resource Programs', '95': 'Administration of Environmental Quality and Housing',
    '96': 'Administration of Economic Programs', '97': 'National Security and International Affairs',
    '99': 'Nonclassifiable Establishments',
}
FORM_LABELS = {'10-K': 'Annual report', '10-Q': 'Quarterly report', '10-KT': 'Transition annual report',
               '10-QT': 'Transition quarterly report', '20-F': 'Annual report (foreign issuer)',
               '40-F': 'Annual report (Canadian issuer)'}


# ----------------------------------------------------------------------------------------------------- helpers
def path_exists(spark, uri):
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def count_if(condition):
    return F.coalesce(F.sum(F.when(condition, 1).otherwise(0)), F.lit(0)).cast('long')


def normalize_cik(c):
    """Same rule as Gain's enriched_07: digits only, zero-padded to 10 characters, else NULL."""
    v = F.trim(c.cast('string'))
    return F.when(v.rlike(r'^\d{1,10}$'), F.lpad(v, 10, '0'))


def normalize_sic(c):
    """'7372', '7372.0', ' 7372 ' -> '7372'; anything else -> NULL."""
    v = F.regexp_replace(F.trim(c.cast('string')), r'\.0+$', '')
    return F.when(v.rlike(r'^\d{1,4}$'), F.lpad(v, 4, '0'))


def sk(prefix, *cols):
    """Deterministic surrogate key: xxhash64 over a type prefix and the natural key rendered as strings."""
    return F.xxhash64(F.lit(prefix), *[F.coalesce(c.cast('string'), F.lit('<null>')) for c in cols])


def sec_filing_link(cik, acc):
    """Same address Ruby's silver_recent_filing.py builds: .../data/<cik without zeros>/<acc no dashes>/<acc>-index.htm"""
    return F.concat(F.lit('https://www.sec.gov/Archives/edgar/data/'), F.regexp_replace(cik, r'^0+', ''), F.lit('/'),
                    F.regexp_replace(acc, '-', ''), F.lit('/'), acc, F.lit('-index.htm'))


def division_col(major_int):
    expr = None
    for lo, hi, code, _ in DIVISIONS:
        cond = major_int.between(lo, hi)
        expr = F.when(cond, F.lit(code)) if expr is None else expr.when(cond, F.lit(code))
    return expr.otherwise(F.lit('Z'))


class Checks:
    """Collects named checks, prints one line each (Ruby's CHECK style) and fails at the end (Gain's QA FAILED)."""

    def __init__(self):
        self.results = []

    def add(self, name, ok, detail=''):
        self.results.append((name, bool(ok), detail))
        print('CHECK %-44s %s %s' % (name, 'OK  ' if ok else 'FAIL', detail), flush=True)

    @property
    def failed(self):
        return [n for n, ok, _ in self.results if not ok]


# ----------------------------------------------------------------------------------------------- dimensions
def build_dim_industry(spark, history, sic_descriptions):
    """One row per 4-digit SIC seen in company history (and in Ruby's SEC company table), plus an Unclassified row."""
    sics = history.select(normalize_sic(F.col('sic')).alias('sic_code')).where('sic_code IS NOT NULL')
    if sic_descriptions is not None:
        # Most frequent description per SIC (they are SEC labels, normally one per code).
        desc = (sic_descriptions.select(normalize_sic(F.col('sic')).alias('sic_code'),
                                        F.trim(F.col('sic_description')).alias('sic_description'))
                .where("sic_code IS NOT NULL AND sic_description IS NOT NULL AND sic_description <> ''")
                .groupBy('sic_code', 'sic_description').count())
        w = Window.partitionBy('sic_code').orderBy(F.desc('count'), F.asc('sic_description'))
        desc = desc.withColumn('_r', F.row_number().over(w)).where('_r = 1').select('sic_code', 'sic_description')
        sics = sics.unionByName(desc.select('sic_code'))
    else:
        desc = spark.createDataFrame([], 'sic_code string, sic_description string')
    sics = sics.distinct().where(F.col('sic_code') != UNKNOWN_SIC)
    groups = spark.createDataFrame(sorted(MAJOR_GROUPS.items()), 'sic_major_group string, sic_major_group_name string')
    divisions = spark.createDataFrame([(c, n) for _, _, c, n in DIVISIONS] + [('Z', 'Unclassified')],
                                      'sic_division string, sic_division_name string')
    dim = (sics.join(desc, 'sic_code', 'left')
           .withColumn('sic_major_group', F.substring('sic_code', 1, 2))
           .withColumn('sic_division', division_col(F.col('sic_major_group').cast('int')))
           .join(F.broadcast(groups), 'sic_major_group', 'left')
           .join(F.broadcast(divisions), 'sic_division', 'left'))
    unknown = spark.createDataFrame(
        [(UNKNOWN_SIC, 'Unclassified (no SIC code reported)', '00', 'Unclassified', 'Z', 'Unclassified')],
        'sic_code string, sic_description string, sic_major_group string, sic_major_group_name string, '
        'sic_division string, sic_division_name string')
    dim = dim.unionByName(unknown)
    return (dim
            .withColumn('industry_sk', F.when(F.col('sic_code') == UNKNOWN_SIC, F.lit(UNKNOWN_SK).cast('long'))
                        .otherwise(sk('industry', F.col('sic_code'))))
            .withColumn('sic_description', F.coalesce('sic_description', F.concat(F.lit('SIC '), F.col('sic_code'))))
            .withColumn('sic_major_group_name', F.coalesce('sic_major_group_name',
                                                           F.concat(F.lit('Major group '), F.col('sic_major_group'))))
            .withColumn('industry_label', F.concat_ws(' - ', 'sic_code', 'sic_description'))
            .withColumn('description_source', F.when(F.col('sic_description').startswith('SIC '), F.lit('code_only'))
                        .when(F.col('sic_code') == UNKNOWN_SIC, F.lit('unknown_member'))
                        .otherwise(F.lit('sec_submissions')))
            .select('industry_sk', 'sic_code', 'sic_description', 'industry_label', 'sic_major_group',
                    'sic_major_group_name', 'sic_division', 'sic_division_name', 'description_source'))


def build_dim_company(history, dim_industry, recent):
    """SCD2 company versions from Gain's company_history_scd2_v1 (one row per version, natural key cik + valid_from).
    Type-1 current attributes (display_name, ticker, current SIC) are repeated on every version of a company."""
    h = (history
         .withColumn('cik', F.col('cik_normalized'))
         .withColumn('sic_code', F.coalesce(normalize_sic(F.col('sic')), F.lit(UNKNOWN_SIC)))
         .withColumn('company_sk', sk('company', F.col('cik'), F.col('valid_from_observed')))
         .withColumn('version_number', F.row_number().over(
             Window.partitionBy('cik').orderBy('valid_from_observed'))))
    ind = dim_industry.select('sic_code', 'industry_sk')
    h = h.join(F.broadcast(ind), 'sic_code', 'left')
    current = (h.where('is_current_observed')
               .select('cik', F.col('company_name').alias('current_company_name'),
                       F.col('sic_code').alias('current_sic_code'),
                       F.col('industry_sk').alias('current_industry_sk')))
    h = h.join(current, 'cik', 'left')
    if recent is not None:
        newest = Window.partitionBy('cik').orderBy(F.asc('recent_rank'))
        r = (recent.withColumn('cik', normalize_cik(F.col('cik')))
             .withColumn('_r', F.row_number().over(newest)).where('_r = 1')
             .select('cik', F.trim(F.col('company_name')).alias('recent_name'),
                     F.upper(F.trim(F.col('ticker'))).alias('ticker')))
        h = h.join(r, 'cik', 'left')
    else:
        h = h.withColumn('recent_name', F.lit(None).cast('string')).withColumn('ticker', F.lit(None).cast('string'))
    blank = lambda c: F.when(F.length(F.trim(c)) > 0, F.trim(c))
    return (h
            .withColumn('display_name', F.coalesce(blank(F.col('recent_name')), F.col('current_company_name')))
            .withColumn('ticker', blank(F.col('ticker')))
            .withColumn('fiscal_year_end_mmdd', F.col('fiscal_year_end'))
            .select('company_sk', 'cik', 'version_number', F.col('company_name').alias('company_name_observed'),
                    'sic_code', 'industry_sk', 'fiscal_year_end_mmdd',
                    F.col('valid_from_observed').alias('valid_from'), F.col('valid_to_observed').alias('valid_to'),
                    F.col('is_current_observed').alias('is_current'),
                    'display_name', 'ticker', 'current_company_name', 'current_sic_code', 'current_industry_sk',
                    F.col('source_accession_number').alias('first_observed_accession'),
                    'company_has_timestamp_conflict', 'sic_carried_forward', 'fye_carried_forward',
                    F.lit('first_observed_filing_not_legal_effective_date').alias('history_semantics')))


def build_dim_metric(spark, metric_map):
    rows = [(m, s, d, st, mt, desc) for m, s, d, st, mt, desc in METRICS]
    meta = spark.createDataFrame(rows, 'metric string, metric_sk int, metric_name string, statement string, '
                                       'measure_type string, description string')
    tags = (metric_map.groupBy('metric')
            .agg(F.concat_ws(', ', F.sort_array(F.collect_set('tag'))).alias('xbrl_tags'),
                 F.countDistinct('tag').alias('xbrl_tag_count'),
                 F.concat_ws(', ', F.sort_array(F.collect_set('period_type'))).alias('map_period_type'),
                 F.concat_ws(', ', F.sort_array(F.collect_set('uom'))).alias('unit')))
    return (meta.join(tags, 'metric', 'left')
            .withColumn('preferred_method', F.when(F.col('measure_type') == 'instant', F.lit('instant_balance'))
                        .otherwise(F.lit('direct_quarter, then ytd_difference')))
            .select('metric_sk', 'metric', 'metric_name', 'statement', 'measure_type', 'unit', 'preferred_method',
                    'xbrl_tags', 'xbrl_tag_count', 'map_period_type', 'description'))


def build_dim_fiscal_period(final):
    return (final.select(F.col('fiscal_year').cast('int').alias('fiscal_year'),
                         F.col('fiscal_quarter').cast('int').alias('fiscal_quarter')).distinct()
            .withColumn('fiscal_period_sk', F.col('fiscal_year') * 10 + F.col('fiscal_quarter'))
            .withColumn('fiscal_period_label',
                        F.concat(F.lit('FY'), F.col('fiscal_year'), F.lit(' Q'), F.col('fiscal_quarter')))
            .withColumn('fiscal_period_index', F.col('fiscal_year') * 4 + F.col('fiscal_quarter') - 1)
            .select('fiscal_period_sk', 'fiscal_year', 'fiscal_quarter', 'fiscal_period_label', 'fiscal_period_index'))


def build_dim_date(spark):
    d = spark.sql("SELECT explode(sequence(to_date('%s'), to_date('%s'), interval 1 day)) AS calendar_date"
                  % (DATE_MIN, DATE_MAX))
    aligned = F.date_sub(F.col('calendar_date'), ALIGN_DAYS)
    return (d.withColumn('date_sk', F.date_format('calendar_date', 'yyyyMMdd').cast('int'))
            .withColumn('calendar_year', F.year('calendar_date'))
            .withColumn('calendar_quarter', F.quarter('calendar_date'))
            .withColumn('calendar_month', F.month('calendar_date'))
            .withColumn('month_name', F.date_format('calendar_date', 'MMMM'))
            .withColumn('is_month_end', F.col('calendar_date') == F.last_day('calendar_date'))
            .withColumn('aligned_calendar_year', F.year(aligned))
            .withColumn('aligned_calendar_quarter', F.quarter(aligned))
            .withColumn('aligned_calendar_label', F.concat(F.lit('CY'), F.col('aligned_calendar_year'), F.lit(' Q'),
                                                           F.col('aligned_calendar_quarter')))
            .withColumn('aligned_quarter_index', F.col('aligned_calendar_year') * 4 + F.col('aligned_calendar_quarter') - 1)
            .select('date_sk', 'calendar_date', 'calendar_year', 'calendar_quarter', 'calendar_month', 'month_name',
                    'is_month_end', 'aligned_calendar_year', 'aligned_calendar_quarter', 'aligned_calendar_label',
                    'aligned_quarter_index'))


def build_dim_filing(links):
    form = F.upper(F.trim(F.col('fsds_form')))
    base = F.regexp_replace(form, '/A$', '')
    label_map = F.create_map(*[x for k, v in FORM_LABELS.items() for x in (F.lit(k), F.lit(v))])
    return (links
            .withColumn('filing_sk', sk('filing', F.col('cik_normalized'), F.col('accession_number')))
            .select('filing_sk', F.col('cik_normalized').alias('cik'), 'accession_number',
                    form.alias('form'), base.alias('form_base'), form.endswith('/A').alias('is_amendment'),
                    F.coalesce(label_map[base], F.lit('Other filing')).alias('form_label'),
                    F.col('fsds_accepted_at').alias('accepted_at'), F.col('fsds_filed_date').alias('filed_date'),
                    F.col('fsds_period_end').alias('report_period_end'),
                    F.col('fsds_source_quarter').alias('fsds_source_quarter'),
                    F.col('fsds_company_name').alias('company_name_at_filing'),
                    normalize_sic(F.col('fsds_sic')).alias('sic_at_filing'),
                    'edgar_form', 'edgar_filing_date', 'edgar_report_date', 'filing_link_status',
                    sec_filing_link(F.col('cik_normalized'), F.col('accession_number')).alias('sec_filing_url')))


# ------------------------------------------------------------------------------------------------------- fact
def build_fact(final, dim_company, dim_metric):
    comp = dim_company.select(F.col('cik').alias('_c_cik'), F.col('valid_from').alias('_c_from'),
                              F.col('valid_to').alias('_c_to'), 'company_sk', 'industry_sk')
    met = dim_metric.select('metric', 'metric_sk')
    pe = F.to_date(F.col('period_end_date'))
    in_range = pe.between(F.to_date(F.lit(DATE_MIN)), F.to_date(F.lit(DATE_MAX)))
    aligned = F.date_sub(pe, ALIGN_DAYS)
    f = (final.alias('f')
         .join(comp.alias('c'), (F.col('f.cik_normalized') == F.col('c._c_cik')) &
               (F.col('f.valid_from_observed') == F.col('c._c_from')), 'left')
         .join(F.broadcast(met), 'metric', 'left'))
    return f.select(
        # keys
        F.col('cik_normalized').alias('cik'), F.col('fiscal_year').cast('int').alias('fiscal_year'),
        F.col('fiscal_quarter').cast('int').alias('fiscal_quarter'), 'metric',
        F.coalesce('company_sk', F.lit(UNKNOWN_SK).cast('long')).alias('company_sk'),
        F.coalesce('industry_sk', F.lit(UNKNOWN_SK).cast('long')).alias('industry_sk'),
        F.coalesce('metric_sk', F.lit(UNKNOWN_SK)).alias('metric_sk'),
        (F.col('fiscal_year').cast('int') * 10 + F.col('fiscal_quarter').cast('int')).alias('fiscal_period_sk'),
        F.when(in_range, F.date_format(pe, 'yyyyMMdd').cast('int')).otherwise(F.lit(UNKNOWN_SK)).alias('period_end_date_sk'),
        sk('filing', F.col('cik_normalized'), F.col('source_accession_number')).alias('filing_sk'),
        # measures (unchanged Silver values)
        'metric_value', 'proposed_candidate_value',
        F.col('metric_value').isNotNull().alias('is_publishable'),
        'silver_quality_status',
        F.when(F.col('metric_value').isNull(), F.lit('withheld_for_review'))
         .when(F.col('silver_quality_status').startswith('provisional_ytd'), F.lit('provisional_ytd_derived'))
         .otherwise(F.lit('provisional_reported')).alias('value_tier'),
        # period
        pe.alias('period_end_date'),
        F.when(in_range, F.year(aligned)).alias('aligned_calendar_year'),
        F.when(in_range, F.quarter(aligned)).alias('aligned_calendar_quarter'),
        F.when(in_range, F.year(aligned) * 4 + F.quarter(aligned) - 1).alias('aligned_quarter_index'),
        'source_duration_quarters',
        # lineage (degenerate dimensions)
        'selected_calculation_method', 'selected_tag', 'selected_taxonomy', 'uom',
        'source_accession_number', 'source_filing_form', 'source_filing_date', 'current_accepted_at',
        'history_asof_at', 'cf_source_match_status', 'cf_period_diagnostic', 'filing_link_status', 'has_ancient_date',
        F.lit(GOLD_VERSION).alias('gold_version'), F.current_timestamp().alias('_gold_built_at'))


# ------------------------------------------------------------------------------------------------------ checks
def check_unique(chk, name, df, key_cols):
    n = df.count()
    d = df.select(*key_cols).distinct().count()
    chk.add(name, n == d and n > 0, 'rows=%d distinct=%d' % (n, d))
    return n


def run_checks(chk, final, history, links, metric_map, dims, fact, expect):
    """All Gold checks. Returns a dict of numbers for the log. Raises nothing; Checks records failures."""
    dim_company, dim_industry, dim_metric, dim_fp, dim_date, dim_filing = dims

    # ---- inputs (Gain's published checkpoints)
    src = final.agg(F.count('*').alias('rows'), F.countDistinct(*KEY).alias('keys'),
                    count_if(F.col('metric_value').isNotNull()).alias('publishable')).first().asDict()
    hv, lk = history.count(), links.count()
    print('INPUT:', src, 'history_versions=%d filing_links=%d' % (hv, lk), flush=True)
    chk.add('input_keys_unique', src['rows'] == src['keys'], str(src))
    if expect:
        chk.add('input_rows_match_published_v1', src['rows'] == EXPECTED['rows'], 'expected %d' % EXPECTED['rows'])
        chk.add('input_publishable_match_published_v1', src['publishable'] == EXPECTED['publishable'],
                'expected %d' % EXPECTED['publishable'])
        chk.add('input_history_versions_match', hv == EXPECTED['history_versions'],
                'expected %d' % EXPECTED['history_versions'])
        chk.add('input_filing_links_match', lk == EXPECTED['filing_links'], 'expected %d' % EXPECTED['filing_links'])

    # ---- metric map and dim_metric
    silver_metrics = {r[0] for r in final.select('metric').distinct().collect()}
    map_metrics = {r[0] for r in metric_map.select('metric').distinct().collect()}
    meta_metrics = {m[0] for m in METRICS}
    chk.add('metrics_silver_equal_metric_map', silver_metrics == map_metrics,
            'silver=%s map=%s' % (sorted(silver_metrics), sorted(map_metrics)))
    chk.add('metrics_all_described_in_gold', silver_metrics <= meta_metrics,
            'missing=%s' % sorted(silver_metrics - meta_metrics))
    chk.add('dim_metric_has_tags', dim_metric.where('xbrl_tags IS NULL OR xbrl_tag_count = 0').count() == 0)

    # ---- dimension keys unique (surrogate and natural; also catches hash collisions)
    check_unique(chk, 'dim_company_sk_unique', dim_company, ['company_sk'])
    check_unique(chk, 'dim_company_natural_key_unique', dim_company, ['cik', 'valid_from'])
    chk.add('dim_company_rows_equal_history', dim_company.count() == hv)
    cur = dim_company.where('is_current').groupBy('cik').count()
    chk.add('dim_company_one_current_version', cur.where('count != 1').count() == 0 and
            cur.count() == dim_company.select('cik').distinct().count())
    check_unique(chk, 'dim_industry_sk_unique', dim_industry, ['industry_sk'])
    check_unique(chk, 'dim_industry_sic_unique', dim_industry, ['sic_code'])
    check_unique(chk, 'dim_metric_sk_unique', dim_metric, ['metric_sk'])
    check_unique(chk, 'dim_fiscal_period_sk_unique', dim_fp, ['fiscal_period_sk'])
    check_unique(chk, 'dim_date_sk_unique', dim_date, ['date_sk'])
    check_unique(chk, 'dim_filing_sk_unique', dim_filing, ['filing_sk'])
    chk.add('dim_filing_rows_equal_links', dim_filing.count() == lk)
    chk.add('dim_fiscal_quarter_in_1_4', dim_fp.where('fiscal_quarter NOT BETWEEN 1 AND 4').count() == 0)

    # ---- fact reconciles to Silver
    fs = fact.agg(F.count('*').alias('rows'), F.countDistinct('cik', 'fiscal_year', 'fiscal_quarter', 'metric').alias('keys'),
                  count_if(F.col('is_publishable')).alias('publishable'),
                  count_if(~F.col('is_publishable')).alias('withheld')).first().asDict()
    print('FACT:', fs, flush=True)
    chk.add('fact_rows_equal_silver', fs['rows'] == src['rows'], '%d vs %d' % (fs['rows'], src['rows']))
    chk.add('fact_business_key_unique', fs['keys'] == fs['rows'])
    chk.add('fact_publishable_equal_silver', fs['publishable'] == src['publishable'])
    chk.add('fact_withheld_equal_silver_nulls', fs['withheld'] == src['rows'] - src['publishable'])
    s_sum = final.groupBy('metric').agg(F.sum('metric_value').alias('s_v'), F.sum('proposed_candidate_value').alias('s_p'),
                                        F.count('metric_value').alias('s_n'))
    g_sum = fact.groupBy('metric').agg(F.sum('metric_value').alias('g_v'), F.sum('proposed_candidate_value').alias('g_p'),
                                       F.count('metric_value').alias('g_n'))
    diff = s_sum.join(g_sum, 'metric', 'full').where(~F.col('s_v').eqNullSafe(F.col('g_v')) |
                                                      ~F.col('s_p').eqNullSafe(F.col('g_p')) |
                                                      ~F.col('s_n').eqNullSafe(F.col('g_n')))
    chk.add('fact_value_sums_equal_silver_per_metric', diff.count() == 0, 'exact, per metric')
    st_s = final.groupBy('silver_quality_status').agg(F.count('*').alias('a'))
    st_g = fact.groupBy('silver_quality_status').agg(F.count('*').alias('b'))
    chk.add('fact_status_counts_equal_silver',
            st_s.join(st_g, 'silver_quality_status', 'full').where(~F.col('a').eqNullSafe(F.col('b'))).count() == 0)
    chk.add('fact_publishable_iff_not_review',
            fact.where(F.col('is_publishable') == F.col('silver_quality_status').startswith('review_')).count() == 0)

    # ---- every foreign key resolves
    def orphans(col, dim, dim_col):
        return fact.join(dim.select(F.col(dim_col).alias(col)), col, 'left_anti').count()
    o = dict(company=orphans('company_sk', dim_company, 'company_sk'),
             industry=orphans('industry_sk', dim_industry, 'industry_sk'),
             metric=orphans('metric_sk', dim_metric, 'metric_sk'),
             fiscal_period=orphans('fiscal_period_sk', dim_fp, 'fiscal_period_sk'),
             filing=orphans('filing_sk', dim_filing, 'filing_sk'))
    chk.add('fact_fk_all_resolve', all(v == 0 for v in o.values()), str(o))
    chk.add('fact_no_unknown_company', fact.where(F.col('company_sk') == UNKNOWN_SK).count() == 0)
    out_of_range = fact.where(F.col('period_end_date_sk') == UNKNOWN_SK)
    bad_dates = out_of_range.where(~F.coalesce(F.col('has_ancient_date'), F.lit(False))).count()
    chk.add('fact_dates_in_range_or_flagged_ancient', bad_dates == 0,
            'out_of_range=%d unflagged=%d' % (out_of_range.count(), bad_dates))
    date_orphans = fact.where(F.col('period_end_date_sk') != UNKNOWN_SK).join(
        dim_date.select(F.col('date_sk').alias('period_end_date_sk')), 'period_end_date_sk', 'left_anti').count()
    chk.add('fact_date_fk_resolves', date_orphans == 0, 'orphans=%d' % date_orphans)

    # ---- as-of company version contains the timestamp Gain used
    asof = (fact.select('company_sk', 'history_asof_at')
            .join(dim_company.select('company_sk', 'valid_from', 'valid_to'), 'company_sk')
            .where((F.col('history_asof_at') < F.col('valid_from')) |
                   (F.col('valid_to').isNotNull() & (F.col('history_asof_at') >= F.col('valid_to')))).count())
    chk.add('fact_company_version_contains_asof', asof == 0, 'violations=%d' % asof)

    # ---- provenance carried through unchanged (Gain's step 09 numbers)
    cf = fact.agg(count_if(F.col('cf_source_match_status') == 'exact_source_value_found').alias('cf_exact'),
                  count_if(F.col('cf_source_match_status') == 'near_date_source_value_candidate').alias('cf_near')
                  ).first().asDict()
    if expect:
        chk.add('fact_companyfacts_match_counts', cf == dict(cf_exact=EXPECTED['cf_exact'], cf_near=EXPECTED['cf_near']),
                str(cf))
    else:
        print('INFO companyfacts match counts:', cf, flush=True)
    return dict(source=src, fact=fs, orphans=o, companyfacts=cf)


def print_profile(fact, dim_company, dim_industry):
    print('PROFILE value tiers:', flush=True)
    fact.groupBy('metric', 'value_tier').count().orderBy('metric', 'value_tier').show(40, False)
    print('PROFILE companies with any publishable value, by fiscal year:', flush=True)
    (fact.where('is_publishable').groupBy('fiscal_year').agg(F.countDistinct('cik').alias('companies'),
                                                             F.count('*').alias('rows'))
     .orderBy('fiscal_year').show(30, False))
    print('PROFILE current companies per division:', flush=True)
    (dim_company.where('is_current').join(dim_industry.select(F.col('industry_sk').alias('current_industry_sk'),
                                                              'sic_division', 'sic_division_name'),
                                          'current_industry_sk', 'left')
     .groupBy('sic_division', 'sic_division_name').count().orderBy('sic_division').show(20, False))
    print('PROFILE dim_company: versions=%d companies=%d with_ticker=%d' % (
        dim_company.count(), dim_company.select('cik').distinct().count(),
        dim_company.where('is_current AND ticker IS NOT NULL').count()), flush=True)


# -------------------------------------------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--bucket', default='local')
    ap.add_argument('--publish', action='store_true', help='write NEW Delta tables after every check passes')
    ap.add_argument('--confirm-scope', default=None, help='must be %s to publish' % SCOPE)
    ap.add_argument('--expect', choices=['published_v1', 'none'], default='published_v1',
                    help="'none' skips Gain's fixed counts (local tests on made-up data only)")
    ap.add_argument('--root', default=None, help='local testing only: folder that replaces gs://<bucket>/lakehouse')
    ap.add_argument('--format', default='delta', help='local testing only: parquet')
    a = ap.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', a.bucket):
        ap.error('invalid bucket')
    if a.publish and a.confirm_scope != SCOPE:
        ap.error('--publish requires --confirm-scope=' + SCOPE)
    if not a.publish and a.confirm_scope:
        ap.error('--confirm-scope is only used with --publish')
    if a.expect == 'none' and a.root is None:
        ap.error('--expect=none is only for local tests with --root')

    spark = SparkSession.builder.appName('gold_01_build_star_schema').getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    spark.conf.set('spark.sql.shuffle.partitions', '192')
    root = a.root or 'gs://%s/lakehouse' % a.bucket
    fmt = a.format
    se = root + '/silver_enriched'
    gold = '%s/gold/%s' % (root, GOLD_VERSION)
    targets = {n: '%s/%s' % (gold, n) for n in
               ['dim_company', 'dim_industry', 'dim_metric', 'dim_fiscal_period', 'dim_date', 'dim_filing',
                'fact_financial']}
    print('GOLD STEP 1 - STAR SCHEMA', flush=True)
    print('MODE:', 'PUBLISH NEW TABLES' if a.publish else 'READ ONLY PREFLIGHT / NO WRITES', flush=True)
    print('TARGET:', gold, flush=True)
    if a.publish:
        existing = [p for p in targets.values() if path_exists(spark, p)]
        if existing:
            raise RuntimeError('Destination exists; refusing overwrite: ' + ', '.join(existing))

    load = lambda p: spark.read.format(fmt).load(p)
    final = load(se + '/final_silver_enriched_v1')
    history = load(se + '/company_history_scd2_v1')
    links = load(se + '/company_filing_links_v1')
    map_path = root + '/config/metric_map.csv'
    if not path_exists(spark, map_path):
        raise RuntimeError('Missing metric map: ' + map_path)
    metric_map = (spark.read.option('header', True).option('multiLine', True).option('quote', '"').csv(map_path)
                  .select(F.trim('metric').alias('metric'), F.trim('tag').alias('tag'), F.trim('uom').alias('uom'),
                          F.trim('period_type').alias('period_type')))
    optional = {}
    for name, rel in [('sic_descriptions', '/silver/edgar/submissions_extra/20261111/company'),
                      ('recent', '/silver/edgar/recent_filing')]:
        p = root + rel
        optional[name] = load(p) if path_exists(spark, p) else None
        print('OPTIONAL INPUT %s: %s' % (name, 'found' if optional[name] is not None else 'MISSING (continuing)'),
              flush=True)

    need_final = set(KEY) | {'metric_value', 'proposed_candidate_value', 'silver_quality_status', 'period_end_date',
                             'source_duration_quarters', 'selected_calculation_method', 'selected_tag',
                             'selected_taxonomy', 'uom', 'source_accession_number', 'source_filing_form',
                             'source_filing_date', 'current_accepted_at', 'history_asof_at', 'valid_from_observed',
                             'cf_source_match_status', 'cf_period_diagnostic', 'filing_link_status',
                             'has_ancient_date'}
    need_hist = {'cik_normalized', 'company_name', 'sic', 'fiscal_year_end', 'valid_from_observed',
                 'valid_to_observed', 'is_current_observed', 'source_accession_number',
                 'company_has_timestamp_conflict', 'sic_carried_forward', 'fye_carried_forward'}
    need_links = {'cik_normalized', 'accession_number', 'fsds_company_name', 'fsds_sic', 'fsds_form',
                  'fsds_accepted_at', 'fsds_filed_date', 'fsds_period_end', 'fsds_source_quarter', 'edgar_form',
                  'edgar_filing_date', 'edgar_report_date', 'filing_link_status'}
    for label, df, need in [('final_silver_enriched_v1', final, need_final), ('company_history_scd2_v1', history, need_hist),
                            ('company_filing_links_v1', links, need_links)]:
        missing = sorted(need - set(df.columns))
        if missing:
            raise RuntimeError('%s is missing columns %s' % (label, missing))

    dim_industry = build_dim_industry(spark, history, optional['sic_descriptions']).cache()
    dim_company = build_dim_company(history, dim_industry, optional['recent']).cache()
    dim_metric = build_dim_metric(spark, metric_map).cache()
    dim_fp = build_dim_fiscal_period(final).cache()
    dim_date = build_dim_date(spark).cache()
    dim_filing = build_dim_filing(links).cache()
    fact = build_fact(final, dim_company, dim_metric).cache()

    chk = Checks()
    run_checks(chk, final, history, links, metric_map,
               (dim_company, dim_industry, dim_metric, dim_fp, dim_date, dim_filing), fact, a.expect != 'none')
    print_profile(fact, dim_company, dim_industry)
    if chk.failed:
        print('RESULT: FAIL', chk.failed, flush=True)
        raise RuntimeError('QA FAILED; no write: ' + ', '.join(chk.failed))
    print('NOTE: Gold keeps every Silver value unchanged; metric_value is provisional, never accounting-approved.',
          flush=True)

    if not a.publish:
        print('RESULT: ALL CHECKS PASSED (READ ONLY PREFLIGHT; NO WRITES)', flush=True)
        spark.stop()
        return
    existing = [p for p in targets.values() if path_exists(spark, p)]
    if existing:
        raise RuntimeError('Destination appeared during the run; refusing overwrite: ' + ', '.join(existing))
    frames = dict(dim_company=dim_company, dim_industry=dim_industry, dim_metric=dim_metric,
                  dim_fiscal_period=dim_fp, dim_date=dim_date, dim_filing=dim_filing, fact_financial=fact)
    expected_rows = {n: df.count() for n, df in frames.items()}
    for name, df in frames.items():
        print('WRITING', targets[name], flush=True)
        w = df.write.format(fmt).mode('errorifexists')
        if name == 'fact_financial':
            w = df.repartition(64, 'metric', 'fiscal_year').write.format(fmt).mode('errorifexists') \
                .partitionBy('metric')
        w.save(targets[name])
    post = {n: spark.read.format(fmt).load(p).count() for n, p in targets.items()}
    print('POST-WRITE ROWS:', post, flush=True)
    if post != expected_rows:
        raise RuntimeError('Post-write counts differ from preflight; investigate before using Gold: %s vs %s'
                           % (post, expected_rows))
    print('RESULT: ALL CHECKS PASSED; GOLD %s PUBLISHED (NEW DELTA TABLES ONLY)' % GOLD_VERSION, flush=True)
    spark.stop()


if __name__ == '__main__':
    try:
        main()
    except RuntimeError as e:
        print('ERROR:', e, flush=True)
        sys.exit(1)
