"""Read-only postwrite validation for Step 6B fiscal_calendar_v1.

Usage: bash code/submit_batch.sh enriched_02_verify_calendar.py
"""
import argparse
import re
from pyspark.sql import SparkSession, functions as F

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--bucket', required=True)
a = p.parse_args()
if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', a.bucket):
    p.error('invalid bucket')
spark = SparkSession.builder.appName('verify_enriched_fiscal_calendar_v1').getOrCreate()
base = f'gs://{a.bucket}/lakehouse/silver_enriched'
source = spark.read.format('delta').load(base + '/source_history_v1')
df = spark.read.format('delta').load(base + '/fiscal_calendar_v1')
print('STEP 6B POSTWRITE QC — READ ONLY / NO WRITES',flush=True)
source_rows = source.count()
qa = df.agg(
    F.count('*').alias('rows'),
    F.countDistinct('source_publication_year').alias('years'),
    F.countDistinct('metric').alias('metrics'),
    F.sum(F.when(F.col('gold_approved') == True,1).otherwise(0)).alias('gold_approved_rows'),
    F.sum(F.when(F.col('source_selection_status')!='not_yet_selected',1).otherwise(0)).alias('selected_rows'),
    F.sum(F.when((F.col('cal_calendar_quality')=='provisional_unique_anchor_and_filing_matched') &
        (F.col('cal_anchor_count')!=1),1).otherwise(0)).alias('bad_anchor'),
    F.sum(F.when((F.col('cal_calendar_quality')=='provisional_unique_anchor_and_filing_matched') &
        (F.col('cal_fiscal_year_candidate').isNull() |
         ~F.col('cal_fiscal_quarter_candidate').between(1,4)),1).otherwise(0)).alias('bad_period'),
    F.sum(F.when((F.col('cal_calendar_quality')=='provisional_unique_anchor_and_filing_matched') &
        (F.col('cal_filing_identity_status')!='matched'),1).otherwise(0)).alias('bad_filing')
).first().asDict()
print('SOURCE ROWS:',source_rows,flush=True)
print('PERSISTED CALENDAR QA:',qa,flush=True)
df.groupBy('cal_calendar_quality').count().orderBy('cal_calendar_quality').show(30,False)
if (qa['rows']!=source_rows or qa['years']!=18 or qa['metrics']!=8 or
    any(qa[k]!=0 for k in ['gold_approved_rows','selected_rows','bad_anchor','bad_period','bad_filing'])):
    raise RuntimeError('Step 6B postwrite QC failed')
print('PASS: STEP 6B FISCAL CALENDAR POSTWRITE QC; NO WRITES. PERIODS ARE PROVISIONAL.',flush=True)
spark.stop()
