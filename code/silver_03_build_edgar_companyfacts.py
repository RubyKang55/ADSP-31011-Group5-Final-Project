"""Build a loss-preserving EDGAR Company Facts Silver table (20261111).

Read-only preflight:
    bash code/submit_batch.sh silver_03_build_edgar_companyfacts.py

Isolated write (ONLY after preflight passes and destination is absent):
    bash code/submit_batch.sh silver_03_build_edgar_companyfacts.py \
      --write-silver --confirm-scope=20261111

This script never overwrites existing Delta data. It does not deduplicate or
select reported fact values. Each Company Facts `units[unit][index]` entry is
preserved as one row, including multiple reports of the same financial period.
Exact JSON numeric text is stored in value_text (not IEEE float or Spark double).
"""
import argparse
import json
import math
import re
from collections import Counter
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, BooleanType,
)

SCOPE = '20261111'
EXPECTED_JSON = 20571
EXPECTED_FACTS = 126843581
EXPECTED_NONEMPTY_JSON = 18107
EXPECTED_EMPTY_FACTS = 2402
EXPECTED_MISSING_FACTS = 62
EXPECTED_MISSING_EMBEDDED = 70
EXPECTED_MISSING_EMBEDDED_WITH_FACTS = 8
ACC = re.compile(r'^\d{10}-\d{2}-\d{6}$')
DATE = re.compile(r'^\d{4}-\d{2}-\d{2}$')
CIK = re.compile(r'^\d{10}$')

FIELDS = [
    ('cik', StringType()),
    ('entity_name', StringType()),
    ('taxonomy', StringType()),
    ('tag', StringType()),
    ('tag_label', StringType()),
    ('tag_description', StringType()),
    ('unit', StringType()),
    ('fact_index', LongType()),
    ('value_text', StringType()),
    ('value_type', StringType()),
    ('start_date_raw', StringType()),
    ('end_date_raw', StringType()),
    ('accession_number', StringType()),
    ('form', StringType()),
    ('filed_date_raw', StringType()),
    ('fiscal_year_raw', StringType()),
    ('fiscal_period', StringType()),
    ('frame', StringType()),
    ('has_start_date', BooleanType()),
    ('embedded_cik_missing', BooleanType()),
    ('source_member', StringType()),
    ('source_file', StringType()),
    ('fetched_date', StringType()),
]
SCHEMA = StructType([StructField(name, dtype, True) for name, dtype in FIELDS])


def stringify(value):
    return None if value is None else str(value)


def parse_json(payload):
    return json.loads(payload, parse_float=Decimal, parse_int=int)


def each_json(rows):
    for row in rows:
        member = row['_member'] or ''
        cik = stringify(row['cik'])
        if not CIK.fullmatch(cik or ''):
            raise ValueError(f'Invalid Bronze CIK in {member}: {cik}')
        if row['_fetched_date'] != SCOPE:
            raise ValueError(f'Unexpected fetched date in {member}: {row["_fetched_date"]}')
        try:
            obj = parse_json(row['_json'])
        except Exception as exc:
            raise ValueError(f'Invalid JSON {member}: {exc}') from exc
        if not isinstance(obj, dict):
            raise ValueError(f'Non-object JSON: {member}')
        embedded = obj.get('cik')
        missing_embedded = embedded is None or str(embedded).strip() == ''
        if not missing_embedded:
            try:
                if str(int(embedded)).zfill(10) != cik:
                    raise ValueError('embedded CIK mismatch')
            except (TypeError, ValueError) as exc:
                raise ValueError(f'Invalid embedded CIK in {member}: {embedded}') from exc
        facts = obj.get('facts')
        if facts is None:
            if obj:  # This has not been observed in the audited snapshot.
                raise ValueError(f'Unexpected nonempty JSON without facts: {member}')
            yield row, obj, None, missing_embedded
            continue
        if not isinstance(facts, dict):
            raise ValueError(f'Invalid facts mapping: {member}')
        yield row, obj, facts, missing_embedded


def iterate_entries(row, obj, facts, missing_embedded):
    if not facts:
        return
    for taxonomy, tags in facts.items():
        if not isinstance(tags, dict):
            raise ValueError(f'Invalid taxonomy {taxonomy} in {row["_member"]}')
        for tag, info in tags.items():
            if not isinstance(info, dict) or not isinstance(info.get('units'), dict):
                raise ValueError(f'Invalid tag/units {taxonomy}/{tag} in {row["_member"]}')
            for unit, entries in info['units'].items():
                if not isinstance(entries, list):
                    raise ValueError(f'Invalid entry list {taxonomy}/{tag}/{unit}')
                for idx, entry in enumerate(entries):
                    if not isinstance(entry, dict):
                        raise ValueError(f'Invalid fact object {taxonomy}/{tag}/{unit}/{idx}')
                    val = entry.get('val')
                    if isinstance(val, bool) or not isinstance(val, (int, Decimal)):
                        raise ValueError(f'Non-numeric value {taxonomy}/{tag}/{unit}/{idx}')
                    if isinstance(val, Decimal) and not val.is_finite():
                        raise ValueError(f'Non-finite value {taxonomy}/{tag}/{unit}/{idx}')
                    for fld in ('end', 'filed'):
                        if not isinstance(entry.get(fld), str) or not DATE.fullmatch(entry[fld]):
                            raise ValueError(f'Invalid {fld} {taxonomy}/{tag}/{unit}/{idx}')
                    start = entry.get('start')
                    if start is not None and (not isinstance(start, str) or not DATE.fullmatch(start)):
                        raise ValueError(f'Invalid start {taxonomy}/{tag}/{unit}/{idx}')
                    if not isinstance(entry.get('accn'), str) or not ACC.fullmatch(entry['accn']):
                        raise ValueError(f'Invalid accession {taxonomy}/{tag}/{unit}/{idx}')
                    if not isinstance(entry.get('form'), str) or not entry['form'].strip():
                        raise ValueError(f'Invalid form {taxonomy}/{tag}/{unit}/{idx}')
                    yield (
                        stringify(row['cik']), stringify(obj.get('entityName')),
                        stringify(taxonomy), stringify(tag),
                        stringify(info.get('label')), stringify(info.get('description')),
                        stringify(unit), int(idx), str(val),
                        'integer' if isinstance(val, int) else 'decimal',
                        stringify(start), stringify(entry.get('end')),
                        stringify(entry.get('accn')), stringify(entry.get('form')),
                        stringify(entry.get('filed')),
                        stringify(entry.get('fy')), stringify(entry.get('fp')),
                        stringify(entry.get('frame')), start is not None,
                        bool(missing_embedded), stringify(row['_member']),
                        stringify(row['_source_file']), stringify(row['_fetched_date']),
                    )


def expand_partition(rows):
    for row, obj, facts, missing_embedded in each_json(rows):
        yield from iterate_entries(row, obj, facts, missing_embedded)


def audit_partition(rows):
    c = Counter()
    for row, obj, facts, missing_embedded in each_json(rows):
        c['json_rows'] += 1
        if missing_embedded:
            c['missing_embedded_cik'] += 1
            if facts:
                c['missing_embedded_cik_with_facts'] += 1
        if facts is None:
            c['missing_facts_map'] += 1
        elif not facts:
            c['empty_facts_map'] += 1
        else:
            c['nonempty_facts_json'] += 1
            for _ in iterate_entries(row, obj, facts, missing_embedded):
                c['fact_entries'] += 1
    yield dict(c)


def path_exists(spark, uri):
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    return path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(path)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bucket', required=True)
    p.add_argument('--write-silver', action='store_true')
    p.add_argument('--confirm-scope')
    args = p.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]*', args.bucket):
        p.error('Invalid bucket')
    if args.write_silver and args.confirm_scope != SCOPE:
        p.error(f'write mode requires --confirm-scope={SCOPE}')
    if not args.write_silver and args.confirm_scope:
        p.error('--confirm-scope may only be used with --write-silver')

    spark = (SparkSession.builder
             .appName('edgar_companyfacts_silver_candidate_v1')
             .getOrCreate())
    base = f'gs://{args.bucket}/lakehouse'
    src = base + '/bronze/edgar_companyfacts'
    dest = base + '/silver/edgar/companyfacts/20261111/fact'
    print('EDGAR COMPANY FACTS SILVER BUILD —',
          'ISOLATED WRITE' if args.write_silver else 'READ ONLY', flush=True)
    print('READ:', src, flush=True)
    print('DESTINATION:', dest, flush=True)
    if args.write_silver and path_exists(spark, dest):
        raise RuntimeError('Silver destination already exists; refusing to overwrite')

    raw = (spark.read.format('delta').load(src)
           .select('cik', '_member', '_json', '_source_file', '_fetched_date'))
    stats = Counter()
    for part in raw.rdd.mapPartitions(audit_partition).collect():
        stats.update(part)
    print('PREFLIGHT:', dict(sorted(stats.items())), flush=True)
    expected = {
        'json_rows': EXPECTED_JSON,
        'fact_entries': EXPECTED_FACTS,
        'nonempty_facts_json': EXPECTED_NONEMPTY_JSON,
        'empty_facts_map': EXPECTED_EMPTY_FACTS,
        'missing_facts_map': EXPECTED_MISSING_FACTS,
        'missing_embedded_cik': EXPECTED_MISSING_EMBEDDED,
        'missing_embedded_cik_with_facts': EXPECTED_MISSING_EMBEDDED_WITH_FACTS,
    }
    for name, expected_value in expected.items():
        if stats[name] != expected_value:
            raise RuntimeError(f'{name}: got {stats[name]} expected {expected_value}; no write')

    if not args.write_silver:
        print('SCHEMA:', SCHEMA.simpleString(), flush=True)
        print('RESULT: COMPANY FACTS CANDIDATE READ-ONLY PREFLIGHT PASSED; NO WRITES.', flush=True)
    else:
        # Error-if-exists prevents destructive overwrites, including repeated runs.
        data = spark.createDataFrame(raw.rdd.mapPartitions(expand_partition), SCHEMA)
        print('WRITING ISOLATED DELTA — original fact entries, no deduplication', flush=True)
        data.write.format('delta').mode('errorifexists').save(dest)
        print('RESULT: COMPANY FACTS CANDIDATE WRITE COMPLETE; VERIFY DELTA AND SEMANTICS.', flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
