"""Offline tests for the local 8-K MCP server and its export step (no MCP SDK, Parquet or network needed)."""
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'mcp_local'))
import export_8k_jsonl as E  # noqa: E402
import sec_8k_mcp as M  # noqa: E402

FILINGS = [
    dict(cik='0001018724', accession_number='0001018724-26-000038', form='8-K', filing_date='2026-10-29T00:00:00.000',
         description='8-K: Item 2.02: Results of Operations and Financial Condition', event_category='Earnings results',
         needs_attention=False, filing_link='https://www.sec.gov/x-index.htm', summary_status=None, summary_text=None),
    dict(cik='0001018724', accession_number='0001018724-26-000040', form='10-Q', filing_date='2026-10-30T00:00:00.000',
         description='Quarterly report', event_category='Quarterly report', needs_attention=False, filing_link=None),
    dict(cik='0000924822', accession_number='0001104659-26-132489', form='8-K', filing_date='2026-11-27T00:00:00.000',
         description='8-K: Item 5.02: Departure of Directors', event_category='Leadership change',
         needs_attention=False, filing_link=None, summary_status=None, summary_text=None),
    dict(cik='0000000007', accession_number='0000000007-26-000001', form='8-K/A', filing_date='2026-11-20T00:00:00.000',
         description='8-K/A: Item 2.04: Triggering Events', event_category='Financial problem', needs_attention=True,
         filing_link=None),
    dict(cik='0000842023', accession_number='0001193125-26-480000', form='8-K', filing_date='2026-12-02T00:00:00.000',
         description='8-K: Item 2.01: Completion of Acquisition or Disposition of Assets; Item 3.01: Notice of Delisting',
         event_category='Financial problem', needs_attention=True, filing_link=None),
    dict(cik='0000000011', accession_number='0000000011-26-000002', form='8-K', filing_date='2026-11-25T00:00:00.000',
         description='8-K: Item 3.01: Notice of Delisting or Failure to Satisfy a Continued Listing Rule',
         event_category='Financial problem', needs_attention=True, filing_link=None),
]
SUMMARIES = [
    dict(cik='0000924822', accession_number='0001104659-26-132489', summary_status='summarized',
         summary_text='Audit Committee member resigned after ceasing to be independent.',
         summary_created_at='2026-11-29T19:18:36Z'),
    dict(cik='0000924822', accession_number='0001104659-26-132489', summary_status='summarized',
         summary_text='OLD summary', summary_created_at='2026-11-28T00:00:00Z'),
    dict(cik='0000000009', accession_number='0000000009-26-000005', summary_status='summarized',
         summary_text='Company announced a credit agreement amendment.', summary_created_at='2026-12-01T00:00:00Z'),
]
NAMES = {'0001018724': ('Amazon.com, Inc.', 'AMZN'), '0000924822': ('Miller Industries', 'MLR'),
         '0000000007': ('Maui Land & Pineapple', 'MLP')}


@pytest.fixture
def rows():
    return E.build_rows(FILINGS, SUMMARIES, NAMES)


def test_export_keeps_only_8k_and_joins_the_newest_summary(rows):
    assert {r['form'] for r in rows} == {'8-K', '8-K/A'}
    miller = [r for r in rows if r['ticker'] == 'MLR'][0]
    assert miller['summary_text'].startswith('Audit Committee') and miller['company'] == 'Miller Industries'
    assert miller['filing_date'] == '2026-11-27'
    assert miller['sec_url'] == 'https://www.sec.gov/Archives/edgar/data/924822/000110465926132489/0001104659-26-132489-index.htm'


def test_export_adds_summarized_8k_outside_the_extract_window_and_sorts_newest_first(rows):
    extra = [r for r in rows if r['cik'] == '0000000009'][0]
    assert extra['filing_date'] is None and extra['summary_status'] == 'summarized'
    dated = [r['filing_date'] for r in rows if r['filing_date']]
    assert dated == sorted(dated, reverse=True)


@pytest.mark.parametrize('company', ['amazon', 'AMZN', '1018724', '0001018724'])
def test_company_by_name_ticker_or_cik(rows, company):
    out = M.search(rows, company=company)
    assert out['total_matches'] == 1 and out['results'][0]['ai_summary'] is None
    assert 'No AI summary' in out['results'][0]['summary_note']


def test_keywords_all_must_match_in_summary(rows):
    assert M.search(rows, keywords='committee resigned')['total_matches'] == 1
    assert M.search(rows, keywords='committee bankruptcy')['total_matches'] == 0


def test_category_since_and_flag_filters(rows):
    assert M.search(rows, event_category='leadership change')['results'][0]['ticker'] == 'MLR'
    assert M.search(rows, since='2026-11-01')['total_matches'] == 4
    assert {r['form'] for r in M.search(rows, flagged_only=True)['results']} == {'8-K', '8-K/A'}
    assert M.search(rows, flagged_only=True)['total_matches'] == 2          # the buyout is not flagged


def test_bad_inputs_are_refused(rows):
    with pytest.raises(ValueError):
        M.search(rows, since='last week')
    with pytest.raises(ValueError):
        M.search(rows, event_category='Gossip')


def test_limit_is_capped(rows):
    assert M.search(rows * 20, limit=999)['returned'] == M.MAX_LIMIT


def test_missing_file_gives_a_readable_error(tmp_path):
    with pytest.raises(M.SetupError):
        M.data_path({})
    with pytest.raises(M.SetupError):
        M.load(str(tmp_path / 'nope.jsonl'))


def test_load_reads_jsonl_and_meta(tmp_path, rows):
    p = tmp_path / 'f.jsonl'
    p.write_text(''.join(json.dumps(r) + '\n' for r in rows))
    (tmp_path / 'f.meta.json').write_text(json.dumps({'built_at': 'X'}))
    got, meta = M.load(str(p))
    assert len(got) == len(rows) and meta['built_at'] == 'X'


def test_company_name_matches_whole_words_only(rows):
    assert M.search(rows, company='apple')['total_matches'] == 0          # not inside "Pineapple"
    assert M.search(rows, company='pineapple')['total_matches'] == 1
    assert M.search(rows, company='amazon.com')['total_matches'] == 1


def test_buyout_is_relabeled_but_a_real_listing_problem_stays_flagged(rows):
    deal = [r for r in rows if r['cik'] == '0000842023'][0]
    assert deal['event_category'] == 'Acquisition completed' and deal['needs_attention'] is False
    trouble = [r for r in rows if r['cik'] == '0000000011'][0]
    assert trouble['event_category'] == 'Financial problem' and trouble['needs_attention'] is True
    assert E.is_completed_deal('Item 3.01; Item 5.01: Changes in Control') and not E.is_completed_deal('Item 2.01')
    assert not E.is_completed_deal('Item 1.03: Bankruptcy; Item 2.01; Item 3.01')    # exceptions stay flagged
    assert not E.is_completed_deal('Item 2.01; Item 3.01; Item 4.02: Non-Reliance')
