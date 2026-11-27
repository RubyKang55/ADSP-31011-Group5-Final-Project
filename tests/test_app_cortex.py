"""Tests for app/cortex.py (the dashboard's "Ask a question" box) with a fake Snowflake: no token or network needed.

Run:  python -m pytest tests/test_app_cortex.py -q
"""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'app'))

import cortex  # noqa: E402

CFG = dict(account_url='https://JAVQZEO-GF06439.snowflakecomputing.com', token='test-token',
           **cortex.DEFAULTS)
ANALYST = {'message': {'role': 'analyst', 'content': [
    {'type': 'text', 'text': 'Which industry groups had the most companies improving in CY2025 Q4?'},
    {'type': 'sql', 'statement': "SELECT industry_group, companies_improving FROM t ORDER BY 2 DESC"}]}}
RESULT = {'resultSetMetaData': {'rowType': [{'name': 'INDUSTRY_GROUP'}, {'name': 'COMPANIES_IMPROVING'}]},
          'data': [['Chemicals and Allied Products', '38'], ['Business Services', '33']]}


class Resp:
    def __init__(self, code, body):
        self.status_code, self._body, self.text = code, body, str(body)

    def json(self):
        return self._body


class FakeSession:
    def __init__(self, replies):
        self.replies, self.calls = list(replies), []

    def post(self, url, headers=None, json=None, timeout=None):
        self.calls.append((url, headers, json))
        return self.replies.pop(0)

    def get(self, url, headers=None, timeout=None):
        self.calls.append((url, headers, None))
        return self.replies.pop(0)


def test_ask_runs_the_sql_as_the_read_only_role():
    s = FakeSession([Resp(200, ANALYST), Resp(200, RESULT)])
    out = cortex.ask('improving industries?', CFG, session=s)
    assert out['table'].iloc[0].tolist() == ['Chemicals and Allied Products', 38]
    (u1, h1, b1), (u2, _, b2) = s.calls
    assert u1.endswith('/api/v2/cortex/analyst/message') and b1['semantic_view'] == 'SEC_HEALTH.MARTS.SEC_HEALTH_SV'
    assert h1['Authorization'] == 'Bearer test-token'
    assert u2.endswith('/api/v2/statements') and b2['role'] == 'SEC_HEALTH_ANALYST' and b2['warehouse'] == 'SEC_HEALTH_WH'


def test_ask_polls_a_long_running_statement():
    s = FakeSession([Resp(200, ANALYST), Resp(202, {'statementHandle': 'abc'}), Resp(200, RESULT)])
    out = cortex.ask('q', CFG, session=s)
    assert len(out['table']) == 2 and s.calls[-1][0].endswith('/api/v2/statements/abc')


def test_ask_refuses_anything_but_select():
    bad = {'message': {'content': [{'type': 'sql', 'statement': 'DROP TABLE x'}]}}
    with pytest.raises(RuntimeError, match='not a SELECT'):
        cortex.ask('q', CFG, session=FakeSession([Resp(200, bad)]))


def test_ask_reports_http_errors():
    with pytest.raises(RuntimeError, match='HTTP 401'):
        cortex.ask('q', CFG, session=FakeSession([Resp(401, {'message': 'bad token'})]))


def test_no_sql_returns_text_and_suggestions():
    msg = {'message': {'content': [{'type': 'text', 'text': 'Unclear'},
                                   {'type': 'suggestions', 'suggestions': ['Try A', 'Try B']}]}}
    out = cortex.ask('q', CFG, session=FakeSession([Resp(200, msg)]))
    assert out['sql'] is None and out['table'] is None and out['suggestions'] == ['Try A', 'Try B']


def test_config_needs_url_and_token(monkeypatch):
    monkeypatch.delenv('SNOWFLAKE_ACCOUNT_URL', raising=False)
    monkeypatch.delenv('SNOWFLAKE_PAT', raising=False)
    assert cortex.config() is None
    monkeypatch.setenv('SNOWFLAKE_ACCOUNT_URL', 'https://evil.example.com')
    monkeypatch.setenv('SNOWFLAKE_PAT', 'x')
    with pytest.raises(ValueError):
        cortex.config()
