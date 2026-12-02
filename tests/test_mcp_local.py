"""Tests for mcp_local/sec_health_mcp.py (the local MCP server for the Claude demo). No Snowflake account needed:
HTTP calls go to a fake session. The last test starts the real server over stdio with an MCP client (skipped when
the mcp package is not installed).  Run:  python -m pytest tests/test_mcp_local.py -q
"""
import asyncio
import json
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
SERVER = os.path.join(HERE, '..', 'mcp_local', 'sec_health_mcp.py')
sys.path.insert(0, os.path.join(HERE, '..', 'mcp_local'))

import sec_health_mcp as M  # noqa: E402

URL = 'https://javqzeo-gf06439.snowflakecomputing.com'
ENV = {'SNOWFLAKE_ACCOUNT_URL': URL, 'SNOWFLAKE_PAT': 'test-token'}


class Resp:
    def __init__(self, status, body):
        self.status_code, self._body = status, body
        self.text = json.dumps(body)

    def json(self):
        return self._body


class FakeHTTP:
    """Records calls and answers them from a queue."""
    def __init__(self, *answers):
        self.answers, self.calls = list(answers), []

    def post(self, url, **kw):
        self.calls.append(('POST', url, kw))
        return self.answers.pop(0)

    def get(self, url, **kw):
        self.calls.append(('GET', url, kw))
        return self.answers.pop(0)


def proc_result(obj):
    """What the SQL API returns for CALL ...: one row, one VARIANT column as a JSON string."""
    return Resp(200, {'resultSetMetaData': {'rowType': [{'name': 'RUN_READONLY_QUERY'}]}, 'data': [[json.dumps(obj)]]})


# ---- configuration
def test_config_reads_env_and_defaults():
    cfg = M.load_config(ENV)
    assert cfg['account_url'] == URL and cfg['token'] == 'test-token'
    assert cfg['role'] == 'SEC_HEALTH_ANALYST' and cfg['warehouse'] == 'SEC_HEALTH_WH'
    assert cfg['procedure'] == 'SEC_HEALTH.MARTS.RUN_READONLY_QUERY'


def test_token_file_wins_and_is_stripped(tmp_path):
    p = tmp_path / 'pat.txt'
    p.write_text('  file-token\n', encoding='utf-8')
    cfg = M.load_config(dict(ENV, SNOWFLAKE_PAT_FILE=str(p)))
    assert cfg['token'] == 'file-token'


@pytest.mark.parametrize('env,msg', [
    ({'SNOWFLAKE_PAT': 'x'}, 'SNOWFLAKE_ACCOUNT_URL'),
    ({'SNOWFLAKE_ACCOUNT_URL': 'https://evil.example.com', 'SNOWFLAKE_PAT': 'x'}, 'SNOWFLAKE_ACCOUNT_URL'),
    ({'SNOWFLAKE_ACCOUNT_URL': URL}, 'SNOWFLAKE_PAT'),
    ({'SNOWFLAKE_ACCOUNT_URL': URL, 'SNOWFLAKE_PAT_FILE': '/no/such/file'}, 'Cannot read'),
])
def test_bad_config_gives_a_readable_error(env, msg):
    with pytest.raises(M.SetupError, match=msg):
        M.load_config(env)


# ---- run_query
@pytest.mark.parametrize('q', ['DELETE FROM SEC_HEALTH.MARTS.MART_COMPANY', 'SELECT 1; DROP TABLE x', '', None,
                               'CALL SYSTEM$WHITELIST()', '-- SELECT\nDELETE FROM t'])
def test_non_select_is_refused_before_any_http_call(q):
    http = FakeHTTP()
    with pytest.raises(ValueError):
        M.run_readonly(q, M.load_config(ENV), session=http)
    assert http.calls == []


def test_run_query_calls_the_procedure_with_a_bound_query_as_the_readonly_role():
    http = FakeHTTP(proc_result({'rows': [{'INDUSTRY_GROUP': 'Chemicals and Allied Products', 'SCORED': 316}],
                                 'row_limit': 200}))
    out = M.run_readonly('SELECT 1 AS x;', M.load_config(ENV), session=http)
    assert out['rows'][0]['SCORED'] == 316
    method, url, kw = http.calls[0]
    assert (method, url) == ('POST', URL + '/api/v2/statements')
    body = kw['json']
    assert body['statement'] == 'CALL SEC_HEALTH.MARTS.RUN_READONLY_QUERY(?)'
    assert body['bindings'] == {'1': {'type': 'TEXT', 'value': 'SELECT 1 AS x'}}   # trailing ; removed, never spliced
    assert body['role'] == 'SEC_HEALTH_ANALYST' and body['warehouse'] == 'SEC_HEALTH_WH'
    assert kw['headers']['Authorization'] == 'Bearer test-token'
    assert kw['headers']['X-Snowflake-Authorization-Token-Type'] == 'PROGRAMMATIC_ACCESS_TOKEN'


def test_run_query_waits_for_a_long_statement():
    http = FakeHTTP(Resp(202, {'statementHandle': 'h-1'}), Resp(202, {'statementHandle': 'h-1'}),
                    proc_result({'rows': [], 'row_limit': 200}))
    out = M.run_readonly('SELECT 1', M.load_config(ENV), session=http, sleep=lambda s: None)
    assert out == {'rows': [], 'row_limit': 200}
    assert [c[1] for c in http.calls[1:]] == [URL + '/api/v2/statements/h-1'] * 2


def test_procedure_refusal_is_passed_through():
    http = FakeHTTP(proc_result({'error': 'Only a single SELECT (or WITH ... SELECT) statement is allowed.'}))
    assert 'error' in M.run_readonly('WITH a AS (SELECT 1) SELECT * FROM a', M.load_config(ENV), session=http)


def test_http_error_is_reported_without_the_token():
    http = FakeHTTP(Resp(403, {'message': 'Access denied for trial accounts', 'code': '390001'}))
    with pytest.raises(RuntimeError) as e:
        M.run_readonly('SELECT 1', M.load_config(ENV), session=http)
    assert 'HTTP 403' in str(e.value) and 'test-token' not in str(e.value)


# ---- ask_sec_financial_health
def test_ask_returns_text_and_sql_without_running_it():
    http = FakeHTTP(Resp(200, {'message': {'content': [
        {'type': 'text', 'text': 'This is our interpretation of your question: ...'},
        {'type': 'sql', 'statement': 'SELECT * FROM SEMANTIC_VIEW(SEC_HEALTH.MARTS.SEC_HEALTH_SV ...)'}]}}))
    out = M.ask_analyst('Which industries improved most?', M.load_config(ENV), session=http)
    assert out['sql'].startswith('SELECT') and 'interpretation' in out['text']
    assert len(http.calls) == 1 and http.calls[0][1] == URL + '/api/v2/cortex/analyst/message'
    assert http.calls[0][2]['json']['semantic_view'] == 'SEC_HEALTH.MARTS.SEC_HEALTH_SV'


# ---- the real server over stdio (MCP protocol)
def test_server_over_stdio_lists_two_tools_and_refuses_a_delete():
    pytest.importorskip('mcp')
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    async def go():
        params = StdioServerParameters(command=sys.executable, args=[SERVER],
                                       env=dict(os.environ, SNOWFLAKE_ACCOUNT_URL=URL, SNOWFLAKE_PAT='test-token'))
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as s:
                await s.initialize()
                tools = sorted(t.name for t in (await s.list_tools()).tools)
                res = await s.call_tool('run_query', {'query': 'DELETE FROM SEC_HEALTH.MARTS.MART_COMPANY'})
                return tools, res.content[0].text

    tools, text = asyncio.run(go())
    assert tools == ['ask_sec_financial_health', 'run_query']
    assert text.startswith('Error: Only a single SELECT')
