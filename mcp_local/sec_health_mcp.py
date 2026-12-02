"""Group 5 local MCP server for Claude Desktop: SEC financial health, read-only.

Why it exists: on our Snowflake trial account, Snowflake's hosted MCP server (SEC_HEALTH.MARTS.SEC_HEALTH_MCP) refuses
every tool that runs a query ("Access denied for trial accounts"), both run-sql and our run-query (Ellena's test,
2026-12-02). The same procedure works when called directly. This small server runs on the presenter's laptop and
calls Snowflake's normal REST APIs instead, the way the dashboard's "Ask a question" page does:

  ask_sec_financial_health(question)  Cortex Analyst on the semantic view SEC_HEALTH_SV -> explanation + SQL
  run_query(query)                    one SELECT through SEC_HEALTH.MARTS.RUN_READONLY_QUERY -> up to 200 rows

Safety: the token is a programmatic access token (PAT) restricted to role SEC_HEALTH_ANALYST (read-only: marts and
the semantic view, not the raw LAKE tables). run_query sends only one SELECT / WITH statement, and the procedure
checks this again. The token is read from a file or an environment variable and is never printed or returned.

Setup and the Claude Desktop config: mcp_local/README.md.  Tests: tests/test_mcp_local.py.
"""
import json
import os
import re
import sys
import time

DEFAULTS = dict(semantic_view='SEC_HEALTH.MARTS.SEC_HEALTH_SV', warehouse='SEC_HEALTH_WH', role='SEC_HEALTH_ANALYST',
                procedure='SEC_HEALTH.MARTS.RUN_READONLY_QUERY')
ROW_LIMIT = 200          # the procedure's own limit; repeated here only for the tool description
TIMEOUT = 60             # seconds per Snowflake call
ACCOUNT_RE = r'https://[A-Za-z0-9._-]+\.snowflakecomputing\.com'


class SetupError(RuntimeError):
    """Missing or invalid configuration (shown to Claude so the user knows what to fix)."""


def load_config(env=None):
    """Settings from environment variables. The token comes from SNOWFLAKE_PAT_FILE (preferred) or SNOWFLAKE_PAT."""
    env = os.environ if env is None else env
    url = (env.get('SNOWFLAKE_ACCOUNT_URL') or '').strip().rstrip('/')
    if not re.fullmatch(ACCOUNT_RE, url):
        raise SetupError('Set SNOWFLAKE_ACCOUNT_URL to https://<org>-<account>.snowflakecomputing.com')
    token = None
    path = (env.get('SNOWFLAKE_PAT_FILE') or '').strip()
    if path:
        try:
            with open(os.path.expanduser(path), encoding='utf-8') as f:
                token = f.read().strip()
        except OSError as e:
            raise SetupError('Cannot read SNOWFLAKE_PAT_FILE (%s)' % e.strerror)
    token = token or (env.get('SNOWFLAKE_PAT') or '').strip()
    if not token:
        raise SetupError('Set SNOWFLAKE_PAT_FILE (a file holding your read-only token) or SNOWFLAKE_PAT')
    cfg = dict(account_url=url, token=token)
    for k, v in DEFAULTS.items():
        cfg[k] = (env.get('SNOWFLAKE_' + k.upper()) or v).strip()
    return cfg


def _headers(cfg):
    return {'Authorization': 'Bearer %s' % cfg['token'], 'Content-Type': 'application/json',
            'Accept': 'application/json', 'X-Snowflake-Authorization-Token-Type': 'PROGRAMMATIC_ACCESS_TOKEN'}


def check_select(query):
    """Return the cleaned query, or raise ValueError when it is not one SELECT / WITH statement."""
    q = re.sub(r';\s*$', '', (query or '').strip())
    body = re.sub(r'--[^\n]*', '', q).strip().lstrip('(').upper()
    if not (body.startswith('SELECT') or body.startswith('WITH')):
        raise ValueError('Only a single SELECT (or WITH ... SELECT) statement is allowed.')
    if ';' in q:
        raise ValueError('Only one statement is allowed (no semicolons inside the query).')
    return q


def _http(session):
    if session is not None:
        return session
    import requests
    return requests


def _error(where, r):
    # Snowflake error bodies carry a message and a code, never the token; cut them short anyway.
    return RuntimeError('%s returned HTTP %d: %s' % (where, r.status_code, (r.text or '')[:300]))


def ask_analyst(question, cfg, session=None):
    """Cortex Analyst -> dict(text, sql, suggestions). The SQL is returned, not run (run it with run_query)."""
    http = _http(session)
    r = http.post(cfg['account_url'] + '/api/v2/cortex/analyst/message', headers=_headers(cfg), timeout=TIMEOUT,
                  json={'messages': [{'role': 'user', 'content': [{'type': 'text', 'text': question}]}],
                        'semantic_view': cfg['semantic_view']})
    if r.status_code != 200:
        raise _error('Cortex Analyst', r)
    text, sql, sugg = [], None, []
    for part in (r.json().get('message') or {}).get('content', []):
        if part.get('type') == 'text':
            text.append(part.get('text', ''))
        elif part.get('type') == 'sql':
            sql = part.get('statement')
        elif part.get('type') == 'suggestions':
            sugg = part.get('suggestions', [])
    return dict(text='\n\n'.join(t for t in text if t), sql=sql, suggestions=sugg)


def run_readonly(query, cfg, session=None, sleep=time.sleep):
    """CALL the read-only procedure with the query as a bound parameter; return its JSON (rows or error)."""
    q = check_select(query)
    http = _http(session)
    r = http.post(cfg['account_url'] + '/api/v2/statements', headers=_headers(cfg), timeout=TIMEOUT,
                  json={'statement': 'CALL %s(?)' % cfg['procedure'], 'bindings': {'1': {'type': 'TEXT', 'value': q}},
                        'timeout': TIMEOUT, 'warehouse': cfg['warehouse'], 'role': cfg['role']})
    waited = 0
    while r.status_code == 202 and waited < TIMEOUT:   # still running: poll the statement handle
        sleep(1)
        waited += 1
        r = http.get(cfg['account_url'] + '/api/v2/statements/' + r.json()['statementHandle'],
                     headers=_headers(cfg), timeout=TIMEOUT)
    if r.status_code != 200:
        raise _error('Snowflake SQL API', r)
    data = r.json().get('data') or []
    if not data or not data[0]:
        raise RuntimeError('The procedure returned no result.')
    value = data[0][0]                         # one row, one VARIANT column, sent as a JSON string
    return json.loads(value) if isinstance(value, str) else value


def build_server(env=None):
    """The MCP server with two tools. Configuration is read when a tool runs, so a setup problem is reported to
    Claude as a readable message instead of a server that fails to start."""
    from mcp.server.mcpserver import MCPServer

    server = MCPServer(
        name='sec-health-local',
        instructions=(
            'Group 5 SEC financial health data (US public companies, quarterly health score 0-100 relative to '
            'industry peers). First call ask_sec_financial_health with the question to get SQL, then call run_query '
            'with that SQL to get the numbers. Data from SEC filings; provisional; not investment advice.'))

    @server.tool(name='ask_sec_financial_health', title='SEC Financial Health (Group 5): write the SQL')
    def ask_sec_financial_health(question: str) -> str:
        """Answers questions about which US public companies are improving or declining financially and how they
        compare with industry peers, per calendar quarter (health score 0-100, bands, trend, pillars, TTM revenue,
        margins, growth, leverage). Returns Snowflake Cortex Analyst's interpretation and the SQL; run the SQL with
        run_query to get the numbers."""
        try:
            out = ask_analyst(question, load_config(env))
        except (SetupError, RuntimeError) as e:
            return 'Error: %s' % e
        return json.dumps(out, indent=1)

    @server.tool(name='run_query', title='Run a read-only query on SEC_HEALTH.MARTS')
    def run_query(query: str) -> str:
        """Runs ONE SELECT on the SEC_HEALTH.MARTS views or the SEC_HEALTH_SV semantic view (for example the SQL
        that ask_sec_financial_health returned) and returns up to 200 rows as JSON. Read-only; no semicolons."""
        try:
            out = run_readonly(query, load_config(env))
        except (SetupError, ValueError, RuntimeError) as e:
            return 'Error: %s' % e
        return json.dumps(out, indent=1, default=str)

    return server


def main():
    if '--check' in sys.argv:        # setup check: one tiny query, prints OK or the problem (never the token)
        try:
            out = run_readonly('SELECT CURRENT_ROLE() AS role, CURRENT_USER() AS user_name', load_config())
        except Exception as e:      # noqa: BLE001 - report any setup problem plainly
            print('NOT OK: %s' % e)
            return 1
        print('OK: %s' % json.dumps(out))
        return 0
    build_server().run('stdio')     # stdout carries the MCP protocol; nothing else may print there
    return 0


if __name__ == '__main__':
    sys.exit(main())
