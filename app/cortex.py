"""Plain-English questions for the dashboard: Snowflake Cortex Analyst on the semantic view SEC_HEALTH_SV (the same
view Claude uses through the SEC_HEALTH_MCP server), then Snowflake's SQL API runs the SQL it wrote.

Setup (each person, never committed): a programmatic access token (PAT) restricted to role SEC_HEALTH_ANALYST, in
.streamlit/secrets.toml (git-ignored) or environment variables:
    [snowflake]
    account_url = "https://JAVQZEO-GF06439.snowflakecomputing.com"
    token = "<your PAT>"
or SNOWFLAKE_ACCOUNT_URL and SNOWFLAKE_PAT. Optional: semantic_view, warehouse, role (defaults below).
The role is read-only, so a question can never change data; only SELECT statements are run.
"""
import os
import re
import time

import pandas as pd

DEFAULTS = dict(semantic_view='SEC_HEALTH.MARTS.SEC_HEALTH_SV', warehouse='SEC_HEALTH_WH', role='SEC_HEALTH_ANALYST')


def config():
    """Connection settings from Streamlit secrets or environment variables; None when not set up."""
    cfg = {}
    try:
        import streamlit as st
        cfg = dict(st.secrets.get('snowflake', {}))
    except Exception:   # no secrets file: fine, fall back to environment variables
        cfg = {}
    cfg.setdefault('account_url', os.environ.get('SNOWFLAKE_ACCOUNT_URL'))
    cfg.setdefault('token', os.environ.get('SNOWFLAKE_PAT'))
    for k, v in DEFAULTS.items():
        cfg.setdefault(k, os.environ.get('SNOWFLAKE_' + k.upper(), v))
    if not cfg.get('account_url') or not cfg.get('token'):
        return None
    cfg['account_url'] = cfg['account_url'].rstrip('/')
    if not re.fullmatch(r'https://[A-Za-z0-9._-]+\.snowflakecomputing\.com', cfg['account_url']):
        raise ValueError('account_url must look like https://<org>-<account>.snowflakecomputing.com')
    return cfg


def _headers(cfg):
    return {'Authorization': 'Bearer %s' % cfg['token'], 'Content-Type': 'application/json',
            'Accept': 'application/json', 'X-Snowflake-Authorization-Token-Type': 'PROGRAMMATIC_ACCESS_TOKEN'}


def parse_analyst(resp_json):
    """Cortex Analyst response -> (interpretation text, sql or None, suggestions list)."""
    text, sql, sugg = [], None, []
    for part in (resp_json.get('message') or {}).get('content', []):
        if part.get('type') == 'text':
            text.append(part.get('text', ''))
        elif part.get('type') == 'sql':
            sql = part.get('statement')
        elif part.get('type') == 'suggestions':
            sugg = part.get('suggestions', [])
    return '\n\n'.join(t for t in text if t), sql, sugg


def is_select(sql):
    s = re.sub(r'--[^\n]*', '', sql or '').strip().lstrip('(').upper()
    return s.startswith('SELECT') or s.startswith('WITH')


def to_frame(resp_json):
    """SQL API result -> DataFrame (numbers converted where possible)."""
    cols = [c['name'] for c in resp_json.get('resultSetMetaData', {}).get('rowType', [])]
    df = pd.DataFrame(resp_json.get('data', []), columns=cols)
    for c in df.columns:
        conv = pd.to_numeric(df[c], errors='coerce')
        if conv.notna().sum() == df[c].notna().sum():
            df[c] = conv
    return df


def ask(question, cfg, session=None, timeout=60):
    """Ask Cortex Analyst, run its SQL as the read-only role, return dict(text, sql, suggestions, table)."""
    import requests
    http = session or requests
    r = http.post(cfg['account_url'] + '/api/v2/cortex/analyst/message', headers=_headers(cfg), timeout=timeout,
                  json={'messages': [{'role': 'user', 'content': [{'type': 'text', 'text': question}]}],
                        'semantic_view': cfg['semantic_view']})
    if r.status_code != 200:
        raise RuntimeError('Cortex Analyst returned HTTP %d: %s' % (r.status_code, r.text[:300]))
    text, sql, sugg = parse_analyst(r.json())
    out = dict(text=text, sql=sql, suggestions=sugg, table=None)
    if not sql:
        return out
    if not is_select(sql):
        raise RuntimeError('Refused to run a statement that is not a SELECT.')
    r = http.post(cfg['account_url'] + '/api/v2/statements', headers=_headers(cfg), timeout=timeout,
                  json={'statement': sql, 'timeout': timeout, 'warehouse': cfg['warehouse'], 'role': cfg['role']})
    waited = 0
    while r.status_code == 202 and waited < timeout:   # still running: poll the statement handle
        time.sleep(1)
        waited += 1
        handle = r.json().get('statementHandle')
        r = http.get(cfg['account_url'] + '/api/v2/statements/' + handle, headers=_headers(cfg), timeout=timeout)
    if r.status_code != 200:
        raise RuntimeError('Running the SQL returned HTTP %d: %s' % (r.status_code, r.text[:300]))
    out['table'] = to_frame(r.json())
    return out
