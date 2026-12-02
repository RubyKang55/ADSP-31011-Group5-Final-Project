# Local MCP server for the Claude demo

Owner: Misa. Demo: Ellena. Added 2026-12-02.

## Why

Claude reaches our Snowflake data through Snowflake's hosted MCP server `SEC_HEALTH.MARTS.SEC_HEALTH_MCP`. On our trial account, that server refuses every tool that runs a query. Both `run-sql` and our own `run-query` return "Access denied for trial accounts", even for `SELECT CURRENT_USER()` (Ellena's test, 2026-12-02). The procedure behind `run-query` works when it is called directly, and Cortex Analyst (`sec-financial-health`) works through MCP.

This server runs on the presenter's laptop. It calls Snowflake's normal REST APIs, the same way the dashboard's "Ask a question" page does:

| Tool | What it does |
|---|---|
| `ask_sec_financial_health(question)` | Cortex Analyst on the semantic view `SEC_HEALTH_SV`. Returns its interpretation and the SQL; it does not run the SQL |
| `run_query(query)` | Runs one SELECT through `SEC_HEALTH.MARTS.RUN_READONLY_QUERY` and returns up to 200 rows |

Claude asks the first tool for the SQL, then passes that SQL to the second tool to get the numbers.

**Safety**
- The token is a programmatic access token (PAT) for the read-only role `SEC_HEALTH_ANALYST`. That role can read the marts and the semantic view, but not the raw `LAKE` tables.
- `run_query` accepts only one SELECT or WITH statement. It sends the query as a bound parameter, and the procedure checks it again.
- The token is read from a file. It is never printed and never returned to Claude.
- This costs nothing extra; queries use the same warehouse credits as the dashboard.

## Setup (about 10 minutes, Windows or Mac)

1. **Get the code.** Pull `main` from GitHub (the folder is `mcp_local/`).

2. **Install the two packages.** This needs Python 3.10 or newer:
   ```
   python -m pip install -r mcp_local/requirements.txt
   ```

3. **Save your read-only token in a file.** Use the same PAT you used for the Snowflake MCP test, and keep it outside the repo, for example `~/.snowflake/sec_health_pat.txt`. The file holds the token only, with nothing else in it. Never commit this file or paste the token into an email.

4. **Check the connection.** You should see `OK` with role `SEC_HEALTH_ANALYST` and your user name.

   Mac or Linux:
   ```
   SNOWFLAKE_ACCOUNT_URL=https://JAVQZEO-GF06439.snowflakecomputing.com \
   SNOWFLAKE_PAT_FILE=~/.snowflake/sec_health_pat.txt \
   python mcp_local/sec_health_mcp.py --check
   ```

   Windows PowerShell:
   ```
   $env:SNOWFLAKE_ACCOUNT_URL = "https://JAVQZEO-GF06439.snowflakecomputing.com"
   $env:SNOWFLAKE_PAT_FILE = "$HOME\.snowflake\sec_health_pat.txt"
   python mcp_local\sec_health_mcp.py --check
   ```

   If you see `NOT OK` instead, the message names the problem:

   | Message | What to do |
   |---|---|
   | `HTTP 401` | The token is wrong or has expired |
   | `Missing network policy` | Misa adds the network policy to your user |
   | `Access denied for trial accounts` | Snowflake's REST API is also blocked on the trial. Tell Misa |

5. **Add the server to Claude Desktop.** Open Claude Desktop, then **Settings → Developer → Edit Config**. Add this entry under `mcpServers`, using full paths:
   ```json
   {
     "mcpServers": {
       "sec-health-local": {
         "command": "/full/path/to/python",
         "args": ["/full/path/to/ADSP-31011-Group5-Final-Project/mcp_local/sec_health_mcp.py"],
         "env": {
           "SNOWFLAKE_ACCOUNT_URL": "https://JAVQZEO-GF06439.snowflakecomputing.com",
           "SNOWFLAKE_PAT_FILE": "/full/path/to/.snowflake/sec_health_pat.txt"
         }
       }
     }
   }
   ```
   - On Windows, use paths like `C:\\Users\\you\\...`, with double backslashes in JSON.
   - `which python` (Mac) or `(Get-Command python).Source` (Windows) prints the full path to Python.
   - The config file lives at `~/Library/Application Support/Claude/claude_desktop_config.json` on Mac and `%APPDATA%\Claude\claude_desktop_config.json` on Windows.

6. **Restart Claude Desktop.** Under the tools icon you should see `sec-health-local` with its two tools. For the demo, turn off the hosted Snowflake MCP connection, so Claude doesn't pick the blocked `run-query` there.

## Smoke test

Ask Claude:

> Which industry groups had the most companies scored in CY2025 Q4, and how many of them improved and declined?

Claude should call `ask_sec_financial_health`, then `run_query`. The top row should be **Chemicals and Allied Products: 316 scored, 38 improving, 47 declining**. These are the same numbers as the dashboard and as the Snowsight test of 2026-12-01.

## Tests

`python -m pytest tests/test_mcp_local.py -q`. The tests need no Snowflake account: HTTP calls go to a fake session. The last test starts this server over stdio with a real MCP client, lists the two tools, and checks that a DELETE is refused. That test is skipped when the `mcp` package is not installed.
