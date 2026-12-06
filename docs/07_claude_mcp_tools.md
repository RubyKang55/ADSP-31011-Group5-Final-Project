# Claude over MCP: local servers

Three local MCP servers let Claude Desktop answer questions from the project's data. They run on the presenter's computer and only read data.

| Server | Tools | Data |
|---|---|---|
| `sec-health-local` | `ask_sec_financial_health`, `run_query` | Snowflake semantic view `SEC_HEALTH_SV`, through a read-only role |
| `sec-8k-local` | `search_8k_filings` | Local export of recent 8-Ks and their AI summaries |
| `amazon-notes-history` | `search_sec_notes` | Local export of Amazon's Notes chunks (proof of concept) |

Snowflake's hosted MCP server also exists (`SEC_HEALTH.MARTS.SEC_HEALTH_MCP`), but the trial account blocks its query tools, so the demo uses these local servers.

## 1. Financial health server (`sec-health-local`)
### Why

Claude reaches our Snowflake data through Snowflake's hosted MCP server `SEC_HEALTH.MARTS.SEC_HEALTH_MCP`. On our trial account, that server refuses every tool that runs a query. Both `run-sql` and our own `run-query` return "Access denied for trial accounts", even for `SELECT CURRENT_USER()`. The procedure behind `run-query` works when it is called directly, and Cortex Analyst (`sec-financial-health`) works through MCP.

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

### Setup (about 10 minutes, Windows or Mac)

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
   | `Missing network policy` | A Snowflake account admin adds the network policy to your user |
   | `Access denied for trial accounts` | Snowflake's REST API is also blocked on the trial. Ask the Snowflake account admin |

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

### Smoke test

Ask Claude:

> Which industry groups had the most companies scored in CY2025 Q4, and how many of them improved and declined?

Claude should call `ask_sec_financial_health`, then `run_query`. The top row should be **Chemicals and Allied Products: 316 scored, 38 improving, 47 declining**. These are the same numbers as the dashboard and as the Snowsight test.

### Tests

`python -m pytest tests/test_mcp_local.py -q`. The tests need no Snowflake account: HTTP calls go to a fake session. The last test starts this server over stdio with a real MCP client, lists the two tools, and checks that a DELETE is refused. That test is skipped when the `mcp` package is not installed.

---

## 2. Recent 8-K filings server (`sec-8k-local`)

A second local server, next to `sec-health-local`. The 8-K filings and their AI summaries are on the dashboard but not in Snowflake, so the Snowflake tools above cannot see them. This server reads one local file instead.

| Tool | What it does |
|---|---|
| `search_8k_filings(company, keywords, event_category, since, flagged_only, limit)` | Recent 8-K filings, newest first, with the SEC item label, event category, needs-attention flag, AI summary and sec.gov link. `company` accepts a name, ticker or CIK |

**Data.** `export_8k_jsonl.py` joins two inputs into `app/data/filings_8k.jsonl` (git-ignored):
- the dashboard extract `app/data/app_v1/recent_filings` (each company's 3 newest 10-K, 10-Q and 8-K filings)
- the 8-K summaries table `silver_enriched/recent_filing_summary/summaries.parquet`

The first export gave 26,800 8-Ks from 12,914 companies, 4,990 of them with an AI summary. 8-Ks filed before the summary job started (late November 2026) have the SEC item label and link but no summary.

**Buyouts.** An 8-K with Item 3.01 (delisting) together with Item 2.01 (completed acquisition) or 5.01 (change in control) is labelled "Acquisition completed" and is not flagged, unless it also lists Item 1.03, 1.05 or 4.02. This is the same rule as `code/silver_recent_filing_enriched.py`.

**Safety.** Read-only and local: no Snowflake, no token, no network access, no writes outside `app/data/`.

### Setup

1. **Get the inputs** (read-only copies from the bucket):
   ```
   gcloud storage cp -r gs://sec-fin-lakehouse-g5-lake/lakehouse/serving/app_v1 app/data/
   gcloud storage cp gs://sec-fin-lakehouse-g5-lake/lakehouse/silver_enriched/recent_filing_summary/summaries.parquet app/data/
   ```
2. **Build the file** (needs pandas and pyarrow, for example the dashboard's environment):
   ```
   python mcp_local/export_8k_jsonl.py
   SEC_8K_JSONL=app/data/filings_8k.jsonl python mcp_local/sec_8k_mcp.py --check
   ```
   The check prints `OK: rows=..., with_summary=..., companies=...`.
3. **Add it to Claude Desktop**, under `mcpServers` next to `sec-health-local`, with full paths. The same Python as `sec-health-local` works:
   ```json
   "sec-8k-local": {
     "command": "/full/path/to/python",
     "args": ["/full/path/to/ADSP-31011-Group5-Final-Project/mcp_local/sec_8k_mcp.py"],
     "env": {"SEC_8K_JSONL": "/full/path/to/ADSP-31011-Group5-Final-Project/app/data/filings_8k.jsonl"}
   }
   ```
4. **Restart Claude Desktop.** To refresh the data later, repeat steps 1 and 2 and restart.

### Smoke test

Ask Claude, without naming the tool:

> Which companies had a CEO leave recently?

Claude should call `search_8k_filings` (category Leadership change) and list recent CEO changes with their sec.gov links.

### Tests

`python -m pytest tests/test_sec_8k_mcp.py -q`. Offline tests (no MCP package, Parquet or network needed) for the export join, the buyout rule, the company, keyword, category, date and flag filters, the result limit and the error messages.

## 3. Notes search server (`amazon-notes-history`, proof of concept)

Claude Desktop can use `search_sec_notes` to retrieve excerpts from Amazon's SEC Notes disclosures, with filing dates and SEC source links. The data comes from our project's **Silver Enriched Notes** layer.

### Data coverage

- **Company:** Amazon.com, Inc. (CIK `0001018724`)
- **Snapshot:** 2009–2026; **70 filings** (17 Forms 10-K and 53 Forms 10-Q)
- **Corpus:** **7,280 Notes chunks** in `amazon_notes_HISTORY_REAL.jsonl`
- **Search:** local BM25-style lexical ranking, with filing-type, year/date and sort filters (not embedding-based)

### Files

| File | Purpose |
| --- | --- |
| `notes_local_mcp_v2.py` | Local MCP server exposing `search_sec_notes` to Claude Desktop |
| `download_amazon_notes_jsonl.py` | Downloads and validates the prepared Amazon Notes JSONL from team GCS (read-only) |
| `data/amazon_notes_HISTORY_REAL.jsonl` | Local dataset created by the downloader; **do not commit** |

### Quick start

From the **repository root**, with Python 3 and the Google Cloud CLI installed:

```bash
# Authenticate with Google Cloud if needed (requires read access to the team GCS object)
gcloud auth login

# Download the existing export and validate its 7,280 chunks / 70 filings
python mcp_local/download_amazon_notes_jsonl.py

# If the file already exists, validate without downloading
python mcp_local/download_amazon_notes_jsonl.py --check-only

# Set up the MCP SDK in your local Python environment
python -m pip install 'mcp>=1,<3'

# Check loading and try a query locally
export SEC_NOTES_JSONL="$(pwd)/mcp_local/data/amazon_notes_HISTORY_REAL.jsonl"
python mcp_local/notes_local_mcp_v2.py --check
python mcp_local/notes_local_mcp_v2.py --search 'lease obligations' --form 10-K --sort newest --limit 3
```

The downloader **does not run Dataproc or change GCS data**. Its source is:

`gs://sec-fin-lakehouse-g5-lake/poc/amazon-notes-history-20261204/part-00000`

You must have GCS object-read permission to download it. If you do not, request the JSONL file directly from a teammate, place it in `mcp_local/data/`, and run `--check-only`. The downloader refuses to overwrite an existing local file.

### Claude Desktop setup

Add the following **server entry** inside the existing `mcpServers` object of `claude_desktop_config.json`. On macOS this configuration is usually at `~/Library/Application Support/Claude/claude_desktop_config.json`.

```json
{
  "amazon-notes-history": {
    "command": "/ABSOLUTE/PATH/TO/YOUR/PYTHON",
    "args": ["/ABSOLUTE/PATH/TO/REPO/mcp_local/notes_local_mcp_v2.py"],
    "env": {
      "SEC_NOTES_JSONL": "/ABSOLUTE/PATH/TO/REPO/mcp_local/data/amazon_notes_HISTORY_REAL.jsonl"
    }
  }
}
```

Replace all paths with paths on **your own computer**. The Python used in `command` must have the MCP SDK installed. Preserve other settings and existing MCP servers; the JSON above is **only an entry**, not a complete configuration file. Restart Claude Desktop after saving. In the tools list, look for `search_sec_notes`.

**Example:** “According to Amazon's latest Form 10-K Notes, what are its operating lease obligations? Cite the filing date and SEC source.”

### Notes and limitations

- This dataset covers **Notes excerpts**, not full 10-K/10-Q filings; it is a **static snapshot**, not live data.
- The search is lexical and returns a limited set of relevant chunks. It may miss synonyms or context spread across multiple chunks.
- For cross-year comparisons, explicitly request searches for the relevant years and verify that amounts have comparable definitions and periods.
- An SEC link points to the source filing archive; verify important figures in the filing before presenting them as facts.
- GCP credentials are needed **only to download from team GCS**, not to run the local MCP server after the JSONL is available. Snowflake is not required.
- Keep `mcp_local/data/` in `.gitignore` so the exported dataset is not committed to the public repository.
