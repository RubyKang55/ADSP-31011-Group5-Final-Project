# Amazon SEC Notes — Local MCP

Claude Desktop can use `search_sec_notes` to retrieve excerpts from Amazon's SEC Notes disclosures, with filing dates and SEC source links. The data comes from our project's **Silver Enriched Notes** layer.

## Data coverage

- **Company:** Amazon.com, Inc. (CIK `0001018724`)
- **Snapshot:** 2009–2026; **70 filings** (17 Forms 10-K and 53 Forms 10-Q)
- **Corpus:** **7,280 Notes chunks** in `amazon_notes_HISTORY_REAL.jsonl`
- **Search:** local BM25-style lexical ranking, with filing-type, year/date and sort filters (not embedding-based)

## Files

| File | Purpose |
| --- | --- |
| `notes_local_mcp_v2.py` | Local MCP server exposing `search_sec_notes` to Claude Desktop |
| `download_amazon_notes_jsonl.py` | Downloads and validates the prepared Amazon Notes JSONL from team GCS (read-only) |
| `data/amazon_notes_HISTORY_REAL.jsonl` | Local dataset created by the downloader; **do not commit** |

## Quick start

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

## Claude Desktop setup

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

## Notes and limitations

- This dataset covers **Notes excerpts**, not full 10-K/10-Q filings; it is a **static snapshot**, not live data.
- The search is lexical and returns a limited set of relevant chunks. It may miss synonyms or context spread across multiple chunks.
- For cross-year comparisons, explicitly request searches for the relevant years and verify that amounts have comparable definitions and periods.
- An SEC link points to the source filing archive; verify important figures in the filing before presenting them as facts.
- GCP credentials are needed **only to download from team GCS**, not to run the local MCP server after the JSONL is available. Snowflake is not required.
- Keep `mcp_local/data/` in `.gitignore` so the exported dataset is not committed to the public repository.
