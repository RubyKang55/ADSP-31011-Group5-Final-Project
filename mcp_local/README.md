# Local MCP servers for Claude Desktop

This folder holds three local MCP servers that let Claude Desktop answer questions from the project's data. They run on the presenter's computer and only read data.

| File | What it is |
|---|---|
| `sec_health_mcp.py` | `sec-health-local`: financial health questions through the Snowflake semantic view, with a read-only role |
| `sec_8k_mcp.py` | `sec-8k-local`: searches recent 8-K filings and their AI summaries |
| `export_8k_jsonl.py` | builds the local 8-K file that `sec_8k_mcp.py` reads |
| `notes_local_mcp_v2.py` | `amazon-notes-history`: searches excerpts from Amazon's SEC filing notes (proof of concept) |
| `download_amazon_notes_jsonl.py` | downloads and checks the Amazon Notes file from the bucket (read-only) |
| `requirements.txt` | Python packages for the servers |

Setup, safety notes and smoke tests: [docs/07_claude_mcp_tools.md](../docs/07_claude_mcp_tools.md).

Never commit tokens. Downloaded data goes in `mcp_local/data/`, which is git-ignored.
