# Notes: 8-K feed, outside news and Claude summaries (research from 2026-11-20)

Saved so these can be shared with Gain and the group. Everything here comes from search results on secondary websites
unless it says "checked". Confirm prices and limits on each provider's own page before relying on them.

## 1. What the SEC feed gives us (checked on a real feed item)

The XBRL feed we poll (`usgaap.rss.xml`) also lists 8-Ks, because 8-Ks now carry XBRL cover-page data. Each item has:
company name, form type, filing date, CIK, accession number, a link to the filing page (`...-index.htm`) and a
`description` that only repeats the form type ("8-K"). It has no summary of what happened.

The filing page lists the reason for an 8-K in the SEC's own words (checked on one filing):
"Item 8.01: Other Events". So a feed line can read: company, form, item label, date, link.

## 2. Status of the 8-K change (option B)

- `live_poller.py`: edited and tested locally on made-up data (19 checks passed). Keeps 8-K and 8-K/A, reads company name and
  link from the feed, reads the Items line from the filing page, no zip and no numbers for 8-Ks (`cf_status = not_applicable`),
  `--max-8k` cap of 30 per run, new manifest columns `company_name`, `filing_link`, `description` (old rows are filled in so
  every row has the same format). Backup of the old files: working folder `backup_2026-11-20`.
- `silver_live.py`: edited (new columns, `superseded_by` limited to 10-K and 10-Q); local test not finished yet.
- Not deployed to Cloud Run yet.

## 3. Outside company news (not in our data): options

| Source | Free access (from search results) | Watch out for |
|---|---|---|
| Finnhub | Free key, about 60 calls per minute with company news and one year of history; one guide says 300 per day | Free plan is for personal, non-commercial use; needs a ticker |
| Marketaux | About 100 requests per day, 3 articles per request | Small quota |
| Alpha Vantage | About 25 requests per day | Sources disagree on whether its news is free |
| GDELT | Free, no key, any use if GDELT is credited, updates every 15 minutes | Matches company names as plain text (noisy); error message says one request per 5 seconds; no support |

No information found on Google News RSS terms. A ticker-based API needs the SEC `company_tickers.json` to map CIK to ticker.

## 4. Summarizing 8-Ks with Claude

- Price (third-party trackers, not confirmed on Anthropic's page): Haiku 5.5 about $0.10 per million input tokens and $0.50 per million output tokens, 50% less for batch jobs.
- Estimate (assumption: 5,000 to 20,000 tokens per 8-K with its press release): well under a cent per filing; for 100 to 300 8-Ks a day roughly $1 to $15 a month.
- Credits: sources conflict on whether free Google credits cover Claude on Vertex AI. Check Billing → Credits. Anthropic's own credits do not carry over to Vertex.

## 5. Suggestion

1. Finish the 8-K item-label feed (free and reliable).
2. Fetch news only when someone views a company (dashboard or Claude tool), not inside the pipeline: small quotas are enough, nothing is stored, and a news failure cannot break the loads.
3. Summarize 8-Ks on demand through a Claude over MCP tool (Misa and Ellena's side). Summaries inside the pipeline are possible but add a paid dependency.

## Sources

- https://openbenchmarks.com/company-news/financial-news-apis
- https://alphalog.ai/blog/alphavantage-api-complete-guide
- https://apicostcalc.com/finnhub.html
- https://finnhub.io/docs/api/rate-limit
- https://openbenchmarks.com/company-news/gdelt-api
- https://platform.claude.com/docs/en/about-claude/pricing
- https://benchlm.ai/anthropic/api-pricing
- https://tygartmedia.com/claude-vertex-ai-gcp/
- https://guptadeepak.com/startup-offers/guides/anthropic-for-startups
