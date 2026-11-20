# prompt.md: paste this to resume in a new Claude session

Attach `README.md` and `CLAUDE.md` (and the `code/` files if you want edits) to the new session first.

---

I'm Ruby Kang on Group 5 for ADSP 31011. We're building the SEC Financial Health pipeline following my professor's architecture deck: Spark at the front, five lakehouse layers on one Cloud Storage bucket, Google Cloud us-central1, Snowflake reading Gold and Platinum with no copy. I own Sources → Land → Bronze. Please read README.md and CLAUDE.md first, then continue from the status section.

Where I stopped (see the Status section in CLAUDE.md for the latest): Bronze is loaded and checked for all 71 FSDS quarters (240,782,169 rows), the EDGAR files, and all 80 Notes files (887.9 M rows in 8 tables), and the FSDS and Notes EDA have run. The professor confirmed Dataproc is acceptable and, on 2026-11-17, that he wants live pulling of new 10-K and 10-Q filings (option C). For that I checked the SEC XBRL feed, ran `live_poller.py` by hand (3 filings landed with numbers ready, 97 more marked as seen), and ran `bronze_live.py` on Dataproc with all checks passed. Scheduling is not done. The presentation deck is `ADSP31011_Group5_Project_Presentation.pptx` (9 slides; it does not yet mention the live poller).

What I need next: [choose one]
1. Check Billing for the Cloud Run poller and Dataproc batches, then decide whether to keep the 10-minute schedule or switch to hourly.
2. Schedule the daily `bronze_live.py` batch (Cloud Scheduler calling the Dataproc API), after I approve the cost.
3. Hand Bronze to Gain for Silver (document the quirks and table names), and tell Gain and Ellena about the live table.
4. Cross-check EDGAR `companyfacts` against FSDS `num`.

Rules: I run commands in Cloud Shell and paste the output back. I don't want to pay, so warn me before anything costs money. Keep answers short, give copy-paste commands with a "done when" check, and tell me when something doesn't match the professor's deck or is unverified. Don't claim anything ran unless I showed the output.
