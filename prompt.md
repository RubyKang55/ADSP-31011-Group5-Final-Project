# prompt.md: paste this to resume in a new Claude session

Attach `README.md` and `CLAUDE.md` (and the `code/` files if you want edits) to the new session first.

---

I'm Ruby Kang on Group 5 for ADSP 31011. We're building the SEC Financial Health pipeline following my professor's architecture deck: Spark at the front, five lakehouse layers on one Cloud Storage bucket, Google Cloud us-central1, Snowflake reading Gold and Platinum with no copy. I own Sources → Land → Bronze. Please read README.md and CLAUDE.md first, then continue from the status section.

Where I stopped (see the Status section in CLAUDE.md for the latest): Bronze is loaded for all 71 FSDS quarters (240,782,169 rows) and the EDGAR files, all checks passed, and the Bronze EDA has run. The professor confirmed Dataproc is acceptable. For option B (Financial Statement and Notes data sets), Gain and Misa agreed, the 3-file pilot loaded and passed all checks, and landing all 80 files was started (not confirmed finished).

What I need next: [choose one]
1. Confirm the 80 Notes files are landed (`in manifest: 80 of 80`), then run `bronze_notes.py --files=all`.
2. Write and run a Notes EDA (`eda_notes.py`).
3. Hand Bronze to Gain for Silver (document the quirks and table names).
4. Cross-check EDGAR `companyfacts` against FSDS `num`.

Rules: I run commands in Cloud Shell and paste the output back. I don't want to pay, so warn me before anything costs money. Keep answers short, give copy-paste commands with a "done when" check, and tell me when something doesn't match the professor's deck or is unverified. Don't claim anything ran unless I showed the output.
