# Orchestration: the daily workflow (Ellena)

**Status (2026-11-22): live.** One Cloud Scheduler alarm starts the Cloud Workflows workflow `sec-daily-refresh` at **4:00 AM Chicago, Tue–Sat**. It replaces Ruby's four separate clock-time jobs, which are **paused** (not deleted). Scheduled runs have succeeded every morning since Tue 2026-11-24. **Since 2026-12-01 it also runs Ruby's 8-K summary job** (`summarize-8k`) before the dashboard extract.

## 1. What it does

Before, the live chain ran as four separate jobs at fixed times (4:00, 4:30, 4:50, 5:20 AM). Each started at its time even if the one before was late or had failed, and two Spark jobs could collide (only one fits our CPU quota). The dashboard extract was run by hand.

Now one workflow runs the whole chain **in order**:

```
4:00 AM alarm (sec-daily-refresh-4am)
   │
   ▼
1. bronze_live.py                    (Ruby)  live filings → Bronze
2. silver_live.py                    (Ruby)  live Silver tables
3. silver_recent_filing.py           (Ruby)  recent filings list (8-K, 10-K, 10-Q)
4. silver_recent_filing_enriched.py  (Ruby)  industry + event labels
5. summarize-8k (Cloud Run job)      (Ruby)  short Claude summaries of new 8-Ks (non-fatal)
6. serving_01_app_extract.py --write (Misa)  dashboard files (includes the summaries)
   │
   ▼
run log → gs://sec-fin-lakehouse-g5-lake/orchestration/daily_runs/<run_id>.json
```

Rules built in:
- A job starts only after the previous one **SUCCEEDED** (its own checks passed).
- Before each job it waits until **no other Spark batch is running** (one at a time, every 5 min, gives up after 2 hours).
- **90-second pause** after each job, so the previous job's machines can shut down.
- If a job is refused for **CPU quota**, it waits 2 minutes and **retries** (up to 3 times).
- Any failure **stops the chain** and writes a FAILED run log; success writes a SUCCEEDED run log.
- **Exception: `summarize-8k` is non-fatal.** It is a Cloud Run job (plain Python, not Spark), so it doesn't wait for the Spark slot. The workflow starts it, **waits until it finishes** (up to 70 min; the job itself stops at 60 min), and records `SUCCEEDED` or `FAILED (non-fatal, chain continued)` in the run log. If it fails, `serving_01` still runs and the dashboard just has no new summaries that day. Its settings (`--apply --max-new 400`, 60-min limit) are saved on the Cloud Run job, not in the workflow.
- Spark settings are the same as `code/submit_batch.sh` (us-central1, runtime 2.3, Delta 3.2.1 jars, service account `sec-fin-spark`).
- It never deletes anything and writes nothing under `lakehouse/` itself; only the teammates' scripts write their own tables.

**Not in the daily chain, on purpose:** the live poller (Cloud Run, every 10 min, no Spark), and Gain's Silver Enriched plus Misa's Gold and Platinum. Those are versioned builds from FSDS that only change when a new quarter is published.

## 2. Current schedule (Cloud Scheduler, us-central1)

| Job | State | Schedule (America/Chicago) |
|---|---|---|
| `sec-daily-refresh-4am` | **ENABLED** | 4:00 AM Tue–Sat → starts `sec-daily-refresh` |
| `live-poller-every-10min` | **ENABLED** (Ruby's, unchanged) | every 10 min, 5 AM–9 PM, Mon–Fri |
| `live-bronze-daily` | PAUSED | was 4:00 AM Tue–Sat |
| `live-silver-daily` | PAUSED | was 4:30 AM Tue–Sat |
| `live-recent-filing-daily` | PAUSED | was 4:50 AM Tue–Sat |
| `live-recent-filing-enriched-daily` | PAUSED | was 5:20 AM Tue–Sat |

## 3. How it was tested

| Date (UTC) | Run | Result |
|---|---|---|
| 2026-11-22 00:27 | Safe test, check-only (test copy `sec-daily-refresh-test`) | **FAILED, usefully**: bronze_live ✓, silver_live ✓, then silver_recent_filing was refused for CPU quota ("requested 12, available 4") because the previous job's machines were still shutting down. The chain stopped safely. |
| 2026-11-22 00:41 | Safe test, check-only, after adding the cool-down and quota retry | **SUCCEEDED**: 4 jobs in order, no retries needed (enriched skipped: no check-only mode then) |
| 2026-11-23 02:33 | **Real run**, started by the alarm ("run now") | **SUCCEEDED**: all 5 jobs, about 30 minutes. Also proved the alarm can start the workflow |
| 2026-11-24 to 2026-11-27, 4:00 AM Chicago | **Scheduled runs** (Tue, Wed, Thu, Fri) | **All 4 SUCCEEDED**: all 5 jobs each time, 31 to 32 minutes, no manual steps |
| 2026-12-01 06:01 | Test copy, **only `summarize-8k`** (all Spark steps skipped) | **Run SUCCEEDED, step FAILED (non-fatal)**: the workflow started the job but could not wait for it (`run.operations.get` denied). Proved the non-fatal handling works. Fixed by Ruby adding Cloud Run Viewer. |
| 2026-12-01 17:55 | Same test, after the fix | **SUCCEEDED**: `summarize-8k` SUCCEEDED; the workflow waited the whole ~14 minutes. Deployed to the live workflow at 18:12 UTC. |

**Check-only** = each script only re-runs its own checks on the existing tables and writes nothing. Ruby added `--check-only` to the enriched job on 2026-11-22, so safe tests cover all five Spark steps. `summarize-8k` is left out of safe tests because it calls Claude and writes the summary table.

## 4. How to use it (Cloud Shell)

```bash
gcloud config set project sec-fin-lakehouse-g5

# Did this morning's run work?
gcloud workflows executions list sec-daily-refresh --location=us-central1 --limit=3
gcloud storage cat $(gcloud storage ls gs://sec-fin-lakehouse-g5-lake/orchestration/daily_runs/ | tail -1)

# Why did a job fail? (batch id from the run log or the error message)
gcloud dataproc batches describe <BATCH_ID> --region=us-central1 --format="value(state,stateMessage)"
bash code/get_batch_output.sh <BATCH_ID> "^TABLE|^RESULT"

# Run it now by hand (real run; avoid 4:00–5:30 AM Tue–Sat)
gcloud workflows execute sec-daily-refresh --location=us-central1

# Safe test: checks only, writes nothing but the run log
gcloud workflows execute sec-daily-refresh --location=us-central1 --data='{"check_only": true}'

# Leave a step out of one run
gcloud workflows execute sec-daily-refresh --location=us-central1 --data='{"skip": ["serving_01_app_extract.py"]}'

# Everything except the 8-K summaries
gcloud workflows execute sec-daily-refresh --location=us-central1 --data='{"skip": ["summarize-8k"]}'

# After editing the workflow file
gcloud workflows deploy sec-daily-refresh --location=us-central1 \
  --source=orchestration/daily_refresh.workflow.yaml \
  --service-account=sec-fin-spark@sec-fin-lakehouse-g5.iam.gserviceaccount.com
```

**If a teammate changes a script:** upload it to `gs://sec-fin-lakehouse-g5-lake/code/` (`submit_batch.sh` does this), because the workflow runs the bucket copy, not the GitHub copy.

## 5. How to go back to the old schedule

```bash
gcloud scheduler jobs pause  sec-daily-refresh-4am --location=us-central1
gcloud scheduler jobs resume live-bronze-daily --location=us-central1
gcloud scheduler jobs resume live-silver-daily --location=us-central1
gcloud scheduler jobs resume live-recent-filing-daily --location=us-central1
gcloud scheduler jobs resume live-recent-filing-enriched-daily --location=us-central1
```

## 6. Setup and permissions (already done)

| What | Who | Why |
|---|---|---|
| Workflows API enabled | Ruby | to deploy workflows |
| Ellena: Workflows Editor, Dataproc Editor, Service Account User on `sec-fin-spark`, Cloud Scheduler Admin | Ruby | to deploy, test and schedule |
| `sec-fin-spark`: Dataproc Editor, Service Account User on itself | Ruby | the workflow runs as `sec-fin-spark` and starts Spark batches as it |
| `sec-fin-spark`: Workflows Invoker | Ruby | so the alarm can start the workflow (without it the alarm got PERMISSION_DENIED, code 7) |
| `sec-fin-spark`: Cloud Run Jobs Executor (`roles/run.jobsExecutor`) on the `summarize-8k` job | Ruby | so the workflow can start the 8-K summary job |
| `sec-fin-spark`: Cloud Run Viewer (`roles/run.viewer`) on the project, read-only | Ruby | so the workflow can check on the job and wait for it to finish (`run.operations.get`) |

The workflow writes its run log with `sec-fin-spark`, which already has object admin on the bucket.

## 7. Files

| File | What |
|---|---|
| `orchestration/daily_refresh.workflow.yaml` | **The live workflow** (plain-words summary at the bottom) |
| `README_ORCHESTRATION.md` | This file |

Not in the repo yet: a draft workflow for new FSDS / Notes / EDGAR bulk files (`bronze_pipeline.workflow.yaml`, not deployed). Ellena has it if the team wants it later.

## 8. Open items

- **Daily check:** the dashboard (Cloud Run `sec-dashboard`) reads the extract this workflow writes, so check the run list if the dashboard looks stale.
- **First morning run with the 8-K summaries:** Wed 2026-12-02. Check after about 4:45 AM Chicago that `summarize-8k` shows `SUCCEEDED` in the run log.
- **Quarterly chain:** a new FSDS quarter → Bronze → Silver Enriched v2 → Gold v2 → Platinum v2. Those scripts never overwrite a version, so automating it needs a versioning plan with Gain and Misa.
- **Test copy:** `sec-daily-refresh-test` can be deleted later, or kept for safe tests.
- **GitHub Actions:** done (PR #7). Every pull request runs the unit tests and `orchestration/check_workflow.py` on this workflow file.
- **Cost:** about 30 minutes of Dataproc Serverless per weekday (the same jobs that ran before, plus the dashboard extract), plus the 8-K summary job (about 10 to 15 minutes of Cloud Run and up to 400 Claude calls on Ruby's key). The whole morning run takes about 45 minutes.
