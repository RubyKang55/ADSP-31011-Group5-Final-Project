-- Read-only Snowflake service user for the HOSTED dashboard's "Ask a question" page (Misa, 2026-12-05).
-- Why: on Cloud Run the page showed "Not connected" because the app had no Snowflake token (Ellena, 2026-12-04), so the
-- professor and TA could not try it. A personal token must not be used for this, so this is a separate SERVICE user.
-- Safety:
--   * TYPE = SERVICE: no password and no Snowsight login; it can only use its programmatic access token (PAT).
--   * Its only role is SEC_HEALTH_ANALYST (read-only: the marts and the semantic view, not the raw LAKE tables), and the
--     token is restricted to that role, so the page can never change data.
--   * Snowflake only accepts a PAT from a user with a network policy; SEC_HEALTH_PAT_POLICY (05_team_user.sql) is reused.
--     Cloud Run has no fixed outbound IP, so the policy allows all IPs, as for Ellena's user.
-- Who does what:
--   1. Misa (ACCOUNTADMIN): run section A below.
--   2. Misa: run section B HERSELF. The token is shown only once. Never paste it into email, chat or a file in the repo.
--      Put it straight into Secret Manager with the command in section C (same terminal, nothing saved on disk).
--   3. Ruby (Owner): let the dashboard's service account read the secret, and redeploy with the secret
--      (deploy_dashboard.sh) - see section C.
-- Ruby's plan: email of 2026-12-04, 5:14 PM.
-- STATUS: section A run 2026-12-05 (see the result lines). Sections B and C: to do (B and the secret by Misa, the
-- access grant and redeploy by Ruby).

-- ---- A. The user (no token yet)
USE ROLE ACCOUNTADMIN;
CREATE USER IF NOT EXISTS SEC_HEALTH_DASHBOARD
  TYPE = SERVICE
  DEFAULT_ROLE = SEC_HEALTH_ANALYST
  DEFAULT_WAREHOUSE = SEC_HEALTH_WH
  COMMENT = 'Group 5: read-only service user for the hosted dashboard Ask page (Cloud Run). No password; one PAT restricted to SEC_HEALTH_ANALYST.';
GRANT ROLE SEC_HEALTH_ANALYST TO USER SEC_HEALTH_DASHBOARD;
ALTER USER SEC_HEALTH_DASHBOARD SET NETWORK_POLICY = SEC_HEALTH_PAT_POLICY;
SHOW GRANTS TO USER SEC_HEALTH_DASHBOARD;
DESCRIBE USER SEC_HEALTH_DASHBOARD;
-- Result (2026-12-05): user created; type SERVICE, has_password false, default role SEC_HEALTH_ANALYST, default
--   warehouse SEC_HEALTH_WH; its only grant is USAGE on role SEC_HEALTH_ANALYST; network policy SEC_HEALTH_PAT_POLICY set.

-- ---- B. The token (Misa runs this herself; copy the token from the result once, straight into section C)
-- ALTER USER SEC_HEALTH_DASHBOARD ADD PROGRAMMATIC ACCESS TOKEN DASHBOARD_ASK_PAGE
--   ROLE_RESTRICTION = 'SEC_HEALTH_ANALYST'
--   DAYS_TO_EXPIRY = 30
--   COMMENT = 'Hosted dashboard Ask page; stored only in Secret Manager sec-dashboard-snowflake-pat';
-- To revoke it later:  ALTER USER SEC_HEALTH_DASHBOARD REMOVE PROGRAMMATIC ACCESS TOKEN DASHBOARD_ASK_PAGE;

-- ---- C. Google Cloud side (PowerShell). The token goes from your clipboard into Secret Manager and is never shown:
-- Misa (creates the secret in us-central1 only; the organization blocks global secrets):
--   Get-Clipboard | gcloud secrets create sec-dashboard-snowflake-pat --project=sec-fin-lakehouse-g5 `
--     --replication-policy=user-managed --locations=us-central1 --data-file=-
--   Set-Clipboard -Value ' '      # then clear the clipboard
-- Ruby (Owner):
--   gcloud secrets add-iam-policy-binding sec-dashboard-snowflake-pat --project=sec-fin-lakehouse-g5 `
--     --member=serviceAccount:sec-dashboard@sec-fin-lakehouse-g5.iam.gserviceaccount.com --role=roles/secretmanager.secretAccessor
--   then redeploy with:  --set-secrets=SNOWFLAKE_PAT=sec-dashboard-snowflake-pat:latest
--                        --set-env-vars=SNOWFLAKE_ACCOUNT_URL=https://JAVQZEO-GF06439.snowflakecomputing.com
-- (app/cortex.py reads SNOWFLAKE_ACCOUNT_URL and SNOWFLAKE_PAT from the environment when there is no secrets file.)
