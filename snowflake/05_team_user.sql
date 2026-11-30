-- A read-only Snowflake user for a teammate (Ellena asked 2026-11-28, to test Claude over MCP with her own token).
-- Run in Snowsight as ACCOUNTADMIN. Nobody types or emails a password: ALTER USER ... RESET PASSWORD returns a
-- one-time link where she sets her own password. Send her that link privately (it works once and expires). Then she
-- signs in and creates her own programmatic access token restricted to SEC_HEALTH_ANALYST
-- (profile > Settings > Authentication). Nothing here gives write access.
USE ROLE ACCOUNTADMIN;

CREATE USER IF NOT EXISTS ELLENA_KO
  LOGIN_NAME = 'ELLENA_KO'
  DISPLAY_NAME = 'Ellena Ko'
  DEFAULT_ROLE = SEC_HEALTH_ANALYST
  DEFAULT_WAREHOUSE = SEC_HEALTH_WH
  DEFAULT_NAMESPACE = SEC_HEALTH.MARTS
  COMMENT = 'Group 5 teammate: read-only (SEC_HEALTH_ANALYST) for Claude over MCP tests';

GRANT ROLE SEC_HEALTH_ANALYST TO USER ELLENA_KO;

-- One-time link for her to set her own password (copy it from the result and send it to her privately).
ALTER USER ELLENA_KO RESET PASSWORD;

-- Snowflake only accepts programmatic access tokens from a user covered by a network policy. Ellena's token showed
-- "Missing network policy" (2026-11-29; she used the 24-hour bypass), so her user gets one. It allows any IPv4
-- address because the Claude desktop app connects from wherever she is; the token itself stays restricted to the
-- read-only role. Applied to her user only, not the account, so nobody else's sign-in changes. Run 2026-11-30.
CREATE NETWORK POLICY IF NOT EXISTS SEC_HEALTH_PAT_POLICY ALLOWED_IP_LIST = ('0.0.0.0/0')
  COMMENT = 'Group 5: lets read-only teammates use programmatic access tokens for Claude over MCP';
ALTER USER ELLENA_KO SET NETWORK_POLICY = SEC_HEALTH_PAT_POLICY;

-- Checks
SHOW GRANTS TO USER ELLENA_KO;

-- Remove after the project: DROP USER ELLENA_KO;
