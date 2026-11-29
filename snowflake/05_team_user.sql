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

-- Snowflake only issues programmatic access tokens to a user covered by a network policy (unless an authentication
-- policy says otherwise). If her token request is refused for that reason, an admin adds a policy for her user, e.g.
-- allowing all IPv4 addresses for the class project:
--   CREATE NETWORK POLICY IF NOT EXISTS SEC_HEALTH_PAT_POLICY ALLOWED_IP_LIST = ('0.0.0.0/0');
--   ALTER USER ELLENA_KO SET NETWORK_POLICY = SEC_HEALTH_PAT_POLICY;

-- Checks
SHOW GRANTS TO USER ELLENA_KO;

-- Remove after the project: DROP USER ELLENA_KO;
