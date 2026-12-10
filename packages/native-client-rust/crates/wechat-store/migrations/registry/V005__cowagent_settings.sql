BEGIN;
-- Endpoint, allowlist and switch are hub policy and never enter an official profile.
-- The API key is stored sealed by the store vault, never as plaintext.
ALTER TABLE account_settings ADD COLUMN cowagent_enabled INTEGER NOT NULL DEFAULT 0 CHECK(cowagent_enabled IN (0,1));
ALTER TABLE account_settings ADD COLUMN cowagent_endpoint TEXT NOT NULL DEFAULT '';
ALTER TABLE account_settings ADD COLUMN cowagent_allowlist TEXT NOT NULL DEFAULT '';
ALTER TABLE account_settings ADD COLUMN cowagent_api_key BLOB;
PRAGMA user_version=5;
COMMIT;
