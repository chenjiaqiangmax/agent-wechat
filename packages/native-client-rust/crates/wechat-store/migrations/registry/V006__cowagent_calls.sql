BEGIN;
-- One row per CowAgent call, whether it answered a message or was a test from
-- the page. Kept in the registry so the log survives a daemon restart and is
-- readable without opening the account's own event log.
CREATE TABLE cowagent_calls(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id TEXT NOT NULL,
  created_at TEXT NOT NULL,
  source TEXT NOT NULL CHECK(source IN ('reply','test')),
  thread_id TEXT,
  message_id TEXT,
  endpoint TEXT NOT NULL,
  request_text TEXT NOT NULL,
  response_text TEXT,
  status TEXT NOT NULL CHECK(status IN ('ok','failed')),
  error TEXT,
  duration_ms INTEGER NOT NULL
);
CREATE INDEX cowagent_calls_account ON cowagent_calls(account_id, id DESC);
PRAGMA user_version=6;
COMMIT;
