-- Scheduled group messages: one row per task, each carrying its own schedule,
-- text, attachment and target list so tasks never share a global setting.
--
-- An attachment is uploaded once when the task is edited and stored as the
-- upload's source id, so a run to many groups reuses one upload instead of
-- staging the same bytes again for every group.
--
-- next_run_at is stored as unix seconds. A task whose next_run_at is older
-- than the late window is skipped rather than sent late, so a hub that starts
-- after a missed slot never floods groups with stale messages.
CREATE TABLE broadcast_tasks(
    id TEXT PRIMARY KEY,
    enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
    schedule_kind TEXT NOT NULL CHECK(schedule_kind IN ('daily','weekly')),
    -- 'HH:MM' in the account's local time.
    time_of_day TEXT NOT NULL CHECK(length(time_of_day)=5),
    -- Comma-separated ISO weekdays (1=Monday .. 7=Sunday); empty for daily.
    weekdays TEXT NOT NULL DEFAULT '',
    text TEXT NOT NULL DEFAULT '',
    -- JSON {kind,sourceId,name,size} or NULL when the task sends text only.
    attachment TEXT,
    -- JSON array of thread ids.
    targets TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    last_run_at INTEGER,
    next_run_at INTEGER,
    -- JSON: {"at":unix,"scheduledAt":unix,"results":[{"threadId","ok","reason"}]}
    last_result TEXT
);
CREATE INDEX broadcast_tasks_due ON broadcast_tasks(enabled,next_run_at)
    WHERE enabled=1 AND next_run_at IS NOT NULL;
PRAGMA user_version=16;
