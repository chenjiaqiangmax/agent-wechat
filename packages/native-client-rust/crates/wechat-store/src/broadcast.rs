//! Scheduled group messages: each task owns its schedule, text, attachment and
//! target list, so two tasks never share a setting.
//!
//! An attachment is staged once while the task is edited and stored as its
//! upload id. A run the next morning reuses that upload for every group instead
//! of staging the same bytes again per group.
use super::*;
use rusqlite::{params, OptionalExtension};

/// How late a task may still run. A hub that starts after a missed slot finds
/// the task older than this and skips it rather than sending stale messages.
pub const BROADCAST_LATE_SECONDS: i64 = 120;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BroadcastAttachment {
    pub kind: String,
    pub source_id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BroadcastTargetResult {
    pub thread_id: String,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BroadcastResult {
    /// When the run finished, in unix seconds.
    pub at: i64,
    /// The slot this run belonged to, in unix seconds.
    pub scheduled_at: i64,
    pub results: Vec<BroadcastTargetResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BroadcastTask {
    pub id: String,
    pub enabled: bool,
    /// `daily` or `weekly`.
    pub schedule_kind: String,
    /// `HH:MM` local time.
    pub time_of_day: String,
    /// ISO weekdays (1=Monday .. 7=Sunday); empty for daily tasks.
    pub weekdays: String,
    pub text: String,
    pub attachment: Option<BroadcastAttachment>,
    pub targets: Vec<String>,
    pub created_at: String,
    pub updated_at: String,
    pub last_run_at: Option<i64>,
    pub next_run_at: Option<i64>,
    pub last_result: Option<BroadcastResult>,
}

/// The current time as the RFC 3339 stamp stored on a task.
pub fn timestamp() -> String {
    chrono::Utc::now().to_rfc3339()
}

/// A task ready to save: a fresh id and timestamps, with the first slot set.
pub fn prepare_new_task(mut task: BroadcastTask, now: i64) -> BroadcastTask {
    let stamp = timestamp();
    task.id = uuid::Uuid::new_v4().to_string();
    task.created_at = stamp.clone();
    task.updated_at = stamp;
    task.last_run_at = None;
    task.last_result = None;
    task.next_run_at = Some(first_run(&task, now));
    task
}

impl Store {
    pub fn broadcast_tasks(&self, account: &str) -> Result<Vec<BroadcastTask>> {
        self.control(account, |db| {
            let mut q = db.prepare(
                "SELECT id,enabled,schedule_kind,time_of_day,weekdays,text,attachment,targets,\
                 created_at,updated_at,last_run_at,next_run_at,last_result \
                 FROM broadcast_tasks ORDER BY created_at,id",
            )?;
            let rows = q.query_map([], broadcast_row)?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        })
    }

    pub fn broadcast_task(&self, account: &str, id: &str) -> Result<Option<BroadcastTask>> {
        self.control(account, |db| {
            Ok(db
                .query_row(
                    "SELECT id,enabled,schedule_kind,time_of_day,weekdays,text,attachment,targets,\
                     created_at,updated_at,last_run_at,next_run_at,last_result \
                     FROM broadcast_tasks WHERE id=?1",
                    [id],
                    broadcast_row,
                )
                .optional()?)
        })
    }

    pub fn save_broadcast_task(&self, account: &str, task: &BroadcastTask) -> Result<()> {
        validate_broadcast_task(task)?;
        let attachment = task
            .attachment
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        let result = task
            .last_result
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        self.control(account, |db| {
            db.execute(
                "INSERT INTO broadcast_tasks(\
                   id,enabled,schedule_kind,time_of_day,weekdays,text,attachment,targets,\
                   created_at,updated_at,last_run_at,next_run_at,last_result) \
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13) \
                 ON CONFLICT(id) DO UPDATE SET \
                   enabled=excluded.enabled,schedule_kind=excluded.schedule_kind,\
                   time_of_day=excluded.time_of_day,weekdays=excluded.weekdays,\
                   text=excluded.text,attachment=excluded.attachment,\
                   targets=excluded.targets,updated_at=excluded.updated_at,\
                   last_run_at=excluded.last_run_at,next_run_at=excluded.next_run_at,\
                   last_result=excluded.last_result",
                params![
                    task.id,
                    task.enabled as i64,
                    task.schedule_kind,
                    task.time_of_day,
                    task.weekdays,
                    task.text,
                    attachment,
                    serde_json::to_string(&task.targets)?,
                    task.created_at,
                    task.updated_at,
                    task.last_run_at,
                    task.next_run_at,
                    result,
                ],
            )?;
            Ok(())
        })
    }

    pub fn remove_broadcast_task(&self, account: &str, id: &str) -> Result<bool> {
        self.control(account, |db| {
            Ok(db.execute("DELETE FROM broadcast_tasks WHERE id=?1", [id])? == 1)
        })
    }

    /// Enabled tasks whose slot has arrived and is still fresh. A task older
    /// than [`BROADCAST_LATE_SECONDS`] is not returned: its slot is missed.
    pub fn due_broadcast_tasks(&self, account: &str, now: i64) -> Result<Vec<BroadcastTask>> {
        self.control(account, |db| {
            let mut q = db.prepare(
                "SELECT id,enabled,schedule_kind,time_of_day,weekdays,text,attachment,targets,\
                 created_at,updated_at,last_run_at,next_run_at,last_result \
                 FROM broadcast_tasks \
                 WHERE enabled=1 AND next_run_at IS NOT NULL AND next_run_at<=?1 AND next_run_at>=?2 \
                 ORDER BY next_run_at,id LIMIT 32",
            )?;
            let rows = q.query_map(
                params![now, now - BROADCAST_LATE_SECONDS],
                broadcast_row,
            )?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        })
    }
}

fn broadcast_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<BroadcastTask> {
    let attachment: Option<String> = r.get(6)?;
    let targets: String = r.get(7)?;
    let last_result: Option<String> = r.get(12)?;
    Ok(BroadcastTask {
        id: r.get(0)?,
        enabled: r.get::<_, i64>(1)? == 1,
        schedule_kind: r.get(2)?,
        time_of_day: r.get(3)?,
        weekdays: r.get(4)?,
        text: r.get(5)?,
        attachment: attachment.and_then(|v| serde_json::from_str(&v).ok()),
        targets: serde_json::from_str(&targets).unwrap_or_default(),
        created_at: r.get(8)?,
        updated_at: r.get(9)?,
        last_run_at: r.get(10)?,
        next_run_at: r.get(11)?,
        last_result: last_result.and_then(|v| serde_json::from_str(&v).ok()),
    })
}

fn validate_broadcast_task(task: &BroadcastTask) -> Result<()> {
    anyhow::ensure!(!task.id.is_empty() && task.id.len() <= 200, "invalid_broadcast_id");
    anyhow::ensure!(
        matches!(task.schedule_kind.as_str(), "daily" | "weekly"),
        "invalid_broadcast_schedule"
    );
    let (hour, minute) = parse_time_of_day(&task.time_of_day)?;
    let _ = (hour, minute);
    anyhow::ensure!(!task.targets.is_empty(), "broadcast_needs_targets");
    anyhow::ensure!(task.targets.len() <= 200, "too_many_broadcast_targets");
    anyhow::ensure!(
        task.targets.iter().all(|t| t.ends_with("@chatroom")),
        "broadcast_targets_must_be_groups"
    );
    anyhow::ensure!(
        !task.text.trim().is_empty() || task.attachment.is_some(),
        "broadcast_needs_content"
    );
    if task.schedule_kind == "weekly" {
        let days = parse_weekdays(&task.weekdays)?;
        anyhow::ensure!(!days.is_empty(), "invalid_broadcast_weekdays");
    }
    Ok(())
}

/// `HH:MM` in 24-hour local time.
pub fn parse_time_of_day(value: &str) -> Result<(u32, u32)> {
    let (h, m) = value
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("invalid_broadcast_time"))?;
    anyhow::ensure!(h.len() == 2 && m.len() == 2, "invalid_broadcast_time");
    let hour: u32 = h.parse().map_err(|_| anyhow::anyhow!("invalid_broadcast_time"))?;
    let minute: u32 = m.parse().map_err(|_| anyhow::anyhow!("invalid_broadcast_time"))?;
    anyhow::ensure!(hour < 24 && minute < 60, "invalid_broadcast_time");
    Ok((hour, minute))
}

/// ISO weekdays, 1=Monday .. 7=Sunday.
pub fn parse_weekdays(value: &str) -> Result<Vec<u32>> {
    let mut days: Vec<u32> = Vec::new();
    for part in value.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let day: u32 = part
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid_broadcast_weekdays"))?;
        anyhow::ensure!((1..=7).contains(&day), "invalid_broadcast_weekdays");
        if !days.contains(&day) {
            days.push(day);
        }
    }
    days.sort_unstable();
    Ok(days)
}


/// ISO weekday (1=Monday .. 7=Sunday) for a calendar weekday.
///
/// Shared by the worker that advances a schedule and the route that computes a
/// task's first slot, so both agree on what "Monday" means.
pub fn iso_weekday(day: chrono::Weekday) -> u32 {
    match day {
        chrono::Weekday::Mon => 1,
        chrono::Weekday::Tue => 2,
        chrono::Weekday::Wed => 3,
        chrono::Weekday::Thu => 4,
        chrono::Weekday::Fri => 5,
        chrono::Weekday::Sat => 6,
        chrono::Weekday::Sun => 7,
    }
}

/// The first slot for a task at or after `now`, in the account's local time.
///
/// A daily task whose time has not yet passed today runs today; a weekly task
/// takes the next day its weekday list allows.
pub fn first_run(task: &BroadcastTask, now: i64) -> i64 {
    use chrono::{Datelike, Duration as ChronoDuration, Local, TimeZone};
    let (hour, minute) = match parse_time_of_day(&task.time_of_day) {
        Ok(value) => value,
        Err(_) => return now + 86_400,
    };
    let today = match Local.timestamp_opt(now, 0).single() {
        Some(value) => value,
        None => return now + 86_400,
    };
    let at = |date: chrono::NaiveDate| {
        date.and_hms_opt(hour, minute, 0)
            .and_then(|naive| Local.from_local_datetime(&naive).earliest())
            .map(|value| value.timestamp())
    };
    if task.schedule_kind != "weekly" {
        return match at(today.date_naive()) {
            Some(slot) if slot > now => slot,
            // Today's slot has passed; the next one is tomorrow at this time.
            Some(_) => {
                let next = today.date_naive() + ChronoDuration::days(1);
                at(next).unwrap_or(now + 86_400)
            }
            None => now + 86_400,
        };
    }
    let days = parse_weekdays(&task.weekdays).unwrap_or_default();
    for step in 0..=7 {
        let date = today.date_naive() + ChronoDuration::days(step);
        if !days.contains(&iso_weekday(date.weekday())) {
            continue;
        }
        if let Some(slot) = at(date) {
            if slot > now {
                return slot;
            }
        }
    }
    now + 86_400
}

/// The next slot strictly after `scheduled_at`, in the account's local time.
pub fn next_run_after(task: &BroadcastTask, scheduled_at: i64) -> i64 {
    use chrono::{Datelike, Duration as ChronoDuration, Local, TimeZone};
    let (hour, minute) = match parse_time_of_day(&task.time_of_day) {
        Ok(value) => value,
        Err(_) => return scheduled_at + 86_400,
    };
    let start = match Local.timestamp_opt(scheduled_at, 0).single() {
        Some(value) => value,
        None => return scheduled_at + 86_400,
    };
    let at = |date: chrono::NaiveDate| {
        date.and_hms_opt(hour, minute, 0)
            .and_then(|naive| Local.from_local_datetime(&naive).earliest())
            .map(|value| value.timestamp())
    };
    if task.schedule_kind != "weekly" {
        let next = start.date_naive() + ChronoDuration::days(1);
        return at(next).unwrap_or(scheduled_at + 86_400);
    }
    let days = parse_weekdays(&task.weekdays).unwrap_or_default();
    for step in 1..=8 {
        let date = start.date_naive() + ChronoDuration::days(step);
        if days.contains(&iso_weekday(date.weekday())) {
            return at(date).unwrap_or(scheduled_at + 86_400);
        }
    }
    scheduled_at + 86_400
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task() -> BroadcastTask {
        BroadcastTask {
            id: "t1".into(),
            enabled: true,
            schedule_kind: "daily".into(),
            time_of_day: "09:30".into(),
            weekdays: String::new(),
            text: "hello".into(),
            attachment: None,
            targets: vec!["1@chatroom".into()],
            created_at: "2026-11-29T00:00:00Z".into(),
            updated_at: "2026-11-29T00:00:00Z".into(),
            last_run_at: None,
            next_run_at: Some(1_000),
            last_result: None,
        }
    }

    #[test]
    fn a_task_round_trips_with_its_attachment_and_targets() {
        let temp = tempfile::tempdir().unwrap();
        let store = Store::open(&temp.path().join("data")).unwrap();
        store.create_account("one").unwrap();
        let mut t = task();
        t.attachment = Some(BroadcastAttachment {
            kind: "image".into(),
            source_id: "src-1".into(),
            name: "a.png".into(),
            size: 12,
        });
        store.save_broadcast_task("one", &t).unwrap();
        // An update replaces every field rather than merging.
        t.text = "changed".into();
        t.targets = vec!["1@chatroom".into(), "2@chatroom".into()];
        store.save_broadcast_task("one", &t).unwrap();
        let read = store.broadcast_task("one", "t1").unwrap().unwrap();
        assert_eq!(read.text, "changed");
        assert_eq!(read.targets.len(), 2);
        assert_eq!(read.attachment.unwrap().source_id, "src-1");
    }

    #[test]
    fn only_enabled_tasks_inside_the_late_window_are_due() {
        let temp = tempfile::tempdir().unwrap();
        let store = Store::open(&temp.path().join("data")).unwrap();
        store.create_account("one").unwrap();
        // `late` is 200 s behind the slot, past the 120 s window; `edge` is
        // exactly 120 s behind and still runs.
        for (id, enabled, next) in [
            ("fresh", true, 1_000),
            ("edge", true, 880),
            ("late", true, 800),
            ("disabled", false, 1_000),
            ("future", true, 1_100),
        ] {
            let mut t = task();
            t.id = id.into();
            t.enabled = enabled;
            t.next_run_at = Some(next);
            // Distinct targets are irrelevant here; the same group is fine.
            store.save_broadcast_task("one", &t).unwrap();
        }
        let due = store.due_broadcast_tasks("one", 1_000).unwrap();
        let ids: Vec<&str> = due.iter().map(|t| t.id.as_str()).collect();
        assert_eq!(ids, vec!["edge", "fresh"]);
    }

    #[test]
    fn invalid_tasks_are_rejected_before_they_reach_the_database() {
        let temp = tempfile::tempdir().unwrap();
        let store = Store::open(&temp.path().join("data")).unwrap();
        store.create_account("one").unwrap();

        let mut t = task();
        t.schedule_kind = "hourly".into();
        assert!(store.save_broadcast_task("one", &t).is_err());

        let mut t = task();
        t.time_of_day = "24:00".into();
        assert!(store.save_broadcast_task("one", &t).is_err());

        let mut t = task();
        t.targets = vec!["not-a-group".into()];
        assert!(store.save_broadcast_task("one", &t).is_err());

        let mut t = task();
        t.targets.clear();
        assert!(store.save_broadcast_task("one", &t).is_err());

        let mut t = task();
        t.schedule_kind = "weekly".into();
        t.weekdays = "8".into();
        assert!(store.save_broadcast_task("one", &t).is_err());

        let mut t = task();
        t.text = "   ".into();
        assert!(store.save_broadcast_task("one", &t).is_err());
    }

#[test]
    fn a_daily_task_moves_to_the_next_day_at_the_same_time() {
        use chrono::{Local, TimeZone};
        let start = Local
            .with_ymd_and_hms(2026, 11, 29, 9, 30, 0)
            .single()
            .unwrap()
            .timestamp();
        let mut t = task();
        t.time_of_day = "09:30".into();
        assert_eq!(next_run_after(&t, start) - start, 86_400);
    }

    #[test]
    fn a_weekly_task_skips_to_its_next_selected_weekday() {
        use chrono::{Datelike, Local, TimeZone};
        // 2026-11-29 is a Sunday, so a Monday-only task is due the next day.
        let start = Local
            .with_ymd_and_hms(2026, 11, 29, 9, 30, 0)
            .single()
            .unwrap()
            .timestamp();
        let mut t = task();
        t.schedule_kind = "weekly".into();
        t.weekdays = "1".into();
        t.time_of_day = "09:30".into();
        let next = next_run_after(&t, start);
        let day = Local.timestamp_opt(next, 0).single().unwrap();
        assert_eq!(day.weekday(), chrono::Weekday::Mon);
        assert_eq!(next - start, 86_400);
    }

    #[test]
    fn a_first_run_skips_todays_passed_slot_and_lands_tomorrow() {
        use chrono::{Local, TimeZone, Timelike};
        let at = |h, m| {
            Local
                .with_ymd_and_hms(2026, 11, 29, h, m, 0)
                .single()
                .unwrap()
                .timestamp()
        };
        let mut t = task();
        t.time_of_day = "09:00".into();
        // Asked at 17:00, today's 09:00 has gone, so the slot is tomorrow.
        let next = first_run(&t, at(17, 0));
        let when = Local.timestamp_opt(next, 0).single().unwrap();
        assert_eq!(when.hour(), 9);
        assert_eq!(next - at(17, 0) > 0, true);
    }

    #[test]
    fn weekdays_are_parsed_sorted_and_deduplicated() {
        assert_eq!(parse_weekdays("5,1,3,1").unwrap(), vec![1, 3, 5]);
        assert!(parse_weekdays("0").is_err());
        assert!(parse_weekdays("x").is_err());
    }
}
