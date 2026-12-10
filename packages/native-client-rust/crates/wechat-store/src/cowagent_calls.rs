//! The CowAgent call log: one row per call, whether a message was answered or a
//! test was run from AgentWeChat's own configuration page.
//!
//! Every field a reader needs to decide "did this work, and if not why" is kept
//! verbatim: the request AgentWeChat sent, the response or the error it got, the
//! status and how long it took. Rows belong to one account and are never shared.
use super::*;

/// Which of the two callers started this call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CowagentCallSource {
    /// The worker answering a committed message.
    Reply,
    /// The test button on the configuration page.
    Test,
}

impl CowagentCallSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reply => "reply",
            Self::Test => "test",
        }
    }
    fn parse(value: &str) -> Result<Self> {
        match value {
            "reply" => Ok(Self::Reply),
            "test" => Ok(Self::Test),
            other => bail!("unknown_cowagent_call_source:{other}"),
        }
    }
}

/// Whether the call produced an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CowagentCallStatus {
    Ok,
    Failed,
}

impl CowagentCallStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Failed => "failed",
        }
    }
    fn parse(value: &str) -> Result<Self> {
        match value {
            "ok" => Ok(Self::Ok),
            "failed" => Ok(Self::Failed),
            other => bail!("unknown_cowagent_call_status:{other}"),
        }
    }
}

/// One finished call, as the log page shows it.
#[derive(Clone, Debug, Serialize, Deserialize, ts_rs::TS, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CowagentCallRecord {
    /// Monotonic per row; the page pages backwards with it.
    #[ts(type = "number")]
    pub id: i64,
    /// RFC 3339, the moment the call started.
    pub created_at: String,
    pub source: CowagentCallSource,
    /// The conversation the message came from, for a `reply` call.
    pub thread_id: Option<String>,
    /// The message being answered, for a `reply` call.
    pub message_id: Option<String>,
    /// Where the request went, so an old row still says that.
    pub endpoint: String,
    /// The prompt actually sent.
    pub request_text: String,
    /// The assistant text, when the service answered.
    pub response_text: Option<String>,
    pub status: CowagentCallStatus,
    /// Why it failed, in the daemon's own words.
    pub error: Option<String>,
    /// Wall-clock milliseconds for the whole call.
    #[ts(type = "number")]
    pub duration_ms: i64,
}

/// What to write when a call finishes.
#[derive(Clone, Debug)]
pub struct CowagentCallInput<'a> {
    pub account: &'a str,
    pub source: CowagentCallSource,
    pub thread_id: Option<&'a str>,
    pub message_id: Option<&'a str>,
    pub endpoint: &'a str,
    pub request_text: &'a str,
    pub response_text: Option<&'a str>,
    pub status: CowagentCallStatus,
    pub error: Option<&'a str>,
    pub duration_ms: i64,
}

/// How many calls one account keeps. The log is a diagnostic aid, not an
/// archive: without a bound, every answered message grows the registry forever.
const KEEP_PER_ACCOUNT: u32 = 5000;

/// The longest text one row keeps. A reply is already cut at the send boundary;
/// this only stops a misbehaving service from filling the registry.
const MAX_LOGGED_TEXT: usize = 64 * 1024;

fn bounded(text: &str) -> &str {
    match text.char_indices().nth(MAX_LOGGED_TEXT) {
        Some((at, _)) => &text[..at],
        None => text,
    }
}

/// One page of the log, newest first.
#[derive(Clone, Debug, Serialize, Deserialize, ts_rs::TS, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CowagentCallPage {
    pub items: Vec<CowagentCallRecord>,
    /// Pass back as `before` to get the next page; `None` is the end.
    #[ts(type = "number | null")]
    pub next_before: Option<i64>,
}

const CALL_COLUMNS: &str = "id,created_at,source,thread_id,message_id,endpoint,request_text,response_text,status,error,duration_ms";

/// The raw columns, before the two enums are decoded.
///
/// `query_map` only accepts a closure that fails with `rusqlite::Error`, so the
/// parsing that can fail with our own error runs after the rows are collected.
struct RawCall {
    id: i64,
    created_at: String,
    source: String,
    thread_id: Option<String>,
    message_id: Option<String>,
    endpoint: String,
    request_text: String,
    response_text: Option<String>,
    status: String,
    error: Option<String>,
    duration_ms: i64,
}

fn read_call(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawCall> {
    Ok(RawCall {
        id: row.get(0)?,
        created_at: row.get(1)?,
        source: row.get(2)?,
        thread_id: row.get(3)?,
        message_id: row.get(4)?,
        endpoint: row.get(5)?,
        request_text: row.get(6)?,
        response_text: row.get(7)?,
        status: row.get(8)?,
        error: row.get(9)?,
        duration_ms: row.get(10)?,
    })
}

impl RawCall {
    fn decode(self) -> Result<CowagentCallRecord> {
        Ok(CowagentCallRecord {
            id: self.id,
            created_at: self.created_at,
            source: CowagentCallSource::parse(&self.source)?,
            thread_id: self.thread_id,
            message_id: self.message_id,
            endpoint: self.endpoint,
            request_text: self.request_text,
            response_text: self.response_text,
            status: CowagentCallStatus::parse(&self.status)?,
            error: self.error,
            duration_ms: self.duration_ms,
        })
    }
}

impl Store {
    /// Append one finished call.
    ///
    /// The log is evidence, not a control path: a failure to write it must not
    /// change whether a message was answered, so callers report the error and
    /// carry on.
    pub fn append_cowagent_call(&self, call: &CowagentCallInput<'_>) -> Result<i64> {
        let mut db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("registry lock poisoned"))?;
        let tx = db.transaction()?;
        tx.execute(
            "INSERT INTO cowagent_calls(account_id,created_at,source,thread_id,message_id,endpoint,request_text,response_text,status,error,duration_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            rusqlite::params![
                call.account,
                chrono::Utc::now().to_rfc3339(),
                call.source.as_str(),
                call.thread_id,
                call.message_id,
                bounded(call.endpoint),
                bounded(call.request_text),
                call.response_text.map(bounded),
                call.status.as_str(),
                call.error.map(bounded),
                call.duration_ms,
            ],
        )?;
        let id = tx.last_insert_rowid();
        // Trimming here rather than on a timer keeps the bound true without a
        // background task, and stays inside the same transaction as the insert.
        tx.execute(
            "DELETE FROM cowagent_calls WHERE account_id=?1 AND id NOT IN (SELECT id FROM cowagent_calls WHERE account_id=?1 ORDER BY id DESC LIMIT ?2)",
            rusqlite::params![call.account, KEEP_PER_ACCOUNT as i64],
        )?;
        tx.commit()?;
        Ok(id)
    }

    /// One page of this account's calls, newest first.
    ///
    /// `before` is the `id` of the oldest row the caller already has, so a page
    /// never shifts under a reader while new calls are being appended.
    pub fn cowagent_calls(
        &self,
        account: &str,
        before: Option<i64>,
        limit: u32,
    ) -> Result<CowagentCallPage> {
        let limit = limit.clamp(1, 200) as i64;
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("registry lock poisoned"))?;
        // One extra row answers "is there another page" without a second query.
        let sql = format!(
            "SELECT {CALL_COLUMNS} FROM cowagent_calls WHERE account_id=?1 AND id<?2 ORDER BY id DESC LIMIT ?3"
        );
        let mut q = db.prepare(&sql)?;
        let rows = q.query_map(
            rusqlite::params![account, before.unwrap_or(i64::MAX), limit + 1],
            read_call,
        )?;
        let mut items = rows
            .collect::<rusqlite::Result<Vec<_>>>()?
            .into_iter()
            .map(RawCall::decode)
            .collect::<Result<Vec<_>>>()?;
        let next_before = if items.len() as i64 > limit {
            items.truncate(limit as usize);
            items.last().map(|row| row.id)
        } else {
            None
        };
        Ok(CowagentCallPage { items, next_before })
    }

}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(store: &Store, account: &str, ok: bool) -> i64 {
        store
            .append_cowagent_call(&CowagentCallInput {
                account,
                source: CowagentCallSource::Reply,
                thread_id: Some("wxid_alice"),
                message_id: Some("msg_1"),
                endpoint: "http://127.0.0.1:9876",
                request_text: "你好",
                response_text: ok.then_some("在"),
                status: if ok {
                    CowagentCallStatus::Ok
                } else {
                    CowagentCallStatus::Failed
                },
                error: (!ok).then_some("cowagent_timeout"),
                duration_ms: 7,
            })
            .unwrap()
    }

    /// Paging is by row id, so a call arriving between two requests neither
    /// shifts nor duplicates a page, and one account never sees another's log.
    #[test]
    fn calls_page_by_id_and_stay_within_one_account() {
        let temporary = tempfile::tempdir().unwrap();
        let store = Store::open(&temporary.path().join("data")).unwrap();
        store.create_account("one").unwrap();
        store.create_account("two").unwrap();
        // Oldest first: the failed call is the one a page-2 reader must still get.
        let failed_id = write(&store, "one", false);
        write(&store, "one", true);
        write(&store, "one", true);
        write(&store, "two", true);

        // Newest first, and only this account's rows.
        let first = store.cowagent_calls("one", None, 2).unwrap();
        assert_eq!(first.items.len(), 2);
        assert!(first.items.iter().all(|row| row.status == CowagentCallStatus::Ok));
        let oldest = first.items.last().unwrap().id;

        // A call arriving between the two requests must not shift page two.
        write(&store, "one", true);
        let second = store.cowagent_calls("one", Some(oldest), 2).unwrap();
        assert_eq!(second.items.len(), 1);
        assert_eq!(second.items[0].id, failed_id);
        assert_eq!(second.items[0].status, CowagentCallStatus::Failed);
        assert_eq!(second.items[0].error.as_deref(), Some("cowagent_timeout"));
        assert_eq!(second.items[0].response_text, None);
        assert_eq!(second.items[0].duration_ms, 7);
        assert_eq!(second.next_before, None, "that was the oldest row");

        // No row is served twice across the two pages.
        let seen: Vec<i64> = first
            .items
            .iter()
            .chain(second.items.iter())
            .map(|row| row.id)
            .collect();
        let unique: std::collections::BTreeSet<i64> = seen.iter().copied().collect();
        assert_eq!(seen.len(), unique.len());

        // The other account sees only its own call.
        let other = store.cowagent_calls("two", None, 50).unwrap();
        assert_eq!(other.items.len(), 1);
        assert!(other.items[0].id != failed_id);
    }
}
