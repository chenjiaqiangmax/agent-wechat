//! Answering permitted conversations through an OpenAI-compatible endpoint.
//!
//! The worker reads the account's own event log instead of hooking into the
//! projection path: it consumes `message.committed` events with a consumer
//! cursor of its own, so nothing here can slow down or fail a message being
//! written. A message that arrives while the endpoint is slow, dead or broken
//! is already stored; only this worker's reply is lost, and the failure is
//! recorded as an event an operator can read.
//!
//! Everything a conversation needs — endpoint, key, allowlist, switch — is read
//! from that account's registry row on every pass, so a change on the page
//! applies to the next message without restarting the daemon.
use crate::Core;
use anyhow::{Context, Result};
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use wechat_store::{
    CowagentCallInput, CowagentCallSource, CowagentCallStatus, CowagentSettings,
};

/// How often a quiet account checks for newly committed messages.
///
/// One indexed query per pass on an account's control database, so the cost of
/// an idle account is a pair of cheap reads every couple of seconds.
const COWAGENT_TICK: Duration = Duration::from_secs(2);
/// How long a reply may take before it is abandoned.
///
/// CowAgent answers an ordinary turn in about two seconds, but a turn that calls
/// tools is far slower. The cap keeps one wedged request from holding the cursor
/// forever; the message it was answering stays unanswered and is logged.
const COWAGENT_TIMEOUT: Duration = Duration::from_secs(120);
/// How long a row read may keep retrying while the profile is being rewritten.
/// The profile is copied for each read, and WeChat writes to it continuously, so
/// a copy that lands mid-write fails with `SourceChanged`. That is momentary:
/// reading again a moment later succeeds. Waiting up to this long is what keeps
/// a message that happened to arrive during a write from being lost for good.
const COWAGENT_READ_RETRY: Duration = Duration::from_secs(30);
/// Gap between two attempts at that read.
const COWAGENT_READ_RETRY_GAP: Duration = Duration::from_millis(250);

/// Whether a read failed because the profile was rewritten underneath it.
///
/// Only that one cause is worth another attempt: a missing key, an unsupported
/// schema or a malformed id would fail identically however many times it is
/// tried, and retrying those would only delay the report.
fn is_profile_race(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<wechat_profile::ProfileError>(),
        Some(wechat_profile::ProfileError::SourceChanged)
    )
}

/// Run `read`, retrying only while it fails for a momentary reason.
///
/// The wait is blocking because the callers are synchronous; the budget bounds
/// how long one message may hold the worker, and any error that is not a race
/// is returned on the first attempt instead of being retried pointlessly.
fn with_profile_retry<T>(
    budget: Duration,
    gap: Duration,
    mut read: impl FnMut() -> Result<T>,
) -> Result<T> {
    let started = std::time::Instant::now();
    loop {
        match read() {
            Ok(value) => return Ok(value),
            Err(error) if is_profile_race(&error) && started.elapsed() < budget => {
                std::thread::sleep(gap);
            }
            Err(error) => return Err(error),
        }
    }
}
/// WeChat rejects an oversized text message. Cutting at the limit is better than
/// dropping the answer or failing the send.
const MAX_REPLY_BYTES: usize = 32 * 1024;
/// The consumer id this worker keeps its cursor under.
const CONSUMER: &str = "cowagent";
/// The purpose an account's key is sealed under. It binds the ciphertext to this
/// account and this use, so a protected record cannot be replayed as another.
const KEY_PURPOSE: &str = "cowagent-api-key:";
/// Messages read from the event log per pass.
const BATCH: usize = 100;

impl Core {
    pub(crate) fn start_cowagent_worker(self: &Arc<Self>, account: &str) {
        let core = self.clone();
        let account = account.to_owned();
        tokio::spawn(async move {
            loop {
                if core.stopping.load(Ordering::SeqCst) || core.store.account(&account).is_err() {
                    break;
                }
                if let Err(error) = core.cowagent_pass(&account).await {
                    // A pass-level failure is a store or profile problem. Record
                    // it once and keep looping; the next pass tries again.
                    let _ = core.store.append_event(
                        &account,
                        "cowagent.error",
                        &json!({"stage":"pass","reason":cowagent_reason(&error)}),
                    );
                }
                tokio::time::sleep(COWAGENT_TICK).await;
            }
        });
    }

    /// One pass over the account's committed messages.
    ///
    /// The cursor moves past every event it looks at, answered or not: a peer
    /// outside the allowlist is decided once, and a failed request is reported
    /// rather than retried in a tight loop.
    async fn cowagent_pass(self: &Arc<Self>, account: &str) -> Result<()> {
        let settings = self.store.cowagent_settings(account)?;
        let mut cursor = self.cowagent_cursor(account)?;
        let boundary: i64 = self.store.event_boundary(account)?.parse().unwrap_or(0);
        loop {
            let events = match self.store.events(account, cursor, BATCH) {
                Ok(events) => events,
                // Retention dropped the events this cursor was waiting on. Jump
                // to the tail rather than replay messages that arrived while the
                // daemon was stopped; those are visible to the operator anyway.
                Err(error) if error.to_string().contains("event_cursor_expired") => {
                    self.store.acknowledge(account, CONSUMER, boundary)?;
                    let _ = self.store.append_event(
                        account,
                        "cowagent.skipped",
                        &json!({"reason":"cursor_expired","resyncedTo":boundary}),
                    );
                    return Ok(());
                }
                Err(error) => return Err(error),
            };
            if events.is_empty() {
                return Ok(());
            }
            for event in events {
                let at: i64 = event.cursor.parse().unwrap_or(cursor);
                if event.kind == "message.committed" && settings.is_usable() {
                    if let Err(error) = self.cowagent_answer(account, &settings, &event.data).await {
                        let _ = self.store.append_event(
                            account,
                            "cowagent.error",
                            &json!({
                                "stage":"reply",
                                "messageId":event.data.get("messageId"),
                                "threadId":event.data.get("threadId"),
                                "reason":cowagent_reason(&error),
                            }),
                        );
                    }
                }
                cursor = cursor.max(at);
            }
            self.store.acknowledge(account, CONSUMER, cursor)?;
            if cursor >= self.store.event_boundary(account)?.parse().unwrap_or(cursor) {
                return Ok(());
            }
        }
    }

    /// The consumer cursor, or the tail of the log for an account that has never
    /// run this worker.
    ///
    /// Starting at the tail is deliberate: switching the feature on must not
    /// answer the backlog that arrived before it was configured.
    fn cowagent_cursor(&self, account: &str) -> Result<i64> {
        if let Some(cursor) = self.store.consumer_cursor(account, CONSUMER)? {
            return Ok(cursor);
        }
        let tail: i64 = self.store.event_boundary(account)?.parse().unwrap_or(0);
        self.store.acknowledge(account, CONSUMER, tail)?;
        Ok(tail)
    }

    /// Answer one committed message when its conversation is allowed.
    async fn cowagent_answer(
        self: &Arc<Self>,
        account: &str,
        settings: &CowagentSettings,
        event: &Value,
    ) -> Result<()> {
        if event.get("direction").and_then(Value::as_str) != Some("incoming") {
            return Ok(());
        }
        let Some(thread) = event.get("threadId").and_then(Value::as_str) else {
            return Ok(());
        };
        // The allowlist holds exactly what the message uses — a contact username
        // for a direct chat, a `@chatroom` id for a group — so one comparison
        // covers both. No prefix or substring match: an allowlisted id must match
        // the whole destination, or one entry could answer for a neighbour.
        if !settings.allowlist.iter().any(|id| id == thread) {
            return Ok(());
        }
        let Some(message_id) = event.get("messageId").and_then(Value::as_str) else {
            return Ok(());
        };
        // One read answers both questions the message raises: whether a group
        // turn is addressed to the bot, and what text to send.
        let incoming = self.cowagent_incoming_message(account, thread, message_id)?;
        if !incoming.mentioned {
            let reason = if incoming.mentions_known {
                "not_mentioned"
            } else {
                // The @ list could not be read. Answering would guess at a
                // room-wide audience, so stay quiet with a reason to look up.
                "mentions_unknown"
            };
            self.store.append_event(
                account,
                "cowagent.skipped",
                &json!({"messageId":message_id,"threadId":thread,"reason":reason}),
            )?;
            return Ok(());
        }
        let Some(text) = incoming.text else {
            // A sticker, an image, a voice note or a system notice has no text to
            // send. An empty prompt would only produce noise.
            return Ok(());
        };
        let key = self.cowagent_key(account)?;
        // Timed here rather than inside the request so the log covers the whole
        // turn — opening the key included — which is what an operator waits on.
        let started = std::time::Instant::now();
        let outcome = self.cowagent_complete(&settings.endpoint, &key, &text).await;
        let duration_ms = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
        let failure = outcome.as_ref().err().map(|error| error.to_string());
        // The log is evidence about the call, never a gate on the answer: a
        // failure to record it is reported, and the reply path still uses the
        // outcome the service actually gave.
        if let Err(error) = self.store.append_cowagent_call(&CowagentCallInput {
            account,
            source: CowagentCallSource::Reply,
            thread_id: Some(thread),
            message_id: Some(message_id),
            endpoint: &settings.endpoint,
            request_text: &text,
            response_text: outcome.as_deref().ok(),
            status: if outcome.is_ok() {
                CowagentCallStatus::Ok
            } else {
                CowagentCallStatus::Failed
            },
            error: failure.as_deref(),
            duration_ms,
        }) {
            let _ = self.store.append_event(
                account,
                "cowagent.error",
                &json!({"stage":"call_log","reason":cowagent_reason(&error)}),
            );
        }
        let reply = outcome?;
        if reply.trim().is_empty() {
            let _ = self.store.append_event(
                account,
                "cowagent.skipped",
                &json!({"messageId":message_id,"threadId":thread,"reason":"empty_reply"}),
            );
            return Ok(());
        }
        // The idempotency key is the message being answered, so a replayed event
        // cannot post the same answer twice.
        let send_key = format!("cowagent:{message_id}");
        // In a group the answer is addressed back to whoever asked, so it lands
        // as a real @ reply rather than an unattributed line in a busy room.
        // The sender comes from the stored row, not the event: the event carries
        // only the message, its thread and its direction, and an event already in
        // the log can never gain a field, so the row is the one source that works
        // for both new and previously committed messages.
        let mentioned = if thread.ends_with("@chatroom") {
            incoming
                .sender
                .as_deref()
                .filter(|sender| !sender.is_empty() && sender.len() <= 256)
                .map(str::to_owned)
        } else {
            None
        };
        match mentioned.as_deref() {
            Some(sender) => {
                self.send_mentioned_text(
                    account,
                    &send_key,
                    thread,
                    &reply,
                    crate::TextMentions {
                        user_ids: vec![sender.to_owned()],
                        all: false,
                        positions: Vec::new(),
                    },
                )
                .await?;
            }
            None => {
                self.send_text(account, &send_key, thread, &reply).await?;
            }
        }
        self.store.append_event(
            account,
            "cowagent.replied",
            &json!({
                "messageId":message_id,
                "threadId":thread,
                "endpoint":settings.endpoint,
                "replyChars":reply.chars().count(),
                "mentioned":mentioned.is_some(),
            }),
        )?;
        Ok(())
    }

    /// What one incoming message offers the worker: its prompt text and whether
    /// the bot was addressed.
    ///
    /// The row is read once, because both answers live in it. `mentioned` is
    /// always true for a direct chat — one-to-one has no audience to pick out —
    /// and for a group it comes from the stored `atuserlist`. `mentions_known`
    /// separates "not addressed to me" from "could not tell", so the log can say
    /// which one happened instead of reporting a silent skip.
    fn cowagent_incoming_message(
        &self,
        account: &str,
        thread: &str,
        message_id: &str,
    ) -> Result<CowagentIncoming> {
        let source = crate::source_message_id(message_id)?;
        // A profile copy taken while WeChat is writing fails with `SourceChanged`;
        // retrying past it is the difference between answering this message and
        // dropping it for good, because the cursor moves on either way.
        let stored = with_profile_retry(COWAGENT_READ_RETRY, COWAGENT_READ_RETRY_GAP, || {
            self.cowagent_read_row(account, &source)
        })?;
        let own = self.profile_username(account)?;
        // The row is authoritative rather than the event: a message written by an
        // older release may carry no mention summary, and `atuserlist` is the
        // only place the group's @ list actually lives.
        let group = thread.ends_with("@chatroom");
        let (mentioned, mentions_known) = if group {
            let mentions = crate::mentions(stored.source.text.as_deref(), own.as_deref());
            let known = mentions["state"] == "known";
            (known && mentions["self"].as_bool() == Some(true), known)
        } else {
            (true, true)
        };
        // Only an ordinary text message is a prompt. 10000 is a system notice and
        // 49 is an app message such as a link card, a file or a mini program.
        let raw = (stored.message_type == 1)
            .then_some(stored.content.text)
            .flatten();
        // A group row stores the sender and the sentence in one column, separated by a colon and a newline.
        // The reader resolves the sender itself, so the prompt has that prefix removed.
        let (sender, text) = match raw {
            Some(raw) => {
                let text = if group {
                    raw.split_once(":\n").map(|(_, body)| body).unwrap_or(&raw)
                } else {
                    raw.as_str()
                };
                let text = text.trim().to_owned();
                (stored.sender.clone(), (!text.is_empty()).then_some(text))
            }
            None => (stored.sender.clone(), None),
        };
        Ok(CowagentIncoming {
            text,
            sender,
            mentioned,
            mentions_known,
        })
    }

    /// Read one stored message row, without the retry around it.
    fn cowagent_read_row(
        &self,
        account: &str,
        source: &wechat_profile::SourceMessageId,
    ) -> Result<wechat_profile::Message> {
        let reader = self.profile_reader(account)?;
        let own = self.profile_username(account)?;
        reader
            .message(source, own.as_deref())
            .map_err(anyhow::Error::from)
    }

    /// Seal a key the operator typed, so only this account can spend it.
    ///
    /// The route hands the ciphertext to the store; the plaintext never reaches
    /// the registry and is not kept anywhere else.
    pub fn seal_cowagent_api_key(&self, account: &str, key: &str) -> Result<Vec<u8>> {
        let key = key.trim();
        anyhow::ensure!(
            !key.is_empty() && key.len() <= 4096 && !key.chars().any(char::is_control),
            "invalid_cowagent_api_key"
        );
        self.vault.seal(account, KEY_PURPOSE, key.as_bytes())
    }

    /// One completion for the test button, with the same checks the reply path
    /// uses.
    ///
    /// Exposed as a method so the route never builds its own request: a test
    /// that measured a different code path would not tell anybody whether the
    /// real one works.
    pub async fn cowagent_test_call(&self, endpoint: &str, key: &str, text: &str) -> Result<String> {
        self.cowagent_complete(endpoint, key, text).await
    }

    /// Open the account's stored key for a caller outside this module.
    ///
    /// The test button spends the key that is already saved, so it needs the
    /// plaintext without the route learning how the key is sealed.
    pub fn cowagent_api_key(&self, account: &str) -> Result<String> {
        self.cowagent_key(account)
    }

    /// The account's API key, opened with the store vault.
    fn cowagent_key(&self, account: &str) -> Result<String> {
        let sealed = self
            .store
            .cowagent_api_key_sealed(account)?
            .context("cowagent_api_key_missing")?;
        let plain = self.vault.open_record(account, KEY_PURPOSE, &sealed)?;
        String::from_utf8(plain.to_vec()).context("cowagent_api_key_invalid")
    }

    /// One non-streaming completion against an OpenAI-compatible endpoint.
    ///
    /// The error names the stage that failed, so an operator reading
    /// `cowagent.error` knows whether to check the address, the key or the
    /// service itself.
    async fn cowagent_complete(&self, endpoint: &str, key: &str, text: &str) -> Result<String> {
        let url = format!("{endpoint}/v1/chat/completions");
        let body = json!({
            "messages": [{"role": "user", "content": text}],
            "stream": false,
        });
        let client = reqwest::Client::builder()
            .timeout(COWAGENT_TIMEOUT)
            .build()
            .context("cowagent_client_failed")?;
        let response = client
            .post(&url)
            .bearer_auth(key)
            .json(&body)
            .send()
            .await
            .map_err(|error| {
                anyhow::anyhow!(if error.is_timeout() {
                    "cowagent_timeout"
                } else if error.is_connect() {
                    "cowagent_unreachable"
                } else {
                    "cowagent_request_failed"
                })
            })?;
        let status = response.status();
        let payload: Value = response.json().await.map_err(|_| {
            anyhow::anyhow!(if status.is_success() {
                "cowagent_invalid_response"
            } else {
                "cowagent_http_error"
            })
        })?;
        if !status.is_success() {
            // The service's own message names the cause (bad key, unknown model),
            // so keep it, trimmed, to make the log actionable.
            let message = payload
                .pointer("/error/message")
                .and_then(Value::as_str)
                .unwrap_or_default();
            anyhow::bail!(
                "cowagent_http_{}:{}",
                status.as_u16(),
                message.chars().take(200).collect::<String>()
            );
        }
        reply_from_completion(&payload)
    }
}

/// What one incoming message contributes to a CowAgent turn.
struct CowagentIncoming {
    /// The prompt to send, or `None` when the message has no plain text.
    text: Option<String>,
    /// Who wrote it, as the account's own ids use. A group reply @s this member.
    sender: Option<String>,
    /// Whether the bot was addressed — the only thing that lets a group turn
    /// through.
    mentioned: bool,
    /// False when the group's @ list could not be read at all.
    mentions_known: bool,
}

/// The assistant text of one completion.
///
/// The service is a separate process that can be upgraded on its own, so every
/// part of the path is checked rather than assumed: a missing `choices`, an
/// empty list, a `content` that is not a string (a content-parts array is the
/// usual upgrade surprise) and a blank answer each produce a named error, never
/// a panic and never a half-sent message.
fn reply_from_completion(payload: &Value) -> Result<String> {
    let content = payload
        .pointer("/choices/0/message/content")
        .and_then(Value::as_str)
        .context("cowagent_invalid_response")?
        .trim();
    if content.is_empty() {
        anyhow::bail!("cowagent_empty_reply");
    }
    Ok(truncate_reply(content))
}

/// Cut a reply at a character boundary so a long answer still sends.
fn truncate_reply(text: &str) -> String {
    if text.len() <= MAX_REPLY_BYTES {
        return text.to_owned();
    }
    let mut end = MAX_REPLY_BYTES;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

/// Keep a failure readable in an event: the reason, never the payload.
fn cowagent_reason(error: &anyhow::Error) -> String {
    error.to_string().chars().take(200).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use wechat_store::CowagentSettings;

    #[test]
    fn replies_are_cut_on_a_character_boundary() {
        assert_eq!(truncate_reply("收到"), "收到");
        // Three bytes per character: the cut must not split one.
        let long = "好".repeat(MAX_REPLY_BYTES);
        let cut = truncate_reply(&long);
        assert!(cut.len() <= MAX_REPLY_BYTES);
        assert!(cut.chars().all(|c| c == '好'));
    }

    #[test]
    fn the_key_purpose_is_stable() {
        // Changing this would orphan every stored key, so pin it.
        assert_eq!(KEY_PURPOSE, "cowagent-api-key:");
    }

    /// A synthetic account with one managed profile, the same shape the
    /// projection tests build; spelled out here because that helper is private
    /// to its module.
    fn cowagent_fixture() -> (tempfile::TempDir, std::sync::Arc<wechat_store::Store>, std::sync::Arc<Core>) {
        use wechat_protocol::protobuf as p;
        use wechat_protocol::{AccountState, DeviceProfile};
        let account_state = AccountState {
            schema: 1,
            device: DeviceProfile {
                device_id: vec![b'A'; 16],
                device_type: "UnifiedPCLinux x86_64".into(),
                client_version: -227271398,
            },
            uin: 7,
            own_username: "synthetic_self".into(),
            cookie: vec![1; 15],
            session_key: vec![1; 16],
            request_key: vec![2; 24],
            response_key: vec![3; 24],
            auto_auth_key: p::message(&[
                p::bytes(1, &p::buffer(b"synthetic-a")),
                p::bytes(2, &p::buffer(b"synthetic-b")),
            ])
            .unwrap(),
            key_info: vec![4; 180],
            database_password: vec![42; 32],
            auth_snapshot: Default::default(),
            long_host: "long.weixin.qq.com".into(),
            short_host: "short.weixin.qq.com".into(),
        };
        let temporary = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            wechat_store::Store::open(&temporary.path().join("data")).unwrap(),
        );
        store.create_account("one").unwrap();
        let core = Core::new(store.clone(), None).unwrap();
        core.configure_profile_format_key(&[9; 16]).unwrap();
        core.install_login_state("one", &account_state, None).unwrap();
        core.ensure_managed_profile("one", &account_state).unwrap();
        (temporary, store, core)
    }

    /// One inbound message, with a `msgsource` the mention reader understands.
    fn cowagent_add(
        from: &str,
        body: &str,
        source: &str,
        sid: u64,
        time: u32,
    ) -> wechat_protocol::wire::SyncCommand {
        use wechat_protocol::protobuf as p;
        wechat_protocol::wire::SyncCommand {
            id: 5,
            payload: p::message(&[
                p::uint(1, 1),
                p::bytes(2, &p::bytes(1, from.as_bytes())),
                p::bytes(3, &p::bytes(1, b"synthetic_self")),
                p::uint(4, 1),
                p::bytes(5, &p::bytes(1, body.as_bytes())),
                p::uint(6, 0),
                p::uint(7, 0),
                p::bytes(8, &p::buffer(b"")),
                p::uint(9, time as u64),
                p::bytes(10, source.as_bytes()),
                p::uint(12, sid),
                p::uint(13, 9),
            ])
            .unwrap(),
        }
    }

    /// The settings both tests start from, sealed through the page's own path.
    fn cowagent_configure(
        core: &std::sync::Arc<Core>,
        store: &std::sync::Arc<wechat_store::Store>,
        endpoint: &str,
        key: &str,
        allowlist: &[&str],
    ) -> CowagentSettings {
        let sealed = core.seal_cowagent_api_key("one", key).unwrap();
        let settings = CowagentSettings {
            enabled: true,
            endpoint: endpoint.trim_end_matches('/').to_owned(),
            api_key_present: true,
            allowlist: allowlist.iter().map(|id| (*id).to_owned()).collect(),
        };
        store
            .set_cowagent_settings("one", &settings, Some(&sealed))
            .unwrap();
        store.cowagent_settings("one").unwrap()
    }

    fn committed(store: &std::sync::Arc<wechat_store::Store>, thread: &str) -> Value {
        store
            .newest_events("one", 200)
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == "message.committed")
            .filter(|event| event.data["threadId"] == thread)
            .next_back()
            .unwrap_or_else(|| panic!("{thread} produced no committed message"))
            .data
    }

    fn replies(store: &std::sync::Arc<wechat_store::Store>, thread: &str) -> usize {
        store
            .newest_events("one", 200)
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == "cowagent.replied")
            .filter(|event| event.data["threadId"] == thread)
            .count()
    }

    fn skips(store: &std::sync::Arc<wechat_store::Store>, thread: &str) -> Vec<String> {
        store
            .newest_events("one", 200)
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == "cowagent.skipped")
            .filter(|event| event.data["threadId"] == thread)
            .filter_map(|event| event.data["reason"].as_str().map(str::to_owned))
            .collect()
    }

    /// End to end against the live service, through the same projection the sync
    /// worker uses: a real inbound message is committed to a real profile, the
    /// stored key is opened from the vault, the reply is requested from CowAgent,
    /// and the allowlist decides whether any of that happens.
    ///
    /// Skipped unless `COWAGENT_TEST_ENDPOINT` and `COWAGENT_TEST_KEY` are set, so
    /// an ordinary `cargo test` never reaches a network service.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_whitelisted_message_is_answered_and_others_are_left_alone() {
        let (Ok(endpoint), Ok(key)) = (
            std::env::var("COWAGENT_TEST_ENDPOINT"),
            std::env::var("COWAGENT_TEST_KEY"),
        ) else {
            eprintln!("skipping: COWAGENT_TEST_ENDPOINT / COWAGENT_TEST_KEY are not set");
            return;
        };
        let add = |from: &str, body: &str, sid: u64, time: u32| {
            cowagent_add(from, body, "<msgsource/>", sid, time)
        };
        let (_temporary, store, core) = cowagent_fixture();
        let stored = cowagent_configure(&core, &store, &endpoint, &key, &["peer"]);
        assert!(stored.is_usable());
        // The key is kept sealed and opens back to exactly what was typed.
        assert_eq!(core.cowagent_key("one").unwrap(), key);

        // A real inbound text message, projected exactly as sync does it.
        core.apply_sync_command(
            "one",
            &add("peer", "你是谁？", 123, 100),
            "cowagent-inbound",
            "live",
        )
        .unwrap();
        let committed = store
            .newest_events("one", 200)
            .unwrap()
            .into_iter()
            .find(|event| event.kind == "message.committed")
            .expect("the message was committed");
        assert_eq!(committed.data["threadId"], "peer");
        assert_eq!(committed.data["direction"], "incoming");

        // The text the worker would send as the prompt.
        let message_id = committed.data["messageId"].as_str().unwrap().to_owned();
        let incoming = core
            .cowagent_incoming_message("one", "peer", &message_id)
            .unwrap();
        // A direct chat needs no @: one-to-one has no audience to pick out.
        assert!(incoming.mentioned && incoming.mentions_known);
        assert_eq!(incoming.text.as_deref(), Some("你是谁？"));

        // Answering it reaches the service and produces real assistant text.
        core.cowagent_answer("one", &stored, &committed.data)
            .await
            .expect("a whitelisted message is answered");
        let reply = store
            .newest_events("one", 200)
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == "cowagent.replied")
            .last()
            .expect("the reply is recorded");
        assert_eq!(reply.data["threadId"], "peer");
        assert!(
            reply.data["replyChars"].as_u64().unwrap_or(0) > 0,
            "the service answered with text"
        );

        // A peer that is not on the allowlist is never called: no outbound send
        // and no refused request, because the decision is made before the call.
        core.apply_sync_command(
            "one",
            &add("stranger", "在吗", 124, 101),
            "cowagent-inbound-outsider",
            "live",
        )
        .unwrap();
        let outsider = store
            .newest_events("one", 200)
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == "message.committed")
            .find(|event| event.data["threadId"] == "stranger")
            .expect("the outsider message was committed");
        core.cowagent_answer("one", &stored, &outsider.data)
            .await
            .expect("an unlisted peer is a no-op, not a failure");
        let outsider_replies = store
            .newest_events("one", 200)
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == "cowagent.replied")
            .filter(|event| event.data["threadId"] == "stranger")
            .count();
        assert_eq!(outsider_replies, 0, "an unlisted peer must not be answered");

        // A disabled account answers nobody, whatever else is configured.
        store
            .set_cowagent_settings(
                "one",
                &CowagentSettings {
                    enabled: false,
                    ..stored.clone()
                },
                None,
            )
            .unwrap();
        assert!(!store.cowagent_settings("one").unwrap().is_usable());
    }

    /// The group rules, against the live service and a real projected message.
    ///
    /// A room is a many-person conversation, so the allowlist alone is not enough:
    /// only a message that mentions the bot may wake it, and its answer has to
    /// carry an @ back to whoever asked. Both halves are checked here — the first
    /// by proving the service is never called, the second by reading the payload
    /// the send path resolved, which is where the @ actually lives.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_group_answers_only_when_mentioned_and_mentions_the_asker_back() {
        let (Ok(endpoint), Ok(key)) = (
            std::env::var("COWAGENT_TEST_ENDPOINT"),
            std::env::var("COWAGENT_TEST_KEY"),
        ) else {
            eprintln!("skipping: COWAGENT_TEST_ENDPOINT / COWAGENT_TEST_KEY are not set");
            return;
        };
        // The room has to exist in the profile with both members: the mention
        // renderer resolves a display name from the roster, and without one the
        // send fails before it is queued. This mirrors how a group really
        // arrives — contacts first, then the room, then its members.
        let (_temporary, store, core) = cowagent_fixture();
        let room = "1234@chatroom";
        let asker = "member_a";
        for name in [asker, "synthetic_self"] {
            let (location, keys) = core.profile_location_keys("one").unwrap();
            wechat_profile::apply_contact_patch(
                &location,
                &keys,
                &wechat_profile::ContactProjection {
                    username: name.into(),
                    fields: [
                        ("local_type", wechat_profile::SqlValue::Integer("1".into())),
                        ("flag", wechat_profile::SqlValue::Integer("1".into())),
                        ("delete_flag", wechat_profile::SqlValue::Null),
                    ]
                    .into_iter()
                    .map(|(k, v)| (k.into(), v))
                    .collect(),
                },
                &core.write_options("one", "cowagent-members").unwrap(),
            )
            .unwrap();
        }
        // The room is a contact row first, then a `chat_room` row plus its
        // roster. `chat_room` only has id/username/owner/ext_buffer, so those are
        // what a new row must carry; `complete_roster` is false because both
        // members were just created here.
        let (location, keys) = core.profile_location_keys("one").unwrap();
        wechat_profile::apply_contact_patch(
            &location,
            &keys,
            &wechat_profile::ContactProjection {
                username: room.into(),
                fields: [
                    ("local_type".into(), wechat_profile::SqlValue::Integer("2".into())),
                    ("flag".into(), wechat_profile::SqlValue::Integer("2".into())),
                    ("delete_flag".into(), wechat_profile::SqlValue::Null),
                    ("is_in_chat_room".into(), wechat_profile::SqlValue::Integer("1".into())),
                ]
                .into_iter()
                .collect(),
            },
            &core.write_options("one", "cowagent-room-contact").unwrap(),
        )
        .unwrap();
        // The packed roster the official client keeps in `ext_buffer`, stored the
        // way the projection itself stores it: protobuf bytes, base64 over them.
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        use wechat_protocol::protobuf as proto;
        // Field 1 is one member entry; inside it field 1 is the username and field
        // 2 the name shown in the room. That is the shape `member_name` reads.
        let member = |name: &str| {
            proto::message(&[
                proto::bytes(1, name.as_bytes()),
                proto::bytes(2, name.as_bytes()),
            ])
            .unwrap()
        };
        let packed = proto::message(&[
            proto::bytes(1, &member(asker)),
            proto::bytes(1, &member("synthetic_self")),
        ])
        .unwrap();
        wechat_profile::apply_group_projection(
            &location,
            &keys,
            &wechat_profile::GroupProjection {
                username: room.into(),
                fields: [
                    ("owner".to_string(), wechat_profile::SqlValue::Text("synthetic_self".into())),
                    ("ext_buffer".to_string(), wechat_profile::SqlValue::Blob(STANDARD.encode(&packed))),
                ]
                .into_iter()
                .collect(),
                detail_fields: None,
                members: vec![asker.into(), "synthetic_self".into()],
                complete_roster: false,
            },
            &core.write_options("one", "cowagent-room").unwrap(),
        )
        .unwrap();
        let stored = cowagent_configure(&core, &store, &endpoint, &key, &[room]);

        // A plain sentence in an allowed room, with no @ anywhere.
        core.apply_sync_command(
            "one",
            &cowagent_add(room, "member_a:\n今天有人来吗？", "<msgsource/>", 201, 100),
            "cowagent-group-quiet",
            "live",
        )
        .unwrap();
        let quiet = committed(&store, room);
        let quiet_incoming = core
            .cowagent_incoming_message("one", room, quiet["messageId"].as_str().unwrap())
            .unwrap();
        // The sender is read from the stored row, not the event, so a message
        // committed by an earlier release still resolves who asked.
        assert_eq!(quiet_incoming.sender.as_deref(), Some(asker));
        assert_eq!(quiet_incoming.text.as_deref(), Some("今天有人来吗？"));
        core.cowagent_answer("one", &stored, &quiet)
            .await
            .expect("an unmentioned room message is a no-op, not a failure");
        assert_eq!(
            replies(&store, room),
            0,
            "an allowed room with no @ must not reach the service"
        );
        assert_eq!(skips(&store, room), vec!["not_mentioned".to_owned()]);

        // The same room, this time addressed to the bot.
        let mention = format!("<msgsource><atuserlist>{asker},synthetic_self</atuserlist></msgsource>");
        core.apply_sync_command(
            "one",
            &cowagent_add(room, "member_a:\n@机器人 今天几点开门？", &mention, 202, 101),
            "cowagent-group-mentioned",
            "live",
        )
        .unwrap();
        let asked = committed(&store, room);
        let incoming = core
            .cowagent_incoming_message("one", room, asked["messageId"].as_str().unwrap())
            .unwrap();
        assert!(incoming.mentioned && incoming.mentions_known, "the @ is read from atuserlist");

        core.cowagent_answer("one", &stored, &asked)
            .await
            .expect("a mentioned room message is answered");
        assert_eq!(replies(&store, room), 1, "the service answered exactly once");
        let replied = store
            .newest_events("one", 200)
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == "cowagent.replied")
            .filter(|event| event.data["threadId"] == room)
            .next_back()
            .unwrap();
        assert_eq!(
            replied.data["mentioned"],
            true,
            "the reply was sent as an @, not a bare line"
        );
        assert!(
            replied.data["replyChars"].as_u64().unwrap_or(0) > 0,
            "the service answered with text"
        );

        // The @ is resolved before anything is queued, so the stored payload of
        // the send is where to read which member was addressed.
        let intent = store
            .send_by_key(
                "one",
                &format!("cowagent:{}", asked["messageId"].as_str().unwrap()),
            )
            .expect("the send was queued under the message's own key");
        let sealed = store.send_payload("one", &intent.id).unwrap();
        let payload: crate::runtime::SendPayload =
            serde_json::from_slice(&core.vault.open_record("one", "send-payload", &sealed).unwrap())
                .unwrap();
        let resolved = payload.mentions.expect("the send carries mentions");
        assert_eq!(
            resolved.request.user_ids,
            vec![asker.to_owned()],
            "the reply @s the member who asked"
        );
        assert!(
            resolved.text.contains(&format!("@{asker}")),
            "the rendered text names the asker: {}",
            resolved.text
        );
        assert!(
            resolved.source.contains(&format!("<atuserlist>{asker}</atuserlist>")),
            "the wire @ list carries the asker: {}",
            resolved.source
        );
    }

    /// The retry exists for exactly one reason: a profile rewritten under the
    /// read. Each case below is what falsifies it — without the retry the first
    /// and last assertions fail, and with an over-eager retry the middle one does.
    #[test]
    fn a_rewritten_profile_is_read_again_but_other_failures_are_not() {
        // One race, then success: the message survives.
        let mut attempts = 0;
        let recovered = with_profile_retry(Duration::from_secs(1), Duration::ZERO, || {
            attempts += 1;
            if attempts == 1 {
                Err(wechat_profile::ProfileError::SourceChanged.into())
            } else {
                Ok("row")
            }
        })
        .unwrap();
        assert_eq!(recovered, "row");
        assert_eq!(attempts, 2, "the race is retried exactly once more");

        // A permanent failure must not be retried at all, or every broken key
        // would hold the worker for the whole budget before reporting.
        let mut attempts = 0;
        let error = with_profile_retry(Duration::from_secs(1), Duration::ZERO, || {
            attempts += 1;
            Err::<(), anyhow::Error>(wechat_profile::ProfileError::KeysMissing.into())
        })
        .unwrap_err();
        assert_eq!(attempts, 1, "a non-race failure is reported on the first try");
        assert!(error.to_string().contains("protected keys file is missing"));

        // A race that never clears gives up inside the budget instead of hanging.
        let mut attempts = 0;
        let started = std::time::Instant::now();
        let error = with_profile_retry(Duration::from_millis(120), Duration::from_millis(20), || {
            attempts += 1;
            Err::<(), anyhow::Error>(wechat_profile::ProfileError::SourceChanged.into())
        })
        .unwrap_err();
        assert!(attempts > 1, "it kept trying while the budget lasted");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "it stopped at the budget, not somewhere open-ended"
        );
        assert!(error.to_string().contains("profile changed"));
    }

    #[test]
    fn only_a_well_formed_completion_becomes_a_reply() {
        let reply = |body: Value| reply_from_completion(&body);
        assert_eq!(
            reply(json!({"choices": [{"message": {"content": "  收到  "}}]})).unwrap(),
            "收到"
        );
        // Every one of these is a service that is not speaking the protocol, and
        // each must fail with a reason rather than an empty reply.
        for body in [
            json!({}),
            json!({"choices": []}),
            json!({"choices": [{}]}),
            json!({"choices": [{"message": {}}]}),
            json!({"choices": [{"message": {"content": 42}}]}),
            json!({"choices": [{"message": {"content": [{"type": "text", "text": "hi"}]}}]}),
            json!({"choices": [{"message": {"content": null}}]}),
            json!({"choices": [{"message": {"content": "   "}}]}),
        ] {
            let error = reply(body.clone()).unwrap_err().to_string();
            assert!(
                error == "cowagent_invalid_response" || error == "cowagent_empty_reply",
                "{body} produced {error}"
            );
        }
    }

    #[test]
    fn only_a_fully_configured_account_is_usable() {
        let complete = CowagentSettings {
            enabled: true,
            endpoint: "http://127.0.0.1:9876".into(),
            api_key_present: true,
            allowlist: vec!["wxid_alice".into()],
        };
        assert!(complete.is_usable());
        // Each missing part on its own makes the account inert, so a half-filled
        // page never answers anybody.
        for broken in [
            CowagentSettings { enabled: false, ..complete.clone() },
            CowagentSettings { endpoint: String::new(), ..complete.clone() },
            CowagentSettings { api_key_present: false, ..complete.clone() },
            CowagentSettings { allowlist: vec![], ..complete.clone() },
        ] {
            assert!(!broken.is_usable());
        }
    }
}
