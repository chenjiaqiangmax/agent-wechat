//! Runs scheduled group messages for one account.
//!
//! The scheduler lives in the hub, not in a page, so a task fires while the
//! desktop app is open and the hub is running. A slot missed by more than
//! [`BROADCAST_LATE_SECONDS`] is skipped rather than sent late.
//!
//! Targets are sent one at a time with a randomized pause between them. A
//! failure is recorded against its own target and never stops the remaining
//! targets, and nothing is retried automatically.
use crate::media_types::{MediaKind, MediaSendRequest};
use crate::Core;
use anyhow::{ensure, Result};
use serde_json::json;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use wechat_store::broadcast::{BroadcastResult, BroadcastTargetResult, BroadcastTask};

/// How often due tasks are checked.
const BROADCAST_TICK: Duration = Duration::from_secs(30);
/// Pause between two targets, taken at random from this range so a run does not
/// look like a machine firing on a fixed beat.
const BROADCAST_GAP_MS: std::ops::Range<u64> = 5_000..15_000;

impl Core {
    pub(crate) fn start_broadcast_worker(self: &Arc<Self>, account: &str) {
        let core = self.clone();
        let account = account.to_owned();
        tokio::spawn(async move {
            loop {
                if core.stopping.load(Ordering::SeqCst) || core.store.account(&account).is_err() {
                    break;
                }
                let local = core.clone();
                let id = account.clone();
                let ran = tokio::task::spawn_blocking(move || local.run_due_broadcasts(&id))
                    .await
                    .unwrap_or(Ok(0));
                if let Ok(count) = ran {
                    if count > 0 {
                        let _ = core.store.append_event(
                            &account,
                            "broadcast.ran",
                            &json!({"tasks":count}),
                        );
                    }
                }
                tokio::time::sleep(BROADCAST_TICK).await;
            }
        });
    }

    /// Sends every task whose slot has arrived, and returns how many ran.
    pub(crate) fn run_due_broadcasts(self: &Arc<Self>, account: &str) -> Result<usize> {
        let now = wechat_store::unix_seconds();
        let due = self.store.due_broadcast_tasks(account, now)?;
        let mut ran = 0;
        for mut task in due {
            // The slot this run belongs to; the idempotency key is pinned to it
            // so a restart in the same slot cannot send twice.
            let scheduled_at = task.next_run_at.unwrap_or(now);
            let mut results = Vec::new();
            for thread in task.targets.clone() {
                if self.stopping.load(Ordering::SeqCst) {
                    results.push(BroadcastTargetResult {
                        thread_id: thread,
                        ok: false,
                        reason: Some("stopped".into()),
                    });
                    continue;
                }
                let key = format!("broadcast:{}:{}:{}", task.id, scheduled_at, thread);
                let outcome = self.send_broadcast_target(account, &task, &thread, &key);
                results.push(BroadcastTargetResult {
                    thread_id: thread.clone(),
                    ok: outcome.is_ok(),
                    reason: outcome.err().map(|e| error_code(&e)),
                });
                self.pause_between_targets();
            }
            task.last_run_at = Some(now);
            task.last_result = Some(BroadcastResult {
                at: wechat_store::unix_seconds(),
                scheduled_at,
                results,
            });
            task.next_run_at = Some(wechat_store::broadcast::next_run_after(&task, scheduled_at));
            self.store.save_broadcast_task(account, &task)?;
            ran += 1;
        }
        Ok(ran)
    }

    fn send_broadcast_target(
        self: &Arc<Self>,
        account: &str,
        task: &BroadcastTask,
        thread: &str,
        key: &str,
    ) -> Result<()> {
        ensure_group_membership(self, account, thread)?;
        if let Some(attachment) = &task.attachment {
            let kind = media_kind(&attachment.kind)?;
            self.send_media(
                account,
                key,
                MediaSendRequest {
                    thread_id: thread.to_string(),
                    kind,
                    source_id: attachment.source_id.clone(),
                    standard_source_id: None,
                    thumbnail_source_id: None,
                    play_seconds: None,
                    duration_ms: None,
                    video_quality: None,
                    image_quality: None,
                },
            )?;
            return Ok(());
        }
        // `send_text` needs the runtime; this worker runs on a blocking thread,
        // so drive it on a small current-thread runtime of its own.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(async {
            self.send_text(account, key, thread, &task.text).await?;
            Ok::<(), anyhow::Error>(())
        })?;
        Ok(())
    }

    /// Send one target for a manual run, from an async context.
    ///
    /// The scheduled path drives the same work on a blocking thread; this exists
    /// so the route can call it directly without nesting runtimes.
    pub async fn send_broadcast_now(
        self: &Arc<Self>,
        account: &str,
        task: &BroadcastTask,
        thread: &str,
        key: &str,
    ) -> Result<()> {
        ensure_group_membership(self, account, thread)?;
        if let Some(attachment) = &task.attachment {
            let kind = media_kind(&attachment.kind)?;
            self.send_media(
                account,
                key,
                MediaSendRequest {
                    thread_id: thread.to_string(),
                    kind,
                    source_id: attachment.source_id.clone(),
                    standard_source_id: None,
                    thumbnail_source_id: None,
                    play_seconds: None,
                    duration_ms: None,
                    video_quality: None,
                    image_quality: None,
                },
            )?;
            return Ok(());
        }
        self.send_text(account, key, thread, &task.text).await?;
        Ok(())
    }

    fn pause_between_targets(&self) {
        if self.stopping.load(Ordering::SeqCst) {
            return;
        }
        // Jitter taken from the clock rather than a random crate: the point is
        // that two runs do not share a fixed beat, not cryptographic quality.
        let span = BROADCAST_GAP_MS.end - BROADCAST_GAP_MS.start;
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|value| value.subsec_nanos() as u64)
            .unwrap_or(0);
        let ms = BROADCAST_GAP_MS.start + nanos % span.max(1);
        std::thread::sleep(Duration::from_millis(ms));
    }
}

/// Map a stored attachment kind to the media kind the send accepts.
///
/// The kinds come from the editor, so an unknown one is a stored value this
/// build cannot send rather than a caller error.
fn media_kind(kind: &str) -> Result<MediaKind> {
    match kind {
        "image" => Ok(MediaKind::Image),
        "file" => Ok(MediaKind::File),
        "video" => Ok(MediaKind::Video),
        "voice" => Ok(MediaKind::Voice),
        _ => Err(anyhow::anyhow!("unsupported_media_variant")),
    }
}

/// Refuse a target the account is no longer a member of, before the send.
///
/// `is_in_chat_room` is the profile's own membership flag: 1 while the account
/// is in the group, 2 once it has left. The scheduled path never used to look at
/// it, so a task kept firing into a group the account had already left or been
/// removed from, and each attempt could only fail at the protocol layer with a
/// vaguer reason. The flag is a cache: a removal that no local refresh has seen
/// yet still reads as 1 here and is caught by the send itself. Only a positive
/// "left" is a refusal — an unreadable group stays with the send, so a profile
/// that cannot be read never silently drops a target.
fn ensure_group_membership(core: &Arc<Core>, account: &str, thread: &str) -> Result<()> {
    if !thread.ends_with("@chatroom") {
        return Ok(());
    }
    let contact = match core.profile_reader_owned(account)?.contact(thread) {
        Ok(contact) => contact,
        // Not cached, or the profile moved on since: the send's own reply is the
        // authority here, not a missing local row.
        Err(_) => return Ok(()),
    };
    ensure!(membership_allows_send(&contact.raw_fields), "broadcast_target_left_group");
    Ok(())
}

/// Whether a cached group row says the account may still post to it.
///
/// Only a stored `2` is a refusal. A profile from before the column existed, a
/// null value it could not read, or any future encoding all resolve to "let the
/// send decide", so this check never turns a stale cache into a silent drop of
/// a target that would have worked.
fn membership_allows_send(fields: &wechat_profile::RawFields) -> bool {
    !matches!(
        fields.get("is_in_chat_room"),
        Some(wechat_profile::SqlValue::Integer(value)) if value == "2"
    )
}

/// Keep the failure short and stable: callers store it and the page shows it.
fn error_code(error: &anyhow::Error) -> String {
    let text = error.to_string();
    if text.len() <= 120 {
        return text;
    }
    text.chars().take(120).collect()
}


#[cfg(test)]
mod membership_tests {
    use super::*;
    use wechat_profile::{RawFields, SqlValue};

    fn fields(value: Option<SqlValue>) -> RawFields {
        let mut fields = RawFields::new();
        if let Some(value) = value {
            fields.insert("is_in_chat_room".into(), value);
        }
        fields
    }

    #[test]
    fn a_group_the_account_has_left_is_refused_before_the_send() {
        assert!(!membership_allows_send(&fields(Some(SqlValue::Integer(
            "2".into()
        )))));
    }

    #[test]
    fn a_group_the_account_is_still_in_is_allowed() {
        assert!(membership_allows_send(&fields(Some(SqlValue::Integer(
            "1".into()
        )))));
    }

    #[test]
    fn an_unreadable_or_absent_flag_keeps_the_send() {
        // No column at all: a profile from before it existed must not turn every
        // target into a refusal.
        assert!(membership_allows_send(&fields(None)));
        // A value this build cannot interpret is not a "left" either.
        assert!(membership_allows_send(&fields(Some(SqlValue::Text(
            "left".into()
        )))));
        assert!(membership_allows_send(&fields(Some(SqlValue::Null))));
        // The other encodings of the flag mean present, not absent.
        assert!(membership_allows_send(&fields(Some(SqlValue::Integer(
            "0".into()
        )))));
    }
}
