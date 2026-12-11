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

/// Queue depth the broadcast will not exceed: it waits while this many media
/// jobs are already queued or running. The store refuses a new job at 100, and
/// a scheduled run keeps the queue around a tenth of that, so waiting here
/// leaves room for chat media the user is sending in the same minutes.
const BROADCAST_MEDIA_QUEUE_ROOM: usize = 60;
/// How long one target may wait for the queue to drain before the attempt is
/// recorded as failed. Long enough for the slower tail seen in practice
/// (a few minutes per image) without holding a run open indefinitely.
const BROADCAST_MEDIA_BACKOFF_LIMIT: Duration = Duration::from_secs(900);
/// First wait after `media_queue_full`, doubling per attempt up to the cap.
const BROADCAST_MEDIA_BACKOFF_START: Duration = Duration::from_secs(2);
const BROADCAST_MEDIA_BACKOFF_CEILING: Duration = Duration::from_secs(20);

/// The pause between two targets: a range taken from the clock rather than a
/// random crate, because the point is that two runs do not share a fixed beat,
/// not cryptographic quality.
pub fn broadcast_gap() -> Duration {
    let span = BROADCAST_GAP_MS.end - BROADCAST_GAP_MS.start;
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.subsec_nanos() as u64)
        .unwrap_or(0);
    Duration::from_millis(BROADCAST_GAP_MS.start + nanos % span.max(1))
}

/// Whether a send failure is the media queue refusing the job rather than a
/// problem with this target. Only that code is retried; every other failure is
/// the target's own and is recorded once.
fn is_media_queue_full(error: &anyhow::Error) -> bool {
    error.to_string() == "media_queue_full"
}

/// Wait until the media queue has room for another job.
///
/// Returns `false` when the deadline passed with the queue still full, so the
/// caller records the target instead of dropping it. A queue that cannot drain
/// (a media worker that died) ends the same way.
fn wait_for_queue_room(core: &Arc<Core>, account: &str, deadline: std::time::Instant) -> bool {
    let mut wait = BROADCAST_MEDIA_BACKOFF_START;
    loop {
        let pending = core.store.pending_media_job_count(account).unwrap_or(0);
        if pending < BROADCAST_MEDIA_QUEUE_ROOM || std::time::Instant::now() >= deadline {
            return pending < BROADCAST_MEDIA_QUEUE_ROOM;
        }
        std::thread::sleep(wait.min(BROADCAST_MEDIA_BACKOFF_CEILING));
        wait = (wait * 2).min(BROADCAST_MEDIA_BACKOFF_CEILING);
    }
}

/// The same wait for the async route, which must not block a runtime thread.
async fn wait_for_queue_room_async(core: &Arc<Core>, account: &str, deadline: std::time::Instant) -> bool {
    let mut wait = BROADCAST_MEDIA_BACKOFF_START;
    loop {
        let pending = core.store.pending_media_job_count(account).unwrap_or(0);
        if pending < BROADCAST_MEDIA_QUEUE_ROOM || std::time::Instant::now() >= deadline {
            return pending < BROADCAST_MEDIA_QUEUE_ROOM;
        }
        tokio::time::sleep(wait.min(BROADCAST_MEDIA_BACKOFF_CEILING)).await;
        wait = (wait * 2).min(BROADCAST_MEDIA_BACKOFF_CEILING);
    }
}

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
            let (sendable, skipped) = filter_sendable_targets(self, account, &task.targets);
            self.log_skipped_targets(account, &task.id, &skipped);
            let mut results: Vec<BroadcastTargetResult> = skipped
                .iter()
                .map(|(thread, reason)| BroadcastTargetResult {
                    thread_id: thread.clone(),
                    ok: false,
                    reason: Some(reason.clone()),
                })
                .collect();
            for thread in sendable {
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
        if task.attachment.is_some() {
            let request = media_request_for(task, thread)?;
            return self.send_media_with_queue_backoff(account, key, request);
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
        if task.attachment.is_some() {
            let request = media_request_for(task, thread)?;
            return self.send_media_with_queue_backoff_async(account, key, request).await;
        }
        self.send_text(account, key, thread, &task.text).await?;
        Ok(())
    }

    /// Queue one attachment, waiting out a full media queue instead of failing.
    ///
    /// The idempotency key is untouched across attempts: `create_media_job`
    /// refuses before it inserts anything, so a retry after the refusal is the
    /// first insert for this key, never a duplicate.
    fn send_media_with_queue_backoff(
        self: &Arc<Self>,
        account: &str,
        key: &str,
        request: MediaSendRequest,
    ) -> Result<()> {
        let deadline = std::time::Instant::now() + BROADCAST_MEDIA_BACKOFF_LIMIT;
        loop {
            match self.send_media(account, key, request.clone()) {
                Err(error) if is_media_queue_full(&error) => {
                    if !wait_for_queue_room(self, account, deadline) {
                        return Err(error);
                    }
                }
                other => {
                    other?;
                    return Ok(());
                }
            }
        }
    }

    /// The same wait where the caller is an async route and must not block a
    /// runtime thread.
    async fn send_media_with_queue_backoff_async(
        self: &Arc<Self>,
        account: &str,
        key: &str,
        request: MediaSendRequest,
    ) -> Result<()> {
        let deadline = std::time::Instant::now() + BROADCAST_MEDIA_BACKOFF_LIMIT;
        loop {
            match self.send_media(account, key, request.clone()) {
                Err(error) if is_media_queue_full(&error) => {
                    if !wait_for_queue_room_async(self, account, deadline).await {
                        return Err(error);
                    }
                }
                other => {
                    other?;
                    return Ok(());
                }
            }
        }
    }

    /// Record one event per run listing the targets a run skipped because the
    /// profile says this account left them, so the skip is visible afterwards
    /// without one event per group.
    pub fn log_skipped_targets(&self, account: &str, task_id: &str, skipped: &[(String, String)]) {
        if skipped.is_empty() {
            return;
        }
        let items: Vec<_> = skipped
            .iter()
            .map(|(thread, reason)| json!({"threadId": thread, "reason": reason}))
            .collect();
        let _ = self.store.append_event(
            account,
            "broadcast.targets_skipped",
            &json!({"taskId": task_id, "count": items.len(), "targets": items}),
        );
    }

    fn pause_between_targets(&self) {
        if self.stopping.load(Ordering::SeqCst) {
            return;
        }
        std::thread::sleep(broadcast_gap());
    }
}

/// Build the media send for one target's stored attachment.
///
/// Both the scheduled and the manual path call this, so a task's attachment is
/// interpreted in exactly one place.
fn media_request_for(task: &BroadcastTask, thread: &str) -> Result<MediaSendRequest> {
    let attachment = task
        .attachment
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("broadcast_attachment_missing"))?;
    Ok(MediaSendRequest {
        thread_id: thread.to_string(),
        kind: media_kind(&attachment.kind)?,
        source_id: attachment.source_id.clone(),
        standard_source_id: None,
        thumbnail_source_id: None,
        play_seconds: None,
        duration_ms: None,
        video_quality: None,
        image_quality: None,
    })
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

/// Split a task's target list into the ones that may still be posted to and
/// the ones the profile says this account has left.
///
/// Done once before a run starts rather than letting each target fail on its
/// own: a list keeps its dead groups for months, and asking the profile per
/// target would spend a send attempt on each of them. The check is the same
/// `membership_allows_send` the per-target guard uses, so the pre-filter can
/// only drop a target the send itself would have refused.
pub fn filter_sendable_targets(
    core: &Arc<Core>,
    account: &str,
    targets: &[String],
) -> (Vec<String>, Vec<(String, String)>) {
    let mut sendable = Vec::new();
    let mut skipped = Vec::new();
    let reader = core.profile_reader_owned(account).ok();
    for thread in targets {
        let left = match (&reader, thread.ends_with("@chatroom")) {
            (Some(reader), true) => match reader.contact(thread) {
                Ok(contact) => !membership_allows_send(&contact.raw_fields),
                // A group the profile cannot describe is left to the send.
                Err(_) => false,
            },
            _ => false,
        };
        if left {
            skipped.push((thread.clone(), "broadcast_target_left_group".to_string()));
        } else {
            sendable.push(thread.clone());
        }
    }
    (sendable, skipped)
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

    /// The gap both send paths wait out: it must stay inside the published
    /// range, and two samples taken apart must not be the same fixed beat.
    #[test]
    fn the_gap_stays_in_range_and_is_not_a_fixed_beat() {
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..64 {
            let gap = broadcast_gap().as_millis() as u64;
            assert!(
                (BROADCAST_GAP_MS.start..BROADCAST_GAP_MS.end).contains(&gap),
                "gap {gap} outside the published range"
            );
            seen.insert(gap);
            // The jitter is taken from the clock, so consecutive calls must not
            // collapse onto one value; a couple of ms apart is enough to differ.
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(seen.len() > 1, "every gap came out identical: {seen:?}");
    }

    /// A queue that never drains must end the wait at the deadline instead of
    /// holding the run open, and the caller then records that target.
    #[test]
    fn the_backoff_budget_is_bounded() {
        assert!(BROADCAST_MEDIA_BACKOFF_LIMIT >= Duration::from_secs(60));
        assert!(
            BROADCAST_MEDIA_QUEUE_ROOM < 100,
            "the soft limit must leave room below the store's hard ceiling"
        );
        assert!(BROADCAST_MEDIA_BACKOFF_START < BROADCAST_MEDIA_BACKOFF_CEILING);
    }

    /// Only the queue refusal is retried; anything else is the target's own
    /// failure and must be recorded once rather than waited on.
    #[test]
    fn only_a_full_queue_is_retried() {
        assert!(is_media_queue_full(&anyhow::anyhow!("media_queue_full")));
        assert!(!is_media_queue_full(&anyhow::anyhow!(
            "broadcast_target_left_group"
        )));
        assert!(!is_media_queue_full(&anyhow::anyhow!("auth_required")));
        // A wrapped or prefixed message is not the bare code, so it is not
        // mistaken for a queue refusal.
        assert!(!is_media_queue_full(&anyhow::anyhow!(
            "failed to create: media_queue_full"
        )));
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
