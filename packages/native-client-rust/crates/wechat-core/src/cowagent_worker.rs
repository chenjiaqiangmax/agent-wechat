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
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use wechat_store::{CowagentCallInput, CowagentCallSource, CowagentCallStatus, CowagentSettings};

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

/// Whether a read failed for a reason another attempt may clear.
///
/// Two causes qualify: the profile was rewritten underneath the copy
/// (`SourceChanged`), and the copy could not be taken at all (`Io`) — a
/// snapshot taken while WeChat still holds the file, or while the connection is
/// being re-established. Both pass on their own; retrying them is what keeps a
/// message that arrived during one from being lost for good. A missing key, an
/// unsupported schema or a malformed id would fail identically however many
/// times it is tried, and retrying those would only delay the report.
fn is_profile_transient(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<wechat_profile::ProfileError>(),
        Some(wechat_profile::ProfileError::SourceChanged | wechat_profile::ProfileError::Io(_))
    )
}

/// Run `read`, retrying only while it fails for a momentary reason.
///
/// The wait is blocking because the callers are synchronous; the budget bounds
/// how long one message may hold the worker, and any failure that is not
/// momentary is returned on the first attempt instead of being retried
/// pointlessly.
fn with_profile_retry<T>(
    budget: Duration,
    gap: Duration,
    mut read: impl FnMut() -> Result<T>,
) -> Result<T> {
    let started = std::time::Instant::now();
    loop {
        match read() {
            Ok(value) => return Ok(value),
            Err(error) if is_profile_transient(&error) && started.elapsed() < budget => {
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
/// Largest inbound image, in bytes, this worker will inline into a prompt.
///
/// Base64 makes the wire copy a third larger again, and a service that refuses
/// an oversized body answers with an error rather than a shorter reply, so the
/// limit is on the bytes this side can afford to send.
const MAX_PROMPT_IMAGE_BYTES: usize = 4 * 1024 * 1024;
/// Largest picture this worker will send back, in bytes.
const MAX_REPLY_IMAGE_BYTES: usize = 8 * 1024 * 1024;
/// How long one picture may wait for room in the media queue. A chat answer is
/// read while the person is still looking at the screen, so a queue that needs
/// longer than this is reported instead of held.
const COWAGENT_MEDIA_BACKOFF_LIMIT: Duration = Duration::from_secs(60);
/// How long one send job may take to reach `accepted`.
const COWAGENT_MEDIA_WAIT: Duration = Duration::from_secs(120);
/// Pause between two looks at a running job. The job itself polls its own
/// transfer; this only decides how quickly an answer notices it finished.
const COWAGENT_MEDIA_POLL: Duration = Duration::from_millis(300);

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
                    if let Err(error) = self.cowagent_answer(account, &settings, &event.data).await
                    {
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
            if cursor
                >= self
                    .store
                    .event_boundary(account)?
                    .parse()
                    .unwrap_or(cursor)
            {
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
        if incoming.text.is_none() && !incoming.image {
            // A sticker, a voice note or a system notice carries nothing a model
            // can answer. Recorded rather than dropped silently, so an operator
            // can tell "not a prompt" from "the worker never saw it".
            let _ = self.store.append_event(
                account,
                "cowagent.skipped",
                &json!({"messageId":message_id,"threadId":thread,"reason":"not_a_prompt"}),
            );
            return Ok(());
        }
        // An image is read off disk before the call: answering an image the model
        // cannot see would only produce an invented description.
        let mut images = Vec::new();
        if incoming.image {
            match self.cowagent_prompt_image(account, message_id).await {
                Ok(Some(url)) => images.push(url),
                // The media pipeline downloads images after the message commits,
                // so a picture sent a moment ago is often still pending here.
                Ok(None) => {
                    let _ = self.store.append_event(
                        account,
                        "cowagent.skipped",
                        &json!({"messageId":message_id,"threadId":thread,"reason":"image_not_available"}),
                    );
                    return Ok(());
                }
                Err(error) => {
                    let _ = self.store.append_event(
                        account,
                        "cowagent.skipped",
                        &json!({"messageId":message_id,"threadId":thread,"reason":cowagent_reason(&error)}),
                    );
                    return Ok(());
                }
            }
        }
        let prompt = CowagentPrompt {
            text: incoming.text.clone().unwrap_or_else(|| "[图片]".to_owned()),
            images,
        };
        let key = self.cowagent_key(account)?;
        // Timed here rather than inside the request so the log covers the whole
        // turn — opening the key included — which is what an operator waits on.
        let started = std::time::Instant::now();
        let outcome = self
            .cowagent_complete(&settings.endpoint, &key, &prompt)
            .await;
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
            request_text: &prompt.text,
            response_text: outcome
                .as_ref()
                .ok()
                .and_then(|reply| reply.text.as_deref()),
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
        let mut text_sent = false;
        if let Some(text) = reply.text.as_deref() {
            match mentioned.as_deref() {
                Some(sender) => {
                    self.send_mentioned_text(
                        account,
                        &send_key,
                        thread,
                        text,
                        crate::TextMentions {
                            user_ids: vec![sender.to_owned()],
                            all: false,
                            positions: Vec::new(),
                        },
                    )
                    .await?;
                }
                None => {
                    self.send_text(account, &send_key, thread, text).await?;
                }
            }
            text_sent = true;
        }
        // Pictures follow the text, one job each. A picture that fails is
        // reported on its own and never stops the text or the next picture.
        // A room answer cannot carry an @ with a picture, so a picture-only
        // reply in a group lands there unattributed.
        let mut images_sent = 0usize;
        for (index, picture) in reply.images.iter().enumerate() {
            match self
                .cowagent_send_image(
                    account,
                    thread,
                    message_id,
                    index,
                    &settings.endpoint,
                    picture,
                )
                .await
            {
                Ok(()) => images_sent += 1,
                Err(error) => {
                    let _ = self.store.append_event(
                        account,
                        "cowagent.error",
                        &json!({
                            "stage":"image_reply",
                            "messageId":message_id,
                            "threadId":thread,
                            "index":index,
                            "reason":cowagent_reason(&error),
                        }),
                    );
                }
            }
        }
        if !text_sent && images_sent == 0 {
            self.store.append_event(
                account,
                "cowagent.skipped",
                &json!({
                    "messageId":message_id,
                    "threadId":thread,
                    "reason":"image_reply_failed",
                    "imageCount":reply.images.len(),
                }),
            )?;
            return Ok(());
        }
        self.store.append_event(
            account,
            "cowagent.replied",
            &json!({
                "messageId":message_id,
                "threadId":thread,
                "endpoint":settings.endpoint,
                "replyChars":reply.text.as_ref().map(|text| text.chars().count()).unwrap_or(0),
                "imageCount":reply.images.len(),
                "imagesSent":images_sent,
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
            image: stored.message_type == 3,
            sender,
            mentioned,
            mentions_known,
        })
    }

    /// Send one picture from a completion to the conversation it answers.
    ///
    /// The bytes are staged as an upload, then sent as a media job; both steps
    /// are needed because WeChat takes a picture from an uploaded source, not
    /// from the caller's memory.
    async fn cowagent_send_image(
        self: &Arc<Self>,
        account: &str,
        thread: &str,
        message_id: &str,
        index: usize,
        endpoint: &str,
        picture: &CowagentPicture,
    ) -> Result<()> {
        let (bytes, mime) = self.cowagent_fetch_reply_image(endpoint, picture).await?;
        let name = format!("cowagent-{index}.{}", image_extension(&mime));
        let core = self.clone();
        let account_owned = account.to_owned();
        // Staging writes the bytes to disk, so it stays off the runtime thread.
        let source = tokio::task::spawn_blocking(move || {
            core.upload_source(&account_owned, &name, &mime, &bytes)
        })
        .await
        .context("cowagent_image_upload_stopped")??;
        // The text already owns `cowagent:{message_id}`; a picture needs its own
        // key or the two sends collide on the same idempotency row.
        let key = format!("cowagent:{message_id}:image:{index}");
        let request = crate::MediaSendRequest {
            thread_id: thread.to_owned(),
            kind: crate::MediaKind::Image,
            source_id: source.id,
            standard_source_id: None,
            thumbnail_source_id: None,
            play_seconds: None,
            duration_ms: None,
            video_quality: None,
            image_quality: None,
        };
        let job = self.cowagent_queue_media(account, &key, request).await?;
        self.cowagent_await_media(account, &job.id).await
    }

    /// Queue one media send, waiting out a full media queue.
    ///
    /// The queue is shared with the person's own chat and with broadcasts, so a
    /// picture is not worth failing on the first refusal; the same bounded back
    /// off the broadcast path uses applies here.
    async fn cowagent_queue_media(
        self: &Arc<Self>,
        account: &str,
        key: &str,
        request: crate::MediaSendRequest,
    ) -> Result<crate::MediaJob> {
        let deadline = std::time::Instant::now() + COWAGENT_MEDIA_BACKOFF_LIMIT;
        loop {
            let core = self.clone();
            let account_owned = account.to_owned();
            let key_owned = key.to_owned();
            let attempt = request.clone();
            let sent = tokio::task::spawn_blocking(move || {
                core.send_media(&account_owned, &key_owned, attempt)
            })
            .await
            .context("cowagent_media_queue_stopped")?;
            match sent {
                Err(error) if crate::media::is_media_queue_full(&error) => {
                    if !crate::media::wait_for_media_queue_room_async(self, account, deadline).await
                    {
                        return Err(error);
                    }
                }
                other => return other,
            }
        }
    }

    /// Wait for one media job to be taken by WeChat.
    ///
    /// `accepted` is the only success: `needs_review` means the outcome is
    /// unknown and must never be retried as if it had failed.
    async fn cowagent_await_media(&self, account: &str, job_id: &str) -> Result<()> {
        let started = std::time::Instant::now();
        loop {
            let job = self.media_job(account, job_id)?;
            match job.state.as_str() {
                "accepted" => return Ok(()),
                "failed" | "cancelled" | "expired" | "unsupported" | "needs_review" => {
                    anyhow::bail!(
                        "cowagent_media_{}:{}",
                        job.state,
                        job.reason.unwrap_or_default()
                    )
                }
                _ => {}
            }
            if started.elapsed() >= COWAGENT_MEDIA_WAIT {
                anyhow::bail!("cowagent_media_timeout");
            }
            tokio::time::sleep(COWAGENT_MEDIA_POLL).await;
        }
    }

    /// The bytes one answer's picture is made of.
    ///
    /// A service can answer with an inline data URL, with a link to its own copy,
    /// or by handing its channel a file from its workspace. Anything else is
    /// refused rather than guessed at.
    async fn cowagent_fetch_reply_image(
        &self,
        endpoint: &str,
        picture: &CowagentPicture,
    ) -> Result<(Vec<u8>, String)> {
        let path = match picture {
            CowagentPicture::Url(url) => return self.cowagent_fetch_url(url).await,
            CowagentPicture::File(path) => path,
        };
        // The path is CowAgent's own, so it is fetched through CowAgent's file
        // route: that route resolves it on the machine that holds the file and
        // already refuses anything outside the service's home.
        let url = format!("{endpoint}/api/file?path={}", encode_query_value(path));
        let (bytes, mime) = self.cowagent_fetch_url(&url).await?;
        // The declared type comes from a header over a path the model chose, so
        // the bytes decide: a file that is not an image is refused here instead
        // of being staged as one.
        let sniffed = image_magic(&bytes).context("cowagent_image_unsupported_type")?;
        ensure!(
            sniffed == mime
                || (mime == "application/octet-stream" && sniffed.starts_with("image/")),
            "cowagent_image_unsupported_type"
        );
        Ok((bytes, sniffed.to_owned()))
    }

    /// The bytes of a data URL or an http(s) link.
    async fn cowagent_fetch_url(&self, url: &str) -> Result<(Vec<u8>, String)> {
        if let Some(rest) = url.strip_prefix("data:") {
            let (meta, payload) = rest
                .split_once(',')
                .context("cowagent_image_invalid_data_url")?;
            let mime = meta
                .strip_suffix(";base64")
                .context("cowagent_image_unsupported_data_url")?;
            let mime = if mime.is_empty() { "image/png" } else { mime };
            let bytes = STANDARD
                .decode(payload)
                .context("cowagent_image_invalid_base64")?;
            ensure!(!bytes.is_empty(), "cowagent_image_invalid_base64");
            ensure!(
                bytes.len() <= MAX_REPLY_IMAGE_BYTES,
                "cowagent_image_too_large"
            );
            ensure!(
                mime.starts_with("image/"),
                "cowagent_image_unsupported_type"
            );
            return Ok((bytes, mime.to_owned()));
        }
        if url.starts_with("http://") || url.starts_with("https://") {
            let response = reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .build()
                .context("cowagent_image_client_failed")?
                .get(url)
                .send()
                .await
                .map_err(|_| anyhow::anyhow!("cowagent_image_download_failed"))?;
            if !response.status().is_success() {
                anyhow::bail!("cowagent_image_download_failed");
            }
            let mime = response
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("image/png")
                .split(';')
                .next()
                .unwrap_or("image/png")
                .trim()
                .to_owned();
            ensure!(
                mime.starts_with("image/"),
                "cowagent_image_unsupported_type"
            );
            let bytes = response
                .bytes()
                .await
                .map_err(|_| anyhow::anyhow!("cowagent_image_download_failed"))?;
            ensure!(!bytes.is_empty(), "cowagent_image_download_failed");
            ensure!(
                bytes.len() <= MAX_REPLY_IMAGE_BYTES,
                "cowagent_image_too_large"
            );
            return Ok((bytes.to_vec(), mime));
        }
        anyhow::bail!("cowagent_image_unsupported_url")
    }

    /// The bytes of one inbound image, as a data URL a completion can carry.
    ///
    /// `Ok(None)` means no copy is on disk yet. The media pipeline downloads an
    /// image after its message commits, so one sent a moment ago is often still
    /// `pending` here; the caller reports that instead of asking the model about
    /// a picture it cannot see.
    async fn cowagent_prompt_image(
        self: &Arc<Self>,
        account: &str,
        message_id: &str,
    ) -> Result<Option<String>> {
        let core = self.clone();
        let account = account.to_owned();
        let message_id = message_id.to_owned();
        // Profile copies and asset bytes are file reads, so they run off the
        // runtime thread rather than stalling every other account's worker.
        tokio::task::spawn_blocking(move || {
            core.cowagent_prompt_image_blocking(&account, &message_id)
        })
        .await
        .context("cowagent_image_read_stopped")?
    }

    fn cowagent_prompt_image_blocking(
        &self,
        account: &str,
        message_id: &str,
    ) -> Result<Option<String>> {
        let assets = self.media_assets(account, message_id)?;
        // The thumbnail is the smallest copy that still shows what the picture
        // is, and a full original can be many megabytes once base64-encoded.
        let picked = assets
            .iter()
            .filter(|asset| {
                matches!(asset.kind, crate::MediaKind::Image) && asset.state == "available"
            })
            .min_by_key(|asset| match asset.variant {
                crate::MediaVariant::Thumbnail => 0,
                crate::MediaVariant::Standard => 1,
                _ => 2,
            });
        let Some(asset) = picked else {
            return Ok(None);
        };
        let content = self.media_content(account, &asset.id)?;
        if content.bytes.len() > MAX_PROMPT_IMAGE_BYTES {
            anyhow::bail!("cowagent_image_too_large");
        }
        Ok(Some(image_data_url(&content.content_type, &content.bytes)))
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
    pub async fn cowagent_test_call(
        &self,
        endpoint: &str,
        key: &str,
        text: &str,
    ) -> Result<String> {
        let reply = self
            .cowagent_complete(
                endpoint,
                key,
                &CowagentPrompt {
                    text: text.to_owned(),
                    images: Vec::new(),
                },
            )
            .await?;
        // The button exists to prove the endpoint answers; text is what it shows.
        Ok(reply.text.unwrap_or_default())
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
    async fn cowagent_complete(
        &self,
        endpoint: &str,
        key: &str,
        prompt: &CowagentPrompt,
    ) -> Result<CowagentReply> {
        let url = format!("{endpoint}/v1/chat/completions");
        // A plain string is the whole body for a text turn; a picture turns it
        // into the content-parts array OpenAI-compatible services expect.
        let body = json!({
            "messages": [{"role": "user", "content": prompt_content(prompt)}],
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

/// One turn's input: the sentence to ask about and any pictures to show.
struct CowagentPrompt {
    text: String,
    /// Data URLs, already checked against `MAX_PROMPT_IMAGE_BYTES`.
    images: Vec<String>,
}

/// One picture a completion asked to send.
///
/// The service sends a picture two ways: inline in the content parts, and by
/// handing its own channel a file it picked from its workspace. The second one
/// arrives in `tool_trace` as a path on *its* machine, so the bytes have to be
/// fetched through its file route rather than opened locally.
#[derive(Clone, Debug, PartialEq, Eq)]
enum CowagentPicture {
    /// A data URL or an http(s) link, as an OpenAI content part defines it.
    Url(String),
    /// A path on the CowAgent machine, as its `send` tool reported it.
    File(String),
}

/// What one assistant turn asked for.
///
/// Pictures are parsed so a service that starts answering with content parts
/// does not turn every reply into a protocol error. Sending them is a separate
/// step this build does not do yet, so the caller only reports the count.
#[derive(Debug)]
struct CowagentReply {
    /// The text to send, or `None` when the turn was pictures only.
    text: Option<String>,
    images: Vec<CowagentPicture>,
}

/// What one incoming message contributes to a CowAgent turn.
struct CowagentIncoming {
    /// The prompt to send, or `None` when the message has no plain text.
    text: Option<String>,
    /// The message is a still image, so the prompt is its bytes instead.
    image: bool,
    /// Who wrote it, as the account's own ids use. A group reply @s this member.
    sender: Option<String>,
    /// Whether the bot was addressed — the only thing that lets a group turn
    /// through.
    mentioned: bool,
    /// False when the group's @ list could not be read at all.
    mentions_known: bool,
}

/// One picture as a data URL.
///
/// Both an OpenAI content part and this endpoint read it without a second
/// fetch, and the type travels with the bytes so the service never has to guess
/// at a format from the extension.
fn image_data_url(content_type: &str, bytes: &[u8]) -> String {
    format!("data:{content_type};base64,{}", STANDARD.encode(bytes))
}

/// Percent-encode one value for a query string, keeping the unreserved set.
///
/// The path is a Windows path with backslashes and often a Chinese folder name,
/// so it cannot be pasted into a URL as it is.
fn encode_query_value(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                encoded.push(byte as char);
            }
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

/// The image type the bytes themselves are, if they are an image at all.
fn image_magic(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(&[0x89, b'P', b'N', b'G']) {
        return Some("image/png");
    }
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some("image/jpeg");
    }
    if bytes.starts_with(b"GIF8") {
        return Some("image/gif");
    }
    if bytes.len() > 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    None
}

/// The file extension an uploaded picture is staged under. The bytes decide the
/// real format when the job runs; this only keeps the staged name readable.
fn image_extension(mime: &str) -> &'static str {
    match mime {
        "image/png" => "png",
        "image/jpeg" => "jpg",
        "image/gif" => "gif",
        "image/webp" => "webp",
        _ => "png",
    }
}

/// The `content` field of one request: a plain string for text, and the
/// content-parts array as soon as a picture travels with it.
fn prompt_content(prompt: &CowagentPrompt) -> Value {
    if prompt.images.is_empty() {
        return Value::String(prompt.text.clone());
    }
    let mut parts = vec![json!({"type": "text", "text": prompt.text})];
    for url in &prompt.images {
        parts.push(json!({"type": "image_url", "image_url": {"url": url}}));
    }
    Value::Array(parts)
}

/// The assistant turn of one completion.
///
/// The service is a separate process that can be upgraded on its own, so every
/// part of the path is checked rather than assumed: a missing `choices`, an
/// empty list, a `content` that is neither a string nor a content-parts array,
/// and a turn with no usable part each produce a named error, never a panic and
/// never a half-sent message.
fn reply_from_completion(payload: &Value) -> Result<CowagentReply> {
    let message = payload
        .pointer("/choices/0/message")
        .context("cowagent_invalid_response")?;
    // A turn that only hands a picture to its own channel can come back with no
    // `content` at all (or an explicit null): the answer is entirely in the tool
    // trace, so a missing text field is empty text rather than a broken response.
    let mut text = String::new();
    let mut images = Vec::new();
    match message.get("content") {
        None | Some(Value::Null) => {}
        Some(Value::String(value)) => text.push_str(value),
        Some(Value::Array(parts)) => {
            for part in parts {
                match part.get("type").and_then(Value::as_str) {
                    Some("text") => {
                        if let Some(value) = part.get("text").and_then(Value::as_str) {
                            text.push_str(value);
                        }
                    }
                    Some("image_url") => {
                        // A picture part without a URL is a malformed turn, not a
                        // partial one: there is nothing to report and nothing to
                        // send, so it fails like a missing content.
                        let url = part
                            .pointer("/image_url/url")
                            .and_then(Value::as_str)
                            .context("cowagent_invalid_response")?;
                        images.push(CowagentPicture::Url(url.to_owned()));
                    }
                    // A part type this build does not know is skipped: a service
                    // may add one, and failing the turn over it would drop an
                    // answer that is otherwise fine.
                    _ => {}
                }
            }
        }
        // Any other shape is a really malformed turn: it says it has content and
        // that content is not text, parts or null, which this build cannot read.
        Some(_) => anyhow::bail!("cowagent_invalid_response"),
    }
    // A picture the service handed its own channel never reaches `content`; the
    // only trace of it is the `send` tool it ran, whose result names the file.
    images.extend(pictures_from_tool_trace(message));
    let text = text.trim();
    if text.is_empty() && images.is_empty() {
        anyhow::bail!("cowagent_empty_reply");
    }
    Ok(CowagentReply {
        text: (!text.is_empty()).then(|| truncate_reply(text)),
        images,
    })
}

/// The pictures one turn's tool trace says were sent.
///
/// Each `send` run leaves a `tool_result` whose `result` is a JSON string, not an
/// object, so it is parsed a second time. Anything that is not a successful
/// image send is skipped: a turn can carry a file, a voice note or a failed
/// call, and none of those is a picture this path can send.
fn pictures_from_tool_trace(message: &Value) -> Vec<CowagentPicture> {
    let Some(trace) = message.get("tool_trace").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut pictures = Vec::new();
    for entry in trace {
        if entry.get("name").and_then(Value::as_str) != Some("send") {
            continue;
        }
        if entry
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|status| status != "success")
        {
            continue;
        }
        let Some(result) = entry.get("result").and_then(Value::as_str) else {
            continue;
        };
        let Ok(reported) = serde_json::from_str::<Value>(result) else {
            continue;
        };
        if reported.get("type").and_then(Value::as_str) != Some("file_to_send") {
            continue;
        }
        if reported.get("file_type").and_then(Value::as_str) != Some("image") {
            continue;
        }
        let Some(path) = reported.get("path").and_then(Value::as_str) else {
            continue;
        };
        let path = path.trim();
        if path.is_empty() {
            continue;
        }
        pictures.push(CowagentPicture::File(path.to_owned()));
    }
    pictures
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
#[path = "cowagent_worker/first_run_tests.rs"]
mod first_run_tests;
#[cfg(test)]
#[path = "cowagent_worker/test_support.rs"]
mod test_support;

#[cfg(test)]
mod tests {
    use super::test_support::*;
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
                    (
                        "local_type".into(),
                        wechat_profile::SqlValue::Integer("2".into()),
                    ),
                    ("flag".into(), wechat_profile::SqlValue::Integer("2".into())),
                    ("delete_flag".into(), wechat_profile::SqlValue::Null),
                    (
                        "is_in_chat_room".into(),
                        wechat_profile::SqlValue::Integer("1".into()),
                    ),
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
                    (
                        "owner".to_string(),
                        wechat_profile::SqlValue::Text("synthetic_self".into()),
                    ),
                    (
                        "ext_buffer".to_string(),
                        wechat_profile::SqlValue::Blob(STANDARD.encode(&packed)),
                    ),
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
        let mention =
            format!("<msgsource><atuserlist>{asker},synthetic_self</atuserlist></msgsource>");
        core.apply_sync_command(
            "one",
            &cowagent_add(
                room,
                "member_a:\n@机器人 今天几点开门？",
                &mention,
                202,
                101,
            ),
            "cowagent-group-mentioned",
            "live",
        )
        .unwrap();
        let asked = committed(&store, room);
        let incoming = core
            .cowagent_incoming_message("one", room, asked["messageId"].as_str().unwrap())
            .unwrap();
        assert!(
            incoming.mentioned && incoming.mentions_known,
            "the @ is read from atuserlist"
        );

        core.cowagent_answer("one", &stored, &asked)
            .await
            .expect("a mentioned room message is answered");
        assert_eq!(
            replies(&store, room),
            1,
            "the service answered exactly once"
        );
        let replied = store
            .newest_events("one", 200)
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == "cowagent.replied")
            .filter(|event| event.data["threadId"] == room)
            .next_back()
            .unwrap();
        assert_eq!(
            replied.data["mentioned"], true,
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
        let payload: crate::runtime::SendPayload = serde_json::from_slice(
            &core
                .vault
                .open_record("one", "send-payload", &sealed)
                .unwrap(),
        )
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
            resolved
                .source
                .contains(&format!("<atuserlist>{asker}</atuserlist>")),
            "the wire @ list carries the asker: {}",
            resolved.source
        );
    }

    /// The retry exists for exactly two momentary causes: a profile rewritten
    /// under the read, and a copy that could not be taken at all. Each case
    /// below is what falsifies it — without the retry the recovered assertions
    /// fail, with an over-eager retry the permanent one does, and with no
    /// ceiling the never-clearing ones hang instead of reporting.
    #[test]
    fn a_momentary_profile_failure_is_read_again_but_other_failures_are_not() {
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

        // A snapshot that could not be taken is the other momentary cause, and
        // it takes the same path: the same budget, the same gap, one more try.
        let mut attempts = 0;
        let recovered = with_profile_retry(Duration::from_secs(1), Duration::ZERO, || {
            attempts += 1;
            if attempts == 1 {
                Err(wechat_profile::ProfileError::Io(std::io::Error::other("held open")).into())
            } else {
                Ok("row")
            }
        })
        .unwrap();
        assert_eq!(recovered, "row");
        assert_eq!(attempts, 2, "an io failure is retried exactly once more");

        // A permanent failure must not be retried at all, or every broken key
        // would hold the worker for the whole budget before reporting.
        let mut attempts = 0;
        let error = with_profile_retry(Duration::from_secs(1), Duration::ZERO, || {
            attempts += 1;
            Err::<(), anyhow::Error>(wechat_profile::ProfileError::KeysMissing.into())
        })
        .unwrap_err();
        assert_eq!(
            attempts, 1,
            "a non-transient failure is reported on the first try"
        );
        assert!(error.to_string().contains("protected keys file is missing"));

        // A race that never clears gives up inside the budget instead of hanging.
        let mut attempts = 0;
        let started = std::time::Instant::now();
        let error = with_profile_retry(
            Duration::from_millis(120),
            Duration::from_millis(20),
            || {
                attempts += 1;
                Err::<(), anyhow::Error>(wechat_profile::ProfileError::SourceChanged.into())
            },
        )
        .unwrap_err();
        assert!(attempts > 1, "it kept trying while the budget lasted");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "it stopped at the budget, not somewhere open-ended"
        );
        assert!(error.to_string().contains("profile changed"));

        // The io cause obeys the same ceiling: it retries while the budget
        // lasts and then reports, rather than blocking the worker forever.
        let mut attempts = 0;
        let started = std::time::Instant::now();
        let error = with_profile_retry(
            Duration::from_millis(120),
            Duration::from_millis(20),
            || {
                attempts += 1;
                Err::<(), anyhow::Error>(
                    wechat_profile::ProfileError::Io(std::io::Error::other("held open")).into(),
                )
            },
        )
        .unwrap_err();
        assert!(
            attempts > 1,
            "the io failure is retried while the budget lasts"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the io failure stops at the same budget"
        );
        assert!(error
            .to_string()
            .contains("profile filesystem operation failed"));
    }

    #[tokio::test]
    async fn a_data_url_is_decoded_and_any_other_url_is_refused() {
        let (_temporary, _store, core) = cowagent_fixture();
        let (bytes, mime) = core
            .cowagent_fetch_reply_image(
                "http://127.0.0.1:1",
                &CowagentPicture::Url("data:image/png;base64,iVBORw==".into()),
            )
            .await
            .unwrap();
        assert_eq!(bytes, vec![0x89, b'P', b'N', b'G']);
        assert_eq!(mime, "image/png");

        // Each of these is a shape this path refuses rather than guesses at: a
        // non-image type, broken base64, a data URL without base64, and schemes
        // it never fetches. A picture that reaches WeChat because of a guess
        // would be worse than one reported unsent.
        for url in [
            "data:text/plain;base64,aGk=",
            "data:image/png;base64,!!!",
            "data:image/png,notbase64",
            "file:///etc/passwd",
            "ftp://example.test/a.png",
        ] {
            let error = core
                .cowagent_fetch_reply_image("http://127.0.0.1:1", &CowagentPicture::Url(url.into()))
                .await
                .unwrap_err()
                .to_string();
            assert!(
                error.starts_with("cowagent_image_"),
                "{url} produced {error}"
            );
        }
    }

    #[tokio::test]
    async fn a_file_picture_is_read_through_the_service_file_route() {
        let (_temporary, _store, core) = cowagent_fixture();
        // Nothing listens on port 1, so this proves the path goes out over HTTP
        // rather than opening the file locally.
        let error = core
            .cowagent_fetch_reply_image(
                "http://127.0.0.1:1",
                &CowagentPicture::File(r"C:\cow\knowledge\a.png".into()),
            )
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(error, "cowagent_image_download_failed");
    }

    #[test]
    fn only_real_image_bytes_pass_the_magic_check() {
        assert_eq!(
            image_magic(&[0x89, b'P', b'N', b'G', 0, 0]),
            Some("image/png")
        );
        assert_eq!(image_magic(&[0xFF, 0xD8, 0xFF, 0xE0]), Some("image/jpeg"));
        assert_eq!(image_magic(b"GIF89a...."), Some("image/gif"));
        assert_eq!(
            image_magic(b"RIFF\x00\x00\x00\x00WEBPVP8 "),
            Some("image/webp")
        );
        // The point of the check: a path the model chose is not trusted to be an
        // image just because the header said so.
        assert_eq!(image_magic(b"#!/bin/sh\n"), None);
        assert_eq!(image_magic(b""), None);
        assert_eq!(image_magic(b"RIFF\x00\x00\x00\x00WAVEfmt "), None);
    }

    #[test]
    fn a_picture_only_turn_without_content_is_still_a_reply() {
        // CowAgent can answer a picture-only turn with no `content` at all: the
        // message holds just the `send` tool it ran. That is a complete answer,
        // and failing it as `cowagent_invalid_response` would drop the picture.
        let sent = || {
            json!([{
                "type": "tool_result",
                "name": "send",
                "result": "{\"type\":\"file_to_send\",\"file_type\":\"image\",
                            \"path\":\"C:\\\\Users\\\\Administrator\\\\cow\\\\a.png\",\"size\":93371}",
                "status": "success"
            }])
        };

        let absent = reply_from_completion(&json!({
            "choices": [{"message": {"tool_trace": sent()}}]
        }))
        .expect("a turn with no content but a sent picture is a reply");
        assert_eq!(absent.text, None);
        assert_eq!(absent.images.len(), 1);
        assert!(matches!(absent.images[0], CowagentPicture::File(_)));

        let null = reply_from_completion(&json!({
            "choices": [{"message": {"content": null, "tool_trace": sent()}}]
        }))
        .expect("an explicit null content is the same as a missing one");
        assert_eq!(null.text, None);
        assert_eq!(null.images.len(), 1);

        // No content and no picture is still an empty turn, not an error path
        // that pretends something arrived.
        let error = reply_from_completion(&json!({"choices": [{"message": {}}]}))
            .expect_err("nothing to say and nothing to send");
        assert_eq!(error.to_string(), "cowagent_empty_reply");

        // Text still behaves exactly as before when it is present.
        let text = reply_from_completion(&json!({
            "choices": [{"message": {"content": "图已发送", "tool_trace": sent()}}]
        }))
        .unwrap();
        assert_eq!(text.text.as_deref(), Some("图已发送"));
        assert_eq!(text.images.len(), 1);
    }

    #[test]
    fn a_sent_file_becomes_a_picture_from_the_tool_trace() {
        let trace = |entries: Value| {
            reply_from_completion(&json!({
                "choices": [{"message": {"content": "图已发送", "tool_trace": entries}}]
            }))
        };

        // One `send` run: its result is a JSON string, so it is parsed a second
        // time and the path it names becomes the picture to send.
        let one = trace(json!([{
            "type": "tool_result",
            "name": "send",
            "arguments": {"path": "knowledge/assets/generic-setup/generic-config-card.png"},
            "result": "{\"type\":\"file_to_send\",\"file_type\":\"image\",
                        \"path\":\"C:\\\\Users\\\\Administrator\\\\cow\\\\knowledge\\\\assets\\\\generic-setup\\\\generic-config-card.png\",
                        \"file_name\":\"generic-config-card.png\",\"mime_type\":\"image/png\",\"size\":93371}",
            "status": "success"
        }]))
        .unwrap();
        assert_eq!(
            one.images,
            vec![CowagentPicture::File(
                r"C:\Users\Administrator\cow\knowledge\assets\generic-setup\generic-config-card.png"
                    .into()
            )]
        );

        // Two sends in one turn keep their order: a reply that carries the step
        // one and step two pictures must not arrive reversed or half-missing.
        let two = trace(json!([
            {"name": "send", "status": "success",
             "result": "{\"type\":\"file_to_send\",\"file_type\":\"image\",\"path\":\"C:\\\\a.png\"}"},
            {"name": "send", "status": "success",
             "result": "{\"type\":\"file_to_send\",\"file_type\":\"image\",\"path\":\"C:\\\\b.png\"}"}
        ]))
        .unwrap();
        assert_eq!(
            two.images,
            vec![
                CowagentPicture::File(r"C:\a.png".into()),
                CowagentPicture::File(r"C:\b.png".into())
            ]
        );

        // Everything below is a trace that is not an image send, and each one is
        // skipped rather than failing the turn: a file, a voice note, a failed
        // call, a result that is not JSON, and a missing path.
        let skipped = trace(json!([
            {"name": "send", "status": "success",
             "result": "{\"type\":\"file_to_send\",\"file_type\":\"file\",\"path\":\"C:\\\\a.pdf\"}"},
            {"name": "send", "status": "success",
             "result": "{\"type\":\"file_to_send\",\"file_type\":\"voice\",\"path\":\"C:\\\\a.mp3\"}"},
            {"name": "send", "status": "error",
             "result": "{\"type\":\"file_to_send\",\"file_type\":\"image\",\"path\":\"C:\\\\a.png\"}"},
            {"name": "send", "status": "success", "result": "not json"},
            {"name": "send", "status": "success",
             "result": "{\"type\":\"file_to_send\",\"file_type\":\"image\",\"path\":\"  \"}"},
            {"name": "bash", "status": "success", "result": "{\"type\":\"file_to_send\",\"file_type\":\"image\",\"path\":\"C:\\\\a.png\"}"}
        ]))
        .unwrap();
        assert!(skipped.images.is_empty());
        assert_eq!(skipped.text.as_deref(), Some("图已发送"));

        // No trace at all is the ordinary text answer, not an error.
        let none =
            reply_from_completion(&json!({"choices": [{"message": {"content": "收到"}}]})).unwrap();
        assert!(none.images.is_empty());
    }

    /// Reads one real picture through a running CowAgent's file route.
    ///
    /// Skipped unless `COWAGENT_TEST_ENDPOINT` and `COWAGENT_TEST_IMAGE` are set,
    /// the second being an absolute path on the CowAgent machine. This is the
    /// step that proves the bytes travel over HTTP and come back as an image.
    #[tokio::test]
    async fn a_real_picture_is_fetched_from_the_service_file_route() {
        let (Ok(endpoint), Ok(path)) = (
            std::env::var("COWAGENT_TEST_ENDPOINT"),
            std::env::var("COWAGENT_TEST_IMAGE"),
        ) else {
            eprintln!("skipping: COWAGENT_TEST_ENDPOINT / COWAGENT_TEST_IMAGE are not set");
            return;
        };
        let (_temporary, _store, core) = cowagent_fixture();
        let (bytes, mime) = core
            .cowagent_fetch_reply_image(&endpoint, &CowagentPicture::File(path.clone()))
            .await
            .expect("the file route returns the picture");
        assert!(bytes.len() > 1024, "a real picture, not an error page");
        assert_eq!(mime, image_magic(&bytes).expect("the bytes are an image"));
        eprintln!("fetched {} bytes of {mime} from {path}", bytes.len());
    }

    #[test]
    fn a_picture_keeps_a_readable_extension() {
        assert_eq!(image_extension("image/png"), "png");
        assert_eq!(image_extension("image/jpeg"), "jpg");
        assert_eq!(image_extension("image/gif"), "gif");
        assert_eq!(image_extension("image/webp"), "webp");
        // An unknown type still gets a staged name; the job checks the bytes.
        assert_eq!(image_extension("application/octet-stream"), "png");
    }

    #[test]
    fn a_picture_travels_as_a_data_url_and_a_content_part() {
        // The bytes are inlined under the type they were stored with; a service
        // reading it must not have to sniff the format.
        assert_eq!(
            image_data_url("image/png", &[0x89, b'P', b'N', b'G']),
            "data:image/png;base64,iVBORw=="
        );

        // Text alone stays the plain string every service accepts.
        let text_only = CowagentPrompt {
            text: "你好".into(),
            images: Vec::new(),
        };
        assert_eq!(prompt_content(&text_only), json!("你好"));

        // One picture turns it into the parts array, text first.
        let with_picture = CowagentPrompt {
            text: "看图".into(),
            images: vec!["data:image/png;base64,AA".into()],
        };
        assert_eq!(
            prompt_content(&with_picture),
            json!([
                {"type": "text", "text": "看图"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,AA"}},
            ])
        );
    }

    #[test]
    fn a_completion_becomes_the_text_and_pictures_it_carries() {
        // A plain string content is the shape every service speaks.
        let plain =
            reply_from_completion(&json!({"choices": [{"message": {"content": "  收到  "}}]}))
                .unwrap();
        assert_eq!(plain.text.as_deref(), Some("收到"));
        assert!(plain.images.is_empty());

        // Content parts are what a service uses once it answers with pictures.
        // Failing the whole turn over the array would lose a fine answer, so the
        // text and the picture both have to survive.
        let parts = reply_from_completion(&json!({"choices": [{"message": {"content": [
            {"type": "text", "text": "  看图  "},
            {"type": "image_url", "image_url": {"url": "data:image/png;base64,AA"}},
        ]}}]}))
        .unwrap();
        assert_eq!(parts.text.as_deref(), Some("看图"));
        assert_eq!(
            parts.images,
            vec![CowagentPicture::Url("data:image/png;base64,AA".into())]
        );

        // A picture with no sentence is a real answer, not an empty one.
        let picture_only = reply_from_completion(&json!({"choices": [{"message": {"content": [
            {"type": "image_url", "image_url": {"url": "https://example.test/a.png"}},
        ]}}]}))
        .unwrap();
        assert_eq!(picture_only.text, None);
        assert_eq!(picture_only.images.len(), 1);

        // Every one of these is a service that is not speaking the protocol, and
        // each must fail with a reason rather than an empty reply.
        for body in [
            json!({}),
            json!({"choices": []}),
            json!({"choices": [{}]}),
            json!({"choices": [{"message": {}}]}),
            json!({"choices": [{"message": {"content": 42}}]}),
            json!({"choices": [{"message": {"content": null}}]}),
            json!({"choices": [{"message": {"content": "   "}}]}),
            json!({"choices": [{"message": {"content": []}}]}),
            json!({"choices": [{"message": {"content": [{"type": "text", "text": "  "}]}}]}),
            json!({"choices": [{"message": {"content": [{"type": "image_url", "image_url": {}}]}}]}),
        ] {
            let error = reply_from_completion(&body).unwrap_err().to_string();
            assert!(
                error == "cowagent_invalid_response" || error == "cowagent_empty_reply",
                "{body} produced {error}"
            );
        }
    }

    #[test]
    fn an_image_message_becomes_a_picture_prompt_and_not_text() {
        let (_temporary, store, core) = cowagent_fixture();
        core.apply_sync_command(
            "one",
            &cowagent_add_image("peer", 301, 100),
            "cowagent-image-inbound",
            "live",
        )
        .unwrap();
        let data = committed(&store, "peer");
        let message_id = data["messageId"].as_str().unwrap();
        let incoming = core
            .cowagent_incoming_message("one", "peer", message_id)
            .unwrap();
        // The row is the only place the type lives, so recognising a picture has
        // to come from it rather than from the event.
        assert!(incoming.image, "type 3 must be read as a picture");
        assert_eq!(incoming.text, None, "an image carries no prompt text");
        // A direct chat needs no @, so the picture may wake the bot at all.
        assert!(incoming.mentioned && incoming.mentions_known);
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
            CowagentSettings {
                enabled: false,
                ..complete.clone()
            },
            CowagentSettings {
                endpoint: String::new(),
                ..complete.clone()
            },
            CowagentSettings {
                api_key_present: false,
                ..complete.clone()
            },
            CowagentSettings {
                allowlist: vec![],
                ..complete.clone()
            },
        ] {
            assert!(!broken.is_usable());
        }
    }
}
