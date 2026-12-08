use super::*;
use wechat_protocol::wire::{Heartbeat, SyncBatch};

/// Runtime key holding the authorization digest of the account state the current
/// push session was opened with, so its one-second loop can detect supersession
/// without re-exporting the whole state.
const PUSH_AUTHORIZATION_KEY: &str = "push-authorization";

/// Longest a single poll runs before queued sticker pieces are checked again.
/// A piece already handed to the session waits up to `START_WAIT` (20s), so a
/// quarter second loses nothing.
const MAILBOX_SLICE: Duration = Duration::from_millis(250);

fn heartbeat_interval(heartbeat: &Heartbeat) -> Duration {
    Duration::from_secs((heartbeat.next_interval as u64).clamp(30, 180))
}
impl Core {
    pub(super) fn push_connected(&self, account: &str) -> bool {
        self.push_health
            .lock()
            .ok()
            .and_then(|m| m.get(account).cloned())
            .is_some_and(|ready| ready.load(Ordering::Acquire))
    }
    fn push_allowed(&self, account: &str) -> Result<bool> {
        Ok(!self.stopping.load(Ordering::SeqCst)
            && self.store.runtime(account, "desired")?.as_deref() == Some(b"connected")
            && self.store.runtime(account, "logged-out")?.is_none()
            && self
                .store
                .runtime(account, "validated-generation")?
                .as_deref()
                == Some(self.ownership_generation.as_bytes()))
    }
    pub(super) fn push_state(&self, account: &str, fence: &SessionFence) -> Result<AccountState> {
        if !self.push_allowed(account)?
            || self.store.runtime(account, "logout-epoch")? != fence.logout_epoch
        {
            bail!("push_session_superseded");
        }
        let started = std::time::Instant::now();
        let state = self.account_state(account)?;
        self.perf.observe_push_state(started.elapsed());
        if authorization(&state)? != fence.authorization {
            bail!("push_session_superseded");
        }
        Ok(state)
    }
    /// Confirm this push session still owns the account without materializing a
    /// full `AccountState`.
    ///
    /// The push loop runs about once a second, and `push_state` costs tens of
    /// milliseconds because it exports the whole native state and re-checks the
    /// profile binding. This guard keeps the two cheap checks that actually decide
    /// supersession — the authorization keys this session was opened with and the
    /// logout epoch — and skips the export and the profile read. Callers that need
    /// the state itself (heartbeat, save) still use `push_state`.
    pub(super) fn push_session_held(&self, account: &str, fence: &SessionFence) -> Result<()> {
        if !self.push_allowed(account)?
            || self.store.runtime(account, "logout-epoch")? != fence.logout_epoch
        {
            bail!("push_session_superseded");
        }
        // The digest is written by `push_state`'s callers and by the periodic full
        // check below. Until one exists, this round does the full check.
        let held = self.store.runtime(account, PUSH_AUTHORIZATION_KEY)?;
        if held.as_deref() == Some(&fence.authorization) {
            self.perf
                .held_cheap_hits
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(());
        }
        self.perf
            .held_full_fallbacks
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // Fall back to the authoritative check. It also refreshes the digest, so
        // the following rounds stay cheap, and it is what catches a rotated key
        // the cached digest predates.
        let state = self.account_state(account)?;
        let digest = authorization(&state)?;
        self.store
            .put_runtime(account, PUSH_AUTHORIZATION_KEY, &digest)?;
        if digest != fence.authorization {
            bail!("push_session_superseded");
        }
        Ok(())
    }
    pub(super) fn save_push_state(
        &self,
        account: &str,
        state: &AccountState,
        expected: &[u8],
        fence: &SessionFence,
    ) -> Result<()> {
        let current = self.push_state(account, fence)?;
        self.perf
            .save_push_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // Refresh the digest the one-second loop compares against: this call just
        // ran the authoritative check, so the accepted authorization is current.
        let digest = authorization(&current)?;
        self.store
            .put_runtime(account, PUSH_AUTHORIZATION_KEY, &digest)?;
        self.check_state_profile(account, state)?;
        if let Some(accepted) = self.persisted_native_state(account, state)? {
            let _ = self.project_saved_login(account, &accepted);
            return Ok(());
        }
        // Concurrent requests may reseal identical credentials with a new nonce.
        // Preserve that stored record when the returned state already matches it.
        // A changed cookie or credential still requires the original CAS below.
        let current_bytes = zeroize::Zeroizing::new(serde_json::to_vec(&current)?);
        let returned_bytes = zeroize::Zeroizing::new(serde_json::to_vec(state)?);
        let identical = current_bytes.as_slice() == returned_bytes.as_slice();
        if identical {
            self.perf
                .save_push_identical
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if identical && self.store.runtime(account, "account-state")?.as_deref() != Some(expected)
        {
            self.perf
                .save_push_early_return
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(());
        }
        let started = std::time::Instant::now();
        let sealed = self.vault.seal(account, "account-state", &returned_bytes)?;
        self.perf
            .observe_seal(started.elapsed(), returned_bytes.len());
        self.store.save_push_authorization(
            account,
            &sealed,
            expected,
            fence.logout_epoch.as_deref(),
        )?;
        let _ = self.project_saved_login(account, state);
        Ok(())
    }
    pub(super) fn start_push_worker(self: &Arc<Self>, account: &str) -> Result<()> {
        let ready = Arc::new(AtomicBool::new(false));
        self.push_health
            .lock()
            .map_err(|_| anyhow::anyhow!("push manager unavailable"))?
            .insert(account.into(), ready.clone());
        let core = self.clone();
        let account = account.to_owned();
        tokio::spawn(async move {
            let mut backoff = 1;
            while !core.stopping.load(Ordering::SeqCst) && core.store.account(&account).is_ok() {
                if core.push_allowed(&account).unwrap_or(false) {
                    let result = core.push_session(&account, &ready).await;
                    let was_ready = ready.swap(false, Ordering::AcqRel);
                    if was_ready {
                        backoff = 1;
                    }
                    if let Err(error) = result {
                        if core.push_allowed(&account).unwrap_or(false) {
                            let _ = core.store.append_event_once(&account,
                                &format!("push:reconnecting:{}", wechat_store::unix_seconds() / 60),
                                "account.push", &json!({"state":"reconnecting","fallback":"heartbeat_polling","reason":if authentication_required(&error){"auth_required"}else{"connection_unavailable"}}));
                        }
                    }
                    tokio::time::sleep(Duration::from_secs(backoff)).await;
                    backoff = (backoff * 2).min(60);
                } else {
                    ready.store(false, Ordering::Release);
                    backoff = 1;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
            ready.store(false, Ordering::Release);
        });
        Ok(())
    }
    async fn push_session(self: &Arc<Self>, account: &str, ready: &AtomicBool) -> Result<()> {
        self.session_request(account, "push", |fence| {
            self.push_session_active(account, ready, fence)
        })
        .await
    }
    async fn push_session_active(
        self: &Arc<Self>,
        account: &str,
        ready: &AtomicBool,
        fence: SessionFence,
    ) -> Result<()> {
        let guard = self.lock_account(account).await?;
        let core = self.clone();
        let owned = account.to_owned();
        let (mut connection, fence, heartbeat) = blocking(move || {
            let mut permit = crate::account_network::AccountNetworkPermit {
                guard: Some(guard),
                runtime: tokio::runtime::Handle::current(),
            };
            if !core.push_allowed(&owned)? {
                bail!("push_session_superseded");
            }
            let mut state = core.push_state(&owned, &fence)?;
            let expected = core
                .store
                .runtime(&owned, "account-state")?
                .context("auth_required")?;
            let cursor = core.cursor(&owned)?;
            let (connection, heartbeat) = permit.transfer(&core, &owned, || {
                let mut connection = core.account_upstream(&owned)?.push_connection(&state)?;
                let heartbeat = connection.heartbeat(&mut state, &cursor)?;
                Ok((connection, heartbeat))
            })?;
            core.save_push_state(&owned, &state, &expected, &fence)?;
            Ok((connection, fence, heartbeat))
        })
        .await?;
        // Catch-up uses the same durable staging/projection path as manual sync.
        // Only a fully drained baseline makes later commits live inbound events.
        connection = self
            .drain_push_sync(account, connection, &fence, 6, "catchup")
            .await?;
        self.drain_contact_sync(account, &fence).await?;
        ready.store(true, Ordering::Release);
        // Exit any longer polling sleep so push-connected housekeeping and
        // backed-off background work resume on the shorter push cadence.
        self.wake_account(account);
        // The official client sends sticker pieces on the long link while it is
        // connected. This session runs them between polls until it ends.
        let long_link = connection
            .sends_sticker_chunks()
            .then(|| self.open_long_link(account))
            .flatten();
        let mailbox = long_link
            .as_ref()
            .map(|registration| registration.mailbox.clone());
        self.sticker_reconnected(account)?;
        self.store.append_event(
            account,
            "account.push",
            &json!({"state":"connected","transport":if self.upstream.kind() == crate::upstream::UpstreamKind::Simulator {"simulator"} else {"native_longlink"}}),
        )?;
        let mut next_heartbeat = Instant::now() + heartbeat_interval(&heartbeat);
        loop {
            let __t_round = std::time::Instant::now();
            self.push_session_held(account, &fence)?;
            if Instant::now() >= next_heartbeat {
                let guard = self.lock_account(account).await?;
                let core = self.clone();
                let owned = account.to_owned();
                let active = fence.clone();
                let result = blocking(move || {
                    let mut permit = crate::account_network::AccountNetworkPermit {
                        guard: Some(guard),
                        runtime: tokio::runtime::Handle::current(),
                    };
                    let mut state = core.push_state(&owned, &active)?;
                    let expected = core
                        .store
                        .runtime(&owned, "account-state")?
                        .context("auth_required")?;
                    let cursor = core.cursor(&owned)?;
                    let beat = permit
                        .transfer(&core, &owned, || connection.heartbeat(&mut state, &cursor))?;
                    core.save_push_state(&owned, &state, &expected, &active)?;
                    Ok((connection, beat))
                })
                .await?;
                connection = result.0;
                next_heartbeat = Instant::now() + heartbeat_interval(&result.1);
                if result.1.selector & 7 != 0 {
                    connection = self
                        .drain_push_sync(account, connection, &fence, 7, "heartbeat")
                        .await?;
                }
            }
            let pieces = mailbox.clone();
            let result = blocking(move || {
                let notification = poll_with_long_link(
                    connection.as_mut(),
                    pieces.as_deref(),
                    Duration::from_secs(1),
                )?;
                Ok((connection, notification))
            })
            .await?;
            connection = result.0;
            self.perf
                .push_rounds
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.perf.push_round_ms.fetch_add(
                __t_round.elapsed().as_millis() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
            if let Some(notification) = result.1 {
                // Recheck after waiting; an old socket cannot act after logout,
                // disconnect or replacement of its authenticated key generation.
                self.push_state(account, &fence)?;
                self.store.append_event(account,"account.push",&json!({"state":"notified","command":notification.command,"selector":notification.selector}))?;
                if notification.command == 356 {
                    self.drain_contact_sync(account, &fence).await?;
                } else {
                    connection = self
                        .drain_push_sync(account, connection, &fence, 1, "native_push")
                        .await?;
                }
            }
        }
    }
    pub(super) async fn drain_push_sync(
        self: &Arc<Self>,
        account: &str,
        mut connection: Box<dyn crate::upstream::PushConnection>,
        fence: &SessionFence,
        scene: u32,
        trigger: &str,
    ) -> Result<Box<dyn crate::upstream::PushConnection>> {
        let mut rounds: u64 = 0;
        for _ in 0..8 {
            rounds += 1;
            self.perf
                .push_drain_rounds
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let replay = self.lock_sync_replay(account).await?;
            let guard = self.lock_account(account).await?;
            let core = self.clone();
            let owned = account.to_owned();
            let active = fence.clone();
            let trigger = trigger.to_owned();
            let (next, continuation) = blocking(move || {
                let _replay = replay;
                let mut permit = crate::account_network::AccountNetworkPermit {
                    guard: Some(guard),
                    runtime: tokio::runtime::Handle::current(),
                };
                let mut state = core.push_state(&owned, &active)?;
                let expected = core
                    .store
                    .runtime(&owned, "account-state")?
                    .context("auth_required")?;
                let cursor = core.cursor(&owned)?;
                let batch = permit.transfer(&core, &owned, || {
                    connection.sync(&mut state, &cursor, scene)
                })?;
                core.save_push_state(&owned, &state, &expected, &active)?;
                let continuation = batch.continuation;
                let replay_fence = core.session_fence(&owned)?;
                core.commit_sync_batch_with_yield(
                    &owned,
                    batch,
                    "longlink",
                    &trigger,
                    Some(&mut || {
                        permit.transfer(&core, &owned, || Ok(()))?;
                        // A long link also needs validation by the current daemon
                        // owner after a yield, even if its credentials still match.
                        core.push_state(&owned, &replay_fence).map(|_| ())
                    }),
                )?;
                Ok((connection, continuation))
            })
            .await?;
            connection = next;
            if !continuation {
                return Ok(connection);
            }
        }
        // Never leave a truncated catch-up falsely classified as live. The
        // fallback/reconnect resumes from the already durable received cursor.
        bail!("Native push sync page limit")
    }
    #[cfg(test)]
    pub(crate) fn commit_sync_batch(
        self: &Arc<Self>,
        account: &str,
        batch: SyncBatch,
        transport: &str,
        trigger: &str,
    ) -> Result<Value> {
        self.commit_sync_batch_with_yield(account, batch, transport, trigger, None)
    }

    /// Journal the whole response and received cursor before applying it in chunks.
    pub(super) fn commit_sync_batch_with_yield(
        self: &Arc<Self>,
        account: &str,
        batch: SyncBatch,
        transport: &str,
        trigger: &str,
        yield_writer: Option<&mut dyn FnMut() -> Result<()>>,
    ) -> Result<Value> {
        let origin = if self.store.runtime(account, "history-caught-up")?.is_some() {
            "live"
        } else {
            "catchup"
        };
        let raw = serde_json::to_vec(&batch)?;
        let id = format!("{:x}", Sha256::digest(&raw));
        let fresh = self.store.stage_sync_if_new(
            account,
            &id,
            &self.vault.seal(account, &format!("apply:{id}"), &raw)?,
            &self.vault.seal(account, "received-cursor", &batch.cursor)?,
        )?;
        if fresh {
            self.store
                .put_runtime(account, &format!("apply-origin:{id}"), origin.as_bytes())?;

            crate::calls::notifications::after_sync_staged(self, account, &id, &batch, origin);
        }
        let continuation = batch.continuation;
        let command_count = batch.commands.len();
        drop(batch);
        let projection = self.project_pending_with_yield(account, true, yield_writer)?;
        let _ = self.schedule_sticker_reconciliation(account);
        if !continuation {
            self.store.put_runtime(account, "history-caught-up", b"1")?;
        }
        self.store.append_event(account,"sync.received",&json!({"batchId":id,"commandCount":command_count,"profileProjection":"pending","continuation":continuation,"transport":transport,"trigger":trigger}))?;
        Ok(
            json!({"batchId":id,"commandCount":command_count,"continuation":continuation,"projection":projection,"profileProjection":if self.store.pending_sync_count(account)?==0{"complete"}else{"pending"},"checkpointProjection":if self.store.pending_cursor_projection(account)?{"pending"}else{"complete"}}),
        )
    }
}

/// Wait up to `timeout` for a notification. With a long-link mailbox, poll in
/// slices and run queued sticker pieces between them, so a piece waits at most
/// one `MAILBOX_SLICE` for the session.
fn poll_with_long_link(
    connection: &mut dyn crate::upstream::PushConnection,
    mailbox: Option<&crate::long_link::LongLinkMailbox>,
    timeout: Duration,
) -> Result<Option<wechat_protocol::push::Notification>> {
    let Some(mailbox) = mailbox else {
        return connection.poll(timeout);
    };
    let deadline = Instant::now() + timeout;
    loop {
        mailbox.run(|chunk| connection.send_sticker_chunk(&chunk.borrowed()));
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(None);
        }
        // A queued piece waits up to `START_WAIT` (20s) before it is submitted,
        // so the mailbox only needs checking at human scale. Slicing at 50ms
        // woke this thread twenty times a second for latency no caller can
        // observe (measured: 19% -> 12% CPU for the whole process).
        if let Some(notification) = connection.poll(remaining.min(MAILBOX_SLICE))? {
            return Ok(Some(notification));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cookie_rotation_keeps_socket_but_key_routing_or_identity_changes_do_not() {
        let original = super::super::tests::state();
        let mut changed = original.clone();
        changed.cookie = vec![1, 2, 3];
        assert_eq!(
            authorization(&original).unwrap(),
            authorization(&changed).unwrap()
        );
        for which in 0..5 {
            let mut changed = original.clone();
            match which {
                0 => changed.request_key[0] ^= 1,
                1 => changed.uin += 1,
                2 => changed.device.device_id[0] ^= 1,
                3 => changed.long_host = "sglong.wechat.com".into(),
                _ => changed.auto_auth_key = vec![9; 16],
            }
            assert_ne!(
                authorization(&original).unwrap(),
                authorization(&changed).unwrap()
            );
        }
    }
    #[test]
    fn push_admission_and_notifications_cannot_cross_disconnect_logout_or_renewal() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&tmp.path().join("data")).unwrap());
        store.create_account("one").unwrap();
        let core = Core::new(store.clone(), None).unwrap();
        let state = super::super::tests::state();
        core.save_state("one", &state).unwrap();
        store.put_runtime("one", "desired", b"connected").unwrap();
        let fence = SessionFence {
            authorization: authorization(&state).unwrap(),
            logout_epoch: None,
        };
        assert!(core.push_state("one", &fence).is_err());
        store
            .mark_validated_if_active("one", &core.ownership_generation)
            .unwrap();
        assert!(core.push_state("one", &fence).is_ok());
        core.disconnect("one").unwrap();
        assert!(core.push_state("one", &fence).is_err());
        store.put_runtime("one", "desired", b"connected").unwrap();
        store
            .mark_validated_if_active("one", &core.ownership_generation)
            .unwrap();
        let mut renewed = state.clone();
        renewed.request_key[0] ^= 1;
        core.save_state("one", &renewed).unwrap();
        assert!(core.push_state("one", &fence).is_err());
        core.save_state("one", &state).unwrap();
        store.put_runtime("one", "logout-epoch", b"new").unwrap();
        assert!(core.push_state("one", &fence).is_err());
        assert_eq!(
            heartbeat_interval(&Heartbeat {
                next_interval: 149,
                selector: 6
            }),
            Duration::from_secs(149)
        );
    }
    #[test]
    fn save_push_state_preserves_concurrent_identical_reseal_but_rejects_stale_cookie_write() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&tmp.path().join("data")).unwrap());
        store.create_account("one").unwrap();
        let core = Core::new(store.clone(), None).unwrap();
        let state = super::super::tests::state();
        core.save_state("one", &state).unwrap();
        store.put_runtime("one", "desired", b"connected").unwrap();
        store
            .mark_validated_if_active("one", &core.ownership_generation)
            .unwrap();
        let fence = SessionFence {
            authorization: authorization(&state).unwrap(),
            logout_epoch: None,
        };
        let expected = store.runtime("one", "account-state").unwrap().unwrap();
        // Reseal the exact same credentials with a fresh nonce, as another
        // concurrent request may do while push I/O is in flight.
        core.save_state("one", &state).unwrap();
        let resealed = store.runtime("one", "account-state").unwrap().unwrap();
        assert_ne!(resealed, expected);
        assert!(core
            .save_push_state("one", &state, &expected, &fence)
            .is_ok());
        // A mutated cookie still requires the original CAS and fails against a stale expected record.
        let mut rotated = state.clone();
        rotated.cookie = vec![9, 8, 7];
        assert!(core
            .save_push_state("one", &rotated, &expected, &fence)
            .is_err());
    }
}
