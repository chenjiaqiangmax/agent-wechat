//! Account routes for scheduled group messages.
//!
//! A task is edited whole: the client reads one, changes what it needs and
//! writes it back, so the server never guesses which fields a caller meant to
//! keep. Creating a task also computes its first slot, and toggling `enabled`
//! recomputes it, so a task switched on at noon for 09:00 waits until tomorrow.
use super::*;
use axum::extract::rejection::JsonRejection;
use wechat_store::broadcast::BroadcastTask;
use wechat_store::unix_seconds;

/// What a client sends when it writes a task.
///
/// The server owns the id, the timestamps, the next slot and the last result, so
/// a client never has to send them and whatever it does send is discarded.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TaskInput {
    enabled: bool,
    schedule_kind: String,
    time_of_day: String,
    #[serde(default)]
    weekdays: String,
    #[serde(default)]
    text: String,
    // `null` and a missing field both mean "text only".
    #[serde(default, deserialize_with = "null_as_none")]
    attachment: Option<wechat_store::broadcast::BroadcastAttachment>,
    targets: Vec<String>,
}

/// The list envelope, so the shape a caller reads is the shape the docs describe.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TaskList {
    items: Vec<BroadcastTask>,
}

/// The result of deleting a task that existed.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Removal {
    removed: bool,
}

/// One manual run: every target with its own outcome.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct RunResult {
    results: Vec<wechat_store::broadcast::BroadcastTargetResult>,
}

impl TaskInput {
    fn into_task(self, existing: Option<BroadcastTask>) -> BroadcastTask {
        let stamp = wechat_store::broadcast::timestamp();
        BroadcastTask {
            id: existing.as_ref().map(|t| t.id.clone()).unwrap_or_default(),
            enabled: self.enabled,
            schedule_kind: self.schedule_kind,
            time_of_day: self.time_of_day,
            weekdays: self.weekdays,
            text: self.text,
            attachment: self.attachment,
            targets: self.targets,
            created_at: existing.as_ref().map(|t| t.created_at.clone()).unwrap_or(stamp.clone()),
            updated_at: stamp,
            last_run_at: existing.as_ref().and_then(|t| t.last_run_at),
            next_run_at: existing.as_ref().and_then(|t| t.next_run_at),
            last_result: existing.as_ref().and_then(|t| t.last_result.clone()),
        }
    }
}

/// Save a task, turning a validation failure into a client error.
///
/// A task the store refuses is the caller's mistake (an empty text with no
/// attachment, a bad time, a non-group target), so it answers 400 with the
/// store's own reason instead of a generic failure.
/// Accept an explicit `null` for an optional field.
///
/// `Option<T>` alone rejects some clients' explicit null when a companion
/// `default` is present, so both shapes mean the same thing here.
fn null_as_none<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}

pub(super) fn routes() -> Router<App> {
    Router::new()
        .api_route(
            "/v1/accounts/{a}/broadcast-tasks",
            get(list).post(create),
        )
        .api_route(
            "/v1/accounts/{a}/broadcast-tasks/{id}",
            get(one).patch(update).delete(remove),
        )
        .api_route("/v1/accounts/{a}/broadcast-tasks/{id}/run", post(run_now))
}

async fn list(
    State(app): State<App>,
    Extension(c): Extension<Claims>,
    Path(a): Path<String>,
) -> ApiResult<Json<Value>> {
    c.require(Some(&a), "read")?;
    let store = app.core.store.clone();
    let tasks = work(move || store.broadcast_tasks(&a)).await?;
    Ok(Json(json!(TaskList { items: tasks })))
}

async fn one(
    State(app): State<App>,
    Extension(c): Extension<Claims>,
    Path((a, id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    c.require(Some(&a), "read")?;
    let store = app.core.store.clone();
    let (a, id) = (a.clone(), id.clone());
    match work(move || store.broadcast_task(&a, &id)).await? {
        Some(task) => Ok(Json(json!(task))),
        None => Err(ApiError(StatusCode::NOT_FOUND, "broadcast_task_not_found")),
    }
}

async fn create(
    State(app): State<App>,
    Extension(c): Extension<Claims>,
    Path(a): Path<String>,
    body: Result<Json<TaskInput>, JsonRejection>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    c.require(Some(&a), "send")?;
    let Json(input) = body.map_err(|_| ApiError(StatusCode::BAD_REQUEST, "invalid_request"))?;
    let task = wechat_store::broadcast::prepare_new_task(input.into_task(None), unix_seconds());
    let (store, saved) = (app.core.store.clone(), task.clone());
    work(move || store.save_broadcast_task(&a, &saved)).await?;
    Ok((StatusCode::CREATED, Json(json!(task))))
}

async fn update(
    State(app): State<App>,
    Extension(c): Extension<Claims>,
    Path((a, id)): Path<(String, String)>,
    body: Result<Json<TaskInput>, JsonRejection>,
) -> ApiResult<Json<Value>> {
    c.require(Some(&a), "send")?;
    let Json(input) = body.map_err(|_| ApiError(StatusCode::BAD_REQUEST, "invalid_request"))?;
    let store = app.core.store.clone();
    let (aq, idq) = (a.clone(), id.clone());
    let existing = work(move || store.broadcast_task(&aq, &idq))
        .await?
        .ok_or(ApiError(StatusCode::NOT_FOUND, "broadcast_task_not_found"))?;
    let mut task = input.into_task(Some(existing.clone()));
    // Switching a task on, or moving its schedule, must not fire a slot that
    // already passed while it was off.
    let unchanged = existing.enabled
        && task.enabled
        && task.schedule_kind == existing.schedule_kind
        && task.time_of_day == existing.time_of_day
        && task.weekdays == existing.weekdays;
    task.next_run_at = Some(match existing.next_run_at {
        Some(next) if unchanged => next,
        _ => wechat_store::broadcast::first_run(&task, unix_seconds()),
    });
    let (store, saved) = (app.core.store.clone(), task.clone());
    work(move || store.save_broadcast_task(&a, &saved)).await?;
    Ok(Json(json!(task)))
}

async fn remove(
    State(app): State<App>,
    Extension(c): Extension<Claims>,
    Path((a, id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    c.require(Some(&a), "send")?;
    let store = app.core.store.clone();
    let (aq, idq) = (a.clone(), id.clone());
    if !work(move || store.remove_broadcast_task(&aq, &idq)).await? {
        return Err(ApiError(StatusCode::NOT_FOUND, "broadcast_task_not_found"));
    }
    Ok(Json(json!(Removal { removed: true })))
}

/// Send a task now without touching its schedule, so an operator can confirm the
/// text, the groups and the attachment before leaving it running.
async fn run_now(
    State(app): State<App>,
    Extension(c): Extension<Claims>,
    Path((a, id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    c.require(Some(&a), "send")?;
    let store = app.core.store.clone();
    let (aq, idq) = (a.clone(), id.clone());
    let mut task = work(move || store.broadcast_task(&aq, &idq))
        .await?
        .ok_or(ApiError(StatusCode::NOT_FOUND, "broadcast_task_not_found"))?;
    // A manual run uses its own slot so it can never collide with the scheduled
    // one, and it rewrites last_result only.
    let slot = unix_seconds();
    // Groups the profile says this account has left are dropped once up front,
    // with one log event, instead of being attempted and refused per target.
    let (sendable, skipped) =
        wechat_core::broadcast_worker::filter_sendable_targets(&app.core, &a, &task.targets);
    app.core.log_skipped_targets(&a, &task.id, &skipped);
    let mut results: Vec<wechat_store::broadcast::BroadcastTargetResult> = skipped
        .iter()
        .map(|(thread, reason)| wechat_store::broadcast::BroadcastTargetResult {
            thread_id: thread.clone(),
            ok: false,
            reason: Some(reason.clone()),
        })
        .collect();
    // The scheduled worker pauses between targets so a long list does not flood
    // the media queue; this route must hold the same beat for the same reason.
    for (index, thread) in sendable.into_iter().enumerate() {
        if index > 0 {
            tokio::time::sleep(wechat_core::broadcast_worker::broadcast_gap()).await;
        }
        let key = format!("broadcast-manual:{}:{}:{}", task.id, slot, thread);
        let outcome = app.core.send_broadcast_now(&a, &task, &thread, &key).await;
        results.push(wechat_store::broadcast::BroadcastTargetResult {
            thread_id: thread,
            ok: outcome.is_ok(),
            reason: outcome.err().map(|e| {
                let text = e.to_string();
                text.chars().take(120).collect()
            }),
        });
    }
    task.last_result = Some(wechat_store::broadcast::BroadcastResult {
        at: unix_seconds(),
        scheduled_at: slot,
        results: results.clone(),
    });
    let (store, saved) = (app.core.store.clone(), task.clone());
    work(move || store.save_broadcast_task(&a, &saved)).await?;
    Ok(Json(json!(RunResult { results })))
}
