//! Account routes for the CowAgent conversation channel.
//!
//! One row per account: where to send, the key to use, and which peers may talk
//! to it. The page replaces the policy whole, so the server never guesses which
//! field a caller meant to keep. The key is the one field with a rule of its own:
//! omitted means "keep what is stored", an empty string clears it, and a value
//! replaces it — and no read ever hands the key back.
use super::*;
use serde_json::json;
use wechat_store::{
    normalize_cowagent_endpoint, CowagentCallInput, CowagentCallSource, CowagentCallStatus,
    CowagentSettings,
};

/// What a client sends when it writes the policy.
///
/// `apiKey` is write-only. It is not part of [`CowagentSettings`] so a read can
/// never echo it by accident.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CowagentInput {
    enabled: bool,
    #[serde(default)]
    endpoint: String,
    #[serde(default)]
    allowlist: Vec<String>,
    /// Omitted keeps the stored key; `""` clears it; anything else replaces it.
    #[serde(default, deserialize_with = "absent_as_none")]
    api_key: Option<String>,
}

/// The prompt a test sends. It asks for something short and harmless so the
/// test costs almost nothing and its answer is obviously a real one.
const COWAGENT_TEST_PROMPT: &str = "Reply with the single word: OK";

/// Distinguish an absent key from an explicit empty one.
///
/// `Option<String>` alone already tells these apart, but an explicit `null`
/// from a client would deserialize the same as a missing field. Both mean
/// "leave it alone"; only `""` clears.
fn absent_as_none<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)?)
}

pub(super) fn routes() -> Router<App> {
    Router::new()
        .api_route("/v1/accounts/{a}/cowagent", get(show).put(replace))
        .api_route("/v1/accounts/{a}/cowagent/calls", get(calls))
        .api_route("/v1/accounts/{a}/cowagent/test", post(test))
        .api_route("/v1/accounts/{a}/cowagent/discover", post(discover))
}

/// The log page's paging parameters.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CowagentCallsQuery {
    /// The oldest row the caller already has; omit for the newest page.
    before: Option<i64>,
    limit: Option<u32>,
}

/// The test button's request: what to call, and with which key.
///
/// Nothing here is persisted — the saved policy is what it is before and after,
/// which is the whole point of a test.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CowagentTestInput {
    endpoint: String,
    /// Omitted spends the stored key; a value here is used and then dropped.
    api_key: Option<String>,
}

async fn calls(
    State(app): State<App>,
    Extension(c): Extension<Claims>,
    Path(a): Path<String>,
    Query(q): Query<CowagentCallsQuery>,
) -> ApiResult<Json<Value>> {
    c.require(Some(&a), "read")?;
    let store = app.core.store.clone();
    let page = work(move || {
        store.cowagent_calls(&a, q.before, q.limit.unwrap_or(50))
    })
    .await?;
    Ok(Json(json!(page)))
}

/// Try the configuration without saving it.
///
/// `admin` because it spends the account's key and reaches an external service.
/// The answer is the outcome itself rather than an HTTP error: a service that
/// refused the key is a successful test with a failed verdict, not a broken
/// daemon, so the page can show what happened instead of a bare status code.
async fn test(
    State(app): State<App>,
    Extension(c): Extension<Claims>,
    Path(a): Path<String>,
    body: Result<Json<CowagentTestInput>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<Json<Value>> {
    c.require(Some(&a), "admin")?;
    let Json(input) =
        body.map_err(|_| ApiError(StatusCode::BAD_REQUEST, "invalid_request"))?;
    let endpoint = normalize_cowagent_endpoint(&input.endpoint)
        .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "invalid_cowagent_endpoint"))?;
    if input.api_key.as_deref().is_some_and(|key| key.len() > 4096) {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid_cowagent_api_key"));
    }
    // Typed on the page means "this one"; otherwise the stored key is spent. An
    // empty string is a page with a cleared box, which means the stored key too.
    let key = match input.api_key.as_deref().map(str::trim) {
        Some(key) if !key.is_empty() => key.to_owned(),
        _ => app
            .core
            .cowagent_api_key(&a)
            .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "cowagent_api_key_missing"))?,
    };
    let prompt = COWAGENT_TEST_PROMPT;
    let started = std::time::Instant::now();
    let outcome = app.core.cowagent_test_call(&endpoint, &key, prompt).await;
    let duration_ms = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
    let failure = outcome.as_ref().err().map(|error| error.to_string());
    let answered = outcome.as_ref().ok().cloned();
    let store = app.core.store.clone();
    let (account, endpoint_for_log) = (a.clone(), endpoint.clone());
    let (response_for_log, error_for_log) = (answered.clone(), failure.clone());
    // A test is a call like any other, so it lands in the same log the worker
    // writes to; without that the page would show tests that never happened.
    work(move || {
        store.append_cowagent_call(&CowagentCallInput {
            account: &account,
            source: CowagentCallSource::Test,
            thread_id: None,
            message_id: None,
            endpoint: &endpoint_for_log,
            request_text: COWAGENT_TEST_PROMPT,
            response_text: response_for_log.as_deref(),
            status: if error_for_log.is_some() {
                CowagentCallStatus::Failed
            } else {
                CowagentCallStatus::Ok
            },
            error: error_for_log.as_deref(),
            duration_ms,
        })
    })
    .await?;
    Ok(Json(json!({
        "ok": failure.is_none(),
        "response": answered,
        "error": failure,
        "durationMs": duration_ms,
    })))
}

/// Find the CowAgent backend running on this machine.
///
/// Read-only and `read` scoped: it writes no policy, does not touch CowAgent's
/// files, and returns no key. The address it reports has already been proven to
/// be CowAgent, so a caller can put it straight into the endpoint field.
async fn discover(
    State(app): State<App>,
    Extension(c): Extension<Claims>,
    Path(a): Path<String>,
) -> ApiResult<Json<Value>> {
    c.require(Some(&a), "read")?;
    app.core.store.account(&a)?;
    let search = wechat_core::cowagent_discovery::discover()
        .await
        .map_err(|_| ApiError(StatusCode::SERVICE_UNAVAILABLE, "cowagent_discovery_failed"))?;
    Ok(Json(json!(search)))
}

async fn show(
    State(app): State<App>,
    Extension(c): Extension<Claims>,
    Path(a): Path<String>,
) -> ApiResult<Json<Value>> {
    c.require(Some(&a), "read")?;
    Ok(Json(json!(app.core.store.cowagent_settings(&a)?)))
}

/// Replace the policy. Writing needs `admin`: this route decides which peers can
/// reach an external service and which key is spent doing it, so a token scoped
/// only to read or send must not be able to point it somewhere else.
async fn replace(
    State(app): State<App>,
    Extension(c): Extension<Claims>,
    Path(a): Path<String>,
    body: Result<Json<CowagentInput>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<Json<Value>> {
    c.require(Some(&a), "admin")?;
    let Json(input) =
        body.map_err(|_| ApiError(StatusCode::BAD_REQUEST, "invalid_request"))?;
    let endpoint = normalize_cowagent_endpoint(&input.endpoint)
        .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "invalid_cowagent_endpoint"))?;
    if input.api_key.as_deref().is_some_and(|key| key.len() > 4096) {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid_cowagent_api_key"));
    }
    if input.allowlist.len() > 1000
        || input
            .allowlist
            .iter()
            .any(|id| id.is_empty() || id.len() > 256 || id.chars().any(char::is_control))
    {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid_cowagent_allowlist"));
    }
    let before = app.core.store.cowagent_settings(&a)?;
    // `CowagentSettings` reports whether a key exists; the write path seals a new
    // one through the vault the daemon already owns.
    let sealed: Option<Vec<u8>> = match input.api_key.as_deref().map(str::trim) {
        // Omitted, or an explicit null: keep what is stored.
        None => None,
        // An empty value clears the key.
        Some("") => Some(Vec::new()),
        Some(key) => Some(app.core.seal_cowagent_api_key(&a, key)?),
    };
    let settings = CowagentSettings {
        enabled: input.enabled,
        endpoint,
        api_key_present: before.api_key_present,
        allowlist: input.allowlist.clone(),
    };
    let (store, saved) = (app.core.store.clone(), settings.clone());
    let (account, sealed) = (a.clone(), sealed);
    work(move || store.set_cowagent_settings(&account, &saved, sealed.as_deref())).await?;
    app.core.store.append_event(
        &a,
        "account.cowagent_updated",
        &json!({
            "accountId":a,
            "enabled":input.enabled,
            // Never the key or a fragment of it: only whether this write set one.
            "apiKeyChanged":input.api_key.as_deref().is_some_and(|key| !key.trim().is_empty()),
            "endpoint":settings.endpoint,
            "allowlistSize":settings.allowlist.len(),
        }),
    )?;
    Ok(Json(json!(app.core.store.cowagent_settings(&a)?)))
}
