//! CowAgent 测试共用临时账号、入站投影和事件查询，避免依赖真实微信账号。
use super::{Core, CowagentSettings, Value};
use std::sync::Arc;
use wechat_protocol::protobuf as p;
use wechat_protocol::wire::SyncCommand;
use wechat_store::Store;

/// 返回临时目录和已初始化的账号；测试期间必须保留目录句柄。
pub(super) fn cowagent_fixture() -> (tempfile::TempDir, Arc<Store>, Arc<Core>) {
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
    let store = Arc::new(Store::open(&temporary.path().join("data")).unwrap());
    store.create_account("one").unwrap();
    let core = Core::new(store.clone(), None).unwrap();
    core.configure_profile_format_key(&[9; 16]).unwrap();
    core.install_login_state("one", &account_state, None)
        .unwrap();
    core.ensure_managed_profile("one", &account_state).unwrap();
    (temporary, store, core)
}

/// 构造入站文本，保留用于群聊提及判定的消息来源。
pub(super) fn cowagent_add(
    from: &str,
    body: &str,
    source: &str,
    sid: u64,
    time: u32,
) -> SyncCommand {
    inbound(from, 1, body, source, sid, time)
}

/// 用图片类型触发同步投影的图片分支。
pub(super) fn cowagent_add_image(from: &str, sid: u64, time: u32) -> SyncCommand {
    inbound(
        from,
        3,
        r#"<img src="synthetic.png" />"#,
        "<msgsource/>",
        sid,
        time,
    )
}

/// 文本和图片共用同步命令结构，消息类型、正文和来源由调用方指定。
fn inbound(from: &str, kind: u64, body: &str, source: &str, sid: u64, time: u32) -> SyncCommand {
    SyncCommand {
        id: 5,
        payload: p::message(&[
            p::uint(1, 1),
            p::bytes(2, &p::bytes(1, from.as_bytes())),
            p::bytes(3, &p::bytes(1, b"synthetic_self")),
            p::uint(4, kind),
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

/// 使用临时账号的密钥存储路径保存配置，返回重读后的值。
pub(super) fn cowagent_configure(
    core: &Arc<Core>,
    store: &Arc<Store>,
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

/// 仅查询当前测试会话的事件，避免把其他会话的结果计入断言。
fn thread_events<'a>(
    store: &Store,
    thread: &'a str,
    kind: &'a str,
) -> impl DoubleEndedIterator<Item = Value> + 'a {
    store
        .newest_events("one", 200)
        .unwrap()
        .into_iter()
        .filter(move |event| event.kind == kind && event.data["threadId"] == thread)
        .map(|event| event.data)
}

pub(super) fn committed(store: &Store, thread: &str) -> Value {
    thread_events(store, thread, "message.committed")
        .next_back()
        .unwrap_or_else(|| panic!("{thread} produced no committed message"))
}

pub(super) fn replies(store: &Store, thread: &str) -> usize {
    thread_events(store, thread, "cowagent.replied").count()
}

pub(super) fn skips(store: &Store, thread: &str) -> Vec<String> {
    thread_events(store, thread, "cowagent.skipped")
        .filter_map(|data| data["reason"].as_str().map(str::to_owned))
        .collect()
}
