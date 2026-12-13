//! 测试只使用本轮分配的回环端口，不读取用户日志或机器的监听表。
use super::*;
use std::net::TcpListener;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const MODELS: &str = r#"{"status":"success","providers":[]}"#;

/// 返回临时端口；只有不带凭据的模型查询才能收到指定的测试响应。
async fn serve(status: &str, body: &str) -> u16 {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    let reply = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut req = Vec::new();
            while req.len() < 8192 && !req.ends_with(b"\r\n\r\n") {
                let Ok(byte) = socket.read_u8().await else {
                    break;
                };
                req.push(byte);
            }
            let headers = String::from_utf8_lossy(&req).to_ascii_lowercase();
            if headers.starts_with("get /api/models http/")
                && !headers.contains("authorization:")
                && !headers.contains("cookie:")
            {
                let _ = socket.write_all(reply.as_bytes()).await;
            }
        }
    });
    port
}

#[tokio::test]
async fn default_and_stale_log_fallback_do_not_enumerate() {
    let good = serve("200 OK", MODELS).await;
    let stale = serve("404 Not Found", "").await;
    for log in [None, Some(stale), Some(good)] {
        let r = discover_with(
            move || log,
            good,
            || panic!("unexpected enumeration"),
            DISCOVERY_BUDGET,
        )
        .await
        .unwrap();
        assert_eq!(r.incomplete, None);
        assert!(serde_json::to_value(&r)
            .unwrap()
            .get("incomplete")
            .is_none());
        assert_eq!(r.scanned, if log == Some(stale) { 2 } else { 1 });
        assert_eq!(r.found.len(), 1);
        assert_eq!(r.found[0].endpoint, endpoint_of(good));
        assert_eq!(
            r.found[0].source,
            if log == Some(good) {
                DiscoverySource::Log
            } else {
                DiscoverySource::Default
            }
        );
    }
}

#[tokio::test]
async fn fallback_rejects_unrelated_responses_and_keeps_distinct_matches() {
    let html = serve("200 OK", "<html>ok</html>").await;
    let json = serve("200 OK", r#"{"ok":true}"#).await;
    let wrong = serve("201 Created", MODELS).await;
    let first = serve("200 OK", MODELS).await;
    let second = serve("200 OK", MODELS).await;
    let redirect = serve(
        &format!("302 Found\r\nLocation: {}/api/models", endpoint_of(first)),
        "",
    )
    .await;
    for expected in [vec![], vec![first], vec![first, second]] {
        let mut ports = vec![html, json, wrong, redirect, json];
        ports.extend_from_slice(&expected);
        let r = discover_with(|| None, html, move || Ok(ports), DISCOVERY_BUDGET)
            .await
            .unwrap();
        assert_eq!(r.incomplete, None);
        assert_eq!(r.scanned, 4 + expected.len());
        assert_eq!(r.found.iter().map(|e| e.port).collect::<Vec<_>>(), expected);
        assert!(r.found.iter().all(|e| e.source == DiscoverySource::Scan));
    }
}

#[test]
fn windows_sample_keeps_only_local_candidates() {
    let lines = "TCP 127.0.0.1:8123 0.0.0.0:0 LISTENING 1\nTCP 0.0.0.0:8123 0.0.0.0:0 LISTENING 2\nTCP 192.0.2.2:9000 0.0.0.0:0 LISTENING 3\nTCP 127.0.0.1:4567 127.0.0.1:9876 ESTABLISHED 4";
    assert_eq!(windows_candidates(lines), vec![8123]);
}

#[tokio::test]
async fn enumeration_failure_is_not_a_clean_miss() {
    let miss = serve("404 Not Found", "").await;
    let r = discover_with(
        || None,
        miss,
        || Err(std::io::ErrorKind::PermissionDenied.into()),
        DISCOVERY_BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::to_value(r).unwrap()["incomplete"],
        "enumeration"
    );
}

#[tokio::test]
async fn budget_includes_blocking_sources() {
    let miss = serve("404 Not Found", "").await;
    for slow_log in [true, false] {
        let slow = Duration::from_millis(500);
        let r = discover_with(
            move || {
                if slow_log {
                    std::thread::sleep(slow);
                }
                None
            },
            miss,
            move || {
                std::thread::sleep(slow);
                Ok(vec![])
            },
            Duration::from_millis(200),
        )
        .await
        .unwrap();
        assert_eq!(r.incomplete, Some(DiscoveryIncomplete::Timeout));
        assert_eq!(r.scanned, usize::from(!slow_log));
        assert!(r.elapsed_ms < 500);
    }
}

#[tokio::test]
async fn a_dead_log_port_still_falls_back_to_the_default() {
    // 回归：日志里的端口要等 SYN 超时才失败，串行探测会耗尽预算，
    // 让默认端口上活着的 CowAgent 永远探测不到。
    let good = serve("200 OK", MODELS).await;
    // 只听不写的监听器：连接会建立但永远等不到响应，与把日志端口写死、
    // CowAgent 已换端口时的现象一致（超时而不是立刻被拒）。
    let silent = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let dead = silent.local_addr().unwrap().port();
    let r = discover_with(move || Some(dead), good, || Ok(vec![]), DISCOVERY_BUDGET)
        .await
        .unwrap();
    assert_eq!(r.scanned, 2);
    assert_eq!(r.found.len(), 1);
    assert_eq!(r.found[0].port, good);
    assert_eq!(r.found[0].source, DiscoverySource::Default);
    assert_eq!(r.incomplete, None);
    assert!(
        r.elapsed_ms < PROBE_TIMEOUT.as_millis() as u64 + 400,
        "两个已知候选并发探测，最坏只等一次超时，实际 {}ms",
        r.elapsed_ms
    );
}

#[tokio::test]
async fn interrupted_search_drops_partial_match() {
    let good = serve("200 OK", MODELS).await;
    let slow = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    // 预算短到并发探测也来不及回答：唯一应答的候选也不能被当成完整结果。
    let r = discover_with(
        move || Some(slow.local_addr().unwrap().port()),
        good,
        || Ok(vec![]),
        Duration::from_millis(1),
    )
    .await
    .unwrap();
    assert!(r.found.is_empty());
    assert_eq!(serde_json::to_value(r).unwrap()["incomplete"], "timeout");
}

/// 一个候选没回答只说明那个端口没开；另一个候选返回了 CowAgent 自己的响应，
/// 这才是结论。反过来让超时否定命中，会让换过端口的机器永远检索不到。
#[tokio::test]
async fn individual_timeout_does_not_veto_a_confirmed_match() {
    let good = serve("200 OK", MODELS).await;
    let miss = serve("404 Not Found", "").await;
    let silent = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let slow = silent.local_addr().unwrap().port();
    let known = discover_with(move || Some(good), slow, || Ok(vec![]), DISCOVERY_BUDGET)
        .await
        .unwrap();
    let batch = discover_with(
        || None,
        miss,
        move || Ok(vec![good, slow]),
        DISCOVERY_BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(known.scanned, 2);
    assert_eq!(known.incomplete, None);
    assert_eq!(known.found.len(), 1);
    assert_eq!(known.found[0].port, good);
    // 枚举里的静默候选同样不能拉低一个已确认的命中。
    assert_eq!(batch.found.len(), 1);
    assert_eq!(batch.found[0].port, good);
    assert_eq!(batch.incomplete, None);
}

#[tokio::test]
async fn hundred_silent_candidates_share_one_deadline() {
    let miss = serve("404 Not Found", "").await;
    // 只监听，不写响应；保持所有句柄有效，避免端口被其他程序复用。
    let listeners: Vec<_> = (0..100)
        .map(|_| TcpListener::bind(("127.0.0.1", 0)).unwrap())
        .collect();
    let ports = listeners
        .iter()
        .map(|s| s.local_addr().unwrap().port())
        .collect();
    let start = Instant::now();
    let r = discover_with(|| None, miss, move || Ok(ports), DISCOVERY_BUDGET)
        .await
        .unwrap();
    let elapsed = start.elapsed();
    eprintln!(
        "100 silent: elapsed={elapsed:?}, scheduled={}, incomplete={:?}",
        r.scanned - 1,
        r.incomplete
    );
    assert_eq!(r.incomplete, Some(DiscoveryIncomplete::Timeout));
    assert!(r.found.is_empty());
    assert!(r.scanned >= 9 && r.scanned <= 101);
    assert!(elapsed >= DISCOVERY_BUDGET && elapsed < DISCOVERY_BUDGET + Duration::from_millis(400));
}
