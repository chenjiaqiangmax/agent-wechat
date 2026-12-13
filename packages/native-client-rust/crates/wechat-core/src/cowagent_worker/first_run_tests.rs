use super::test_support::*;
use super::*;

/// 只接收本轮测试的六个请求。检索和取图不需要密钥，模型调用必须使用测试输入。
async fn first_run_service(listener: tokio::net::TcpListener, png: Vec<u8>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for step in 0..6 {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            assert!(head.len() < 8192);
            head.push(stream.read_u8().await.unwrap());
        }
        let headers = String::from_utf8(head).unwrap();
        let request = headers.lines().next().unwrap();
        let header = |name: &str| {
            headers
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.trim())
        };
        let length = header("content-length")
            .unwrap_or("0")
            .parse::<usize>()
            .unwrap();
        assert!(length < 8192);
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        let (mime, response) = match step {
            0 => {
                assert_eq!(request, "GET /api/models HTTP/1.1");
                assert!(header("authorization").is_none());
                (
                    "application/json",
                    br#"{"status":"success","providers":[]}"#.to_vec(),
                )
            }
            1 | 2 | 4 => {
                assert_eq!(request, "POST /v1/chat/completions HTTP/1.1");
                assert!(header("authorization") == Some("Bearer fixture-only"));
                let input: Value = serde_json::from_slice(&body).unwrap();
                let mut message = if step == 1 {
                    assert_eq!(
                        input["messages"][0]["content"],
                        "Reply with the single word: OK"
                    );
                    json!({"content":"OK"})
                } else {
                    assert_eq!(input["messages"][0]["content"], "return a picture");
                    let file = json!({"type":"file_to_send", "file_type":"image", "path":"/cow/one.png", "size":png.len()});
                    json!({"tool_trace":[{"type":"tool_result", "name":"send", "status":"success", "result":file.to_string()}]})
                };
                if step == 4 {
                    message["content"] = Value::Null;
                }
                (
                    "application/json",
                    json!({"choices":[{"message":message}]})
                        .to_string()
                        .into_bytes(),
                )
            }
            _ => {
                assert!(header("authorization").is_none());
                assert_eq!(
                    request.replace("%2F", "/").replace("%2f", "/"),
                    "GET /api/file?path=/cow/one.png HTTP/1.1"
                );
                ("image/png", png.clone())
            }
        };
        let header = format!("HTTP/1.1 200 OK\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", response.len());
        stream.write_all(header.as_bytes()).await.unwrap();
        stream.write_all(&response).await.unwrap();
    }
}

/// 通过实际事件消费和持久化队列验证首次配置；仅上游 HTTP 服务和队列终态由测试提供。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_run_picture_reply_waits_for_media_outcome() {
    use sha2::{Digest, Sha256};
    use tokio::time::timeout;
    let (_temporary, store, core) = cowagent_fixture();
    let mut initial = store.cowagent_settings("one").unwrap();
    assert!(!initial.api_key_present && !initial.is_usable());
    assert!(initial.endpoint.is_empty());
    let mut png = std::io::Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(8, 8)
        .write_to(&mut png, image::ImageFormat::Png)
        .unwrap();
    let bytes = png.into_inner();
    let expected = format!("{:x}", Sha256::digest(&bytes));
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(first_run_service(listener, bytes));
    let discovery = crate::cowagent_discovery::discover_fixture(port)
        .await
        .unwrap();
    assert!(discovery.incomplete.is_none());
    assert_eq!(discovery.found.len(), 1);
    let endpoint = discovery.found[0].endpoint.clone();
    assert_eq!(endpoint, format!("http://127.0.0.1:{port}"));
    initial.endpoint = endpoint.clone();
    store.set_cowagent_settings("one", &initial, None).unwrap();
    let saved = store.cowagent_settings("one").unwrap();
    assert_eq!(saved.endpoint, endpoint);
    assert!(!saved.api_key_present && !saved.is_usable());
    let answer = core
        .cowagent_test_call(
            &saved.endpoint,
            "fixture-only",
            "Reply with the single word: OK",
        )
        .await
        .unwrap();
    assert_eq!(answer, "OK");
    assert!(!store.cowagent_settings("one").unwrap().api_key_present);
    let configured = cowagent_configure(&core, &store, &endpoint, "fixture-only", &["peer"]);
    assert!(configured.is_usable());
    // 先建立消费游标，再投影新消息。整个测试期间禁止媒体进程访问真实网络。
    store
        .put_runtime("one", "desired", b"disconnected")
        .unwrap();
    let _guard = core.lock_media_job("one").await.unwrap();
    core.cowagent_pass("one").await.unwrap();
    for (sid, outcome) in [(301, "accepted"), (302, "failed")] {
        let cmd = cowagent_add("peer", "return a picture", "<msgsource/>", sid, sid as u32);
        core.apply_sync_command("one", &cmd, &format!("first-run-{sid}"), "live")
            .unwrap();
        let event = store
            .newest_events("one", 200)
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == "message.committed" && e.data["threadId"] == "peer")
            .max_by_key(|e| e.cursor.parse::<i64>().unwrap())
            .unwrap();
        assert_eq!(event.data["direction"], "incoming");
        let id = event.data["messageId"].as_str().unwrap();
        let key = format!("cowagent:{id}:image:0");
        let run = core.cowagent_pass("one");
        tokio::pin!(run);
        // 保持任务在 queued，先独立检查发送目标和入队文件，再注入模拟回执。
        let receipt = async {
            loop {
                if let Ok(job) = core.media_job_by_key("one", &key) {
                    break job;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        };
        let job = tokio::select! {
            result = &mut run => panic!("worker finished before receipt: {result:?}, skips={:?}", skips(&store, "peer")),
            result = timeout(Duration::from_secs(30), receipt) => result.expect("image did not queue"),
        };
        let mut row = store.media_job("one", &job.id).unwrap();
        assert_eq!(row.state, "queued");
        assert_eq!(row.data["threadId"], "peer");
        let meta = store
            .media_source_metadata("one", row.data["sourceId"].as_str().unwrap())
            .unwrap();
        assert_eq!(meta.sha256, expected);
        assert!(!store
            .newest_events("one", 200)
            .unwrap()
            .iter()
            .any(|e| e.kind == "cowagent.replied" && e.data["messageId"] == id));
        row.state = outcome.into();
        row.phase = if outcome == "accepted" {
            "completed"
        } else {
            "failed"
        }
        .into();
        store.save_media_job("one", &row).unwrap();
        timeout(Duration::from_secs(10), &mut run)
            .await
            .unwrap()
            .unwrap();
        let events = store.newest_events("one", 200).unwrap();
        let related = |kind: &str| {
            events.iter().find(|e| {
                e.kind == kind && e.data["messageId"] == id && e.data["threadId"] == "peer"
            })
        };
        if outcome == "accepted" {
            let data = &related("cowagent.replied").expect("accepted picture").data;
            assert_eq!(data["endpoint"], endpoint);
            assert_eq!(data["replyChars"], 0);
            assert_eq!(data["imageCount"], 1);
            assert_eq!(data["imagesSent"], 1);
            assert!(related("cowagent.error").is_none());
            eprintln!("fixture accepted: {data}, queued SHA256={expected}");
        } else {
            assert!(related("cowagent.replied").is_none());
            let error = &related("cowagent.error").unwrap().data;
            assert_eq!(error["stage"], "image_reply");
            assert_eq!(error["index"], 0);
            assert_eq!(
                related("cowagent.skipped").unwrap().data["reason"],
                "image_reply_failed"
            );
            eprintln!("fixture failed: {error}, no success event");
        }
    }
    timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replies(&store, "peer"), 1);
}
