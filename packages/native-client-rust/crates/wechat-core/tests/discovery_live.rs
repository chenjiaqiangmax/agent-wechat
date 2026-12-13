//! A live check of the discovery search against whatever is listening on this
//! machine. Not part of the suite: it needs a real CowAgent to say anything.
#[tokio::test]
#[ignore]
async fn discover_finds_the_running_backend() {
    let found = wechat_core::cowagent_discovery::discover().await.unwrap();
    println!(
        "logPort={:?} scanned={} ms={} found={:?}",
        found.log_port,
        found.scanned,
        found.elapsed_ms,
        found
            .found
            .iter()
            .map(|c| (&c.endpoint, c.source, c.port))
            .collect::<Vec<_>>()
    );
    assert!(!found.found.is_empty(), "no CowAgent answered");
}
