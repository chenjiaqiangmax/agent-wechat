//! Finding the CowAgent backend on this machine.
//!
//! The endpoint is not stored anywhere we can read it from: CowAgent keeps no
//! port in its config, passes none on the command line, and its Electron bundle
//! carries no address. What it does leave behind is a startup line in
//! `~/.cow/run.log` (`using port 9876`) and a listening socket. So the search
//! goes: the port the log names, then the well-known default, then whatever else
//! is listening on loopback.
//!
//! 匹配响应格式只用于建议地址，不能替代身份认证。检索不读取或发送密钥。
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::Result;

/// The port CowAgent starts on when nothing moves it.
pub const DEFAULT_PORT: u16 = 9876;
/// How long one probe may take. Short on purpose: a scan of a busy machine has
/// to stay well under the point where the page feels stuck.
pub const PROBE_TIMEOUT: Duration = Duration::from_millis(800);
/// Maximum wall time for the complete local discovery, including enumeration.
pub const DISCOVERY_BUDGET: Duration = Duration::from_secs(3);
/// How many addresses are probed at once.
pub const PROBE_CONCURRENCY: usize = 8;
/// The log is appended to for the life of the installation, so only its tail can
/// hold the line this process started with.
const LOG_TAIL_BYTES: u64 = 256 * 1024;

/// Where a candidate came from, best evidence first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum DiscoverySource {
    /// The port named by `~/.cow/run.log`.
    Log,
    /// CowAgent's default port, tried even when the log says nothing.
    Default,
    /// A listening socket found by enumerating the machine.
    Scan,
}

/// One address that answered as CowAgent.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredEndpoint {
    /// Always `http://127.0.0.1:<port>`, ready for the settings field.
    pub endpoint: String,
    pub port: u16,
    pub source: DiscoverySource,
}

/// Why discovery stopped before every candidate could be checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum DiscoveryIncomplete {
    Timeout,
    Enumeration,
}

/// The result of one search.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Discovery {
    /// Why the search stopped early; absent means every candidate was checked.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incomplete: Option<DiscoveryIncomplete>,
    /// Every address that proved itself, in the order they were tried.
    pub found: Vec<DiscoveredEndpoint>,
    /// How many addresses were probed, so the page can explain a slow answer.
    pub scanned: usize,
    pub elapsed_ms: u64,
    /// The port the log named, whether or not it answered. Lets the page tell
    /// "CowAgent is not running" apart from "it is running somewhere unexpected".
    pub log_port: Option<u16>,
}

/// The tail of a file, or `None` when it cannot be read.
///
/// The log can be tens of megabytes, so the end is read by seeking rather than
/// by reading the whole thing.
fn read_tail(path: &std::path::Path, bytes: u64) -> Option<String> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path).ok()?;
    let length = file.metadata().ok()?.len();
    let start = length.saturating_sub(bytes);
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut buffer = Vec::new();
    file.take(bytes).read_to_end(&mut buffer).ok()?;
    Some(String::from_utf8_lossy(&buffer).into_owned())
}

/// The last port the log reports, newest line winning.
///
/// CowAgent writes `[backend] using port 9876` while starting and
/// `Backend ready on port 9876` once it is up; both name the same number. A log
/// covering several runs holds several such lines, so the last one wins.
pub fn port_from_log(text: &str) -> Option<u16> {
    let mut found = None;
    for line in text.lines() {
        for marker in ["using port ", "ready on port "] {
            let Some(at) = line.find(marker) else {
                continue;
            };
            let digits: String = line[at + marker.len()..]
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            if let Ok(port) = digits.parse::<u16>() {
                if port != 0 {
                    found = Some(port);
                }
            }
        }
    }
    found
}

/// `~/.cow`, the directory CowAgent keeps its state in.
pub fn cowagent_home() -> Option<PathBuf> {
    let home = std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(PathBuf::from)?;
    Some(home.join(".cow"))
}

/// The port the installed CowAgent last started on, if its log is readable.
pub fn log_port() -> Option<u16> {
    let log = cowagent_home()?.join("run.log");
    port_from_log(&read_tail(&log, LOG_TAIL_BYTES)?)
}

/// 响应格式用于筛选候选地址，不代表已验证服务身份或密钥。
pub fn is_cowagent_models(body: &str) -> bool {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(body) else {
        return false;
    };
    value.get("status").and_then(|s| s.as_str()) == Some("success")
        && value.get("providers").is_some_and(|p| p.is_array())
}

#[derive(Clone, Copy)]
enum ProbeOutcome {
    Match,
    Miss,
    Timeout,
}

/// 等待响应头和读取响应体都可能超时。超时的候选无法排除。
async fn probe_port(client: &reqwest::Client, port: u16) -> ProbeOutcome {
    let check = async {
        let url = format!("http://127.0.0.1:{port}/api/models");
        let response = client.get(url).send().await?;
        if response.status() != reqwest::StatusCode::OK {
            return Ok::<bool, reqwest::Error>(false);
        }
        Ok(is_cowagent_models(&response.text().await?))
    };
    match check.await {
        Ok(true) => ProbeOutcome::Match,
        Err(error) if error.is_timeout() => ProbeOutcome::Timeout,
        _ => ProbeOutcome::Miss,
    }
}

impl Discovery {
    /// 所有来源共用判定，后续命中不能抹掉先前的超时。
    fn record_probe(&mut self, port: u16, source: DiscoverySource, outcome: ProbeOutcome) {
        match outcome {
            ProbeOutcome::Match => self.found.push(DiscoveredEndpoint {
                endpoint: endpoint_of(port),
                port,
                source,
            }),
            ProbeOutcome::Timeout => self.incomplete = Some(DiscoveryIncomplete::Timeout),
            ProbeOutcome::Miss => {}
        }
    }
}

/// 候选读取失败与正常读到空列表是不同的结果。
fn listening_ports() -> std::io::Result<Vec<u16>> {
    #[cfg(target_os = "linux")]
    let ports = listening_ports_linux();
    #[cfg(target_os = "windows")]
    let ports = listening_ports_windows();
    #[cfg(target_os = "macos")]
    let ports = listening_ports_macos();
    #[cfg(not(any(target_os = "linux", target_os = "windows", target_os = "macos")))]
    let ports = Err(std::io::ErrorKind::Unsupported.into());
    ports
}

/// `/proc/net/tcp` and `tcp6`: state `0A` is LISTEN, and the local port is the
/// second half of the address field, in hex.
#[cfg(target_os = "linux")]
fn listening_ports_linux() -> std::io::Result<Vec<u16>> {
    let mut ports = BTreeSet::new();
    for path in ["/proc/net/tcp", "/proc/net/tcp6"] {
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(e) if path.ends_with('6') && e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        for line in text.lines().skip(1) {
            let fields: Vec<&str> = line.split_whitespace().collect();
            if fields.len() < 4 || fields[3] != "0A" {
                continue;
            }
            if let Some((_, port)) = fields[1].rsplit_once(':') {
                if let Ok(port) = u16::from_str_radix(port, 16) {
                    if port != 0 {
                        ports.insert(port);
                    }
                }
            }
        }
    }
    Ok(ports.into_iter().collect())
}

/// `netstat -an -p tcp`, keeping the addresses that are listening on loopback.
#[cfg(target_os = "macos")]
fn listening_ports_macos() -> std::io::Result<Vec<u16>> {
    let output = std::process::Command::new("netstat")
        .args(["-an", "-p", "tcp"])
        .output()?;
    if !output.status.success() {
        return Err(std::io::Error::other("netstat failed"));
    }
    let mut ports = BTreeSet::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        // `tcp4  0  0  127.0.0.1.9876  *.*  LISTEN`
        if !line.contains("LISTEN") {
            continue;
        }
        let Some(local) = line.split_whitespace().find(|f| f.contains('.')) else {
            continue;
        };
        let Some((host, port)) = local.rsplit_once('.') else {
            continue;
        };
        if !(host == "127.0.0.1" || host == "localhost" || host.ends_with(".0.0.1")) {
            continue;
        }
        if let Ok(port) = port.parse::<u16>() {
            if port != 0 {
                ports.insert(port);
            }
        }
    }
    Ok(ports.into_iter().collect())
}

/// `netstat -ano -p tcp`, keeping the addresses that are listening on loopback.
///
/// The Windows API behind this (`GetExtendedTcpTable`) needs a `windows` crate
/// this workspace does not carry, and adding one for a single read is not worth
/// the build cost; the system command reports the same table.
#[cfg(target_os = "windows")]
fn listening_ports_windows() -> std::io::Result<Vec<u16>> {
    let mut command = std::process::Command::new("netstat");
    command.args(["-ano", "-p", "tcp"]);
    // Without this a console window flashes on the user's screen every search.
    use std::os::windows::process::CommandExt;
    command.creation_flags(0x0800_0000);
    let output = command.output()?;
    if !output.status.success() {
        return Err(std::io::Error::other("netstat failed"));
    }
    Ok(windows_candidates(&String::from_utf8_lossy(&output.stdout)))
}

/// 把系统命令和解析分离，测试只需静态样本。
#[cfg(any(test, target_os = "windows"))]
fn windows_candidates(text: &str) -> Vec<u16> {
    let mut ports = BTreeSet::new();
    for line in text.lines() {
        // `  TCP    127.0.0.1:9876    0.0.0.0:0    LISTENING    26312`
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 4 || !fields[0].eq_ignore_ascii_case("TCP") {
            continue;
        }
        if !fields[3].eq_ignore_ascii_case("LISTENING") {
            continue;
        }
        let Some((host, port)) = fields[1].rsplit_once(':') else {
            continue;
        };
        // Only the loopback side: CowAgent is a desktop service, and a port on
        // another interface is not something this search should touch.
        if !(host == "127.0.0.1" || host == "[::1]" || host == "0.0.0.0") {
            continue;
        }
        if let Ok(port) = port.parse::<u16>() {
            if port != 0 {
                ports.insert(port);
            }
        }
    }
    ports.into_iter().collect()
}

/// The addresses worth trying before any enumeration, in order.
///
/// The log's port comes first because it is what CowAgent actually started on;
/// the default follows as a fallback for a machine whose log is empty, moved or
/// rotated. When the log already named the default there is only one candidate,
/// so a healthy install costs a single request.
fn known_candidates(from_log: Option<u16>, default_port: u16) -> Vec<(u16, DiscoverySource)> {
    let mut known = Vec::new();
    if let Some(port) = from_log {
        known.push((port, DiscoverySource::Log));
    }
    if from_log != Some(default_port) {
        known.push((default_port, DiscoverySource::Default));
    }
    known
}

/// Search for CowAgent.
///
/// Candidates are tried in order of how much they are known: the port the log
/// named, then the default, then every other loopback listener. The first two
/// are probed first because they usually answer, and the full enumeration only
/// runs when they do not — on a machine with a healthy CowAgent the search is
/// two requests rather than a scan.
pub async fn discover() -> Result<Discovery> {
    discover_with(log_port, DEFAULT_PORT, listening_ports, DISCOVERY_BUDGET).await
}

/// 仅供跨模块测试：以夹具端口替代日志和默认值，不访问本机其他服务。
#[cfg(test)]
pub(crate) async fn discover_fixture(port: u16) -> Result<Discovery> {
    discover_with(move || Some(port), port, || Ok(vec![]), DISCOVERY_BUDGET).await
}

/// 共用一个截止时间；阻塞读取只返回候选，即使晚返回也无法再发请求。
async fn discover_with(
    read_log: impl FnOnce() -> Option<u16> + Send + 'static,
    default_port: u16,
    enumerate: impl FnOnce() -> std::io::Result<Vec<u16>> + Send + 'static,
    budget: Duration,
) -> Result<Discovery> {
    let started = Instant::now();
    let mut result = Discovery {
        found: vec![],
        scanned: 0,
        elapsed_ms: 0,
        log_port: None,
        incomplete: None,
    };
    let search = async {
        let (from_log, client) = tokio::task::spawn_blocking(move || {
            (
                read_log(),
                reqwest::Client::builder()
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .timeout(PROBE_TIMEOUT)
                    .build(),
            )
        })
        .await?;
        result.log_port = from_log;
        let client = client?;
        let mut seen = BTreeSet::new();
        let known: Vec<_> = known_candidates(from_log, default_port)
            .into_iter()
            .filter(|(port, _)| seen.insert(*port))
            .collect();
        result.scanned += known.len();
        // 已知候选（日志端口与默认端口）一起并发探测：日志里的端口可能已经
        // 失效（CowAgent 重启换过端口），若串行等待它超时，默认端口就永远轮不到。
        // 并发让最坏情况只等一次超时，而不是每个候选各等一次。
        let ports: Vec<u16> = known.iter().map(|(port, _)| *port).collect();
        for (&(port, source), outcome) in known.iter().zip(probe_batch(&client, &ports).await?) {
            result.record_probe(port, source, outcome);
        }
        if result.found.is_empty() {
            let Ok(Ok(ports)) = tokio::task::spawn_blocking(enumerate).await else {
                result.incomplete = Some(DiscoveryIncomplete::Enumeration);
                return Ok::<(), anyhow::Error>(());
            };
            let candidates: Vec<_> = ports
                .into_iter()
                .filter(|port| seen.insert(*port))
                .collect();
            for chunk in candidates.chunks(PROBE_CONCURRENCY) {
                result.scanned += chunk.len();
                let answers = probe_batch(&client, chunk).await?;
                for (&port, outcome) in chunk.iter().zip(answers) {
                    result.record_probe(port, DiscoverySource::Scan, outcome);
                }
            }
        }
        Ok(())
    };
    match tokio::time::timeout_at((started + budget).into(), search).await {
        Ok(outcome) => outcome?,
        Err(_) => result.incomplete = Some(DiscoveryIncomplete::Timeout),
    }
    if started.elapsed() >= budget {
        result.incomplete = Some(DiscoveryIncomplete::Timeout);
    }
    if !result.found.is_empty() {
        // 命中的候选返回了 CowAgent 自己的响应，是确定的结论；日志端口过期
        // 这类别的候选超时只说明那个端口没开，不能反过来否定已经找到的实例。
        result.incomplete = None;
    }
    if result.incomplete.is_some() {
        // 旧客户端不认识中断字段，不可让它把部分命中当成唯一结果。
        result.found.clear();
    }
    result.elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    Ok(result)
}

/// `http://127.0.0.1:<port>`, the only form this module reports.
fn endpoint_of(port: u16) -> String {
    format!("http://127.0.0.1:{port}")
}

/// Probe one batch concurrently and collect the answers in order.
///
/// A search over a busy machine can hold a hundred candidates; run one at a
/// time it would take a minute. `JoinSet` keeps the fan-out at the batch size
/// without adding a futures crate for one join.
async fn probe_batch(client: &reqwest::Client, ports: &[u16]) -> Result<Vec<ProbeOutcome>> {
    let mut set = tokio::task::JoinSet::new();
    for port in ports {
        let client = client.clone();
        let port = *port;
        set.spawn(async move { (port, probe_port(&client, port).await) });
    }
    let mut answers = vec![ProbeOutcome::Miss; ports.len()];
    while let Some(outcome) = set.join_next().await {
        let (port, hit) = outcome?;
        if let Some(index) = ports.iter().position(|candidate| *candidate == port) {
            answers[index] = hit;
        }
    }
    Ok(answers)
}

#[cfg(test)]
#[path = "cowagent_discovery_tests.rs"]
mod local_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_newest_startup_line_names_the_port() {
        let log = "\
[MAIN] [backend] using port 9876
[INFO] something else
[MAIN] [backend] using port 8123
[MAIN] [backend] Backend ready on port 8123
";
        assert_eq!(port_from_log(log), Some(8123));
    }

    #[test]
    fn a_log_without_a_startup_line_names_nothing() {
        assert_eq!(port_from_log("[INFO] unrelated\n"), None);
        // A bare number is not a port announcement.
        assert_eq!(port_from_log("using port for the first time\n"), None);
    }

    #[test]
    fn only_cowagents_own_reply_is_accepted() {
        assert!(is_cowagent_models(
            r#"{"status":"success","providers":[{"id":"custom:x"}]}"#
        ));
        // A generic 200 from something else is not CowAgent.
        assert!(!is_cowagent_models(r#"{"ok":true}"#));
        assert!(!is_cowagent_models(r#"{"status":"success"}"#));
        assert!(!is_cowagent_models("<html>hello</html>"));
    }

    #[test]
    fn a_named_port_is_tried_before_the_default() {
        assert_eq!(
            known_candidates(Some(8123), DEFAULT_PORT),
            vec![
                (8123, DiscoverySource::Log),
                (DEFAULT_PORT, DiscoverySource::Default)
            ]
        );
    }

    #[test]
    fn a_silent_log_falls_back_to_the_default_port() {
        // No log line is not "nothing to try": the default is still a candidate.
        assert_eq!(
            known_candidates(None, DEFAULT_PORT),
            vec![(DEFAULT_PORT, DiscoverySource::Default)]
        );
    }

    #[test]
    fn a_log_naming_the_default_does_not_probe_it_twice() {
        assert_eq!(
            known_candidates(Some(DEFAULT_PORT), DEFAULT_PORT),
            vec![(DEFAULT_PORT, DiscoverySource::Log)]
        );
    }

    #[test]
    fn the_endpoint_form_is_the_one_the_settings_field_takes() {
        assert_eq!(endpoint_of(9876), "http://127.0.0.1:9876");
    }
}
