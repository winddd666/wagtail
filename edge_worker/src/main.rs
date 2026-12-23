mod jobs;
mod metrics;
mod ring_buffer;

use jobs::JobStore;
use metrics::{read_host_metrics, read_host_telemetry};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::env;
use std::fs::{self, File};
use std::io::BufReader;
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Debug, Deserialize)]
struct WorkerConfig {
    #[serde(default)]
    servers: Vec<String>,
    #[serde(default)]
    ca_cert: Option<String>,
    #[serde(default = "default_policy")]
    policy_mode: String,
    #[serde(default)]
    named_tasks: HashMap<String, Vec<String>>,
    #[serde(default = "default_ring_bytes")]
    ring_bytes: usize,
    #[serde(default = "default_max_jobs")]
    max_jobs: usize,
    #[serde(default = "default_poll_timeout")]
    poll_timeout_s: u64,
    #[serde(default)]
    allow_insecure_loopback: bool,
}

fn default_policy() -> String {
    "observe_only".to_string()
}
fn default_ring_bytes() -> usize {
    256 * 1024
}
fn default_max_jobs() -> usize {
    4
}
fn default_poll_timeout() -> u64 {
    20
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            servers: Vec::new(),
            ca_cert: None,
            policy_mode: default_policy(),
            named_tasks: HashMap::new(),
            ring_bytes: default_ring_bytes(),
            max_jobs: default_max_jobs(),
            poll_timeout_s: default_poll_timeout(),
            allow_insecure_loopback: false,
        }
    }
}

struct CliArgs {
    servers: Vec<String>,
    worker_id: String,
    token_file: String,
    ca_cert: Option<String>,
    config_path: Option<String>,
    allow_insecure_loopback: bool,
}

fn parse_args() -> Result<CliArgs, String> {
    let args: Vec<String> = env::args().collect();
    let mut servers: Vec<String> = Vec::new();
    let mut worker_id = None;
    let mut token_file = None;
    let mut ca_cert = None;
    let mut config_path = None;
    let mut allow_insecure_loopback = false;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--server" => {
                i += 1;
                if let Some(s) = args.get(i) {
                    servers.push(s.clone());
                }
            }
            "--servers" => {
                i += 1;
                if let Some(s) = args.get(i) {
                    for part in s.split(',') {
                        let t = part.trim();
                        if !t.is_empty() {
                            servers.push(t.to_string());
                        }
                    }
                }
            }
            "--worker-id" => {
                i += 1;
                worker_id = args.get(i).cloned();
            }
            "--token-file" => {
                i += 1;
                token_file = args.get(i).cloned();
            }
            "--ca-cert" => {
                i += 1;
                ca_cert = args.get(i).cloned();
            }
            "--config" => {
                i += 1;
                config_path = args.get(i).cloned();
            }
            "--allow-insecure-loopback" => {
                allow_insecure_loopback = true;
            }
            other => return Err(format!("unknown arg: {other}")),
        }
        i += 1;
    }

    Ok(CliArgs {
        servers,
        worker_id: worker_id.ok_or("--worker-id is required")?,
        token_file: token_file.ok_or("--token-file is required")?,
        ca_cert,
        config_path,
        allow_insecure_loopback,
    })
}

fn is_loopback_http(url: &str) -> bool {
    let rest = match url.strip_prefix("http://") {
        Some(r) => r,
        None => return false,
    };
    let authority = rest.split('/').next().unwrap_or("");
    let host = if authority.starts_with('[') {
        authority.split(']').next().unwrap_or("").trim_start_matches('[')
    } else {
        authority.split(':').next().unwrap_or("")
    };
    matches!(host, "127.0.0.1" | "localhost" | "::1")
}

fn validate_server_url(url: &str, allow_insecure_loopback: bool) -> Result<String, String> {
    let trimmed = url.trim_end_matches('/');
    if trimmed.starts_with("https://") {
        return Ok(trimmed.to_string());
    }
    if trimmed.starts_with("http://") {
        if allow_insecure_loopback && is_loopback_http(trimmed) {
            return Ok(trimmed.to_string());
        }
        return Err("plaintext http:// rejected; use https:// (or --allow-insecure-loopback on localhost)".into());
    }
    Err(format!("invalid server URL: {url}"))
}

fn post_json(agent: &ureq::Agent, url: &str, token: &str, body: &Value) -> Result<(u16, Value), String> {
    let body_str = serde_json::to_string(body).map_err(|e| e.to_string())?;
    let resp = agent
        .post(url)
        .set("Authorization", &format!("Bearer {token}"))
        .set("Content-Type", "application/json")
        .send_string(&body_str);
    match resp {
        Ok(r) => {
            let status = r.status();
            let val: Value = r
                .into_string()
                .ok()
                .and_then(|s| serde_json::from_str(&s).ok())
                .unwrap_or_else(|| json!({}));
            Ok((status, val))
        }
        Err(ureq::Error::Status(code, r)) => {
            let val: Value = r
                .into_string()
                .ok()
                .and_then(|s| serde_json::from_str(&s).ok())
                .unwrap_or_else(|| json!({}));
            Ok((code, val))
        }
        Err(e) => Err(format!("transport error: {e}")),
    }
}

fn execute_task(task: &Value, cfg: &WorkerConfig, store: &mut JobStore) -> (bool, Option<Value>, String) {
    let ttype = task.get("type").and_then(|v| v.as_str()).unwrap_or("");
    let params = task.get("params").cloned().unwrap_or_else(|| json!({}));

    match ttype {
        "host_metrics" => {
            let units: Vec<String> = params
                .get("units")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_str().map(|s| s.to_string()))
                        .take(32)
                        .collect()
                })
                .unwrap_or_default();
            let detailed = params
                .get("detailed")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
                || !units.is_empty();
            if detailed {
                (true, Some(read_host_telemetry(&units)), String::new())
            } else {
                match serde_json::to_value(read_host_metrics()) {
                    Ok(v) => (true, Some(v), String::new()),
                    Err(e) => (false, None, e.to_string()),
                }
            }
        }
        "job_start" => {
            if cfg.policy_mode == "observe_only" {
                return (
                    false,
                    None,
                    "policy_denied: observe_only worker refuses job_start".into(),
                );
            }
            if cfg.policy_mode != "named_tasks" {
                return (false, None, "policy_denied: unsupported policy_mode for tier0".into());
            }
            let task_name = params.get("task_name").and_then(|v| v.as_str()).unwrap_or("");
            let Some(argv) = cfg.named_tasks.get(task_name) else {
                return (
                    false,
                    None,
                    format!("policy_denied: unknown named_task '{task_name}'"),
                );
            };
            match store.start_named(task_name, argv) {
                Ok(snap) => (true, Some(snap), String::new()),
                Err(e) => (false, None, e),
            }
        }
        "job_status" => {
            let job_id = params.get("job_id").and_then(|v| v.as_str()).unwrap_or("");
            match store.status(job_id) {
                Ok(v) => (true, Some(v), String::new()),
                Err(e) => (false, None, e),
            }
        }
        "job_logs" => {
            let job_id = params.get("job_id").and_then(|v| v.as_str()).unwrap_or("");
            let offset = params.get("offset").and_then(|v| v.as_u64()).unwrap_or(0);
            let max_bytes = params
                .get("max_bytes")
                .and_then(|v| v.as_u64())
                .unwrap_or(16384)
                .min(65536) as usize;
            match store.logs(job_id, offset, max_bytes) {
                Ok(v) => (true, Some(v), String::new()),
                Err(e) => (false, None, e),
            }
        }
        "job_inspect" => {
            let job_id = params.get("job_id").and_then(|v| v.as_str()).unwrap_or("");
            match store.inspect(job_id) {
                Ok(v) => (true, Some(v), String::new()),
                Err(e) => (false, None, e),
            }
        }
        "job_cancel" => {
            if cfg.policy_mode == "observe_only" {
                return (
                    false,
                    None,
                    "policy_denied: observe_only worker refuses job_cancel".into(),
                );
            }
            let job_id = params.get("job_id").and_then(|v| v.as_str()).unwrap_or("");
            match store.cancel(job_id) {
                Ok(v) => (true, Some(v), String::new()),
                Err(e) => (false, None, e),
            }
        }
        _ => (false, None, format!("policy_denied: unsupported task '{ttype}' on tier0")),
    }
}

fn build_agent(poll_timeout_s: u64, ca_cert_path: Option<&str>) -> Result<ureq::Agent, String> {
    let mut builder = ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(5))
        .timeout_read(Duration::from_secs(poll_timeout_s.saturating_add(10)))
        .timeout_write(Duration::from_secs(10))
        .timeout(Duration::from_secs(poll_timeout_s.saturating_add(20)));
    if let Some(path) = ca_cert_path {
        let file = File::open(path).map_err(|e| format!("failed to open ca_cert {path}: {e}"))?;
        let mut reader = BufReader::new(file);
        let mut root_store = rustls::RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut reader) {
            let cert = cert.map_err(|e| format!("invalid PEM cert in {path}: {e}"))?;
            root_store
                .add(cert)
                .map_err(|e| format!("failed to add CA cert from {path}: {e}"))?;
        }
        if root_store.is_empty() {
            return Err(format!("no CA certificates found in {path}"));
        }
        let tls_cfg = rustls::ClientConfig::builder()
            .with_root_certificates(root_store)
            .with_no_client_auth();
        builder = builder.tls_config(Arc::new(tls_cfg));
    }
    Ok(builder.build())
}

fn main() {
    let cli = match parse_args() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: {e}");
            process::exit(2);
        }
    };

    let cfg: WorkerConfig = match cli.config_path.as_deref() {
        Some(path) => {
            let raw = fs::read_to_string(path).unwrap_or_else(|e| {
                eprintln!("failed to read config: {e}");
                process::exit(2);
            });
            serde_json::from_str(&raw).unwrap_or_else(|e| {
                eprintln!("invalid config JSON: {e}");
                process::exit(2);
            })
        }
        None => WorkerConfig::default(),
    };

    if cfg.policy_mode != "observe_only" && cfg.policy_mode != "named_tasks" {
        eprintln!("tier0 edge worker only allows observe_only or named_tasks policy_mode");
        process::exit(2);
    }

    let raw_servers = if !cli.servers.is_empty() {
        cli.servers.clone()
    } else {
        cfg.servers.clone()
    };
    if raw_servers.is_empty() {
        eprintln!("error: --server/--servers or config.servers is required");
        process::exit(2);
    }

    let allow_http = cli.allow_insecure_loopback || cfg.allow_insecure_loopback;
    let mut server_urls = Vec::with_capacity(raw_servers.len());
    for u in &raw_servers {
        match validate_server_url(u, allow_http) {
            Ok(valid) => server_urls.push(valid),
            Err(e) => {
                eprintln!("error: {e}");
                process::exit(2);
            }
        }
    }

    let token = fs::read_to_string(&cli.token_file)
        .unwrap_or_else(|e| {
            eprintln!("failed to read token file: {e}");
            process::exit(2);
        })
        .trim()
        .to_string();
    if token.is_empty() {
        eprintln!("token file is empty");
        process::exit(2);
    }

    let ca_path = cli.ca_cert.as_deref().or(cfg.ca_cert.as_deref());
    let agent = build_agent(cfg.poll_timeout_s, ca_path).unwrap_or_else(|e| {
        eprintln!("error: {e}");
        process::exit(2);
    });

    let mut store = JobStore::new(cfg.max_jobs, cfg.ring_bytes);
    let mut caps = vec!["host_metrics", "job_status", "job_logs", "job_inspect"];
    if cfg.policy_mode != "observe_only" {
        caps.extend(["job_start", "job_cancel"]);
    }
    let mut named_list: Vec<String> = cfg.named_tasks.keys().cloned().collect();
    named_list.sort();

    let mut hub_idx: usize = 0;
    let mut registered = false;
    let mut fail_streak: usize = 0;
    let mut backoff_ms = 500u64;
    let mut last_primary_probe = Instant::now();
    let mut seen_tasks: std::collections::VecDeque<String> = std::collections::VecDeque::with_capacity(256);

    let boot_instant = Instant::now();
    let heartbeat_s = Arc::new(AtomicU64::new(0));
    {
        let hb = Arc::clone(&heartbeat_s);
        let max_stall_s = cfg.poll_timeout_s.saturating_add(90).max(120);
        let _ = thread::Builder::new()
            .name("wagtail-edge-watchdog".into())
            .spawn(move || loop {
                thread::sleep(Duration::from_secs(15));
                let now_s = boot_instant.elapsed().as_secs();
                let last_s = hb.load(Ordering::Relaxed);
                if now_s.saturating_sub(last_s) > max_stall_s {
                    eprintln!(
                        "watchdog: poll loop stalled for {}s (limit {}s), exiting for supervisor restart",
                        now_s.saturating_sub(last_s),
                        max_stall_s
                    );
                    process::exit(1);
                }
            });
    }

    loop {
        heartbeat_s.store(boot_instant.elapsed().as_secs(), Ordering::Relaxed);
        if hub_idx > 0
            && server_urls.len() > 1
            && last_primary_probe.elapsed() >= Duration::from_secs(60)
        {
            last_primary_probe = Instant::now();
            let probe_body = json!({
                "worker_id": cli.worker_id,
                "tier": "tier0",
                "policy_mode": cfg.policy_mode,
                "capabilities": caps,
                "named_tasks": named_list,
                "metrics": read_host_metrics(),
                "active_jobs": store.active_summaries(),
            });
            if let Ok((200, _)) = post_json(
                &agent,
                &format!("{}/api/v1/worker/register", &server_urls[0]),
                &token,
                &probe_body,
            ) {
                hub_idx = 0;
                registered = true;
                fail_streak = 0;
                backoff_ms = 500;
            }
            heartbeat_s.store(boot_instant.elapsed().as_secs(), Ordering::Relaxed);
        }
        let base_url = &server_urls[hub_idx];
        if !registered {
            let reg_body = json!({
                "worker_id": cli.worker_id,
                "tier": "tier0",
                "policy_mode": cfg.policy_mode,
                "capabilities": caps,
                "named_tasks": named_list,
                "metrics": read_host_metrics(),
                "active_jobs": store.active_summaries(),
            });
            match post_json(&agent, &format!("{base_url}/api/v1/worker/register"), &token, &reg_body) {
                Ok((200, _)) => {
                    registered = true;
                    fail_streak = 0;
                    backoff_ms = 500;
                    heartbeat_s.store(boot_instant.elapsed().as_secs(), Ordering::Relaxed);
                }
                Ok((401, _)) => {
                    eprintln!("worker unauthorized (401) at {base_url}, exiting");
                    break;
                }
                _ => {
                    fail_streak += 1;
                    if server_urls.len() > 1 {
                        hub_idx = (hub_idx + 1) % server_urls.len();
                        if fail_streak < server_urls.len() {
                            continue;
                        }
                    }
                    thread::sleep(Duration::from_millis(backoff_ms));
                    backoff_ms = (backoff_ms * 2).min(10_000);
                    continue;
                }
            }
        }

        let poll_body = json!({
            "timeout_s": cfg.poll_timeout_s,
            "metrics": read_host_metrics(),
            "active_jobs": store.active_summaries(),
        });
        match post_json(&agent, &format!("{base_url}/api/v1/worker/poll"), &token, &poll_body) {
            Ok((200, val)) => {
                heartbeat_s.store(boot_instant.elapsed().as_secs(), Ordering::Relaxed);
                fail_streak = 0;
                backoff_ms = 500;
                if let Some(tasks) = val.get("tasks").and_then(|t| t.as_array()) {
                    for task in tasks {
                        let tid = task.get("task_id").and_then(|v| v.as_str()).unwrap_or("");
                        if !tid.is_empty() && seen_tasks.iter().any(|s| s == tid) {
                            continue;
                        }
                        if !tid.is_empty() {
                            if seen_tasks.len() >= 256 {
                                seen_tasks.pop_front();
                            }
                            seen_tasks.push_back(tid.to_string());
                        }
                        let (ok, data, err) = execute_task(task, &cfg, &mut store);
                        heartbeat_s.store(boot_instant.elapsed().as_secs(), Ordering::Relaxed);
                        let res_body = json!({
                            "task_id": tid,
                            "ok": ok,
                            "data": data,
                            "error": err,
                            "metrics": read_host_metrics(),
                        });
                        for delay_ms in [0u64, 500, 1500, 3000, 5000] {
                            if delay_ms > 0 {
                                thread::sleep(Duration::from_millis(delay_ms));
                            }
                            heartbeat_s.store(boot_instant.elapsed().as_secs(), Ordering::Relaxed);
                            match post_json(&agent, &format!("{base_url}/api/v1/worker/result"), &token, &res_body) {
                                Ok((200, _)) | Ok((404, _)) | Ok((401, _)) => break,
                                _ => continue,
                            }
                        }
                    }
                }
            }
            Ok((401, _)) => {
                eprintln!("worker token revoked (401) at {base_url}, exiting");
                break;
            }
            _ => {
                registered = false;
                fail_streak += 1;
                if server_urls.len() > 1 {
                    hub_idx = (hub_idx + 1) % server_urls.len();
                    if hub_idx > 0 {
                        last_primary_probe = std::time::Instant::now();
                    }
                    if fail_streak < server_urls.len() {
                        continue;
                    }
                }
                thread::sleep(Duration::from_millis(backoff_ms));
                backoff_ms = (backoff_ms * 2).min(10_000);
            }
        }
    }

    store.shutdown_all();
}
