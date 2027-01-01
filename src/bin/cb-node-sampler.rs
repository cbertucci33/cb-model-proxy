use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use cb_model_proxy::util::{mono_ns, utc_day, utc_now};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::Request;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use serde_json::{json, Map, Value};

fn set_mode(path: &Path, mode: u32) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(mode));
    }
    #[cfg(not(unix))]
    {
        let _ = (path, mode);
    }
}

fn tail_chars(s: &str, limit: usize) -> String {
    let count = s.chars().count();
    if count <= limit {
        return s.to_string();
    }
    s.chars().skip(count - limit).collect()
}

fn command(args: &[&str], timeout_secs: f64) -> Value {
    let mut child = match Command::new(args[0])
        .args(&args[1..])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(c) => c,
        Err(e) => return json!({"error": format!("OSError: {e}")}),
    };
    let mut stdout_pipe = child.stdout.take();
    let mut stderr_pipe = child.stderr.take();
    let out_handle = std::thread::spawn(move || {
        let mut s = String::new();
        if let Some(p) = stdout_pipe.as_mut() {
            let mut buf = Vec::new();
            let _ = p.read_to_end(&mut buf);
            s = String::from_utf8_lossy(&buf).to_string();
        }
        s
    });
    let err_handle = std::thread::spawn(move || {
        let mut s = String::new();
        if let Some(p) = stderr_pipe.as_mut() {
            let mut buf = Vec::new();
            let _ = p.read_to_end(&mut buf);
            s = String::from_utf8_lossy(&buf).to_string();
        }
        s
    });
    let start = Instant::now();
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break Some(st),
            Ok(None) => {
                if start.elapsed().as_secs_f64() >= timeout_secs {
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(_) => break None,
        }
    };
    let stdout = out_handle.join().unwrap_or_default();
    let stderr = err_handle.join().unwrap_or_default();
    match status {
        Some(st) => {
            json!({"rc": st.code().unwrap_or(-1), "stdout": tail_chars(&stdout, 16384), "stderr": tail_chars(&stderr, 4096)})
        }
        None => {
            json!({"error": format!("TimeoutExpired: Command '{}' timed out after {timeout_secs} seconds", args.join(" "))})
        }
    }
}

fn read_kv(path: &str) -> BTreeMap<String, Value> {
    let mut result = BTreeMap::new();
    if let Ok(text) = fs::read_to_string(path) {
        for line in text.lines() {
            if let Some((key, value)) = line.split_once(':') {
                let first = value.split_whitespace().next().unwrap_or("");
                if let Ok(n) = first.parse::<i64>() {
                    result.insert(key.to_string(), json!(n));
                } else {
                    result.insert(key.to_string(), Value::String(value.trim().to_string()));
                }
            }
        }
    }
    result
}

fn hostname() -> String {
    fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|s| s.trim().to_string())
        .or_else(|_| fs::read_to_string("/etc/hostname").map(|s| s.trim().to_string()))
        .unwrap_or_else(|_| "".into())
}

fn loadavg() -> Vec<f64> {
    fs::read_to_string("/proc/loadavg")
        .ok()
        .map(|t| {
            t.split_whitespace()
                .take(3)
                .filter_map(|v| v.parse::<f64>().ok())
                .collect()
        })
        .unwrap_or_default()
}

async fn fetch_metrics(url: &str) -> Value {
    let uri: hyper::Uri = match url.parse() {
        Ok(u) => u,
        Err(e) => return json!({"error": format!("ValueError: {e}")}),
    };
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(hyper_util::rt::TokioExecutor::new()).build_http();
    let req = Request::builder()
        .uri(uri)
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = match tokio::time::timeout(Duration::from_secs(5), client.request(req)).await {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => return json!({"error": format!("URLError: {e}")}),
        Err(_) => return json!({"error": "TimeoutError: timed out"}),
    };
    let body =
        match tokio::time::timeout(Duration::from_secs(5), response.into_body().collect()).await {
            Ok(Ok(c)) => c.to_bytes(),
            Ok(Err(e)) => return json!({"error": format!("OSError: {e}")}),
            Err(_) => return json!({"error": "TimeoutError: timed out"}),
        };
    let bytes_len = body.len().min(8 * 1024 * 1024);
    let text = String::from_utf8_lossy(&body[..bytes_len]).to_string();
    let needles = [
        "num_requests_running",
        "num_requests_waiting",
        "kv_cache_usage",
        "prefix_cache",
        "preempt",
        "time_to_first_token",
        "time_per_output_token",
        "spec_decode",
        "prompt_tokens",
        "generation_tokens",
    ];
    let mut selected = Vec::new();
    for line in text.lines() {
        if !line.starts_with('#') && needles.iter().any(|n| line.contains(n)) {
            selected.push(Value::String(line.to_string()));
        }
    }
    json!({"selected": selected, "bytes": body.len()})
}

fn output_path(base: &Path) -> PathBuf {
    let stem = base.file_stem().and_then(|s| s.to_str()).unwrap_or("node");
    let ext = base
        .extension()
        .and_then(|s| s.to_str())
        .map(|e| format!(".{e}"))
        .unwrap_or_default();
    base.with_file_name(format!("{stem}-{}{ext}", utc_day()))
}

struct Args {
    output: PathBuf,
    interval: f64,
    container: Option<String>,
    metrics_url: Option<String>,
    slow_every: i64,
}

fn parse_args() -> Args {
    let args: Vec<String> = std::env::args().collect();
    let mut a = Args {
        output: PathBuf::new(),
        interval: 1.0,
        container: None,
        metrics_url: None,
        slow_every: 60,
    };
    let mut i = 1;
    while i < args.len() {
        let arg = &args[i];
        let val = |i: &mut usize| -> String {
            if let Some((_, v)) = arg.split_once('=') {
                v.to_string()
            } else {
                *i += 1;
                args.get(*i).cloned().unwrap_or_default()
            }
        };
        if arg == "--output" || arg.starts_with("--output=") {
            a.output = PathBuf::from(val(&mut i));
        } else if arg == "--interval" || arg.starts_with("--interval=") {
            a.interval = val(&mut i).parse().unwrap_or(1.0);
        } else if arg == "--container" || arg.starts_with("--container=") {
            a.container = Some(val(&mut i));
        } else if arg == "--metrics-url" || arg.starts_with("--metrics-url=") {
            a.metrics_url = Some(val(&mut i));
        } else if arg == "--slow-every" || arg.starts_with("--slow-every=") {
            a.slow_every = val(&mut i).parse().unwrap_or(60);
        } else {
            eprintln!("unrecognized arguments: {arg}");
            std::process::exit(2);
        }
        i += 1;
    }
    if a.output.as_os_str().is_empty() {
        eprintln!("the following arguments are required: --output");
        std::process::exit(2);
    }
    a
}

async fn build_sample(args: &Args, sequence: i64) -> Value {
    let mem = read_kv("/proc/meminfo");
    let mut memory_kb = Map::new();
    for key in [
        "MemTotal",
        "MemFree",
        "MemAvailable",
        "Cached",
        "SReclaimable",
        "AnonPages",
        "SwapTotal",
        "SwapFree",
    ] {
        memory_kb.insert(key.into(), mem.get(key).cloned().unwrap_or(Value::Null));
    }
    let psi = fs::read_to_string("/proc/pressure/memory")
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    let mut event = Map::new();
    event.insert("ts".into(), Value::String(utc_now()));
    event.insert("monotonic_ns".into(), json!(mono_ns()));
    event.insert("sequence".into(), json!(sequence));
    event.insert("host".into(), Value::String(hostname()));
    event.insert("loadavg".into(), json!(loadavg()));
    event.insert("memory_kb".into(), Value::Object(memory_kb));
    event.insert("psi_memory".into(), Value::String(psi));
    if let Some(container) = &args.container {
        event.insert(
            "container".into(),
            command(
                &[
                    "docker",
                    "stats",
                    "--no-stream",
                    "--format",
                    "{{json .}}",
                    container,
                ],
                5.0,
            ),
        );
        event.insert(
            "container_state".into(),
            command(
                &[
                    "docker",
                    "inspect",
                    "--format",
                    "{{json .State}}",
                    container,
                ],
                5.0,
            ),
        );
    }
    if let Some(url) = &args.metrics_url {
        event.insert("metrics".into(), fetch_metrics(url).await);
    }
    if args.slow_every > 0 && sequence % args.slow_every == 0 {
        event.insert(
            "nvidia_smi".into(),
            command(&["nvidia-smi", "-q", "-x"], 10.0),
        );
        event.insert("vmstat".into(), command(&["vmstat", "1", "2"], 5.0));
    }
    Value::Object(event)
}

#[tokio::main]
async fn main() {
    let args = parse_args();
    if let Some(parent) = args.output.parent() {
        if !parent.as_os_str().is_empty() {
            let _ = fs::create_dir_all(parent);
            set_mode(parent, 0o700);
        }
    }
    let mut sequence: i64 = 0;
    loop {
        let started = Instant::now();
        let path = output_path(&args.output);
        let sample = build_sample(&args, sequence).await;
        if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(&path) {
            let mut line = serde_json::to_string(&sample).unwrap_or_default();
            line.push('\n');
            let _ = f.write_all(line.as_bytes());
        }
        set_mode(&path, 0o600);
        sequence += 1;
        let elapsed = started.elapsed().as_secs_f64();
        let sleep_for = (args.interval - elapsed).max(0.0);
        if sleep_for > 0.0 {
            tokio::time::sleep(Duration::from_secs_f64(sleep_for)).await;
        }
    }
}
