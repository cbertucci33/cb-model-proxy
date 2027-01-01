use std::collections::BTreeMap;
use std::path::PathBuf;

use serde_json::Value;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Clone, Debug)]
pub struct Config {
    pub upstream: String,
    pub listen: String,
    pub port: u16,
    pub data_dir: PathBuf,
    pub capture_limit: u64,
    pub max_request_bytes: u64,
    pub connect_timeout: f64,
    pub max_connections: usize,
    pub upstream_keepalive: f64,
    pub client_model: String,
    pub model_refresh_seconds: f64,
    pub capture_bodies: bool,
    pub slow_request_ms: f64,
    pub slow_ttfb_ms: f64,
    pub backends: BTreeMap<String, String>,
    pub active_backend: String,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            upstream: String::new(),
            listen: "127.0.0.1".into(),
            port: 8000,
            data_dir: PathBuf::from("./data"),
            capture_limit: 64 * 1024 * 1024,
            max_request_bytes: 128 * 1024 * 1024,
            connect_timeout: 30.0,
            max_connections: 16,
            upstream_keepalive: 4.0,
            client_model: "local-model".into(),
            model_refresh_seconds: 300.0,
            capture_bodies: true,
            slow_request_ms: 0.0,
            slow_ttfb_ms: 0.0,
            backends: BTreeMap::new(),
            active_backend: "default".into(),
        }
    }
}

pub enum ParseOutcome {
    Run(Config),
    ExitOk,
    Error(String),
}

fn parse_size(s: &str) -> Result<u64, String> {
    if let Ok(n) = s.parse::<u64>() { return Ok(n); }
    let lower = s.to_lowercase();
    let (num, mult) = if let Some(v) = lower.strip_suffix("gib") { (v, 1024u64.pow(3)) }
        else if let Some(v) = lower.strip_suffix("gb") { (v, 1024u64.pow(3)) }
        else if let Some(v) = lower.strip_suffix("mib") { (v, 1024u64.pow(2)) }
        else if let Some(v) = lower.strip_suffix("mb") { (v, 1024u64.pow(2)) }
        else if let Some(v) = lower.strip_suffix("kib") { (v, 1024u64.pow(1)) }
        else if let Some(v) = lower.strip_suffix("kb") { (v, 1024u64.pow(1)) }
        else { return Err(format!("invalid size: {s}")); };
    let n: f64 = num.parse().map_err(|_| format!("invalid size: {s}"))?;
    Ok((n * mult as f64) as u64)
}

fn as_f64(v: &Value, name: &str) -> Result<f64, String> {
    v.as_f64().ok_or_else(|| format!("config field {name}: expected number"))
}

fn apply_config_file(cfg: &mut Config, path: &str, active_explicit: &mut bool) -> Result<(), String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("cannot read config {path}: {e}"))?;
    let value: Value = serde_json::from_str(&text).map_err(|e| format!("invalid config JSON: {e}"))?;
    let obj = value.as_object().ok_or_else(|| "config root must be an object".to_string())?;
    for (key, v) in obj {
        match key.as_str() {
            "upstream" => cfg.upstream = v.as_str().ok_or("upstream must be string")?.to_string(),
            "listen" => cfg.listen = v.as_str().ok_or("listen must be string")?.to_string(),
            "port" => cfg.port = v.as_u64().ok_or("port must be number")? as u16,
            "data_dir" => cfg.data_dir = PathBuf::from(v.as_str().ok_or("data_dir must be string")?),
            "capture_limit" => cfg.capture_limit = match v.as_u64() { Some(n) => n, None => parse_size(v.as_str().ok_or("capture_limit must be number or size string")?)? },
            "max_request_bytes" => cfg.max_request_bytes = match v.as_u64() { Some(n) => n, None => parse_size(v.as_str().ok_or("max_request_bytes must be number or size string")?)? },
            "connect_timeout" => cfg.connect_timeout = as_f64(v, "connect_timeout")?,
            "max_connections" => cfg.max_connections = v.as_u64().ok_or("max_connections must be number")? as usize,
            "upstream_keepalive" => cfg.upstream_keepalive = as_f64(v, "upstream_keepalive")?,
            "client_model" => cfg.client_model = v.as_str().ok_or("client_model must be string")?.to_string(),
            "model_refresh_seconds" => cfg.model_refresh_seconds = as_f64(v, "model_refresh_seconds")?,
            "capture_bodies" => cfg.capture_bodies = v.as_bool().ok_or("capture_bodies must be bool")?,
            "no_capture" => { if let Some(b) = v.as_bool() { cfg.capture_bodies = !b; } }
            "slow_request_ms" => cfg.slow_request_ms = as_f64(v, "slow_request_ms")?,
            "slow_ttfb_ms" => cfg.slow_ttfb_ms = as_f64(v, "slow_ttfb_ms")?,
            "active_backend" => { cfg.active_backend = v.as_str().ok_or("active_backend must be string")?.to_string(); *active_explicit = true; }
            "backends" => {
                let map = v.as_object().ok_or("backends must be an object of name -> url")?;
                for (name, url) in map {
                    cfg.backends.insert(name.clone(), url.as_str().ok_or("backend url must be string")?.to_string());
                }
            }
            other => return Err(format!("unknown config field: {other}")),
        }
    }
    Ok(())
}

pub fn parse_args<I: IntoIterator<Item = String>>(args: I) -> ParseOutcome {
    let mut cfg = Config::default();
    let listed: Vec<String> = args.into_iter().collect();
    // First pass: locate --config.
    let mut i = 1;
    let mut config_path: Option<String> = None;
    while i < listed.len() {
        let a = &listed[i];
        if let Some(v) = a.strip_prefix("--config=") { config_path = Some(v.to_string()); }
        else if a == "--config" { i += 1; if let Some(v) = listed.get(i) { config_path = Some(v.clone()); } }
        i += 1;
    }
    let mut active_explicit = false;
    if let Some(path) = &config_path {
        if let Err(e) = apply_config_file(&mut cfg, path, &mut active_explicit) { return ParseOutcome::Error(e); }
        if cfg.backends.is_empty() && !cfg.upstream.is_empty() {
            cfg.backends.insert(cfg.active_backend.clone(), cfg.upstream.clone());
        }
    }
    // Second pass: CLI flags override.
    let mut i = 1;
    let mut upstream_seen = false;
    while i < listed.len() {
        let arg = listed[i].clone();
        let (name, inline) = match arg.split_once('=') {
            Some((k, v)) if k.starts_with("--") => (k.to_string(), Some(v.to_string())),
            _ => (arg.clone(), None),
        };
        let val = |i: &mut usize| -> Result<String, String> {
            match inline.clone() {
                Some(v) => Ok(v),
                None => { *i += 1; listed.get(*i).cloned().ok_or_else(|| format!("argument {name}: expected one argument")) }
            }
        };
        match name.as_str() {
            "--version" => { println!("cb-model-proxy {VERSION}"); return ParseOutcome::ExitOk; }
            "-h" | "--help" => {
                println!("usage: cb-model-proxy [--version] [--config FILE] [--upstream URL] [--backend NAME=URL]... [--active-backend NAME] [--listen ADDR] [--port N] [--data-dir DIR] [--capture-limit BYTES] [--max-request-bytes BYTES] [--connect-timeout SECS] [--max-connections N] [--upstream-keepalive SECS] [--client-model NAME] [--model-refresh-seconds SECS] [--no-capture] [--slow-request-ms MS] [--slow-ttfb-ms MS]");
                return ParseOutcome::ExitOk;
            }
            "--config" => { let _ = val(&mut i); }
            "--upstream" => { match val(&mut i) { Ok(v) => { cfg.upstream = v.clone(); cfg.backends.insert("default".into(), v); if !active_explicit { cfg.active_backend = "default".into(); } upstream_seen = true; } Err(e) => return ParseOutcome::Error(e) } }
            "--backend" => {
                match val(&mut i) {
                    Ok(spec) => match spec.split_once('=') {
                        Some((bname, url)) if !bname.is_empty() && !url.is_empty() => { cfg.backends.insert(bname.to_string(), url.to_string()); }
                        _ => return ParseOutcome::Error(format!("--backend expects NAME=URL, got: {spec}")),
                    },
                    Err(e) => return ParseOutcome::Error(e),
                }
            }
            "--active-backend" => { match val(&mut i) { Ok(v) => { cfg.active_backend = v; active_explicit = true; } Err(e) => return ParseOutcome::Error(e) } }
            "--listen" => { match val(&mut i) { Ok(v) => cfg.listen = v, Err(e) => return ParseOutcome::Error(e) } }
            "--port" => { match val(&mut i).and_then(|v| v.parse().map_err(|_| format!("invalid int value: {v}"))) { Ok(v) => cfg.port = v, Err(e) => return ParseOutcome::Error(e) } }
            "--data-dir" => { match val(&mut i) { Ok(v) => cfg.data_dir = PathBuf::from(v), Err(e) => return ParseOutcome::Error(e) } }
            "--capture-limit" => { match val(&mut i).and_then(|v| parse_size(&v)) { Ok(v) => cfg.capture_limit = v, Err(e) => return ParseOutcome::Error(e) } }
            "--max-request-bytes" => { match val(&mut i).and_then(|v| parse_size(&v)) { Ok(v) => cfg.max_request_bytes = v, Err(e) => return ParseOutcome::Error(e) } }
            "--connect-timeout" => { match val(&mut i).and_then(|v| v.parse::<f64>().map_err(|_| format!("invalid float value: {v}"))) { Ok(v) => cfg.connect_timeout = v, Err(e) => return ParseOutcome::Error(e) } }
            "--max-connections" => { match val(&mut i).and_then(|v| v.parse::<usize>().map_err(|_| format!("invalid int value: {v}"))) { Ok(v) => cfg.max_connections = v, Err(e) => return ParseOutcome::Error(e) } }
            "--upstream-keepalive" => { match val(&mut i).and_then(|v| v.parse::<f64>().map_err(|_| format!("invalid float value: {v}"))) { Ok(v) => cfg.upstream_keepalive = v, Err(e) => return ParseOutcome::Error(e) } }
            "--client-model" => { match val(&mut i) { Ok(v) => cfg.client_model = v, Err(e) => return ParseOutcome::Error(e) } }
            "--model-refresh-seconds" => { match val(&mut i).and_then(|v| v.parse::<f64>().map_err(|_| format!("invalid float value: {v}"))) { Ok(v) => cfg.model_refresh_seconds = v, Err(e) => return ParseOutcome::Error(e) } }
            "--no-capture" | "--metadata-only" => { cfg.capture_bodies = false; }
            "--capture-bodies" => { cfg.capture_bodies = true; }
            "--slow-request-ms" => { match val(&mut i).and_then(|v| v.parse::<f64>().map_err(|_| format!("invalid float value: {v}"))) { Ok(v) => cfg.slow_request_ms = v, Err(e) => return ParseOutcome::Error(e) } }
            "--slow-ttfb-ms" => { match val(&mut i).and_then(|v| v.parse::<f64>().map_err(|_| format!("invalid float value: {v}"))) { Ok(v) => cfg.slow_ttfb_ms = v, Err(e) => return ParseOutcome::Error(e) } }
            other => return ParseOutcome::Error(format!("unrecognized arguments: {other}")),
        }
        i += 1;
    }
    let _ = upstream_seen;
    if cfg.backends.is_empty() {
        return ParseOutcome::Error("the following arguments are required: --upstream".into());
    }
    if !cfg.backends.contains_key(&cfg.active_backend) {
        if !active_explicit && cfg.backends.len() == 1 {
            cfg.active_backend = cfg.backends.keys().next().unwrap().clone();
        } else if !active_explicit && cfg.backends.contains_key("default") {
            cfg.active_backend = "default".into();
        } else {
            return ParseOutcome::Error(format!("active backend '{}' is not defined (defined: {})", cfg.active_backend, cfg.backends.keys().cloned().collect::<Vec<_>>().join(", ")));
        }
    }
    cfg.upstream = cfg.backends.get(&cfg.active_backend).cloned().unwrap_or_default();
    ParseOutcome::Run(cfg)
}
