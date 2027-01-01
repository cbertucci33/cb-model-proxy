use std::path::PathBuf;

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

pub fn parse_args<I: IntoIterator<Item = String>>(args: I) -> ParseOutcome {
    let mut cfg = Config::default();
    let mut it = args.into_iter();
    let _prog = it.next();
    let mut upstream_set = false;
    let mut list = it.peekable();
    while let Some(arg) = list.next() {
        let (name, inline) = match arg.split_once('=') {
            Some((k, v)) if k.starts_with("--") => (k.to_string(), Some(v.to_string())),
            _ => (arg.clone(), None),
        };
        let next_val = |list: &mut std::iter::Peekable<I::IntoIter>| -> Result<String, String> {
            match inline.clone() {
                Some(v) => Ok(v),
                None => list.next().ok_or_else(|| format!("argument {name}: expected one argument")),
            }
        };
        match name.as_str() {
            "--version" => { println!("cb-model-proxy {VERSION}"); return ParseOutcome::ExitOk; }
            "-h" | "--help" => {
                println!("usage: cb-model-proxy [--version] [--upstream URL] [--listen ADDR] [--port N] [--data-dir DIR] [--capture-limit BYTES] [--max-request-bytes BYTES] [--connect-timeout SECS] [--max-connections N] [--upstream-keepalive SECS] [--client-model NAME] [--model-refresh-seconds SECS]");
                return ParseOutcome::ExitOk;
            }
            "--upstream" => { match next_val(&mut list) { Ok(v) => { cfg.upstream = v; upstream_set = true; } Err(e) => return ParseOutcome::Error(e) } }
            "--listen" => { match next_val(&mut list) { Ok(v) => cfg.listen = v, Err(e) => return ParseOutcome::Error(e) } }
            "--port" => { match next_val(&mut list).and_then(|v| v.parse().map_err(|_| format!("invalid int value: {v}"))) { Ok(v) => cfg.port = v, Err(e) => return ParseOutcome::Error(e) } }
            "--data-dir" => { match next_val(&mut list) { Ok(v) => cfg.data_dir = PathBuf::from(v), Err(e) => return ParseOutcome::Error(e) } }
            "--capture-limit" => { match next_val(&mut list).and_then(|v| parse_size(&v)) { Ok(v) => cfg.capture_limit = v, Err(e) => return ParseOutcome::Error(e) } }
            "--max-request-bytes" => { match next_val(&mut list).and_then(|v| parse_size(&v)) { Ok(v) => cfg.max_request_bytes = v, Err(e) => return ParseOutcome::Error(e) } }
            "--connect-timeout" => { match next_val(&mut list).and_then(|v| v.parse::<f64>().map_err(|_| format!("invalid float value: {v}"))) { Ok(v) => cfg.connect_timeout = v, Err(e) => return ParseOutcome::Error(e) } }
            "--max-connections" => { match next_val(&mut list).and_then(|v| v.parse::<usize>().map_err(|_| format!("invalid int value: {v}"))) { Ok(v) => cfg.max_connections = v, Err(e) => return ParseOutcome::Error(e) } }
            "--upstream-keepalive" => { match next_val(&mut list).and_then(|v| v.parse::<f64>().map_err(|_| format!("invalid float value: {v}"))) { Ok(v) => cfg.upstream_keepalive = v, Err(e) => return ParseOutcome::Error(e) } }
            "--client-model" => { match next_val(&mut list) { Ok(v) => cfg.client_model = v, Err(e) => return ParseOutcome::Error(e) } }
            "--model-refresh-seconds" => { match next_val(&mut list).and_then(|v| v.parse::<f64>().map_err(|_| format!("invalid float value: {v}"))) { Ok(v) => cfg.model_refresh_seconds = v, Err(e) => return ParseOutcome::Error(e) } }
            other => return ParseOutcome::Error(format!("unrecognized arguments: {other}")),
        }
    }
    if !upstream_set {
        return ParseOutcome::Error("the following arguments are required: --upstream".into());
    }
    ParseOutcome::Run(cfg)
}
