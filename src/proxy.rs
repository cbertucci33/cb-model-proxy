use std::collections::BTreeSet;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Buf, Bytes};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{HeaderName, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::api;
use crate::capture::BoundedCapture;
use crate::config::{BackendDef, Config};
use crate::events::{
    ChunkEvent, ErrorEvent, EventBus, FinishEvent, HeaderEvent, RequestEvent, RetryEvent,
    UpstreamHeadersEvent, WriteEvent,
};
use crate::metrics::Metrics;
use crate::rewrite::{self, rewrite_json_response, rewrite_model, ResponsesIdentityNormalizer};
use crate::util::{mono_ns, utc_now};

pub struct ModelState {
    pub value: Option<String>,
    pub checked: Option<Instant>,
    pub url: Option<String>,
    pub capabilities: Value,
}

#[cfg(feature = "tls")]
pub type UpstreamConnector = hyper_rustls::HttpsConnector<HttpConnector>;
#[cfg(not(feature = "tls"))]
pub type UpstreamConnector = HttpConnector;

pub struct AppState {
    pub cfg: Config,
    pub client: Client<UpstreamConnector, Full<Bytes>>,
    pub model: tokio::sync::Mutex<ModelState>,
    pub active_requests: AtomicU64,
    pub writer: Arc<BoundedCapture>,
    pub bus: Arc<EventBus>,
    pub metrics: Arc<Metrics>,
    pub started: Instant,
    pub backends: tokio::sync::RwLock<BackendRegistry>,
}

pub struct BackendRegistry {
    pub map: std::collections::BTreeMap<String, BackendDef>,
    pub active: String,
}

impl AppState {
    pub async fn active_backend_def(&self) -> (String, BackendDef) {
        let guard = self.backends.read().await;
        let def = guard.map.get(&guard.active).cloned().unwrap_or_default();
        (guard.active.clone(), def)
    }
    pub async fn active_backend(&self) -> (String, String) {
        let (name, def) = self.active_backend_def().await;
        (name, def.url)
    }
    pub async fn backend_list(&self) -> Vec<Value> {
        let guard = self.backends.read().await;
        guard
            .map
            .iter()
            .map(|(name, def)| {
                json!({
                    "name": name,
                    "upstream": def.url,
                    "model": def.model,
                    "api_key_configured": def.api_key_env.is_some(),
                    "active": *name == guard.active,
                })
            })
            .collect()
    }
}

/// Resolve the configured upstream auth header from its environment variable.
pub fn auth_header(def: &BackendDef) -> Result<Option<(HeaderName, HeaderValue)>, String> {
    let env_name = match &def.api_key_env {
        Some(name) => name,
        None => return Ok(None),
    };
    let key = std::env::var(env_name).map_err(|_| format!("api key env {env_name} is not set"))?;
    let header = def.api_key_header.as_deref().unwrap_or("authorization");
    let value = if header.eq_ignore_ascii_case("authorization") {
        format!("Bearer {key}")
    } else {
        key
    };
    let name = HeaderName::from_bytes(header.as_bytes())
        .map_err(|e| format!("invalid api key header: {e}"))?;
    let value = HeaderValue::from_str(&value).map_err(|e| format!("invalid api key value: {e}"))?;
    Ok(Some((name, value)))
}

pub type ProxyBody = UnsyncBoxBody<Bytes, Infallible>;

pub fn full_body(data: impl Into<Bytes>) -> ProxyBody {
    Full::new(data.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

pub fn json_response(status: StatusCode, value: &Value) -> Response<ProxyBody> {
    let body = serde_json::to_vec(value).unwrap_or_default();
    Response::builder()
        .status(status)
        .header("content-type", "application/json; charset=utf-8")
        .body(full_body(body))
        .unwrap()
}

fn make_client(cfg: &Config) -> Client<UpstreamConnector, Full<Bytes>> {
    let mut http = HttpConnector::new();
    http.set_connect_timeout(Some(Duration::from_secs_f64(
        cfg.connect_timeout.max(0.001),
    )));
    http.set_nodelay(true);
    #[cfg(feature = "tls")]
    http.enforce_http(false);
    #[cfg(feature = "tls")]
    #[allow(deprecated)]
    let connector = hyper_rustls::HttpsConnectorBuilder::new()
        .with_provider_and_webpki_roots(rustls::crypto::ring::default_provider())
        .expect("rustls provider")
        .https_or_http()
        .enable_http1()
        .wrap_connector(http);
    #[cfg(not(feature = "tls"))]
    let connector = http;
    Client::builder(hyper_util::rt::TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs_f64(cfg.upstream_keepalive.max(0.0)))
        .pool_max_idle_per_host(cfg.max_connections)
        .build(connector)
}

fn extract_capabilities(item: &Value) -> Value {
    let mut caps = serde_json::Map::new();
    if let Some(obj) = item.as_object() {
        for key in [
            "context_length",
            "context_window",
            "max_context_length",
            "max_model_len",
            "max_output_tokens",
            "owned_by",
            "created",
            "capabilities",
            "architecture",
            "reasoning",
            "tools",
            "vision",
            "supports_tools",
            "supports_vision",
        ] {
            if let Some(v) = obj.get(key) {
                if !v.is_null() {
                    caps.insert(key.to_string(), v.clone());
                }
            }
        }
    }
    Value::Object(caps)
}

pub async fn discover_backend_model(
    state: &AppState,
    def: &BackendDef,
) -> Result<(String, Value), String> {
    let url = format!("{}/v1/models", def.url.trim_end_matches('/'));
    let uri: hyper::Uri = url
        .parse()
        .map_err(|e| format!("invalid upstream uri: {e}"))?;
    let mut builder = Request::builder()
        .method(Method::GET)
        .uri(uri)
        .header("accept-encoding", "identity");
    if let Some((name, value)) = auth_header(def)? {
        builder = builder.header(name, value);
    }
    let req = builder
        .body(Full::new(Bytes::new()))
        .map_err(|e| e.to_string())?;
    let resp = state
        .client
        .request(req)
        .await
        .map_err(|e| error_chain(&e))?;
    if !resp.status().is_success() {
        return Err(format!(
            "upstream /v1/models returned {}",
            resp.status().as_u16()
        ));
    }
    let body = resp
        .into_body()
        .collect()
        .await
        .map_err(|e| e.to_string())?
        .to_bytes();
    let payload: Value = serde_json::from_slice(&body).map_err(|e| e.to_string())?;
    let mut ids: BTreeSet<String> = BTreeSet::new();
    let mut caps = Value::Null;
    if let Some(items) = payload.get("data").and_then(|d| d.as_array()) {
        for item in items {
            if let Some(id) = item
                .get("id")
                .and_then(|i| i.as_str())
                .filter(|id| !id.is_empty())
            {
                if ids.insert(id.to_string()) {
                    caps = extract_capabilities(item);
                }
            }
        }
    }
    if ids.len() != 1 {
        let list: Vec<String> = ids.iter().map(|s| format!("'{s}'")).collect();
        return Err(format!(
            "backend must expose exactly one model through /v1/models; found [{}]",
            list.join(", ")
        ));
    }
    Ok((ids.into_iter().next().unwrap(), caps))
}

pub async fn get_backend_model(state: &AppState) -> Result<String, String> {
    let refresh = Duration::from_secs_f64(state.cfg.model_refresh_seconds.max(0.0));
    let (_, def) = state.active_backend_def().await;
    let url = def.url.clone();
    if let Some(env_name) = &def.api_key_env {
        if std::env::var(env_name).is_err() {
            return Err(format!("api key env {env_name} is not set"));
        }
    }
    if let Some(configured) = &def.model {
        let mut guard = state.model.lock().await;
        if guard.url.as_deref() != Some(url.as_str())
            || guard.value.as_deref() != Some(configured.as_str())
        {
            guard.url = Some(url.clone());
            guard.value = Some(configured.clone());
            guard.capabilities = Value::Null;
            guard.checked = Some(Instant::now());
            println!("[cb-model-proxy] backend model: '{configured}' (configured)");
        }
        return Ok(configured.clone());
    }
    {
        let guard = state.model.lock().await;
        if guard.url.as_deref() == Some(url.as_str()) {
            if let Some(value) = &guard.value {
                if let Some(checked) = guard.checked {
                    if checked.elapsed() < refresh {
                        return Ok(value.clone());
                    }
                }
            }
        }
    }
    let mut guard = state.model.lock().await;
    if guard.url.as_deref() != Some(url.as_str()) {
        // Backend switched at runtime: reset the cached identity and capabilities.
        guard.value = None;
        guard.checked = None;
        guard.capabilities = Value::Null;
        guard.url = Some(url.clone());
    }
    if let Some(value) = &guard.value {
        if let Some(checked) = guard.checked {
            if checked.elapsed() < refresh {
                return Ok(value.clone());
            }
        }
    }
    let old = guard.value.clone();
    let old_caps = guard.capabilities.clone();
    match discover_backend_model(state, &def).await {
        Ok((fresh, caps)) => {
            if Some(&fresh) != old.as_ref() {
                let old_s = old
                    .as_ref()
                    .map(|v| format!("'{v}'"))
                    .unwrap_or_else(|| "None".into());
                println!("[cb-model-proxy] backend model: {old_s} -> '{fresh}'");
            }
            if old_caps != caps && !caps.as_object().map(|o| o.is_empty()).unwrap_or(true) {
                if old_caps.is_object()
                    && !old_caps.as_object().map(|o| o.is_empty()).unwrap_or(true)
                    && old_caps != caps
                {
                    println!("[cb-model-proxy] warning: backend capabilities changed: {old_caps} -> {caps}");
                } else {
                    println!("[cb-model-proxy] backend capabilities: {caps}");
                }
            }
            guard.value = Some(fresh.clone());
            guard.capabilities = caps;
            guard.checked = Some(Instant::now());
            Ok(fresh)
        }
        Err(err) => {
            guard.checked = Some(Instant::now());
            match guard.value.clone() {
                Some(value) => Ok(value),
                None => Err(err),
            }
        }
    }
}

pub fn error_chain(e: &(dyn std::error::Error + 'static)) -> String {
    let mut out = e.to_string();
    let mut cur = e.source();
    while let Some(c) = cur {
        out.push_str(": ");
        out.push_str(&c.to_string());
        cur = c.source();
    }
    out
}

fn gen_hex_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut h = Sha256::new();
    h.update(std::process::id().to_le_bytes());
    h.update(n.to_le_bytes());
    h.update(mono_ns().to_le_bytes());
    let digest = h.finalize();
    let mut out = String::with_capacity(32);
    for b in &digest[..16] {
        out.push_str(&format!("{:02x}", b));
    }
    out
}

async fn read_limited_body(mut body: Incoming, limit: u64) -> Result<Vec<u8>, ()> {
    let mut buf: Vec<u8> = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| ())?;
        if let Ok(data) = frame.into_data() {
            if buf.len() as u64 + data.len() as u64 > limit {
                return Err(());
            }
            let mut data = data;
            while data.has_remaining() {
                let chunk = data.chunk().to_vec();
                data.advance(chunk.len());
                buf.extend_from_slice(&chunk);
            }
        }
    }
    Ok(buf)
}

fn header_to_str(v: &HeaderValue) -> String {
    v.to_str().unwrap_or("").to_string()
}

pub fn error_type_name(err: &str) -> &'static str {
    if err.contains("exactly one model") || err.contains("api key") {
        "RuntimeError"
    } else if err.contains("invalid upstream uri") {
        "ValueError"
    } else if err.contains("returned") {
        "ClientResponseError"
    } else {
        "ClientError"
    }
}

fn bad_gateway(trace_id: &str) -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::BAD_GATEWAY)
        .header("content-type", "text/plain; charset=utf-8")
        .header("x-flight-trace-id", trace_id)
        .body(full_body("upstream request failed"))
        .unwrap()
}

fn is_broken_pipe(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cur {
        if let Some(io) = e.downcast_ref::<std::io::Error>() {
            if io.kind() == std::io::ErrorKind::BrokenPipe {
                return true;
            }
        }
        cur = e.source();
    }
    false
}

fn safe_headers(headers: &hyper::HeaderMap) -> Value {
    safe_headers_with(headers, None)
}

fn safe_headers_with(headers: &hyper::HeaderMap, extra_secret: Option<&str>) -> Value {
    let mut out = serde_json::Map::new();
    for (name, value) in headers.iter() {
        let key = name.as_str().to_string();
        let extra = extra_secret
            .map(|h| h.eq_ignore_ascii_case(&key))
            .unwrap_or(false);
        let val = if rewrite::is_secret_header(&key) || extra {
            "[REDACTED]".to_string()
        } else {
            header_to_str(value)
        };
        out.insert(key, Value::String(val));
    }
    Value::Object(out)
}

struct RequestMeta {
    method: Method,
    path: String,
    path_qs: String,
    headers: hyper::HeaderMap,
    peer: String,
}

struct TraceCtx {
    capture_key: String,
    trace_id: String,
    method: String,
    path_qs: String,
    started_ns: u64,
    admitted: bool,
    status: Option<u16>,
    content_type: String,
    first_byte_ns: Option<u64>,
    client_disconnected: bool,
    anomalies: Vec<String>,
    attempted_bytes: u64,
    successful_bytes: u64,
    observed_chunks: u64,
}

impl TraceCtx {
    fn mark(&mut self, accepted: bool) {
        self.admitted = self.admitted && accepted;
    }

    fn finish(&mut self, state: &AppState) {
        let elapsed = (mono_ns() - self.started_ns) as f64 / 1e6;
        let ttfb = self
            .first_byte_ns
            .map(|v| (v - self.started_ns) as f64 / 1e6);
        if state.cfg.slow_request_ms > 0.0
            && elapsed > state.cfg.slow_request_ms
            && !self.anomalies.iter().any(|a| a == "slow_request")
        {
            self.anomalies.push("slow_request".into());
        }
        if state.cfg.slow_ttfb_ms > 0.0 {
            if let Some(t) = ttfb {
                if t > state.cfg.slow_ttfb_ms && !self.anomalies.iter().any(|a| a == "slow_ttfb") {
                    self.anomalies.push("slow_ttfb".into());
                }
            }
        }
        let ev = FinishEvent {
            capture_key: self.capture_key.clone(),
            trace_id: self.trace_id.clone(),
            method: self.method.clone(),
            path_qs: self.path_qs.clone(),
            status: self.status,
            content_type: self.content_type.clone(),
            capture_admitted: self.admitted,
            anomalies: self.anomalies.clone(),
            client_disconnected: self.client_disconnected,
            attempted_downstream_bytes: self.attempted_bytes,
            successful_write_bytes: self.successful_bytes,
            observed_chunks: self.observed_chunks,
            started_ns: self.started_ns,
            elapsed_ms: elapsed,
            ttfb_ms: ttfb,
            ts: utc_now(),
        };
        state.bus.finish(&ev);
    }
}

async fn dispatch(
    state: Arc<AppState>,
    req: Request<Incoming>,
    peer: String,
) -> Response<ProxyBody> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    if path.starts_with("/recorder/") {
        let query = req.uri().query().map(|q| q.to_string());
        let admin_body = if method == Method::GET {
            Vec::new()
        } else {
            read_limited_body(req.into_body(), 1024 * 1024)
                .await
                .unwrap_or_default()
        };
        if let Some(resp) = api::handle(
            &state,
            &method,
            &path,
            query.as_deref(),
            if method == Method::GET {
                None
            } else {
                Some(&admin_body)
            },
        )
        .await
        {
            return resp;
        }
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header("content-type", "application/json; charset=utf-8")
            .body(full_body("{\"error\":\"not found\"}"))
            .unwrap();
    }
    let path_qs = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| path.clone());
    let headers = req.headers().clone();
    let body = match read_limited_body(req.into_body(), state.cfg.max_request_bytes).await {
        Ok(b) => b,
        Err(_) => {
            return Response::builder()
                .status(StatusCode::PAYLOAD_TOO_LARGE)
                .header("content-type", "text/plain; charset=utf-8")
                .body(full_body("Request Entity Too Large"))
                .unwrap();
        }
    };
    proxy_request(
        state,
        RequestMeta {
            method,
            path,
            path_qs,
            headers,
            peer,
        },
        body,
    )
    .await
}

fn record_fallback_request(state: &AppState, ctx: &mut TraceCtx, meta: &RequestMeta, body: &[u8]) {
    let ev = RequestEvent {
        capture_key: ctx.capture_key.clone(),
        trace_id: ctx.trace_id.clone(),
        method: meta.method.as_str().to_string(),
        path_qs: meta.path_qs.clone(),
        peer: meta.peer.clone(),
        headers: safe_headers(&meta.headers),
        client_trace_id: None,
        client_model: None,
        backend_model: None,
        started_ns: ctx.started_ns,
        ts: utc_now(),
        payload: body.to_vec(),
        other: None,
        fallback_forwarded: true,
    };
    let accepted = state.bus.request(&ev);
    ctx.mark(accepted);
}

fn record_error(state: &AppState, ctx: &mut TraceCtx, error_type: &str, error: &str) {
    let ev = ErrorEvent {
        capture_key: ctx.capture_key.clone(),
        trace_id: ctx.trace_id.clone(),
        error_type: error_type.to_string(),
        error: error.to_string(),
    };
    let accepted = state.bus.error(&ev);
    ctx.mark(accepted);
}

async fn proxy_request(
    state: Arc<AppState>,
    meta: RequestMeta,
    body: Vec<u8>,
) -> Response<ProxyBody> {
    let client_trace = meta
        .headers
        .get("x-flight-trace-id")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .filter(|s| !s.is_empty());
    let capture_key = gen_hex_id();
    let trace_id = client_trace.clone().unwrap_or_else(|| capture_key.clone());
    let mut ctx = TraceCtx {
        capture_key,
        trace_id: trace_id.clone(),
        method: meta.method.as_str().to_string(),
        path_qs: meta.path_qs.clone(),
        started_ns: mono_ns(),
        admitted: true,
        status: None,
        content_type: String::new(),
        first_byte_ns: None,
        client_disconnected: false,
        anomalies: Vec::new(),
        attempted_bytes: 0,
        successful_bytes: 0,
        observed_chunks: 0,
    };
    state.active_requests.fetch_add(1, Ordering::Relaxed);

    let backend_model = match get_backend_model(&state).await {
        Ok(m) => m,
        Err(err) => {
            record_error(&state, &mut ctx, error_type_name(&err), &err);
            ctx.anomalies.push("proxy_error".into());
            record_fallback_request(&state, &mut ctx, &meta, &body);
            ctx.finish(&state);
            state.active_requests.fetch_sub(1, Ordering::Relaxed);
            return bad_gateway(&trace_id);
        }
    };
    let (upstream_body, client_model) = rewrite_model(&body, &backend_model);
    {
        let ev = RequestEvent {
            capture_key: ctx.capture_key.clone(),
            trace_id: ctx.trace_id.clone(),
            method: meta.method.as_str().to_string(),
            path_qs: meta.path_qs.clone(),
            peer: meta.peer.clone(),
            headers: safe_headers(&meta.headers),
            client_trace_id: client_trace.clone(),
            client_model,
            backend_model: Some(backend_model.clone()),
            started_ns: ctx.started_ns,
            ts: utc_now(),
            payload: body.clone(),
            other: Some(upstream_body.clone()),
            fallback_forwarded: false,
        };
        let accepted = state.bus.request(&ev);
        ctx.mark(accepted);
    }
    let (_, upstream_def) = state.active_backend_def().await;
    let upstream_base = upstream_def.url.clone();
    let url = format!("{}{}", upstream_base.trim_end_matches('/'), meta.path_qs);
    let uri: hyper::Uri = match url.parse() {
        Ok(u) => u,
        Err(_) => {
            record_error(&state, &mut ctx, "InvalidURL", "invalid upstream uri");
            ctx.anomalies.push("proxy_error".into());
            ctx.finish(&state);
            state.active_requests.fetch_sub(1, Ordering::Relaxed);
            return bad_gateway(&trace_id);
        }
    };
    let mut headers = hyper::HeaderMap::new();
    for (name, value) in meta.headers.iter() {
        let lname = name.as_str().to_lowercase();
        if rewrite::is_hop_header(&lname) || lname == "host" {
            continue;
        }
        headers.append(name.clone(), value.clone());
    }
    let mut configured_auth_header: Option<String> = None;
    match auth_header(&upstream_def) {
        Ok(Some((name, value))) => {
            configured_auth_header = Some(name.as_str().to_string());
            headers.insert(name, value);
        }
        Ok(None) => {}
        Err(err) => {
            record_error(&state, &mut ctx, "ClientError", &err);
            ctx.anomalies.push("proxy_error".into());
            ctx.finish(&state);
            state.active_requests.fetch_sub(1, Ordering::Relaxed);
            return bad_gateway(&trace_id);
        }
    }
    if let Ok(v) = HeaderValue::from_str(&trace_id) {
        headers.insert(HeaderName::from_static("x-flight-trace-id"), v);
    }
    headers.insert(
        HeaderName::from_static("accept-encoding"),
        HeaderValue::from_static("identity"),
    );
    {
        let ev = HeaderEvent {
            capture_key: ctx.capture_key.clone(),
            trace_id: ctx.trace_id.clone(),
            headers: safe_headers_with(&headers, configured_auth_header.as_deref()),
        };
        let accepted = state.bus.forwarded_headers(&ev);
        ctx.mark(accepted);
    }
    let mut upstream_resp = None;
    for attempt in 0..2usize {
        let mut builder = Request::builder()
            .method(meta.method.clone())
            .uri(uri.clone());
        if let Some(h) = builder.headers_mut() {
            *h = headers.clone();
        }
        let request = match builder.body(Full::new(Bytes::from(upstream_body.clone()))) {
            Ok(r) => r,
            Err(_) => break,
        };
        match state.client.request(request).await {
            Ok(resp) => {
                upstream_resp = Some(resp);
                break;
            }
            Err(err) => {
                if attempt == 0 && is_broken_pipe(&err) {
                    let ev = RetryEvent {
                        capture_key: ctx.capture_key.clone(),
                        trace_id: ctx.trace_id.clone(),
                        attempt: attempt as u64 + 1,
                        error_type: "ClientOSError".into(),
                    };
                    let accepted = state.bus.upstream_retry(&ev);
                    ctx.mark(accepted);
                    ctx.anomalies.push("upstream_retry".into());
                    continue;
                }
                record_error(&state, &mut ctx, "ClientError", &error_chain(&err));
                ctx.anomalies.push("proxy_error".into());
                ctx.finish(&state);
                state.active_requests.fetch_sub(1, Ordering::Relaxed);
                return bad_gateway(&trace_id);
            }
        }
    }
    let upstream = match upstream_resp {
        Some(r) => r,
        None => {
            record_error(&state, &mut ctx, "ClientError", "upstream request failed");
            ctx.anomalies.push("proxy_error".into());
            ctx.finish(&state);
            state.active_requests.fetch_sub(1, Ordering::Relaxed);
            return bad_gateway(&trace_id);
        }
    };
    let status = upstream.status();
    ctx.status = Some(status.as_u16());
    let content_type = upstream
        .headers()
        .get("content-type")
        .map(header_to_str)
        .unwrap_or_default();
    ctx.content_type = content_type.clone();
    let is_sse = content_type.contains("text/event-stream");
    let mut response_headers = hyper::HeaderMap::new();
    for (name, value) in upstream.headers().iter() {
        let lname = name.as_str().to_lowercase();
        if rewrite::is_hop_header(&lname) || lname == "content-encoding" {
            continue;
        }
        response_headers.append(name.clone(), value.clone());
    }
    if let Ok(v) = HeaderValue::from_str(&trace_id) {
        response_headers.insert(HeaderName::from_static("x-flight-trace-id"), v);
    }
    {
        let ev = UpstreamHeadersEvent {
            capture_key: ctx.capture_key.clone(),
            trace_id: ctx.trace_id.clone(),
            status: status.as_u16(),
            headers: safe_headers(upstream.headers()),
        };
        let accepted = state.bus.upstream_headers(&ev);
        ctx.mark(accepted);
    }

    if is_sse {
        let client_model_out = state.cfg.client_model.clone();
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Infallible>>(16);
        let upstream_body_stream = upstream.into_body();
        let state_task = state.clone();
        tokio::spawn(async move {
            let mut ctx = ctx;
            let mut normalizer = ResponsesIdentityNormalizer::new(&client_model_out);
            let mut body = upstream_body_stream;
            let mut disconnected = false;
            'outer: while let Some(frame) = body.frame().await {
                let frame = match frame {
                    Ok(f) => f,
                    Err(err) => {
                        record_error(
                            &state_task,
                            &mut ctx,
                            "ClientPayloadError",
                            &err.to_string(),
                        );
                        ctx.anomalies.push("proxy_error".into());
                        break;
                    }
                };
                if let Ok(data) = frame.into_data() {
                    ctx.observed_chunks += 1;
                    if ctx.first_byte_ns.is_none() {
                        ctx.first_byte_ns = Some(mono_ns());
                    }
                    let delivered = normalizer.feed(&data);
                    {
                        let ev = ChunkEvent {
                            capture_key: ctx.capture_key.clone(),
                            trace_id: ctx.trace_id.clone(),
                            chunk_index: ctx.observed_chunks,
                            content_type: ctx.content_type.clone(),
                            payload: data.to_vec(),
                            other: Some(delivered.clone()),
                        };
                        let accepted = state_task.bus.chunk(&ev);
                        ctx.mark(accepted);
                    }
                    if !delivered.is_empty() {
                        ctx.attempted_bytes += delivered.len() as u64;
                        let before = mono_ns();
                        let ok = tx
                            .send(Ok(Frame::data(Bytes::from(delivered.clone()))))
                            .await
                            .is_ok();
                        let after = mono_ns();
                        let outcome = if ok {
                            ctx.successful_bytes += delivered.len() as u64;
                            "transport_write_returned"
                        } else {
                            ctx.client_disconnected = true;
                            disconnected = true;
                            "failed"
                        };
                        let ev = WriteEvent {
                            capture_key: ctx.capture_key.clone(),
                            trace_id: ctx.trace_id.clone(),
                            bytes: delivered.len(),
                            write_start_ns: before,
                            write_end_ns: after,
                            outcome,
                        };
                        let accepted = state_task.bus.write(&ev);
                        ctx.mark(accepted);
                        if !ok {
                            break 'outer;
                        }
                    }
                }
            }
            let tail = normalizer.finish();
            if !tail.is_empty() && !disconnected {
                {
                    let ev = ChunkEvent {
                        capture_key: ctx.capture_key.clone(),
                        trace_id: ctx.trace_id.clone(),
                        chunk_index: ctx.observed_chunks + 1,
                        content_type: ctx.content_type.clone(),
                        payload: Vec::new(),
                        other: Some(tail.clone()),
                    };
                    let accepted = state_task.bus.chunk(&ev);
                    ctx.mark(accepted);
                }
                ctx.attempted_bytes += tail.len() as u64;
                let before = mono_ns();
                let ok = tx
                    .send(Ok(Frame::data(Bytes::from(tail.clone()))))
                    .await
                    .is_ok();
                let after = mono_ns();
                let outcome = if ok {
                    ctx.successful_bytes += tail.len() as u64;
                    "transport_write_returned"
                } else {
                    ctx.client_disconnected = true;
                    disconnected = true;
                    "failed"
                };
                let ev = WriteEvent {
                    capture_key: ctx.capture_key.clone(),
                    trace_id: ctx.trace_id.clone(),
                    bytes: tail.len(),
                    write_start_ns: before,
                    write_end_ns: after,
                    outcome,
                };
                let accepted = state_task.bus.write(&ev);
                ctx.mark(accepted);
            }
            drop(tx);
            if disconnected || ctx.client_disconnected {
                ctx.anomalies.push("client_disconnected".into());
            }
            if let Some(s) = ctx.status {
                if s >= 400 {
                    ctx.anomalies.push(format!("http_{s}"));
                }
            }
            ctx.finish(&state_task);
            state_task.active_requests.fetch_sub(1, Ordering::Relaxed);
        });
        let body_stream = ReceiverStream::new(rx);
        let body = StreamBody::new(body_stream).boxed_unsync();
        let mut builder = Response::builder().status(status);
        if let Some(h) = builder.headers_mut() {
            *h = response_headers;
        }
        return builder.body(body).unwrap();
    }

    // Non-SSE: buffer the full body, rewrite the JSON identity, then deliver once.
    let mut buffered: Vec<u8> = Vec::new();
    let mut body = upstream.into_body();
    let mut proxy_error: Option<String> = None;
    while let Some(frame) = body.frame().await {
        let frame = match frame {
            Ok(f) => f,
            Err(err) => {
                proxy_error = Some(err.to_string());
                break;
            }
        };
        if let Ok(data) = frame.into_data() {
            ctx.observed_chunks += 1;
            if ctx.first_byte_ns.is_none() {
                ctx.first_byte_ns = Some(mono_ns());
            }
            {
                let ev = ChunkEvent {
                    capture_key: ctx.capture_key.clone(),
                    trace_id: ctx.trace_id.clone(),
                    chunk_index: ctx.observed_chunks,
                    content_type: ctx.content_type.clone(),
                    payload: data.to_vec(),
                    other: Some(Vec::new()),
                };
                let accepted = state.bus.chunk(&ev);
                ctx.mark(accepted);
            }
            buffered.extend_from_slice(&data);
        }
    }
    if let Some(err) = proxy_error {
        record_error(&state, &mut ctx, "ClientPayloadError", &err);
        ctx.anomalies.push("proxy_error".into());
        ctx.finish(&state);
        state.active_requests.fetch_sub(1, Ordering::Relaxed);
        return bad_gateway(&trace_id);
    }
    let tail = rewrite_json_response(
        &buffered,
        &state.cfg.client_model,
        meta.path == "/v1/models",
    );
    if !tail.is_empty() {
        {
            let ev = ChunkEvent {
                capture_key: ctx.capture_key.clone(),
                trace_id: ctx.trace_id.clone(),
                chunk_index: ctx.observed_chunks + 1,
                content_type: ctx.content_type.clone(),
                payload: Vec::new(),
                other: Some(tail.clone()),
            };
            let accepted = state.bus.chunk(&ev);
            ctx.mark(accepted);
        }
        ctx.attempted_bytes += tail.len() as u64;
        let before = mono_ns();
        let after = mono_ns();
        ctx.successful_bytes += tail.len() as u64;
        let ev = WriteEvent {
            capture_key: ctx.capture_key.clone(),
            trace_id: ctx.trace_id.clone(),
            bytes: tail.len(),
            write_start_ns: before,
            write_end_ns: after,
            outcome: "transport_write_returned",
        };
        let accepted = state.bus.write(&ev);
        ctx.mark(accepted);
    }
    if let Some(s) = ctx.status {
        if s >= 400 {
            ctx.anomalies.push(format!("http_{s}"));
        }
    }
    ctx.finish(&state);
    state.active_requests.fetch_sub(1, Ordering::Relaxed);
    let mut builder = Response::builder().status(status);
    if let Some(h) = builder.headers_mut() {
        *h = response_headers;
    }
    builder.body(full_body(tail)).unwrap()
}

pub async fn run(
    cfg: Config,
    writer: Arc<BoundedCapture>,
    bus: Arc<EventBus>,
    metrics: Arc<Metrics>,
) -> std::io::Result<()> {
    let client = make_client(&cfg);
    let listen = format!("{}:{}", cfg.listen, cfg.port);
    let addr: std::net::SocketAddr = match listen.parse() {
        Ok(a) => a,
        Err(_) => {
            let mut addrs = tokio::net::lookup_host(&listen)
                .await
                .map_err(std::io::Error::other)?;
            addrs
                .next()
                .ok_or_else(|| std::io::Error::other("no address"))?
        }
    };
    let state = Arc::new(AppState {
        cfg: cfg.clone(),
        client,
        model: tokio::sync::Mutex::new(ModelState {
            value: None,
            checked: None,
            url: None,
            capabilities: Value::Null,
        }),
        active_requests: AtomicU64::new(0),
        writer,
        bus,
        metrics,
        started: Instant::now(),
        backends: tokio::sync::RwLock::new(BackendRegistry {
            map: cfg.backends.clone(),
            active: cfg.active_backend.clone(),
        }),
    });
    let listener = TcpListener::bind(addr).await?;
    eprintln!(
        "cb-model-proxy {} listening on http://{listen}{}",
        crate::config::VERSION,
        if cfg.capture_bodies {
            ""
        } else {
            " (metrics only, capture disabled)"
        }
    );
    #[cfg(unix)]
    let mut sigterm = signal(SignalKind::terminate())?;
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => { break; }
            _ = async {
                #[cfg(unix)]
                {
                    sigterm.recv().await;
                }
                #[cfg(not(unix))]
                {
                    std::future::pending::<()>().await;
                }
            } => { break; }
            accepted = listener.accept() => {
                let (stream, peer) = match accepted { Ok(v) => v, Err(_) => continue };
                let state = state.clone();
                let peer = peer.to_string();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |req: Request<Incoming>| {
                        let state = state.clone();
                        let peer = peer.clone();
                        async move { Ok::<_, Infallible>(dispatch(state, req, peer).await) }
                    });
                    let _ = http1::Builder::new().serve_connection(io, service).await;
                });
            }
        }
    }
    drop(listener);
    // Graceful drain: let in-flight inspections finish, then flush the recorder queue.
    for _ in 0..500 {
        if state.active_requests.load(Ordering::Relaxed) == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    state.writer.close();
    Ok(())
}
