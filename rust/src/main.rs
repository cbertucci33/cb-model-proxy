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
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use cb_model_proxy::capture::BoundedCapture;
use cb_model_proxy::config::{parse_args, Config, ParseOutcome, VERSION};
use cb_model_proxy::rewrite;
use cb_model_proxy::rewrite::{rewrite_json_response, rewrite_model, ResponsesIdentityNormalizer};
use cb_model_proxy::util::{mono_ns, utc_now};

struct ModelState {
    value: Option<String>,
    checked: Option<Instant>,
}

struct AppState {
    cfg: Config,
    client: Client<HttpConnector, Full<Bytes>>,
    model: tokio::sync::Mutex<ModelState>,
    active_requests: AtomicU64,
    writer: Arc<BoundedCapture>,
}

type ProxyBody = UnsyncBoxBody<Bytes, Infallible>;

fn full_body(data: impl Into<Bytes>) -> ProxyBody {
    Full::new(data.into()).map_err(|never| match never {}).boxed_unsync()
}

fn json_response(status: StatusCode, value: &Value) -> Response<ProxyBody> {
    let body = serde_json::to_vec(value).unwrap_or_default();
    Response::builder()
        .status(status)
        .header("content-type", "application/json; charset=utf-8")
        .body(full_body(body))
        .unwrap()
}

fn make_client(cfg: &Config) -> Client<HttpConnector, Full<Bytes>> {
    let mut connector = HttpConnector::new();
    connector.set_connect_timeout(Some(Duration::from_secs_f64(cfg.connect_timeout.max(0.001))));
    connector.set_nodelay(true);
    Client::builder(hyper_util::rt::TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs_f64(cfg.upstream_keepalive.max(0.0)))
        .pool_max_idle_per_host(cfg.max_connections)
        .build(connector)
}

async fn discover_backend_model(state: &AppState) -> Result<String, String> {
    let url = format!("{}/v1/models", state.cfg.upstream.trim_end_matches('/'));
    let uri: hyper::Uri = url.parse().map_err(|e| format!("invalid upstream uri: {e}"))?;
    let req = Request::builder()
        .method(Method::GET)
        .uri(uri)
        .header("accept-encoding", "identity")
        .body(Full::new(Bytes::new()))
        .map_err(|e| e.to_string())?;
    let resp = state.client.request(req).await.map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("upstream /v1/models returned {}", resp.status().as_u16()));
    }
    let body = resp.into_body().collect().await.map_err(|e| e.to_string())?.to_bytes();
    let payload: Value = serde_json::from_slice(&body).map_err(|e| e.to_string())?;
    let mut ids: BTreeSet<String> = BTreeSet::new();
    if let Some(items) = payload.get("data").and_then(|d| d.as_array()) {
        for item in items {
            if let Some(id) = item.get("id").and_then(|i| i.as_str()) {
                if !id.is_empty() { ids.insert(id.to_string()); }
            }
        }
    }
    if ids.len() != 1 {
        let list: Vec<String> = ids.iter().map(|s| format!("'{s}'")).collect();
        return Err(format!("backend must expose exactly one model through /v1/models; found [{}]", list.join(", ")));
    }
    Ok(ids.into_iter().next().unwrap())
}

async fn get_backend_model(state: &AppState) -> Result<String, String> {
    let refresh = Duration::from_secs_f64(state.cfg.model_refresh_seconds.max(0.0));
    {
        let guard = state.model.lock().await;
        if let Some(value) = &guard.value {
            if let Some(checked) = guard.checked {
                if checked.elapsed() < refresh {
                    return Ok(value.clone());
                }
            }
        }
    }
    let mut guard = state.model.lock().await;
    if let Some(value) = &guard.value {
        if let Some(checked) = guard.checked {
            if checked.elapsed() < refresh {
                return Ok(value.clone());
            }
        }
    }
    let old = guard.value.clone();
    match discover_backend_model(state).await {
        Ok(fresh) => {
            if Some(&fresh) != old.as_ref() {
                let old_s = old.as_ref().map(|v| format!("'{v}'")).unwrap_or_else(|| "None".into());
                println!("[cb-model-proxy] backend model: {old_s} -> '{fresh}'");
            }
            guard.value = Some(fresh.clone());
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

fn gen_hex_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut h = Sha256::new();
    h.update(std::process::id().to_le_bytes());
    h.update(n.to_le_bytes());
    h.update(mono_ns().to_le_bytes());
    let digest = h.finalize();
    let mut out = String::with_capacity(32);
    for b in &digest[..16] { out.push_str(&format!("{:02x}", b)); }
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

fn error_type_name(err: &str) -> &'static str {
    if err.contains("exactly one model") { "RuntimeError" }
    else if err.contains("invalid upstream uri") { "ValueError" }
    else if err.contains("returned") { "ClientResponseError" }
    else { "ClientError" }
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
            if io.kind() == std::io::ErrorKind::BrokenPipe { return true; }
        }
        cur = e.source();
    }
    false
}

fn safe_headers(headers: &hyper::HeaderMap) -> Value {
    let mut out = Map::new();
    for (name, value) in headers.iter() {
        let key = name.as_str().to_string();
        let val = if rewrite::is_secret_header(&key) { "[REDACTED]".to_string() } else { header_to_str(value) };
        out.insert(key, Value::String(val));
    }
    Value::Object(out)
}

fn record_event(state: &AppState, capture_key: &str, kind: &str, payload: &[u8], other: Option<&[u8]>, meta: Map<String, Value>) -> bool {
    state.writer.submit(capture_key, kind, payload, other, meta)
}


async fn handle_health(state: &Arc<AppState>) -> Response<ProxyBody> {
    match get_backend_model(state).await {
        Ok(model) => json_response(StatusCode::OK, &json!({
            "ok": true,
            "upstream": state.cfg.upstream,
            "client_model": state.cfg.client_model,
            "backend_model": model,
            "active_requests": state.active_requests.load(Ordering::Relaxed),
            "telemetry": state.writer.health(),
        })),
        Err(err) => json_response(StatusCode::SERVICE_UNAVAILABLE, &json!({
            "ok": false,
            "upstream": state.cfg.upstream,
            "client_model": state.cfg.client_model,
            "backend_model": Value::Null,
            "error_type": error_type_name(&err),
            "telemetry": state.writer.health(),
        })),
    }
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
    request_recorded: bool,
}

impl TraceCtx {
    fn record(&mut self, state: &AppState, kind: &str, payload: &[u8], other: Option<&[u8]>, mut meta: Map<String, Value>) -> bool {
        meta.insert("trace_id".into(), Value::String(self.trace_id.clone()));
        let accepted = record_event(state, &self.capture_key, kind, payload, other, meta);
        self.admitted = self.admitted && accepted;
        accepted
    }

    fn record_finish(&mut self, state: &AppState) {
        let elapsed = (mono_ns() - self.started_ns) as f64 / 1e6;
        let ttfb = self.first_byte_ns.map(|v| (v - self.started_ns) as f64 / 1e6);
        let mut meta = Map::new();
        meta.insert("status".into(), self.status.map(|s| json!(s)).unwrap_or(Value::Null));
        meta.insert("content_type".into(), Value::String(self.content_type.clone()));
        meta.insert("capture_admitted".into(), Value::Bool(self.admitted));
        meta.insert("anomalies".into(), json!(self.anomalies));
        meta.insert("client_disconnected".into(), Value::Bool(self.client_disconnected));
        meta.insert("attempted_downstream_bytes".into(), json!(self.attempted_bytes));
        meta.insert("successful_write_bytes".into(), json!(self.successful_bytes));
        meta.insert("observed_chunks".into(), json!(self.observed_chunks));
        meta.insert("started_ns".into(), json!(self.started_ns));
        meta.insert("elapsed_ms".into(), json!(elapsed));
        meta.insert("ttfb_ms".into(), json!(ttfb));
        meta.insert("ts".into(), Value::String(utc_now()));
        self.record(state, "finish", &[], None, meta);
    }
}

async fn dispatch(state: Arc<AppState>, req: Request<Incoming>, peer: String) -> Response<ProxyBody> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    if method == Method::GET && path == "/recorder/health" {
        return handle_health(&state).await;
    }
    let path_qs = req.uri().path_and_query().map(|pq| pq.as_str().to_string()).unwrap_or_else(|| path.clone());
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
    proxy_request(state, RequestMeta { method, path, path_qs, headers, peer }, body).await
}

async fn proxy_request(state: Arc<AppState>, meta: RequestMeta, body: Vec<u8>) -> Response<ProxyBody> {
    let client_trace = meta.headers.get("x-flight-trace-id")
        .and_then(|v| v.to_str().ok()).map(|s| s.to_string()).filter(|s| !s.is_empty());
    let capture_key = gen_hex_id();
    let trace_id = client_trace.clone().unwrap_or_else(|| capture_key.clone());
    let mut ctx = TraceCtx {
        capture_key, trace_id: trace_id.clone(), started_ns: mono_ns(),
        admitted: true, status: None, content_type: String::new(), first_byte_ns: None,
        client_disconnected: false, anomalies: Vec::new(), attempted_bytes: 0, successful_bytes: 0,
        observed_chunks: 0, request_recorded: false,
    };
    state.active_requests.fetch_add(1, Ordering::Relaxed);

    let backend_model = match get_backend_model(&state).await {
        Ok(m) => m,
        Err(err) => {
            let mut pm = Map::new();
            pm.insert("error_type".into(), json!(error_type_name(&err)));
            pm.insert("error".into(), json!(err));
            ctx.record(&state, "proxy_error", &[], None, pm);
            ctx.anomalies.push("proxy_error".into());
            let mut m = Map::new();
            m.insert("payload".into(), Value::Null);
            record_final_request(&mut ctx, &state, &meta, &body, None, false);
            ctx.record_finish(&state);
            state.active_requests.fetch_sub(1, Ordering::Relaxed);
            return bad_gateway(&trace_id);
        }
    };
    let (upstream_body, client_model) = rewrite_model(&body, &backend_model);
    {
        let mut m = Map::new();
        m.insert("method".into(), json!(meta.method.as_str()));
        m.insert("path_qs".into(), json!(meta.path_qs));
        m.insert("peer".into(), json!(meta.peer));
        m.insert("headers".into(), safe_headers(&meta.headers));
        m.insert("client_trace_id".into(), client_trace.clone().map(Value::String).unwrap_or(Value::Null));
        m.insert("client_model".into(), client_model.clone().map(Value::String).unwrap_or(Value::Null));
        m.insert("backend_model".into(), Value::String(backend_model.clone()));
        m.insert("started_ns".into(), json!(ctx.started_ns));
        m.insert("ts".into(), Value::String(utc_now()));
        ctx.record(&state, "request", &body, Some(&upstream_body), m);
        ctx.request_recorded = true;
    }
    let url = format!("{}{}", state.cfg.upstream.trim_end_matches('/'), meta.path_qs);
    let uri: hyper::Uri = match url.parse() {
        Ok(u) => u,
        Err(_) => {
            let mut pm = Map::new();
            pm.insert("error_type".into(), json!("InvalidURL"));
            pm.insert("error".into(), json!("invalid upstream uri"));
            ctx.record(&state, "proxy_error", &[], None, pm);
            ctx.anomalies.push("proxy_error".into());
            ctx.record_finish(&state);
            state.active_requests.fetch_sub(1, Ordering::Relaxed);
            return bad_gateway(&trace_id);
        }
    };
    let mut headers = hyper::HeaderMap::new();
    for (name, value) in meta.headers.iter() {
        let lname = name.as_str().to_lowercase();
        if rewrite::is_hop_header(&lname) || lname == "host" { continue; }
        headers.append(name.clone(), value.clone());
    }
    if let Ok(v) = HeaderValue::from_str(&trace_id) {
        headers.insert(HeaderName::from_static("x-flight-trace-id"), v);
    }
    headers.insert(HeaderName::from_static("accept-encoding"), HeaderValue::from_static("identity"));
    {
        let mut m = Map::new();
        m.insert("headers".into(), safe_headers(&headers));
        ctx.record(&state, "forwarded_headers", &[], None, m);
    }
    let mut upstream_resp = None;
    for attempt in 0..2usize {
        let mut builder = Request::builder().method(meta.method.clone()).uri(uri.clone());
        if let Some(h) = builder.headers_mut() { *h = headers.clone(); }
        let request = match builder.body(Full::new(Bytes::from(upstream_body.clone()))) {
            Ok(r) => r,
            Err(_) => break,
        };
        match state.client.request(request).await {
            Ok(resp) => { upstream_resp = Some(resp); break; }
            Err(err) => {
                if attempt == 0 && is_broken_pipe(&err) {
                    let mut m = Map::new();
                    m.insert("attempt".into(), json!(attempt + 1));
                    m.insert("error_type".into(), json!("ClientOSError"));
                    ctx.record(&state, "upstream_retry", &[], None, m);
                    continue;
                }
                let mut pm = Map::new();
                pm.insert("error_type".into(), json!("ClientError"));
                pm.insert("error".into(), json!(err.to_string()));
                ctx.record(&state, "proxy_error", &[], None, pm);
                ctx.anomalies.push("proxy_error".into());
                ctx.record_finish(&state);
                state.active_requests.fetch_sub(1, Ordering::Relaxed);
                return bad_gateway(&trace_id);
            }
        }
    }
    let upstream = match upstream_resp {
        Some(r) => r,
        None => {
            let mut pm = Map::new();
            pm.insert("error_type".into(), json!("ClientError"));
            pm.insert("error".into(), json!("upstream request failed"));
            ctx.record(&state, "proxy_error", &[], None, pm);
            ctx.anomalies.push("proxy_error".into());
            ctx.record_finish(&state);
            state.active_requests.fetch_sub(1, Ordering::Relaxed);
            return bad_gateway(&trace_id);
        }
    };
    let status = upstream.status();
    ctx.status = Some(status.as_u16());
    let content_type = upstream.headers().get("content-type").map(header_to_str).unwrap_or_default();
    ctx.content_type = content_type.clone();
    let is_sse = content_type.contains("text/event-stream");
    let mut response_headers = hyper::HeaderMap::new();
    for (name, value) in upstream.headers().iter() {
        let lname = name.as_str().to_lowercase();
        if rewrite::is_hop_header(&lname) || lname == "content-encoding" { continue; }
        response_headers.append(name.clone(), value.clone());
    }
    if let Ok(v) = HeaderValue::from_str(&trace_id) {
        response_headers.insert(HeaderName::from_static("x-flight-trace-id"), v);
    }
    {
        let mut m = Map::new();
        m.insert("status".into(), json!(status.as_u16()));
        m.insert("headers".into(), safe_headers(upstream.headers()));
        ctx.record(&state, "upstream_headers", &[], None, m);
    }

    if is_sse {
        let client_model_out = state.cfg.client_model.clone();
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Infallible>>(16);
        let upstream_body_stream = upstream.into_body();
        let state_task = state.clone();
        let trace_for_task = trace_id.clone();
        tokio::spawn(async move {
            let mut ctx = ctx;
            let mut normalizer = ResponsesIdentityNormalizer::new(&client_model_out);
            let mut body = upstream_body_stream;
            let mut disconnected = false;
            'outer: while let Some(frame) = body.frame().await {
                let frame = match frame { Ok(f) => f, Err(err) => {
                    let mut pm = Map::new();
                    pm.insert("error_type".into(), json!("ClientPayloadError"));
                    pm.insert("error".into(), json!(err.to_string()));
                    ctx.record(&state_task, "proxy_error", &[], None, pm);
                    ctx.anomalies.push("proxy_error".into());
                    break;
                } };
                if let Ok(data) = frame.into_data() {
                    ctx.observed_chunks += 1;
                    if ctx.first_byte_ns.is_none() { ctx.first_byte_ns = Some(mono_ns()); }
                    let delivered = normalizer.feed(&data);
                    {
                        let mut m = Map::new();
                        m.insert("chunk_index".into(), json!(ctx.observed_chunks));
                        m.insert("content_type".into(), json!(ctx.content_type));
                        ctx.record(&state_task, "chunk", &data, Some(&delivered), m);
                    }
                    if !delivered.is_empty() {
                        ctx.attempted_bytes += delivered.len() as u64;
                        let before = mono_ns();
                        let ok = tx.send(Ok(Frame::data(Bytes::from(delivered.clone())))).await.is_ok();
                        let after = mono_ns();
                        let mut m = Map::new();
                        m.insert("bytes".into(), json!(delivered.len()));
                        m.insert("write_start_ns".into(), json!(before));
                        m.insert("write_end_ns".into(), json!(after));
                        if ok {
                            ctx.successful_bytes += delivered.len() as u64;
                            m.insert("outcome".into(), json!("transport_write_returned"));
                            ctx.record(&state_task, "write", &[], None, m);
                        } else {
                            ctx.client_disconnected = true;
                            disconnected = true;
                            m.insert("outcome".into(), json!("failed"));
                            ctx.record(&state_task, "write", &[], None, m);
                            break 'outer;
                        }
                    }
                }
            }
            let tail = normalizer.finish();
            if !tail.is_empty() && !disconnected {
                let mut m = Map::new();
                m.insert("chunk_index".into(), json!(ctx.observed_chunks + 1));
                m.insert("content_type".into(), json!(ctx.content_type));
                ctx.record(&state_task, "chunk", &[], Some(&tail), m);
                ctx.attempted_bytes += tail.len() as u64;
                let before = mono_ns();
                let ok = tx.send(Ok(Frame::data(Bytes::from(tail.clone())))).await.is_ok();
                let after = mono_ns();
                let mut m = Map::new();
                m.insert("bytes".into(), json!(tail.len()));
                m.insert("write_start_ns".into(), json!(before));
                m.insert("write_end_ns".into(), json!(after));
                if ok {
                    ctx.successful_bytes += tail.len() as u64;
                    m.insert("outcome".into(), json!("transport_write_returned"));
                } else {
                    ctx.client_disconnected = true;
                    disconnected = true;
                    m.insert("outcome".into(), json!("failed"));
                }
                ctx.record(&state_task, "write", &[], None, m);
            }
            drop(tx);
            if disconnected || ctx.client_disconnected { ctx.anomalies.push("client_disconnected".into()); }
            if let Some(s) = ctx.status { if s >= 400 { ctx.anomalies.push(format!("http_{s}")); } }
            ctx.record_finish(&state_task);
            state_task.active_requests.fetch_sub(1, Ordering::Relaxed);
            let _ = trace_for_task;
        });
        let body_stream = ReceiverStream::new(rx);
        let body = StreamBody::new(body_stream).boxed_unsync();
        let mut builder = Response::builder().status(status);
        if let Some(h) = builder.headers_mut() { *h = response_headers; }
        return builder.body(body).unwrap();
    }

    // Non-SSE: buffer the full body, rewrite the JSON identity, then deliver once.
    let mut buffered: Vec<u8> = Vec::new();
    let mut body = upstream.into_body();
    let mut proxy_error: Option<String> = None;
    while let Some(frame) = body.frame().await {
        let frame = match frame { Ok(f) => f, Err(err) => { proxy_error = Some(err.to_string()); break; } };
        if let Ok(data) = frame.into_data() {
            ctx.observed_chunks += 1;
            if ctx.first_byte_ns.is_none() { ctx.first_byte_ns = Some(mono_ns()); }
            {
                let mut m = Map::new();
                m.insert("chunk_index".into(), json!(ctx.observed_chunks));
                m.insert("content_type".into(), json!(ctx.content_type));
                ctx.record(&state, "chunk", &data, Some(&[]), m);
            }
            buffered.extend_from_slice(&data);
        }
    }
    if let Some(err) = proxy_error {
        let mut pm = Map::new();
        pm.insert("error_type".into(), json!("ClientPayloadError"));
        pm.insert("error".into(), json!(err));
        ctx.record(&state, "proxy_error", &[], None, pm);
        ctx.anomalies.push("proxy_error".into());
        ctx.record_finish(&state);
        state.active_requests.fetch_sub(1, Ordering::Relaxed);
        return bad_gateway(&trace_id);
    }
    let tail = rewrite_json_response(&buffered, &state.cfg.client_model, meta.path == "/v1/models");
    if !tail.is_empty() {
        {
            let mut m = Map::new();
            m.insert("chunk_index".into(), json!(ctx.observed_chunks + 1));
            m.insert("content_type".into(), json!(ctx.content_type));
            ctx.record(&state, "chunk", &[], Some(&tail), m);
        }
        ctx.attempted_bytes += tail.len() as u64;
        let before = mono_ns();
        let after = mono_ns();
        ctx.successful_bytes += tail.len() as u64;
        let mut m = Map::new();
        m.insert("bytes".into(), json!(tail.len()));
        m.insert("write_start_ns".into(), json!(before));
        m.insert("write_end_ns".into(), json!(after));
        m.insert("outcome".into(), json!("transport_write_returned"));
        ctx.record(&state, "write", &[], None, m);
    }
    if let Some(s) = ctx.status { if s >= 400 { ctx.anomalies.push(format!("http_{s}")); } }
    ctx.record_finish(&state);
    state.active_requests.fetch_sub(1, Ordering::Relaxed);
    let mut builder = Response::builder().status(status);
    if let Some(h) = builder.headers_mut() { *h = response_headers; }
    builder.body(full_body(tail)).unwrap()
}

fn record_final_request(ctx: &mut TraceCtx, state: &AppState, meta: &RequestMeta, body: &[u8], _other: Option<&[u8]>, forwarded: bool) {
    let mut m = Map::new();
    m.insert("method".into(), json!(meta.method.as_str()));
    m.insert("path_qs".into(), json!(meta.path_qs));
    m.insert("peer".into(), json!(meta.peer));
    m.insert("headers".into(), safe_headers(&meta.headers));
    m.insert("started_ns".into(), json!(ctx.started_ns));
    m.insert("ts".into(), Value::String(utc_now()));
    m.insert("forwarded".into(), json!(forwarded));
    ctx.record(state, "request", body, None, m);
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let cfg = match parse_args(args) {
        ParseOutcome::Run(c) => c,
        ParseOutcome::ExitOk => return,
        ParseOutcome::Error(e) => { eprintln!("{e}"); std::process::exit(2); }
    };
    let client = make_client(&cfg);
    let writer = Arc::new(BoundedCapture::new(&cfg.data_dir, cfg.capture_limit, cfg.max_connections, None, None));
    let listen = format!("{}:{}", cfg.listen, cfg.port);
    let addr: std::net::SocketAddr = match listen.parse() {
        Ok(a) => a,
        Err(_) => {
            let mut addrs = match tokio::net::lookup_host(&listen).await {
                Ok(a) => a,
                Err(e) => { eprintln!("cannot resolve {listen}: {e}"); std::process::exit(1); }
            };
            match addrs.next() { Some(a) => a, None => { eprintln!("no address for {listen}"); std::process::exit(1); } }
        }
    };
    let state = Arc::new(AppState {
        cfg: cfg.clone(),
        client,
        model: tokio::sync::Mutex::new(ModelState { value: None, checked: None }),
        active_requests: AtomicU64::new(0),
        writer: writer.clone(),
    });
    let listener = match TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(e) => { eprintln!("cannot bind {listen}: {e}"); std::process::exit(1); }
    };
    eprintln!("cb-model-proxy {VERSION} listening on http://{listen}");
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => { break; }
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
    writer.close();
}
