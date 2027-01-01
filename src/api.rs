use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use hyper::{Method, Response, StatusCode};
use serde_json::{json, Value};

use crate::config::VERSION;
use crate::proxy::{error_type_name, get_backend_model, json_response, AppState, ProxyBody};
use crate::summary::sha256_hex;

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(v) = u8::from_str_radix(hex, 16) {
                    out.push(v);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

fn params(query: Option<&str>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    if let Some(q) = query {
        for pair in q.split('&') {
            if pair.is_empty() {
                continue;
            }
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            out.push((percent_decode(k), percent_decode(v)));
        }
    }
    out
}

fn param<'a>(list: &'a [(String, String)], key: &str) -> Option<&'a str> {
    list.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
}

fn not_found() -> Response<ProxyBody> {
    json_response(StatusCode::NOT_FOUND, &json!({"error": "not found"}))
}

async fn health(state: &Arc<AppState>) -> Response<ProxyBody> {
    let (backend_name, upstream) = state.active_backend().await;
    let backends = state.backend_list().await;
    match get_backend_model(state).await {
        Ok(model) => {
            let caps = state.model.lock().await.capabilities.clone();
            json_response(
                StatusCode::OK,
                &json!({
                    "ok": true,
                    "version": VERSION,
                    "upstream": upstream,
                    "backend": backend_name,
                    "backends": backends,
                    "client_model": state.cfg.client_model,
                    "backend_model": model,
                    "backend_capabilities": caps,
                    "active_requests": state.active_requests.load(Ordering::Relaxed),
                    "capture_enabled": state.cfg.capture_bodies,
                    "telemetry": state.writer.health(),
                }),
            )
        }
        Err(err) => json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({
                "ok": false,
                "version": VERSION,
                "upstream": upstream,
                "backend": backend_name,
                "backends": backends,
                "client_model": state.cfg.client_model,
                "backend_model": Value::Null,
                "error_type": error_type_name(&err),
                "error": err,
                "capture_enabled": state.cfg.capture_bodies,
                "telemetry": state.writer.health(),
            }),
        ),
    }
}

fn switch_response(state: &Arc<AppState>, status: StatusCode, body: Value) -> Response<ProxyBody> {
    let _ = state;
    json_response(status, &body)
}

async fn switch_backend(
    state: &Arc<AppState>,
    name: Option<String>,
    url: Option<String>,
) -> Response<ProxyBody> {
    if let Some(url) = &url {
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"error": "url must start with http:// or https://"}),
            );
        }
    }
    let (old_active, old_url, new_name, new_url) = {
        let mut guard = state.backends.write().await;
        let old_active = guard.active.clone();
        let old_url = guard
            .map
            .get(&guard.active)
            .map(|d| d.url.clone())
            .unwrap_or_default();
        if let Some(url) = url {
            let name = name.unwrap_or_else(|| "default".to_string());
            let mut def = guard.map.get(&name).cloned().unwrap_or_default();
            def.url = url.clone();
            guard.map.insert(name.clone(), def);
            guard.active = name.clone();
            (old_active, old_url, name, url)
        } else if let Some(name) = name {
            match guard.map.get(&name).cloned() {
                Some(def) => {
                    let url = def.url.clone();
                    guard.active = name.clone();
                    (old_active, old_url, name, url)
                }
                None => {
                    return json_response(
                        StatusCode::NOT_FOUND,
                        &json!({"error": "unknown backend", "name": name}),
                    )
                }
            }
        } else {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"error": "provide name or url"}),
            );
        }
    };
    if old_active != new_name || old_url != new_url {
        println!("[cb-model-proxy] active backend: '{old_active}' ({old_url}) -> '{new_name}' ({new_url})");
    }
    // Force re-discovery against the active URL.
    let old_caps = {
        let mut model = state.model.lock().await;
        model.value = None;
        model.checked = None;
        model.url = None;
        let old = model.capabilities.clone();
        model.capabilities = Value::Null;
        old
    };
    let model = match get_backend_model(state).await {
        Ok(m) => json!(m),
        Err(e) => {
            let body = json!({"ok": true, "active_backend": new_name, "upstream": new_url, "backend_model": Value::Null, "backend_error": error_type_name(&e), "backends": state.backend_list().await});
            return switch_response(state, StatusCode::OK, body);
        }
    };
    let caps = state.model.lock().await.capabilities.clone();
    let non_empty = |v: &Value| v.as_object().map(|o| !o.is_empty()).unwrap_or(false);
    if old_caps != caps && non_empty(&old_caps) && non_empty(&caps) {
        println!("[cb-model-proxy] warning: backend capabilities changed: {old_caps} -> {caps}");
    }
    json_response(
        StatusCode::OK,
        &json!({
            "ok": true,
            "active_backend": new_name,
            "upstream": new_url,
            "backend_model": model,
            "backend_capabilities": caps,
            "backends": state.backend_list().await,
        }),
    )
}

pub async fn handle(
    state: &Arc<AppState>,
    method: &Method,
    path: &str,
    query: Option<&str>,
    body: Option<&[u8]>,
) -> Option<Response<ProxyBody>> {
    if *method == Method::POST {
        if path == "/recorder/backend" {
            let parsed: Value = body
                .and_then(|b| serde_json::from_slice(b).ok())
                .unwrap_or(Value::Null);
            let name = parsed
                .get("name")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let url = parsed
                .get("url")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            if name.is_none() && url.is_none() {
                return Some(json_response(
                    StatusCode::BAD_REQUEST,
                    &json!({"error": "JSON body with name or url required"}),
                ));
            }
            return Some(switch_backend(state, name, url).await);
        }
        if path.starts_with("/recorder/") {
            return Some(json_response(
                StatusCode::METHOD_NOT_ALLOWED,
                &json!({"error": "method not allowed"}),
            ));
        }
        return None;
    }
    if *method != Method::GET {
        if path.starts_with("/recorder/") {
            return Some(json_response(
                StatusCode::METHOD_NOT_ALLOWED,
                &json!({"error": "method not allowed"}),
            ));
        }
        return None;
    }
    if path == "/recorder/backends" {
        let (active, upstream) = state.active_backend().await;
        return Some(json_response(
            StatusCode::OK,
            &json!({"active": active, "upstream": upstream, "backends": state.backend_list().await}),
        ));
    }
    if path == "/recorder/health" {
        return Some(health(state).await);
    }
    if path == "/recorder/metrics" {
        let snapshot = state
            .metrics
            .snapshot(state.active_requests.load(Ordering::Relaxed));
        return Some(json_response(StatusCode::OK, &snapshot));
    }
    if path == "/recorder/requests" {
        let list = params(query);
        let limit = param(&list, "limit")
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(100)
            .clamp(1, 512);
        let status = param(&list, "status").and_then(|v| v.parse::<u64>().ok());
        let since = param(&list, "since");
        let path_filter = param(&list, "path");
        let trace_id = param(&list, "trace_id");
        let body = state
            .metrics
            .requests(limit, since, status, path_filter, trace_id);
        return Some(json_response(StatusCode::OK, &body));
    }
    if let Some(id_encoded) = path.strip_prefix("/recorder/trace/") {
        let id = percent_decode(id_encoded);
        if id.is_empty() || id.contains('/') {
            return Some(not_found());
        }
        match state.metrics.trace(&id) {
            Some(mut entry) => {
                let mut capture_path: Option<PathBuf> = None;
                if let Some(capture_id) = entry.get("capture_id").and_then(|v| v.as_str()) {
                    let day: String = entry
                        .get("ts")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .chars()
                        .take(10)
                        .filter(|c| c.is_ascii_digit())
                        .collect();
                    if day.len() == 8 {
                        let p = state
                            .cfg
                            .data_dir
                            .join("journal")
                            .join(day)
                            .join(format!("{}.jsonl.gz", sha256_hex(capture_id.as_bytes())));
                        if p.exists() {
                            capture_path = Some(p);
                        }
                    }
                }
                if let Some(obj) = entry.as_object_mut() {
                    obj.insert(
                        "capture_path".into(),
                        capture_path
                            .map(|p| json!(p.to_string_lossy()))
                            .unwrap_or(Value::Null),
                    );
                }
                return Some(json_response(StatusCode::OK, &entry));
            }
            None => return Some(not_found()),
        }
    }
    if path.starts_with("/recorder/") {
        return Some(not_found());
    }
    None
}
