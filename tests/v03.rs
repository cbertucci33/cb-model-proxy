use cb_model_proxy::config::{parse_args, ParseOutcome};
use cb_model_proxy::metrics::Metrics;
use serde_json::{json, Value};

fn args(list: &[&str]) -> Vec<String> {
    let mut v = vec!["cb-model-proxy".to_string()];
    v.extend(list.iter().map(|s| s.to_string()));
    v
}

#[test]
fn multi_backend_cli_flags() {
    match parse_args(args(&[
        "--backend",
        "a=http://127.0.0.1:1",
        "--backend=b=http://127.0.0.1:2",
        "--active-backend",
        "b",
        "--no-capture",
        "--slow-request-ms",
        "250",
    ])) {
        ParseOutcome::Run(c) => {
            assert_eq!(c.backends.len(), 2);
            assert_eq!(c.active_backend, "b");
            assert_eq!(c.upstream, "http://127.0.0.1:2");
            assert!(!c.capture_bodies);
            assert_eq!(c.slow_request_ms, 250.0);
        }
        _ => panic!("expected run config"),
    }
}

#[test]
fn single_upstream_registers_default_backend() {
    match parse_args(args(&["--upstream", "http://127.0.0.1:9"])) {
        ParseOutcome::Run(c) => {
            assert_eq!(c.active_backend, "default");
            assert_eq!(
                c.backends.get("default").map(|d| d.url.as_str()),
                Some("http://127.0.0.1:9")
            );
            assert!(c.capture_bodies);
        }
        _ => panic!("expected run config"),
    }
}

#[test]
fn unknown_active_backend_is_error() {
    match parse_args(args(&["--backend", "a=http://x", "--active-backend", "b"])) {
        ParseOutcome::Error(e) => assert!(e.contains("active backend")),
        _ => panic!("expected error"),
    }
}

#[test]
fn config_file_and_cli_override() {
    let path = std::env::temp_dir().join(format!("cbp-cfg-{}.json", std::process::id()));
    std::fs::write(&path, r#"{"port": 18123, "client_model": "from-file", "backends": {"a": "http://127.0.0.1:1", "b": "http://127.0.0.1:2"}, "active_backend": "b", "capture_bodies": false, "slow_ttfb_ms": 50}"#).unwrap();
    let path_str = path.to_string_lossy().to_string();
    match parse_args(args(&[
        "--config",
        &path_str,
        "--client-model",
        "from-cli",
        "--active-backend",
        "a",
    ])) {
        ParseOutcome::Run(c) => {
            assert_eq!(c.port, 18123);
            assert_eq!(c.client_model, "from-cli");
            assert_eq!(c.active_backend, "a");
            assert_eq!(c.upstream, "http://127.0.0.1:1");
            assert!(!c.capture_bodies);
            assert_eq!(c.slow_ttfb_ms, 50.0);
        }
        _ => panic!("expected run config"),
    }
    let _ = std::fs::remove_file(&path);
}

fn finish_record(
    status: u64,
    path: &str,
    ttfb: f64,
    elapsed: f64,
    anomalies: &[&str],
    usage: Option<Value>,
) -> Value {
    let mut record = json!({
        "trace_id": "trace-x",
        "capture_id": "cap-x",
        "ts": "2027-01-01T00:00:00.000+00:00",
        "method": "POST",
        "path_qs": path,
        "status": status,
        "content_type": "text/event-stream",
        "ttfb_ms": ttfb,
        "elapsed_ms": elapsed,
        "anomalies": anomalies,
        "client_disconnected": false,
        "capture_complete": true,
        "response_summary": {
            "content_chars": 10,
            "reasoning_chars": 4,
            "tool_fragments": 1,
            "finish_reasons": ["stop"],
            "tool_calls": [{"index": "0"}],
            "sse_done": true,
        },
    });
    if let Some(u) = usage {
        record["response_summary"]["usage"] = u;
    }
    record
}

#[test]
fn metrics_aggregates_and_filters() {
    let metrics = Metrics::new();
    metrics.observe_finish(&finish_record(
        200,
        "/v1/chat/completions",
        10.0,
        20.0,
        &["slow_request"],
        Some(json!({"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7})),
    ));
    metrics.observe_finish(&finish_record(
        200,
        "/v1/chat/completions",
        30.0,
        40.0,
        &[],
        Some(json!({"prompt_tokens": 3, "completion_tokens": 1})),
    ));
    metrics.observe_finish(&finish_record(
        500,
        "/v1/responses",
        5.0,
        6.0,
        &["http_500"],
        None,
    ));
    let snap = metrics.snapshot(2);
    assert_eq!(snap["requests_total"], 3);
    assert_eq!(snap["ok_total"], 2);
    assert_eq!(snap["error_total"], 1);
    assert_eq!(snap["inflight"], 2);
    assert_eq!(snap["by_status"]["200"], 2);
    assert_eq!(snap["by_status"]["500"], 1);
    assert_eq!(snap["anomalies"]["slow_request"], 1);
    assert_eq!(snap["anomalies"]["http_500"], 1);
    assert_eq!(snap["tokens"]["prompt"], 8);
    assert_eq!(snap["tokens"]["completion"], 3);
    assert_eq!(snap["tokens"]["total"], 11);
    assert_eq!(snap["latency_ms"]["ttfb"]["samples"], 3);
    assert_eq!(snap["latency_ms"]["total"]["max"], 40.0);
    let recent = metrics.requests(10, None, None, None, None);
    assert_eq!(recent["count"], 3);
    assert_eq!(recent["requests"][0]["path_qs"], "/v1/responses");
    let filtered = metrics.requests(10, None, Some(200), Some("/v1/chat"), None);
    assert_eq!(filtered["count"], 2);
    let since = metrics.requests(10, Some("2999-01-01T00:00:00.000+00:00"), None, None, None);
    assert_eq!(since["count"], 0);
    let since_z = metrics.requests(10, Some("2027-01-01T00:00:00Z"), None, None, None);
    assert_eq!(since_z["count"], 3);
    let trace = metrics.trace("trace-x").unwrap();
    assert_eq!(trace["path_qs"], "/v1/responses");
    assert!(metrics.trace("missing").is_none());
}

#[test]
fn cloud_backend_object_and_key_flags() {
    let path = std::env::temp_dir().join(format!("cbp-cloud-cfg-{}.json", std::process::id()));
    std::fs::write(
        &path,
        r#"{"backends": {"cloud": {"url": "https://api.example.com", "model": "m-1", "api_key_env": "KEY_A", "api_key_header": "api-key"}}, "active_backend": "cloud"}"#,
    )
    .unwrap();
    let path_str = path.to_string_lossy().to_string();
    match parse_args(args(&["--config", &path_str])) {
        ParseOutcome::Run(c) => {
            let def = c.backends.get("cloud").unwrap();
            assert_eq!(def.url, "https://api.example.com");
            assert_eq!(def.model.as_deref(), Some("m-1"));
            assert_eq!(def.api_key_env.as_deref(), Some("KEY_A"));
            assert_eq!(def.api_key_header.as_deref(), Some("api-key"));
        }
        _ => panic!("expected run config"),
    }
    let _ = std::fs::remove_file(&path);
    match parse_args(args(&[
        "--upstream",
        "https://cloud.example",
        "--backend-model",
        "m-2",
        "--api-key-env",
        "KEY_B",
    ])) {
        ParseOutcome::Run(c) => {
            let def = c.backends.get("default").unwrap();
            assert_eq!(def.model.as_deref(), Some("m-2"));
            assert_eq!(def.api_key_env.as_deref(), Some("KEY_B"));
        }
        _ => panic!("expected run config"),
    }
}
