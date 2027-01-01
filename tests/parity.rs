use cb_model_proxy::capture::{base64_decode, base64_encode, read_records, BoundedCapture};
use cb_model_proxy::rewrite::{rewrite_json_response, rewrite_model, ResponsesIdentityNormalizer};
use cb_model_proxy::summary::{summarize_json, StreamSummary};
use cb_model_proxy::util::{format_iso_utc, parse_iso_micros};
use serde_json::{json, Value};
use std::fs;

fn b64(v: &Value) -> String {
    let s = v.as_str().unwrap();
    String::from_utf8(base64_decode(s).unwrap()).unwrap()
}

#[test]
fn rewrite_model_swaps_id_and_keeps_other_fields() {
    let body = br#"{"model":"test-public","messages":[],"stream":true}"#;
    let (out, client) = rewrite_model(body, "mock");
    assert_eq!(client.as_deref(), Some("test-public"));
    let v: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(v["model"], "mock");
    assert_eq!(v["stream"], true);
}

#[test]
fn rewrite_model_ignores_non_json_or_missing_model() {
    let body = b"not json";
    let (out, client) = rewrite_model(body, "mock");
    assert_eq!(out, body);
    assert!(client.is_none());
    let body2 = br#"{"messages":[]}"#;
    let (out2, client2) = rewrite_model(body2, "mock");
    assert_eq!(out2, body2);
    assert!(client2.is_none());
}

#[test]
fn rewrite_model_qwen_reasoning_effort_variants() {
    let body = json!({
        "model": "alias", "messages": [],
        "reasoning_effort": "high",
        "reasoning": {"effort": "high"},
        "chat_template_kwargs": {"reasoning_effort": "high"}
    })
    .to_string();
    let (out, _) = rewrite_model(body.as_bytes(), "Qwen3-32B");
    let v: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(v["model"], "Qwen3-32B");
    assert_eq!(v["reasoning_effort"], "xhigh");
    assert_eq!(v["reasoning"]["effort"], "xhigh");
    assert_eq!(v["chat_template_kwargs"]["reasoning_effort"], "xhigh");
}

#[test]
fn rewrite_json_response_identity_and_models_route() {
    let body = json!({"id": "x", "model": "mock", "data": [{"id": "mock", "root": "mock", "parent": "p"}]})
        .to_string();
    let out = rewrite_json_response(body.as_bytes(), "pub", true);
    let v: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(v["model"], "pub");
    assert_eq!(v["data"][0]["id"], "pub");
    assert_eq!(v["data"][0]["root"], "pub");
    assert_eq!(v["data"][0]["parent"], Value::Null);
    let nested = json!({"model": "mock", "response": {"model": "mock"}}).to_string();
    let out2 = rewrite_json_response(nested.as_bytes(), "pub", false);
    let v2: Value = serde_json::from_slice(&out2).unwrap();
    assert_eq!(v2["model"], "pub");
    assert_eq!(v2["response"]["model"], "pub");
}

#[test]
fn responses_normalizer_rebuilds_completed_output() {
    let mut n = ResponsesIdentityNormalizer::new("pub");
    let mut out = Vec::new();
    for chunk in [
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"r\",\"model\":\"mock\",\"output\":[]}}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"msg\",\"type\":\"message\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"model\":\"mock\",\"status\":\"completed\",\"output\":[]}}\n\n",
        "data: [DONE]\n\n",
    ] {
        out.extend(n.feed(chunk.as_bytes()));
    }
    let text = String::from_utf8(out).unwrap();
    assert!(!text.contains("\"mock\""));
    let completed = text
        .lines()
        .find(|l| l.contains("response.completed"))
        .unwrap();
    let payload: Value = serde_json::from_str(completed.trim_start_matches("data: ")).unwrap();
    assert_eq!(
        payload["response"]["output"],
        json!([{"id": "msg", "type": "message"}])
    );
}

#[test]
fn stream_summary_chat_sse() {
    let mut s = StreamSummary::new();
    let chunks = [
        b"data: {\"id\":\"c\",\"model\":\"m\",\"choices\":[{\"delta\":{\"reasoning\":\"think\"}}]}\n\n".as_slice(),
        b"data: {\"id\":\"c\",\"model\":\"m\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{}\"}}]}}]}\n\n",
        b"data: {\"id\":\"c\",\"model\":\"m\",\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"tool_calls\"}]}\n\n",
        b"data: [DONE]\n\n",
    ];
    for (i, c) in chunks.iter().enumerate() {
        s.feed(c, Some((i as u64 + 1) * 10));
    }
    s.finish();
    let d = s.as_dict();
    assert_eq!(d["sse_done"], true);
    assert_eq!(d["reasoning_chars"], 5);
    assert_eq!(d["content_chars"], 2);
    assert_eq!(d["tool_fragments"], 1);
    assert_eq!(d["tool_calls"][0]["arguments_json_valid"], true);
    assert_eq!(d["tool_calls"][0]["argument_chars"], 2);
    assert_eq!(d["finish_reasons"], json!(["tool_calls"]));
    assert_eq!(d["content_anomalies"], json!([]));
}

#[test]
fn stream_summary_missing_terminal_and_bad_tool_args() {
    let mut s = StreamSummary::new();
    s.feed(b"data: {\"id\":\"c\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{bad\"}}]}}]}\n\n", Some(1));
    s.finish();
    let d = s.as_dict();
    // not done: malformed_tool_call_arguments only when done
    assert_eq!(d["content_anomalies"], json!([]));
    let mut s2 = StreamSummary::new();
    s2.feed(b"data: {\"id\":\"c\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{bad\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n", Some(1));
    s2.finish();
    assert_eq!(
        s2.as_dict()["content_anomalies"],
        json!(["malformed_tool_call_arguments"])
    );
}

#[test]
fn summarize_json_chat_and_responses() {
    let body = json!({"id": "chatcmpl-json", "model": "m", "object": "chat.completion",
        "choices": [{"message": {"content": "ok"}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 3, "completion_tokens": 1}})
    .to_string();
    let s = summarize_json(body.as_bytes());
    assert_eq!(s["json"], true);
    assert_eq!(s["id"], "chatcmpl-json");
    assert_eq!(s["finish_reasons"], json!(["stop"]));
    assert_eq!(s["tool_calls"], 0);
    let resp = json!({"id": "r", "object": "response", "status": "completed", "model": "m",
        "output": [{"id": "m1", "type": "message"}],
        "usage": {"input_tokens": 2, "output_tokens": 1}})
    .to_string();
    let r = summarize_json(resp.as_bytes());
    assert_eq!(r["response_output_count"], 1);
    assert_eq!(r["terminal_response_status"], "completed");
    let bad = summarize_json(b"not json");
    assert_eq!(bad["json"], false);
}

#[test]
fn iso_and_base64_roundtrip() {
    let t = "2027-01-01T14:37:16.696+00:00";
    let us = parse_iso_micros(t).unwrap();
    assert_eq!(format_iso_utc(us), "2027-01-01T14:37:16.696000+00:00");
    assert_eq!(
        parse_iso_micros("2027-01-01T00:00:00Z"),
        Some(1798761600000000)
    );
    for data in [
        b"".as_slice(),
        b"f",
        b"fo",
        b"foo",
        b"foobar",
        &[0u8, 255, 128, 1][..],
    ] {
        let enc = base64_encode(data);
        assert_eq!(base64_decode(&enc).unwrap(), data, "roundtrip {enc}");
    }
}

#[test]
fn bounded_capture_writes_journal_and_events() {
    let dir = std::env::temp_dir().join(format!("cbp-test-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let dir = dir.join("data");
    let w = BoundedCapture::new(&dir, 1 << 20, 2, Some(1 << 30), Some(1 << 24));
    assert!(w.submit("trace-key", "request", b"hello", Some(b"hello"), {
        let mut m = serde_json::Map::new();
        m.insert("trace_id".into(), json!("client-trace"));
        m.insert("method".into(), json!("POST"));
        m.insert("path_qs".into(), json!("/v1/chat/completions"));
        m.insert("started_ns".into(), json!(1000));
        m
    }));
    assert!(w.submit("trace-key", "chunk", b"data: {\"id\":\"c\",\"model\":\"m\",\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n", Some(b""), {
        let mut m = serde_json::Map::new();
        m.insert("trace_id".into(), json!("client-trace"));
        m.insert("content_type".into(), json!("text/event-stream"));
        m.insert("chunk_index".into(), json!(1));
        m
    }));
    assert!(w.submit("trace-key", "finish", b"", None, {
        let mut m = serde_json::Map::new();
        m.insert("trace_id".into(), json!("client-trace"));
        m.insert("status".into(), json!(200));
        m.insert("content_type".into(), json!("text/event-stream"));
        m.insert("capture_admitted".into(), json!(true));
        m.insert("anomalies".into(), json!([]));
        m.insert("started_ns".into(), json!(1000));
        m
    }));
    w.close();
    let entries: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .collect();
    assert!(entries.iter().any(|p| p
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("events-")));
    let mut journals = Vec::new();
    for date_dir in fs::read_dir(dir.join("journal")).unwrap().flatten() {
        for f in fs::read_dir(date_dir.path()).unwrap().flatten() {
            journals.push(f.path());
        }
    }
    assert_eq!(journals.len(), 1);
    let records = read_records(&journals[0]);
    assert!(records.len() >= 3);
    assert_eq!(records[0]["kind"], "request");
    assert_eq!(records[0]["trace_id"], "client-trace");
    assert_eq!(records[0]["capture_id"], "trace-key");
    assert_eq!(b64(&records[0]["client_request"]["base64"]), "hello");
    assert_eq!(
        records[0]["forwarded_request"]["same_record_boundary"],
        "client_request"
    );
    let finish = records.iter().find(|r| r["kind"] == "finish").unwrap();
    assert_eq!(finish["raw_summary"]["sse_done"], true);
    assert_eq!(finish["raw_summary"]["content_chars"], 2);
    assert_eq!(finish["capture_complete"], true);
    let _ = fs::remove_dir_all(dir.parent().unwrap());
}
