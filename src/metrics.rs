use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use std::time::Instant;

use serde_json::{json, Value};

use crate::util::parse_iso_micros;

const RECENT_LIMIT: usize = 512;
const LATENCY_WINDOW: usize = 2048;

#[derive(Default)]
struct Inner {
    requests_total: u64,
    ok_total: u64,
    error_total: u64,
    stream_total: u64,
    by_status: BTreeMap<String, u64>,
    anomalies: BTreeMap<String, u64>,
    prompt_tokens: u64,
    completion_tokens: u64,
    total_tokens: u64,
    content_chars: u64,
    reasoning_chars: u64,
    tool_fragments: u64,
    ttfb: VecDeque<f64>,
    total_ms: VecDeque<f64>,
    first_answer: VecDeque<f64>,
    first_reasoning: VecDeque<f64>,
    first_tool: VecDeque<f64>,
    recent: VecDeque<Value>,
}

pub struct Metrics {
    started: Instant,
    inner: Mutex<Inner>,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

fn push_window(window: &mut VecDeque<f64>, value: f64) {
    if window.len() >= LATENCY_WINDOW {
        window.pop_front();
    }
    window.push_back(value);
}

fn usage_field(usage: &Value, keys: &[&str]) -> u64 {
    for key in keys {
        if let Some(v) = usage.get(*key).and_then(|v| v.as_u64()) {
            return v;
        }
    }
    0
}

fn percentile(sorted: &[f64], pct: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let idx = ((pct / 100.0) * (sorted.len() as f64 - 1.0)).round() as usize;
    sorted.get(idx.min(sorted.len() - 1)).copied()
}

fn latency_stats(window: &VecDeque<f64>) -> Value {
    let mut values: Vec<f64> = window.iter().copied().collect();
    values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    json!({
        "samples": values.len(),
        "p50": percentile(&values, 50.0),
        "p95": percentile(&values, 95.0),
        "p99": percentile(&values, 99.0),
        "max": values.last().copied(),
        "avg": if values.is_empty() { None } else { Some(values.iter().sum::<f64>() / values.len() as f64) },
    })
}

impl Metrics {
    pub fn new() -> Self {
        Metrics {
            started: Instant::now(),
            inner: Mutex::new(Inner::default()),
        }
    }

    /// Consume a finished trace record (the same record persisted to the journal).
    pub fn observe_finish(&self, record: &Value) {
        let mut inner = self.inner.lock().unwrap();
        inner.requests_total += 1;
        let status = record.get("status").and_then(|v| v.as_u64());
        let status_key = status
            .map(|s| s.to_string())
            .unwrap_or_else(|| "none".into());
        *inner.by_status.entry(status_key).or_insert(0) += 1;
        let is_error = match status {
            Some(s) => s >= 400,
            None => true,
        };
        if is_error {
            inner.error_total += 1;
        } else {
            inner.ok_total += 1;
        }
        let content_type = record
            .get("content_type")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let is_stream = content_type.contains("text/event-stream");
        if is_stream {
            inner.stream_total += 1;
        }
        let anomalies: Vec<String> = record
            .get("anomalies")
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();
        for a in &anomalies {
            *inner.anomalies.entry(a.clone()).or_insert(0) += 1;
        }
        if let Some(v) = record.get("ttfb_ms").and_then(|v| v.as_f64()) {
            push_window(&mut inner.ttfb, v);
        }
        if let Some(v) = record.get("elapsed_ms").and_then(|v| v.as_f64()) {
            push_window(&mut inner.total_ms, v);
        }
        if let Some(v) = record.get("first_answer_ms").and_then(|v| v.as_f64()) {
            push_window(&mut inner.first_answer, v);
        }
        if let Some(v) = record.get("first_reasoning_ms").and_then(|v| v.as_f64()) {
            push_window(&mut inner.first_reasoning, v);
        }
        if let Some(v) = record.get("first_tool_ms").and_then(|v| v.as_f64()) {
            push_window(&mut inner.first_tool, v);
        }
        let summary = record
            .get("response_summary")
            .cloned()
            .unwrap_or(Value::Null);
        let usage = summary
            .get("usage")
            .or_else(|| summary.get("response_usage"));
        let mut prompt = 0u64;
        let mut completion = 0u64;
        let mut total = 0u64;
        if let Some(u) = usage.filter(|u| u.is_object()) {
            prompt = usage_field(u, &["prompt_tokens", "input_tokens"]);
            completion = usage_field(u, &["completion_tokens", "output_tokens"]);
            total = usage_field(u, &["total_tokens"]);
            if total == 0 {
                total = prompt + completion;
            }
        }
        inner.prompt_tokens += prompt;
        inner.completion_tokens += completion;
        inner.total_tokens += total;
        let content_chars = summary
            .get("content_chars")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let reasoning_chars = summary
            .get("reasoning_chars")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let tool_fragments = summary
            .get("tool_fragments")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        inner.content_chars += content_chars;
        inner.reasoning_chars += reasoning_chars;
        inner.tool_fragments += tool_fragments;
        let finish_reasons: Vec<String> = summary
            .get("finish_reasons")
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();
        let tool_calls = summary
            .get("tool_calls")
            .and_then(|v| v.as_array())
            .map(|a| a.len())
            .unwrap_or(0);
        let sse_done = summary.get("sse_done").and_then(|v| v.as_bool());
        let entry = json!({
            "trace_id": record.get("trace_id"),
            "capture_id": record.get("capture_id"),
            "ts": record.get("ts"),
            "method": record.get("method"),
            "path_qs": record.get("path_qs"),
            "status": record.get("status"),
            "content_type": record.get("content_type"),
            "stream": is_stream,
            "ttfb_ms": record.get("ttfb_ms"),
            "elapsed_ms": record.get("elapsed_ms"),
            "first_answer_ms": record.get("first_answer_ms"),
            "first_reasoning_ms": record.get("first_reasoning_ms"),
            "first_tool_ms": record.get("first_tool_ms"),
            "anomalies": anomalies,
            "content_chars": content_chars,
            "reasoning_chars": reasoning_chars,
            "tool_fragments": tool_fragments,
            "tool_calls": tool_calls,
            "finish_reasons": finish_reasons,
            "sse_done": sse_done,
            "usage": usage.cloned().unwrap_or(Value::Null),
            "prompt_tokens": prompt,
            "completion_tokens": completion,
            "client_disconnected": record.get("client_disconnected"),
            "capture_complete": record.get("capture_complete"),
        });
        if inner.recent.len() >= RECENT_LIMIT {
            inner.recent.pop_front();
        }
        inner.recent.push_back(entry);
    }

    pub fn snapshot(&self, inflight: u64) -> Value {
        let inner = self.inner.lock().unwrap();
        let uptime = self.started.elapsed().as_secs_f64();
        let tokens_per_second = if uptime > 0.0 {
            inner.total_tokens as f64 / uptime
        } else {
            0.0
        };
        json!({
            "uptime_seconds": uptime,
            "inflight": inflight,
            "requests_total": inner.requests_total,
            "ok_total": inner.ok_total,
            "error_total": inner.error_total,
            "stream_total": inner.stream_total,
            "by_status": inner.by_status,
            "anomalies": inner.anomalies,
            "latency_ms": {
                "ttfb": latency_stats(&inner.ttfb),
                "total": latency_stats(&inner.total_ms),
                "first_answer": latency_stats(&inner.first_answer),
                "first_reasoning": latency_stats(&inner.first_reasoning),
                "first_tool": latency_stats(&inner.first_tool),
            },
            "tokens": {
                "prompt": inner.prompt_tokens,
                "completion": inner.completion_tokens,
                "total": inner.total_tokens,
                "per_second": tokens_per_second,
            },
            "content": {
                "content_chars": inner.content_chars,
                "reasoning_chars": inner.reasoning_chars,
                "tool_fragments": inner.tool_fragments,
            },
            "recent_count": inner.recent.len(),
            "latency_window": LATENCY_WINDOW,
            "recent_limit": RECENT_LIMIT,
        })
    }

    pub fn requests(
        &self,
        limit: usize,
        since: Option<&str>,
        status: Option<u64>,
        path: Option<&str>,
        trace_id: Option<&str>,
    ) -> Value {
        let inner = self.inner.lock().unwrap();
        let mut out: Vec<Value> = Vec::new();
        let since_micros = since.and_then(parse_iso_micros);
        for entry in inner.recent.iter().rev() {
            if let Some(since) = since {
                let ts = entry.get("ts").and_then(|v| v.as_str()).unwrap_or("");
                let keep = match since_micros {
                    Some(limit) => parse_iso_micros(ts).map(|t| t >= limit).unwrap_or(false),
                    None => ts >= since,
                };
                if !keep {
                    continue;
                }
            }
            if let Some(status) = status {
                if entry.get("status").and_then(|v| v.as_u64()) != Some(status) {
                    continue;
                }
            }
            if let Some(path) = path {
                let p = entry.get("path_qs").and_then(|v| v.as_str()).unwrap_or("");
                if !p.contains(path) {
                    continue;
                }
            }
            if let Some(tid) = trace_id {
                let t = entry.get("trace_id").and_then(|v| v.as_str()).unwrap_or("");
                let c = entry
                    .get("capture_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                if t != tid && c != tid {
                    continue;
                }
            }
            out.push(entry.clone());
            if out.len() >= limit {
                break;
            }
        }
        json!({"count": out.len(), "limit": limit, "requests": out})
    }

    pub fn trace(&self, id: &str) -> Option<Value> {
        let inner = self.inner.lock().unwrap();
        inner
            .recent
            .iter()
            .rev()
            .find(|entry| {
                entry.get("trace_id").and_then(|v| v.as_str()) == Some(id)
                    || entry.get("capture_id").and_then(|v| v.as_str()) == Some(id)
            })
            .cloned()
    }
}
