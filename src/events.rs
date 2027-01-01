use std::sync::Arc;

use serde_json::{json, Map, Value};

use crate::capture::BoundedCapture;

#[derive(Clone)]
pub struct RequestEvent {
    pub capture_key: String,
    pub trace_id: String,
    pub method: String,
    pub path_qs: String,
    pub peer: String,
    pub headers: Value,
    pub client_trace_id: Option<String>,
    pub client_model: Option<String>,
    pub backend_model: Option<String>,
    pub started_ns: u64,
    pub ts: String,
    pub payload: Vec<u8>,
    pub other: Option<Vec<u8>>,
    pub fallback_forwarded: bool,
}

pub struct HeaderEvent {
    pub capture_key: String,
    pub trace_id: String,
    pub headers: Value,
}

pub struct UpstreamHeadersEvent {
    pub capture_key: String,
    pub trace_id: String,
    pub status: u16,
    pub headers: Value,
}

pub struct ChunkEvent {
    pub capture_key: String,
    pub trace_id: String,
    pub chunk_index: u64,
    pub content_type: String,
    pub payload: Vec<u8>,
    pub other: Option<Vec<u8>>,
}

pub struct WriteEvent {
    pub capture_key: String,
    pub trace_id: String,
    pub bytes: usize,
    pub write_start_ns: u64,
    pub write_end_ns: u64,
    pub outcome: &'static str,
}

pub struct FinishEvent {
    pub capture_key: String,
    pub trace_id: String,
    pub method: String,
    pub path_qs: String,
    pub status: Option<u16>,
    pub content_type: String,
    pub capture_admitted: bool,
    pub anomalies: Vec<String>,
    pub client_disconnected: bool,
    pub attempted_downstream_bytes: u64,
    pub successful_write_bytes: u64,
    pub observed_chunks: u64,
    pub started_ns: u64,
    pub elapsed_ms: f64,
    pub ttfb_ms: Option<f64>,
    pub ts: String,
}

pub struct ErrorEvent {
    pub capture_key: String,
    pub trace_id: String,
    pub error_type: String,
    pub error: String,
}

pub struct RetryEvent {
    pub capture_key: String,
    pub trace_id: String,
    pub attempt: u64,
    pub error_type: String,
}

/// The proxy's only recording interface: typed events in, recorder events out.
/// The proxy core never builds record JSON or knows about storage details.
pub struct EventBus {
    writer: Arc<BoundedCapture>,
}

impl EventBus {
    pub fn new(writer: Arc<BoundedCapture>) -> Self {
        EventBus { writer }
    }

    fn head(capture_key: &str, trace_id: &str) -> (Map<String, Value>, String) {
        let mut meta = Map::new();
        meta.insert("trace_id".into(), Value::String(trace_id.to_string()));
        (meta, capture_key.to_string())
    }

    pub fn request(&self, ev: &RequestEvent) -> bool {
        let mut meta = Map::new();
        meta.insert("trace_id".into(), Value::String(ev.trace_id.clone()));
        meta.insert("method".into(), Value::String(ev.method.clone()));
        meta.insert("path_qs".into(), Value::String(ev.path_qs.clone()));
        meta.insert("peer".into(), Value::String(ev.peer.clone()));
        meta.insert("headers".into(), ev.headers.clone());
        if ev.fallback_forwarded {
            meta.insert("forwarded".into(), Value::Bool(false));
        } else {
            meta.insert(
                "client_trace_id".into(),
                ev.client_trace_id
                    .clone()
                    .map(Value::String)
                    .unwrap_or(Value::Null),
            );
            meta.insert(
                "client_model".into(),
                ev.client_model
                    .clone()
                    .map(Value::String)
                    .unwrap_or(Value::Null),
            );
            meta.insert(
                "backend_model".into(),
                ev.backend_model
                    .clone()
                    .map(Value::String)
                    .unwrap_or(Value::Null),
            );
        }
        meta.insert("started_ns".into(), json!(ev.started_ns));
        meta.insert("ts".into(), Value::String(ev.ts.clone()));
        let other = ev.other.as_deref();
        self.writer
            .submit(&ev.capture_key, "request", &ev.payload, other, meta)
    }

    pub fn forwarded_headers(&self, ev: &HeaderEvent) -> bool {
        let (mut meta, key) = Self::head(&ev.capture_key, &ev.trace_id);
        meta.insert("headers".into(), ev.headers.clone());
        self.writer
            .submit(&key, "forwarded_headers", &[], None, meta)
    }

    pub fn upstream_headers(&self, ev: &UpstreamHeadersEvent) -> bool {
        let (mut meta, key) = Self::head(&ev.capture_key, &ev.trace_id);
        meta.insert("status".into(), json!(ev.status));
        meta.insert("headers".into(), ev.headers.clone());
        self.writer
            .submit(&key, "upstream_headers", &[], None, meta)
    }

    pub fn chunk(&self, ev: &ChunkEvent) -> bool {
        let (mut meta, key) = Self::head(&ev.capture_key, &ev.trace_id);
        meta.insert("chunk_index".into(), json!(ev.chunk_index));
        meta.insert(
            "content_type".into(),
            Value::String(ev.content_type.clone()),
        );
        let other = ev.other.as_deref();
        self.writer.submit(&key, "chunk", &ev.payload, other, meta)
    }

    pub fn write(&self, ev: &WriteEvent) -> bool {
        let (mut meta, key) = Self::head(&ev.capture_key, &ev.trace_id);
        meta.insert("bytes".into(), json!(ev.bytes));
        meta.insert("write_start_ns".into(), json!(ev.write_start_ns));
        meta.insert("write_end_ns".into(), json!(ev.write_end_ns));
        meta.insert("outcome".into(), json!(ev.outcome));
        self.writer.submit(&key, "write", &[], None, meta)
    }

    pub fn finish(&self, ev: &FinishEvent) -> bool {
        let (mut meta, key) = Self::head(&ev.capture_key, &ev.trace_id);
        meta.insert("method".into(), Value::String(ev.method.clone()));
        meta.insert("path_qs".into(), Value::String(ev.path_qs.clone()));
        meta.insert(
            "status".into(),
            ev.status.map(|s| json!(s)).unwrap_or(Value::Null),
        );
        meta.insert(
            "content_type".into(),
            Value::String(ev.content_type.clone()),
        );
        meta.insert("capture_admitted".into(), Value::Bool(ev.capture_admitted));
        meta.insert("anomalies".into(), json!(ev.anomalies));
        meta.insert(
            "client_disconnected".into(),
            Value::Bool(ev.client_disconnected),
        );
        meta.insert(
            "attempted_downstream_bytes".into(),
            json!(ev.attempted_downstream_bytes),
        );
        meta.insert(
            "successful_write_bytes".into(),
            json!(ev.successful_write_bytes),
        );
        meta.insert("observed_chunks".into(), json!(ev.observed_chunks));
        meta.insert("started_ns".into(), json!(ev.started_ns));
        meta.insert("elapsed_ms".into(), json!(ev.elapsed_ms));
        meta.insert("ttfb_ms".into(), json!(ev.ttfb_ms));
        meta.insert("ts".into(), Value::String(ev.ts.clone()));
        self.writer.submit(&key, "finish", &[], None, meta)
    }

    pub fn error(&self, ev: &ErrorEvent) -> bool {
        let (mut meta, key) = Self::head(&ev.capture_key, &ev.trace_id);
        meta.insert("error_type".into(), Value::String(ev.error_type.clone()));
        meta.insert("error".into(), Value::String(ev.error.clone()));
        self.writer.submit(&key, "proxy_error", &[], None, meta)
    }

    pub fn upstream_retry(&self, ev: &RetryEvent) -> bool {
        let (mut meta, key) = Self::head(&ev.capture_key, &ev.trace_id);
        meta.insert("attempt".into(), json!(ev.attempt));
        meta.insert("error_type".into(), Value::String(ev.error_type.clone()));
        self.writer.submit(&key, "upstream_retry", &[], None, meta)
    }
}
