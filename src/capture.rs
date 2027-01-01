use std::collections::{HashMap, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use flate2::read::MultiGzDecoder;
use flate2::{Compression, GzBuilder};
use serde_json::{json, Map, Value};

use crate::summary::{sha256_hex, summarize_json, StreamSummary};
use crate::util::utc_day;

pub type FinishHook = Arc<dyn Fn(&Value) + Send + Sync>;

pub const DEFAULT_QUOTA: u64 = 20 * 1024 * 1024 * 1024;
pub const DEFAULT_QUEUE_BYTES: u64 = 64 * 1024 * 1024;

pub struct Job {
    pub cost: u64,
    pub trace: String,
    pub kind: String,
    pub payload: Vec<u8>,
    pub other: Option<Vec<u8>>,
    pub meta: Map<String, Value>,
    pub observed: u64,
}

struct Shared {
    queued_bytes: u64,
    peak_queued_bytes: u64,
    dropped_jobs: u64,
    dropped_bytes: u64,
    quota_drops: u64,
    io_errors: u64,
    used: u64,
    last_error: Option<String>,
    closed: bool,
}

struct CaptureState {
    path: PathBuf,
    summaries: [StreamSummary; 2],
    seen: [u64; 2],
    saved: [u64; 2],
    seq: u64,
    complete: bool,
    summary_complete: bool,
    io_complete: bool,
    json_buffers: [Vec<u8>; 2],
}

struct Worker {
    data_dir: PathBuf,
    root: PathBuf,
    capture_limit: u64,
    summary_limit: u64,
    quota: u64,
    queue_limit: u64,
    max_states: usize,
    persist: bool,
    on_finish: Option<FinishHook>,
    shared: Arc<Mutex<Shared>>,
    states: HashMap<String, CaptureState>,
    order: VecDeque<String>,
}

pub struct BoundedCapture {
    sender: Sender<Option<Job>>,
    shared: Arc<Mutex<Shared>>,
    worker: Mutex<Option<JoinHandle<()>>>,
    queue_limit: u64,
    summary_limit: u64,
    quota: u64,
}

fn ensure_dir_700(path: &Path) -> std::io::Result<()> {
    if path.exists() {
        return Ok(());
    }
    #[cfg(unix)]
    {
        let mut builder = fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder.create(path)?;
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(path)?;
    }
    Ok(())
}

pub fn charged(path: &Path) -> u64 {
    match fs::symlink_metadata(path) {
        Ok(m) => {
            #[cfg(unix)]
            {
                let blocks = m.blocks() * 512;
                let rounded = m.len().div_ceil(4096) * 4096;
                blocks.max(rounded)
            }
            #[cfg(not(unix))]
            {
                m.len().div_ceil(4096) * 4096
            }
        }
        Err(_) => 0,
    }
}

pub fn inventory(root: &Path) -> u64 {
    let mut total = charged(root);
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = match fs::read_dir(&dir) {
            Ok(e) => e,
            Err(_) => continue,
        };
        for entry in entries.flatten() {
            let ok = entry.file_type().map(|t| !t.is_symlink()).unwrap_or(false);
            if !ok {
                continue;
            }
            let p = entry.path();
            total += charged(&p);
            if entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                stack.push(p);
            }
        }
    }
    total
}

pub fn base64_encode(data: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        out.push(ALPHABET[(b[0] >> 2) as usize] as char);
        out.push(ALPHABET[(((b[0] & 0x03) << 4) | (b[1] >> 4)) as usize] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[(((b[1] & 0x0f) << 2) | (b[2] >> 6)) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[(b[2] & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

pub fn base64_decode(text: &str) -> Option<Vec<u8>> {
    let mut vals: Vec<u8> = Vec::new();
    for c in text.bytes() {
        if c == b'\n' || c == b'\r' || c == b' ' {
            continue;
        }
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'=' => 64,
            _ => return None,
        };
        vals.push(v);
    }
    let mut out = Vec::new();
    for chunk in vals.chunks(4) {
        if chunk.len() < 2 {
            return None;
        }
        let a = chunk[0];
        let b = chunk[1];
        if a == 64 || b == 64 {
            return None;
        }
        out.push((a << 2) | (b >> 4));
        if chunk.len() > 2 && chunk[2] != 64 {
            out.push(((b & 0x0f) << 4) | (chunk[2] >> 2));
            if chunk.len() > 3 && chunk[3] != 64 {
                out.push(((chunk[2] & 0x03) << 6) | chunk[3]);
            }
        }
    }
    Some(out)
}

impl BoundedCapture {
    pub fn new(
        data_dir: &Path,
        capture_limit: u64,
        max_connections: usize,
        quota: Option<u64>,
        queue_bytes: Option<u64>,
    ) -> Self {
        Self::new_with_options(
            data_dir,
            capture_limit,
            max_connections,
            quota,
            queue_bytes,
            true,
            None,
        )
    }

    pub fn new_with_options(
        data_dir: &Path,
        capture_limit: u64,
        max_connections: usize,
        quota: Option<u64>,
        queue_bytes: Option<u64>,
        persist: bool,
        on_finish: Option<FinishHook>,
    ) -> Self {
        let quota = quota.unwrap_or(DEFAULT_QUOTA);
        let queue_limit = queue_bytes.unwrap_or(DEFAULT_QUEUE_BYTES);
        let root = if data_dir.file_name().and_then(|n| n.to_str()) == Some("proxy") {
            data_dir
                .parent()
                .map(|p| p.to_path_buf())
                .unwrap_or_else(|| data_dir.to_path_buf())
        } else {
            data_dir.to_path_buf()
        };
        let _ = ensure_dir_700(&root);
        let _ = ensure_dir_700(data_dir);
        let used = inventory(&root);
        let summary_limit = capture_limit.min(queue_limit / (max_connections.max(1) as u64));
        let shared = Arc::new(Mutex::new(Shared {
            queued_bytes: 0,
            peak_queued_bytes: 0,
            dropped_jobs: 0,
            dropped_bytes: 0,
            quota_drops: 0,
            io_errors: 0,
            used,
            last_error: None,
            closed: false,
        }));
        let (sender, receiver) = mpsc::channel::<Option<Job>>();
        let worker = Worker {
            data_dir: data_dir.to_path_buf(),
            root: root.clone(),
            capture_limit,
            summary_limit,
            quota,
            queue_limit,
            max_states: max_connections.max(1),
            persist,
            on_finish,
            shared: shared.clone(),
            states: HashMap::new(),
            order: VecDeque::new(),
        };
        let handle = std::thread::Builder::new()
            .name("recorder-persistence".into())
            .spawn(move || worker.run(receiver))
            .ok();
        BoundedCapture {
            sender,
            shared,
            worker: Mutex::new(handle),
            queue_limit,
            summary_limit,
            quota,
        }
    }

    pub fn health(&self) -> Value {
        let s = self.shared.lock().unwrap();
        json!({
            "queue_bytes": s.queued_bytes,
            "queue_limit_bytes": self.queue_limit,
            "peak_queue_bytes": s.peak_queued_bytes,
            "dropped_jobs": s.dropped_jobs,
            "dropped_bytes": s.dropped_bytes,
            "quota_drops": s.quota_drops,
            "io_errors": s.io_errors,
            "charged_bytes": s.used,
            "quota_bytes": self.quota,
            "summary_limit_bytes": self.summary_limit,
            "last_error": s.last_error,
            "worker_alive": self.worker.lock().map(|g| g.as_ref().map(|h| !h.is_finished()).unwrap_or(false)).unwrap_or(false),
        })
    }

    pub fn submit(
        &self,
        trace: &str,
        kind: &str,
        payload: &[u8],
        other: Option<&[u8]>,
        meta: Map<String, Value>,
    ) -> bool {
        let meta_json = serde_json::to_vec(&Value::Object(meta.clone()))
            .map(|v| v.len())
            .unwrap_or(0) as u64;
        let other_cost = match other {
            Some(o) if o != payload => o.len() as u64,
            _ => 0,
        };
        let cost = payload.len() as u64 + other_cost + meta_json * 2 + 4096;
        {
            let mut s = self.shared.lock().unwrap();
            if s.closed || s.queued_bytes + cost > self.queue_limit {
                s.dropped_jobs += 1;
                s.dropped_bytes +=
                    payload.len() as u64 + other.map(|o| o.len() as u64).unwrap_or(0);
                return false;
            }
            s.queued_bytes += cost;
            if s.queued_bytes > s.peak_queued_bytes {
                s.peak_queued_bytes = s.queued_bytes;
            }
        }
        let job = Job {
            cost,
            trace: trace.to_string(),
            kind: kind.to_string(),
            payload: payload.to_vec(),
            other: other.map(|o| o.to_vec()),
            meta,
            observed: crate::util::mono_ns(),
        };
        self.sender.send(Some(job)).is_ok()
    }

    pub fn close(&self) {
        {
            let mut s = self.shared.lock().unwrap();
            s.closed = true;
        }
        let _ = self.sender.send(None);
        if let Ok(mut guard) = self.worker.lock() {
            if let Some(h) = guard.take() {
                let _ = h.join();
            }
        }
    }
}

impl Drop for BoundedCapture {
    fn drop(&mut self) {
        let mut s = self.shared.lock().unwrap();
        if !s.closed {
            s.closed = true;
            let _ = self.sender.send(None);
        }
    }
}

impl Worker {
    fn path_for(&self, trace: &str) -> PathBuf {
        let key = sha256_hex(trace.as_bytes());
        self.data_dir
            .join("journal")
            .join(utc_day())
            .join(format!("{key}.jsonl.gz"))
    }

    fn append(&mut self, path: &Path, data: &[u8]) -> bool {
        let missing_dirs = path
            .parent()
            .map(|parent| {
                let mut count = 0u64;
                let mut cur = Some(parent);
                while let Some(p) = cur {
                    if p == self.root {
                        break;
                    }
                    if p.starts_with(&self.root) && !p.exists() {
                        count += 1;
                    }
                    cur = p.parent();
                }
                count
            })
            .unwrap_or(0);
        let reserve = (data.len() as u64).div_ceil(4096) * 4096
            + missing_dirs * 8192
            + if path.exists() { 0 } else { 8192 };
        {
            let mut s = self.shared.lock().unwrap();
            if s.used + reserve > self.quota {
                s.used = inventory(&self.root);
                if s.used + reserve > self.quota {
                    s.quota_drops += 1;
                    return false;
                }
            }
        }
        if let Some(parent) = path.parent() {
            let _ = ensure_dir_700(parent);
        }
        #[cfg(unix)]
        let open = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(path);
        #[cfg(not(unix))]
        let open = OpenOptions::new().create(true).append(true).open(path);
        let mut file = match open {
            Ok(f) => f,
            Err(_) => return false,
        };
        if file.write_all(data).is_err() {
            return false;
        }
        let mut s = self.shared.lock().unwrap();
        s.used += reserve;
        true
    }

    fn record(&mut self, path: &Path, record: &Value) -> bool {
        let mut blob = serde_json::to_vec(record).unwrap_or_default();
        blob.push(b'\n');
        let mut gz = GzBuilder::new()
            .mtime(0)
            .write(Vec::new(), Compression::fast());
        if gz.write_all(&blob).is_err() {
            return false;
        }
        let compressed = match gz.finish() {
            Ok(c) => c,
            Err(_) => return false,
        };
        self.append(path, &compressed)
    }

    fn run(mut self, receiver: Receiver<Option<Job>>) {
        while let Ok(msg) = receiver.recv() {
            let job = match msg {
                Some(j) => j,
                None => break,
            };
            let trace = job.trace.clone();
            let result = self.process(&job);
            if let Err(err) = result {
                let mut s = self.shared.lock().unwrap();
                s.io_errors += 1;
                s.last_error = Some(err);
                if let Some(state) = self.states.get_mut(&trace) {
                    state.io_complete = false;
                }
            }
            let mut s = self.shared.lock().unwrap();
            s.queued_bytes = s.queued_bytes.saturating_sub(job.cost);
        }
    }

    fn state_for(&mut self, trace: &str, initial: bool) -> &mut CaptureState {
        if !self.states.contains_key(trace) {
            if self.states.len() >= self.max_states {
                if let Some(oldest) = self.order.pop_front() {
                    self.states.remove(&oldest);
                }
            }
            let path = self.path_for(trace);
            self.states.insert(
                trace.to_string(),
                CaptureState {
                    path,
                    summaries: [StreamSummary::new(), StreamSummary::new()],
                    seen: [0, 0],
                    saved: [0, 0],
                    seq: 0,
                    complete: initial,
                    summary_complete: initial,
                    io_complete: true,
                    json_buffers: [Vec::new(), Vec::new()],
                },
            );
            self.order.push_back(trace.to_string());
        }
        self.states.get_mut(trace).unwrap()
    }

    fn process(&mut self, job: &Job) -> Result<(), String> {
        let kind = job.kind.as_str();
        let initial = kind == "request";
        let _ = self.state_for(&job.trace, initial);
        let (path, content_type, summary_complete, io_complete, seq, seen, saved) = {
            let state = self.states.get_mut(&job.trace).unwrap();
            state.seq += 1;
            (
                state.path.clone(),
                job.meta
                    .get("content_type")
                    .and_then(|v| v.as_str())
                    .unwrap_or("text/event-stream")
                    .to_string(),
                state.summary_complete,
                state.io_complete,
                state.seq,
                state.seen,
                state.saved,
            )
        };
        let _ = (summary_complete, io_complete, seen, saved);
        let mut record = Map::new();
        record.insert("trace_id".into(), json!(job.trace));
        record.insert("capture_id".into(), json!(job.trace));
        record.insert("kind".into(), json!(kind));
        record.insert("sequence".into(), json!(seq));
        record.insert("observed_ns".into(), json!(job.observed));
        for (k, v) in &job.meta {
            record.insert(k.clone(), v.clone());
        }

        if kind == "request" || kind == "chunk" {
            let labels = if kind == "request" {
                ("client_request", "forwarded_request")
            } else {
                ("raw_upstream", "normalized_downstream")
            };
            let values: [Option<&Vec<u8>>; 2] = [Some(&job.payload), job.other.as_ref()];
            let payload = &job.payload;
            let content_is_sse = content_type.contains("text/event-stream");
            let capture_limit = self.capture_limit;
            let summary_limit = self.summary_limit;
            let observed = job.observed;
            let mut state_changes: Vec<(usize, u64, Vec<u8>, u64, bool)> = Vec::new();
            {
                let state = self.states.get_mut(&job.trace).unwrap();
                for (index, value_opt) in values.iter().enumerate() {
                    let value = match value_opt {
                        Some(v) => *v,
                        None => continue,
                    };
                    let total = value.len() as u64;
                    let saved_bytes: &[u8];
                    if kind == "chunk" {
                        state.seen[index] += total;
                        let available = capture_limit.saturating_sub(state.saved[index]);
                        let take = (available as usize).min(value.len());
                        saved_bytes = &value[..take];
                        state.saved[index] += take as u64;
                        if state.seen[index] <= summary_limit && state.summary_complete {
                            if content_is_sse {
                                state.summaries[index].feed(saved_bytes, Some(observed));
                            } else {
                                state.json_buffers[index].extend_from_slice(saved_bytes);
                            }
                        } else {
                            state.summary_complete = false;
                        }
                    } else {
                        let take = (capture_limit as usize).min(value.len());
                        saved_bytes = &value[..take];
                    }
                    let truncated = (saved_bytes.len() as u64) != total;
                    let mut entry = Map::new();
                    entry.insert("bytes".into(), json!(total));
                    entry.insert("saved_bytes".into(), json!(saved_bytes.len()));
                    entry.insert("truncated".into(), json!(truncated));
                    entry.insert("sha256".into(), json!(sha256_hex(saved_bytes)));
                    entry.insert("hash_scope".into(), json!("saved_bytes"));
                    let min_len = payload.len().min(capture_limit as usize);
                    let same_boundary = index == 1
                        && saved_bytes.len() == min_len
                        && payload.get(..saved_bytes.len()) == Some(saved_bytes);
                    if same_boundary {
                        entry.insert("same_record_boundary".into(), json!(labels.0));
                    } else {
                        entry.insert("base64".into(), json!(base64_encode(saved_bytes)));
                    }
                    let label = if index == 0 { labels.0 } else { labels.1 };
                    record.insert(label.into(), Value::Object(entry));
                    if truncated {
                        state.complete = false;
                    }
                }
                state_changes.clear();
            }
        }
        let mut pin_info: Option<(PathBuf, Vec<u8>)> = None;
        if kind == "finish" {
            let (summaries, all_anomalies, timings, observed_bytes, saved_bytes);
            {
                let state = self.states.get_mut(&job.trace).unwrap();
                state.summaries[0].finish();
                state.summaries[1].finish();
                let mut sum_values = [state.summaries[0].as_dict(), state.summaries[1].as_dict()];
                let is_sse = content_type.contains("text/event-stream");
                if !is_sse {
                    sum_values = [
                        summarize_json(&state.json_buffers[0]),
                        summarize_json(&state.json_buffers[1]),
                    ];
                }
                let start = job
                    .meta
                    .get("started_ns")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(job.observed);
                let fa = state.summaries[1]
                    .first_answer_ns
                    .map(|v| (v as f64 - start as f64) / 1e6);
                let fr = state.summaries[1]
                    .first_reasoning_ns
                    .map(|v| (v as f64 - start as f64) / 1e6);
                let ft = state.summaries[1]
                    .first_tool_ns
                    .map(|v| (v as f64 - start as f64) / 1e6);
                let mut anomalies: Vec<String> = Vec::new();
                if let Some(list) = job.meta.get("anomalies").and_then(|v| v.as_array()) {
                    for a in list {
                        if let Some(s) = a.as_str() {
                            if !anomalies.contains(&s.to_string()) {
                                anomalies.push(s.to_string());
                            }
                        }
                    }
                }
                for sv in &sum_values {
                    if let Some(list) = sv.get("content_anomalies").and_then(|v| v.as_array()) {
                        for a in list {
                            if let Some(s) = a.as_str() {
                                if !anomalies.contains(&s.to_string()) {
                                    anomalies.push(s.to_string());
                                }
                            }
                        }
                    }
                }
                if content_type.starts_with("text/event-stream") && state.summary_complete {
                    if sum_values[0].get("sse_done").and_then(|v| v.as_bool()) != Some(true) {
                        anomalies.push("missing_sse_terminal".into());
                    }
                    if let Some(terminal) = sum_values[0]
                        .get("terminal_response_status")
                        .and_then(|v| v.as_str())
                    {
                        if matches!(terminal, "failed" | "incomplete" | "cancelled") {
                            anomalies.push(format!("response_{terminal}"));
                        }
                    }
                }
                if !state.complete && !anomalies.iter().any(|a| a == "capture_truncated") {
                    anomalies.push("capture_truncated".into());
                }
                let length_finish = sum_values.iter().any(|sv| {
                    sv.get("finish_reasons")
                        .and_then(|v| v.as_array())
                        .map(|a| a.iter().any(|x| x.as_str() == Some("length")))
                        .unwrap_or(false)
                });
                if length_finish && !anomalies.iter().any(|a| a == "finish_reason_length") {
                    anomalies.push("finish_reason_length".into());
                }
                let path_qs = job
                    .meta
                    .get("path_qs")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let status_code = job.meta.get("status").and_then(|v| v.as_u64());
                if !is_sse
                    && status_code == Some(200)
                    && (path_qs.starts_with("/v1/chat/completions")
                        || path_qs.starts_with("/v1/completions")
                        || path_qs.starts_with("/v1/responses"))
                {
                    let s = &sum_values[1];
                    let has_usage = s.get("usage").map(|u| u.is_object()).unwrap_or(false)
                        || s.get("response_usage")
                            .map(|u| u.is_object())
                            .unwrap_or(false);
                    if !has_usage && !anomalies.iter().any(|a| a == "missing_usage") {
                        anomalies.push("missing_usage".into());
                    }
                }
                let capture_admitted = job
                    .meta
                    .get("capture_admitted")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                record.insert("raw_summary".into(), sum_values[0].clone());
                record.insert("response_summary".into(), sum_values[1].clone());
                record.insert(
                    "capture_complete".into(),
                    json!(self.persist && state.complete && capture_admitted && state.io_complete),
                );
                record.insert("summary_complete".into(), json!(state.summary_complete));
                record.insert("observed_bytes".into(), json!(state.seen));
                record.insert("saved_bytes".into(), json!(state.saved));
                let health = {
                    let s = self.shared.lock().unwrap();
                    json!({
                        "queue_bytes": s.queued_bytes, "queue_limit_bytes": self.queue_limit,
                        "peak_queue_bytes": s.peak_queued_bytes, "dropped_jobs": s.dropped_jobs,
                        "dropped_bytes": s.dropped_bytes, "quota_drops": s.quota_drops,
                        "io_errors": s.io_errors, "charged_bytes": s.used, "quota_bytes": self.quota,
                        "summary_limit_bytes": self.summary_limit, "last_error": s.last_error,
                        "worker_alive": true,
                    })
                };
                record.insert("writer_health".into(), health);
                record.insert("anomalies".into(), json!(anomalies));
                record.insert("first_answer_ms".into(), json!(fa));
                record.insert("first_reasoning_ms".into(), json!(fr));
                record.insert("first_tool_ms".into(), json!(ft));
                if let Some(cb) = &self.on_finish {
                    let snapshot = Value::Object(record.clone());
                    cb(&snapshot);
                }
                if self.persist && !anomalies.is_empty() {
                    let pin = state.path.with_extension("pin");
                    let pin_data = json!({"trace_id": job.trace, "journal": state.path.file_name().and_then(|n| n.to_str()).unwrap_or(""), "anomalies": anomalies}).to_string();
                    pin_info = Some((pin, pin_data.into_bytes()));
                }
                summaries = sum_values;
                all_anomalies = anomalies;
                timings = (fa, fr, ft);
                observed_bytes = state.seen;
                saved_bytes = state.saved;
                let _ = (&all_anomalies, timings, observed_bytes, saved_bytes);
                self.states.remove(&job.trace);
                if let Some(pos) = self.order.iter().position(|t| t == &job.trace) {
                    self.order.remove(pos);
                }
            }
            let _ = summaries.len();
        }
        if let Some((pin_path, pin_data)) = pin_info {
            let _ = self.append(&pin_path, &pin_data);
        }
        if !self.persist {
            return Ok(());
        }
        if kind == "request" || kind == "finish" {
            let mut event = record.clone();
            event.remove("client_request");
            event.remove("forwarded_request");
            event.insert(
                "event".into(),
                json!(if kind == "request" {
                    "request_start"
                } else {
                    "request_end"
                }),
            );
            let path_value = self
                .states
                .get(&job.trace)
                .map(|s| s.path.clone())
                .unwrap_or_else(|| self.path_for(&job.trace));
            event.insert(
                "capture".into(),
                json!({"path": path_value.to_string_lossy(), "format": "gzip-member-journal-v1"}),
            );
            let event_path = self.data_dir.join(format!("events-{}.jsonl", utc_day()));
            let mut line = serde_json::to_vec(&Value::Object(event)).unwrap_or_default();
            line.push(b'\n');
            if !self.append(&event_path, &line) {
                if let Some(state) = self.states.get_mut(&job.trace) {
                    state.io_complete = false;
                }
            }
        }
        if !self.record(&path, &Value::Object(record)) {
            if let Some(state) = self.states.get_mut(&job.trace) {
                state.io_complete = false;
            }
        }
        Ok(())
    }
}

/// Recover all completed gzip members, including from an interrupted journal.
pub fn read_records(path: &Path) -> Vec<Value> {
    let data = match fs::read(path) {
        Ok(d) => d,
        Err(_) => return Vec::new(),
    };
    let mut decoder = MultiGzDecoder::new(&data[..]);
    let mut buf = Vec::new();
    let mut chunk = [0u8; 65536];
    loop {
        match decoder.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(_) => break,
        }
    }
    buf.split(|&b| b == b'\n')
        .filter(|line| !line.is_empty())
        .filter_map(|line| serde_json::from_slice(line).ok())
        .collect()
}
