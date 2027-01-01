use std::collections::BTreeMap;

use serde_json::{Map, Value};

pub const HOP_HEADERS: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "content-length",
];

const SECRET_HEADER_PARTS: &[&str] = &["authorization", "api-key", "apikey", "token", "cookie"];

pub fn is_secret_header(name: &str) -> bool {
    let lower = name.to_lowercase();
    SECRET_HEADER_PARTS.iter().any(|p| lower.contains(p))
}

pub fn is_hop_header(name: &str) -> bool {
    let lower = name.to_lowercase();
    HOP_HEADERS.iter().any(|h| *h == lower)
}

pub fn backend_model_family(backend_model: &str) -> Option<&'static str> {
    let normalized = backend_model.to_lowercase();
    if normalized.contains("glm") {
        Some("glm")
    } else if normalized.contains("qwen") {
        Some("qwen")
    } else {
        None
    }
}

fn effort_rewrite(family: &str, current: &str) -> Option<&'static str> {
    match family {
        "glm" => match current {
            "high" => Some("high"),
            _ => None,
        },
        "qwen" => match current {
            "high" => Some("xhigh"),
            _ => None,
        },
        _ => None,
    }
}

/// Rewrite the request model to the backend id and apply family-specific reasoning effort tweaks.
/// Returns the (possibly unchanged) body and the observed client model name.
pub fn rewrite_model(body: &[u8], backend_model: &str) -> (Vec<u8>, Option<String>) {
    let mut payload: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return (body.to_vec(), None),
    };
    let obj = match payload.as_object_mut() {
        Some(o) => o,
        None => return (body.to_vec(), None),
    };
    let client_model = match obj.get("model").and_then(|m| m.as_str()) {
        Some(m) => m.to_string(),
        None => return (body.to_vec(), None),
    };
    obj.insert("model".into(), Value::String(backend_model.to_string()));
    if let Some(family) = backend_model_family(backend_model) {
        apply_reasoning_effort(obj, family);
    }
    match serde_json::to_string(&payload) {
        Ok(s) => (s.into_bytes(), Some(client_model)),
        Err(_) => (body.to_vec(), None),
    }
}

fn apply_reasoning_effort(obj: &mut Map<String, Value>, family: &str) {
    // Top-level reasoning_effort, reasoning.effort, chat_template_kwargs.reasoning_effort.
    let top = obj
        .get("reasoning_effort")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    if let Some(cur) = top {
        if let Some(new) = effort_rewrite(family, &cur) {
            obj.insert("reasoning_effort".into(), Value::String(new.to_string()));
        }
    }
    if let Some(Value::Object(r)) = obj.get_mut("reasoning") {
        let cur = r
            .get("effort")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        if let Some(cur) = cur {
            if let Some(new) = effort_rewrite(family, &cur) {
                r.insert("effort".into(), Value::String(new.to_string()));
            }
        }
    }
    if let Some(Value::Object(c)) = obj.get_mut("chat_template_kwargs") {
        let cur = c
            .get("reasoning_effort")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        if let Some(cur) = cur {
            if let Some(new) = effort_rewrite(family, &cur) {
                c.insert("reasoning_effort".into(), Value::String(new.to_string()));
            }
        }
    }
}

/// Replace backend model identities at the public proxy boundary.
pub fn rewrite_response_identity(payload: &mut Value, client_model: &str, models_route: bool) {
    let obj = match payload.as_object_mut() {
        Some(o) => o,
        None => return,
    };
    if obj.get("model").map(|v| v.is_string()).unwrap_or(false) {
        obj.insert("model".into(), Value::String(client_model.to_string()));
    }
    if let Some(Value::Object(response)) = obj.get_mut("response") {
        if response
            .get("model")
            .map(|v| v.is_string())
            .unwrap_or(false)
        {
            response.insert("model".into(), Value::String(client_model.to_string()));
        }
    }
    if models_route {
        if let Some(Value::Array(items)) = obj.get_mut("data") {
            for item in items.iter_mut() {
                if let Some(item) = item.as_object_mut() {
                    if item.get("id").map(|v| v.is_string()).unwrap_or(false) {
                        item.insert("id".into(), Value::String(client_model.to_string()));
                    }
                    if item.get("root").map(|v| v.is_string()).unwrap_or(false) {
                        item.insert("root".into(), Value::String(client_model.to_string()));
                    }
                    if item.contains_key("parent") {
                        item.insert("parent".into(), Value::Null);
                    }
                }
            }
        }
    }
}

pub fn rewrite_json_response(body: &[u8], client_model: &str, models_route: bool) -> Vec<u8> {
    let mut payload: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return body.to_vec(),
    };
    if !payload.is_object() {
        return body.to_vec();
    }
    rewrite_response_identity(&mut payload, client_model, models_route);
    match serde_json::to_string(&payload) {
        Ok(s) => s.into_bytes(),
        Err(_) => body.to_vec(),
    }
}

/// Build terminal output from the exact items completed by a Responses API stream.
pub struct ResponsesIdentityNormalizer {
    buffer: Vec<u8>,
    client_model: String,
    completed_items: BTreeMap<usize, Value>,
}

impl ResponsesIdentityNormalizer {
    pub fn new(client_model: &str) -> Self {
        Self {
            buffer: Vec::new(),
            client_model: client_model.to_string(),
            completed_items: BTreeMap::new(),
        }
    }

    pub fn feed(&mut self, chunk: &[u8]) -> Vec<u8> {
        self.buffer.extend_from_slice(chunk);
        let mut out = Vec::new();
        while let Some(pos) = self.buffer.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = self.buffer[..pos].to_vec();
            self.buffer.drain(..=pos);
            out.extend_from_slice(&self.process_line(&line));
            out.push(b'\n');
        }
        out
    }

    pub fn finish(&mut self) -> Vec<u8> {
        if self.buffer.is_empty() {
            return Vec::new();
        }
        let line = std::mem::take(&mut self.buffer);
        self.process_line(&line)
    }

    fn process_line(&mut self, line: &[u8]) -> Vec<u8> {
        let has_cr = line.ends_with(b"\r");
        let content = if has_cr {
            &line[..line.len() - 1]
        } else {
            line
        };
        if !content.starts_with(b"data:") {
            return line.to_vec();
        }
        let data = trim_ascii(&content[5..]);
        if data.is_empty() || data == b"[DONE]" {
            return line.to_vec();
        }
        let mut payload: Value = match serde_json::from_slice(data) {
            Ok(v) => v,
            Err(_) => return line.to_vec(),
        };
        if !payload.is_object() {
            return line.to_vec();
        }
        rewrite_response_identity(&mut payload, &self.client_model, false);
        let event_type = payload
            .get("type")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        if event_type.as_deref() == Some("response.output_item.done") {
            if let (Some(idx), Some(item)) = (
                payload.get("output_index").and_then(|v| v.as_u64()),
                payload.get("item"),
            ) {
                if item.is_object() {
                    self.completed_items.insert(idx as usize, item.clone());
                }
            }
        }
        if event_type.as_deref() == Some("response.completed") && !self.completed_items.is_empty() {
            if let Some(response) = payload.get_mut("response").and_then(|r| r.as_object_mut()) {
                let last = *self.completed_items.keys().last().unwrap();
                let contiguous = self.completed_items.len() == last + 1;
                if contiguous {
                    let output: Vec<Value> = (0..=last)
                        .map(|i| self.completed_items[&i].clone())
                        .collect();
                    response.insert("output".into(), Value::Array(output));
                }
            }
        }
        let encoded = match serde_json::to_string(&payload) {
            Ok(s) => s.into_bytes(),
            Err(_) => return line.to_vec(),
        };
        let mut out = Vec::with_capacity(encoded.len() + 8);
        out.extend_from_slice(b"data: ");
        out.extend_from_slice(&encoded);
        if has_cr {
            out.push(b'\r');
        }
        out
    }
}

fn trim_ascii(mut b: &[u8]) -> &[u8] {
    while let Some((&first, rest)) = b.split_first() {
        if first.is_ascii_whitespace() {
            b = rest;
        } else {
            break;
        }
    }
    while let Some((&last, rest)) = b.split_last() {
        if last.is_ascii_whitespace() {
            b = rest;
        } else {
            break;
        }
    }
    b
}
