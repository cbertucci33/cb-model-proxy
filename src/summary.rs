use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

pub fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut out = String::with_capacity(64);
    for b in &digest {
        out.push_str(&format!("{:02x}", b));
    }
    out
}

fn truthy(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_f64().map(|f| f != 0.0).unwrap_or(true),
        Some(Value::String(s)) => !s.is_empty(),
        Some(Value::Array(a)) => !a.is_empty(),
        Some(Value::Object(o)) => !o.is_empty(),
    }
}

fn value_to_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => "None".into(),
        Value::Bool(b) => {
            if *b {
                "True".into()
            } else {
                "False".into()
            }
        }
        other => other.to_string(),
    }
}

#[derive(Default, Clone)]
struct ToolCallAcc {
    id: Option<Value>,
    name: Option<Value>,
    arguments: String,
}

#[derive(Default)]
pub struct StreamSummary {
    buffer: Vec<u8>,
    events: u64,
    json_events: u64,
    response_ids: BTreeSet<String>,
    finish_reasons: BTreeSet<String>,
    content_chars: usize,
    reasoning_chars: usize,
    tool_fragments: usize,
    tool_calls: BTreeMap<String, ToolCallAcc>,
    raw_tool_markers: usize,
    replacement_chars: usize,
    done: bool,
    terminal_response_status: Option<String>,
    response_statuses: BTreeSet<String>,
    response_usage: Option<Value>,
    response_output_count: usize,
    response_output_types: BTreeMap<String, u64>,
    response_items: BTreeMap<usize, Map<String, Value>>,
    response_parts: BTreeMap<(usize, String, usize), String>,
    pub first_answer_ns: Option<u64>,
    pub first_reasoning_ns: Option<u64>,
    pub first_tool_ns: Option<u64>,
    observed_ns: Option<u64>,
    is_responses: bool,
    protocol_anomalies: BTreeSet<String>,
    terminal_error: Option<Value>,
    incomplete_details: Option<Value>,
}

impl StreamSummary {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn feed(&mut self, chunk: &[u8], observed_ns: Option<u64>) {
        self.observed_ns = observed_ns;
        self.raw_tool_markers += count_sub(chunk, b"<tool_call>");
        self.buffer.extend_from_slice(chunk);
        while let Some(pos) = self.buffer.iter().position(|&b| b == b'\n') {
            let mut line = self.buffer[..pos].to_vec();
            self.buffer.drain(..=pos);
            while line.last() == Some(&b'\r') {
                line.pop();
            }
            self.line(&line);
        }
    }

    pub fn finish(&mut self) {
        if !self.buffer.is_empty() {
            let mut line = std::mem::take(&mut self.buffer);
            while line.last() == Some(&b'\r') {
                line.pop();
            }
            self.line(&line);
        }
    }

    fn line(&mut self, line: &[u8]) {
        if !line.starts_with(b"data:") {
            return;
        }
        self.events += 1;
        let data = trim_ascii(&line[5..]);
        if data == b"[DONE]" {
            self.done = true;
            return;
        }
        let payload: Value = match serde_json::from_slice(data) {
            Ok(v) => v,
            Err(_) => return,
        };
        self.json_events += 1;
        self.payload(&payload);
    }

    fn response_item(&mut self, index: usize, item: &Map<String, Value>) {
        let current = self.response_items.entry(index).or_default();
        for field in ["id", "call_id"] {
            let cur = current.get(field);
            let new = item.get(field);
            if truthy(cur) && truthy(new) && cur != new {
                self.protocol_anomalies
                    .insert("tool_identity_mismatch".into());
            }
        }
        let kind = item
            .get("type")
            .or_else(|| current.get("type"))
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let field = if kind.as_deref() == Some("function_call") {
            "arguments"
        } else {
            "input"
        };
        let prior = self
            .response_parts
            .get(&(index, field.to_string(), 0))
            .cloned();
        if let (Some(v), Some(prior)) = (item.get(field).and_then(|v| v.as_str()), prior.as_ref()) {
            if v != prior {
                self.protocol_anomalies
                    .insert("tool_arguments_representation_mismatch".into());
            }
        }
        for (k, v) in item {
            current.insert(k.clone(), v.clone());
        }
        let kind = current
            .get("type")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        if kind.as_deref() == Some("function_call") || kind.as_deref() == Some("custom_tool_call") {
            let field = if kind.as_deref() == Some("function_call") {
                "arguments"
            } else {
                "input"
            };
            if let Some(s) = item.get(field).and_then(|v| v.as_str()) {
                self.response_parts
                    .insert((index, field.to_string(), 0), s.to_string());
            }
        }
        for (field_name, channel) in [("content", "text"), ("summary", "summary")] {
            if let Some(parts) = item.get(field_name).and_then(|v| v.as_array()) {
                for (part_index, part) in parts.iter().enumerate() {
                    let text = part.get("text").or_else(|| part.get("refusal"));
                    if let Some(s) = text.and_then(|v| v.as_str()) {
                        let part_channel =
                            if kind.as_deref() == Some("reasoning") && field_name == "content" {
                                "reasoning"
                            } else {
                                channel
                            };
                        self.response_parts
                            .insert((index, part_channel.to_string(), part_index), s.to_string());
                    }
                }
            }
        }
    }

    fn response_delta(&mut self, payload: &Map<String, Value>) {
        let event_type = payload.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let channel = match event_type {
            "response.output_text.delta" | "response.refusal.delta" => "text",
            "response.reasoning_text.delta" => "reasoning",
            "response.reasoning_summary_text.delta" => "summary",
            "response.function_call_arguments.delta" => "arguments",
            "response.custom_tool_call_input.delta" => "input",
            _ => return,
        };
        let index = match payload.get("output_index").and_then(|v| v.as_u64()) {
            Some(i) => i as usize,
            None => return,
        };
        let delta = match payload.get("delta").and_then(|v| v.as_str()) {
            Some(d) => d,
            None => return,
        };
        let part_index = payload
            .get("content_index")
            .or_else(|| payload.get("summary_index"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as usize;
        self.response_parts
            .entry((index, channel.to_string(), part_index))
            .or_default()
            .push_str(delta);
        let item = self.response_items.entry(index).or_default();
        if let Some(item_id) = payload.get("item_id").and_then(|v| v.as_str()) {
            if let Some(existing) = item.get("id").and_then(|v| v.as_str()) {
                if !existing.is_empty() && existing != item_id {
                    self.protocol_anomalies
                        .insert("tool_identity_mismatch".into());
                }
            }
            item.insert("id".into(), Value::String(item_id.to_string()));
        }
        if !delta.is_empty() && channel == "text" && self.first_answer_ns.is_none() {
            self.first_answer_ns = self.observed_ns;
        }
        if !delta.is_empty()
            && (channel == "reasoning" || channel == "summary")
            && self.first_reasoning_ns.is_none()
        {
            self.first_reasoning_ns = self.observed_ns;
        }
        if channel == "arguments" || channel == "input" {
            self.tool_fragments += 1;
            if self.first_tool_ns.is_none() {
                self.first_tool_ns = self.observed_ns;
            }
        }
    }

    pub fn payload(&mut self, payload: &Value) {
        let obj = match payload.as_object() {
            Some(o) => o,
            None => return,
        };
        if let Some(usage) = obj.get("usage") {
            if usage.is_object() {
                self.response_usage = Some(usage.clone());
            }
        }
        if let Some(id) = obj.get("id").and_then(|v| v.as_str()) {
            self.response_ids.insert(id.to_string());
        }
        let event_type = obj
            .get("type")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let response = obj.get("response");
        if let Some(et) = event_type.as_deref() {
            if et.starts_with("response.") {
                self.is_responses = true;
                self.response_delta(obj);
                if et == "response.output_item.added" || et == "response.output_item.done" {
                    if let (Some(idx), Some(item)) = (
                        obj.get("output_index").and_then(|v| v.as_u64()),
                        obj.get("item").and_then(|v| v.as_object()),
                    ) {
                        self.response_item(idx as usize, item);
                    }
                }
            }
            if matches!(
                et,
                "response.completed"
                    | "response.failed"
                    | "response.incomplete"
                    | "response.cancelled"
                    | "error"
            ) {
                self.done = true;
                let stripped = et.strip_prefix("response.").unwrap_or(et);
                self.terminal_response_status = Some(stripped.to_string());
                if et == "error" {
                    self.terminal_error =
                        Some(obj.get("error").cloned().unwrap_or_else(|| payload.clone()));
                    self.protocol_anomalies.insert("sse_error".into());
                }
            }
            if et == "response.function_call_arguments.done"
                || et == "response.custom_tool_call_input.done"
            {
                let field = if et == "response.function_call_arguments.done" {
                    "arguments"
                } else {
                    "input"
                };
                let idx = obj
                    .get("output_index")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0) as usize;
                let prior = self
                    .response_parts
                    .get(&(idx, field.to_string(), 0))
                    .cloned();
                if let (Some(prior), Some(cur)) = (prior, obj.get(field).and_then(|v| v.as_str())) {
                    if cur != prior {
                        self.protocol_anomalies
                            .insert("tool_arguments_representation_mismatch".into());
                    }
                }
            }
        }
        if let Some(resp) = response.and_then(|r| r.as_object()) {
            if let Some(rid) = resp.get("id").and_then(|v| v.as_str()) {
                self.response_ids.insert(rid.to_string());
            }
            if let Some(status) = resp.get("status").and_then(|v| v.as_str()) {
                self.response_statuses.insert(status.to_string());
                if let Some(et) = event_type.as_deref() {
                    if matches!(
                        et,
                        "response.completed"
                            | "response.failed"
                            | "response.incomplete"
                            | "response.cancelled"
                    ) {
                        self.terminal_response_status = Some(status.to_string());
                        self.terminal_error = resp.get("error").cloned();
                        self.incomplete_details = resp.get("incomplete_details").cloned();
                    }
                }
            }
            if let Some(usage) = resp.get("usage") {
                if usage.is_object() {
                    self.response_usage = Some(usage.clone());
                }
            }
            if let Some(output) = resp.get("output").and_then(|v| v.as_array()) {
                self.response_output_count = output.len();
                let mut types: BTreeMap<String, u64> = BTreeMap::new();
                for item in output {
                    if let Some(t) = item.get("type").and_then(|v| v.as_str()) {
                        *types.entry(t.to_string()).or_insert(0) += 1;
                    }
                }
                self.response_output_types = types;
                for (idx, item) in output.iter().enumerate() {
                    if let Some(map) = item.as_object() {
                        self.response_item(idx, map);
                    }
                }
            }
        }
        if let Some(choices) = obj.get("choices").and_then(|v| v.as_array()) {
            for choice in choices {
                if let Some(reason) = choice.get("finish_reason") {
                    if truthy(Some(reason)) {
                        self.finish_reasons.insert(value_to_string(reason));
                    }
                }
                let message = choice
                    .get("delta")
                    .filter(|v| truthy(Some(v)))
                    .or_else(|| choice.get("message").filter(|v| truthy(Some(v))))
                    .and_then(|v| v.as_object());
                let message = match message {
                    Some(m) => m,
                    None => continue,
                };
                if let Some(content) = message.get("content").and_then(|v| v.as_str()) {
                    if !content.is_empty() && self.first_answer_ns.is_none() {
                        self.first_answer_ns = self.observed_ns;
                    }
                    self.content_chars += content.chars().count();
                    self.replacement_chars += content.matches('\u{fffd}').count();
                }
                let reasoning = message
                    .get("reasoning")
                    .filter(|v| truthy(Some(v)))
                    .or_else(|| message.get("reasoning_content"));
                if let Some(reasoning) = reasoning.and_then(|v| v.as_str()) {
                    if !reasoning.is_empty() && self.first_reasoning_ns.is_none() {
                        self.first_reasoning_ns = self.observed_ns;
                    }
                    self.reasoning_chars += reasoning.chars().count();
                    self.replacement_chars += reasoning.matches('\u{fffd}').count();
                }
                if let Some(calls) = message.get("tool_calls").and_then(|v| v.as_array()) {
                    self.tool_fragments += calls.len();
                    for call in calls {
                        let key = match call.get("index") {
                            Some(v) => value_to_string(v),
                            None => self.tool_calls.len().to_string(),
                        };
                        let current = self.tool_calls.entry(key).or_default();
                        if let Some(id) = call.get("id").filter(|v| truthy(Some(v))) {
                            current.id = Some(id.clone());
                        }
                        if let Some(func) = call.get("function").and_then(|v| v.as_object()) {
                            if let Some(name) = func.get("name").filter(|v| truthy(Some(v))) {
                                current.name = Some(name.clone());
                            }
                            if let Some(args) = func.get("arguments").and_then(|v| v.as_str()) {
                                current.arguments.push_str(args);
                            }
                        }
                    }
                }
            }
        }
    }

    pub fn as_dict(&self) -> Value {
        let mut tool_calls_out: Vec<Value> = Vec::new();
        let mut any_invalid = false;
        for (index, call) in &self.tool_calls {
            let valid = serde_json::from_str::<Value>(&call.arguments).is_ok();
            if !valid {
                any_invalid = true;
            }
            tool_calls_out.push(json!({
                "index": index,
                "id": call.id,
                "name": call.name,
                "argument_chars": call.arguments.chars().count(),
                "arguments_sha256": sha256_hex(call.arguments.as_bytes()),
                "arguments_json_valid": valid,
            }));
        }
        let mut content_chars = self.content_chars;
        let mut reasoning_chars = self.reasoning_chars;
        let mut replacement_chars = self.replacement_chars;
        let mut content_anomalies: Vec<String> = Vec::new();
        let mut summary_chars = 0usize;
        if self.is_responses {
            let mut content = String::new();
            let mut reasoning = String::new();
            let mut summaries = String::new();
            for ((_, channel, _), text) in &self.response_parts {
                match channel.as_str() {
                    "text" => content.push_str(text),
                    "reasoning" => reasoning.push_str(text),
                    "summary" => summaries.push_str(text),
                    _ => {}
                }
            }
            content_chars = content.chars().count();
            reasoning_chars = reasoning.chars().count();
            replacement_chars = content.matches('\u{fffd}').count()
                + reasoning.matches('\u{fffd}').count()
                + summaries.matches('\u{fffd}').count();
            summary_chars = summaries.chars().count();
            let mut output_types: BTreeMap<String, u64> = BTreeMap::new();
            let mut calls: Vec<Value> = Vec::new();
            for (index, item) in &self.response_items {
                let kind = item.get("type").and_then(|v| v.as_str());
                if let Some(k) = kind {
                    *output_types.entry(k.to_string()).or_insert(0) += 1;
                }
                if !matches!(kind, Some("function_call") | Some("custom_tool_call")) {
                    continue;
                }
                let kind = kind.unwrap();
                let field = if kind == "function_call" {
                    "arguments"
                } else {
                    "input"
                };
                let value = self
                    .response_parts
                    .get(&(*index, field.to_string(), 0))
                    .cloned()
                    .unwrap_or_default();
                let valid: Option<bool> = if kind == "function_call" {
                    Some(serde_json::from_str::<Value>(&value).is_ok())
                } else {
                    None
                };
                calls.push(json!({
                    "index": index,
                    "id": item.get("id"),
                    "call_id": item.get("call_id"),
                    "type": kind,
                    "name": item.get("name"),
                    "argument_chars": value.chars().count(),
                    "arguments_sha256": sha256_hex(value.as_bytes()),
                    "arguments_json_valid": valid,
                }));
            }
            let _ = self.response_output_count; // recomputed from items in responses mode
            if self.terminal_response_status.as_deref() == Some("completed")
                && !output_types.keys().any(|k| k.ends_with("_call"))
            {
                if output_types.get("message").copied().unwrap_or(0) > 0
                    && content.trim().is_empty()
                {
                    content_anomalies.push("empty_completed_message".into());
                }
                if content.trim() == "</｜end▁of▁thinking｜>" {
                    content_anomalies.push("reasoning_marker_only_answer".into());
                }
            }
            for a in &self.protocol_anomalies {
                content_anomalies.push(a.clone());
            }
            if self.done
                && calls
                    .iter()
                    .any(|c| c.get("arguments_json_valid") == Some(&Value::Bool(false)))
            {
                content_anomalies.push("malformed_tool_call_arguments".into());
            }
            let mut out_types = Map::new();
            for (k, v) in &output_types {
                out_types.insert(k.clone(), json!(v));
            }
            let tool_calls_value: Vec<Value> = calls;
            let result = json!({
                "terminal_error": self.terminal_error,
                "incomplete_details": self.incomplete_details,
                "sse_events": self.events,
                "sse_json_events": self.json_events,
                "sse_done": self.done,
                "terminal_response_status": self.terminal_response_status,
                "response_ids": self.response_ids.iter().cloned().collect::<Vec<_>>(),
                "response_statuses": self.response_statuses.iter().cloned().collect::<Vec<_>>(),
                "response_usage": self.response_usage,
                "response_output_count": self.response_items.len(),
                "response_output_types": out_types,
                "finish_reasons": self.finish_reasons.iter().cloned().collect::<Vec<_>>(),
                "content_chars": content_chars,
                "reasoning_chars": reasoning_chars,
                "reasoning_summary_chars": summary_chars,
                "content_anomalies": content_anomalies,
                "tool_fragments": self.tool_fragments,
                "tool_calls": tool_calls_value,
                "raw_tool_markers": self.raw_tool_markers,
                "replacement_chars": replacement_chars,
            });
            return result;
        }
        content_anomalies.extend(self.protocol_anomalies.iter().cloned());
        if self.done
            && (any_invalid
                || tool_calls_out
                    .iter()
                    .any(|c| c.get("arguments_json_valid") == Some(&Value::Bool(false))))
        {
            content_anomalies.push("malformed_tool_call_arguments".into());
        }
        let mut out_types = Map::new();
        for (k, v) in &self.response_output_types {
            out_types.insert(k.clone(), json!(v));
        }
        json!({
            "terminal_error": self.terminal_error,
            "incomplete_details": self.incomplete_details,
            "sse_events": self.events,
            "sse_json_events": self.json_events,
            "sse_done": self.done,
            "terminal_response_status": self.terminal_response_status,
            "response_ids": self.response_ids.iter().cloned().collect::<Vec<_>>(),
            "response_statuses": self.response_statuses.iter().cloned().collect::<Vec<_>>(),
            "response_usage": self.response_usage,
            "response_output_count": self.response_output_count,
            "response_output_types": out_types,
            "finish_reasons": self.finish_reasons.iter().cloned().collect::<Vec<_>>(),
            "content_chars": content_chars,
            "reasoning_chars": reasoning_chars,
            "reasoning_summary_chars": summary_chars,
            "content_anomalies": content_anomalies,
            "tool_fragments": self.tool_fragments,
            "tool_calls": tool_calls_out,
            "raw_tool_markers": self.raw_tool_markers,
            "replacement_chars": replacement_chars,
        })
    }
}

fn count_sub(hay: &[u8], needle: &[u8]) -> usize {
    if needle.is_empty() || hay.len() < needle.len() {
        return 0;
    }
    let mut count = 0;
    let mut i = 0;
    while i + needle.len() <= hay.len() {
        if &hay[i..i + needle.len()] == needle {
            count += 1;
            i += needle.len();
        } else {
            i += 1;
        }
    }
    count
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

pub fn summarize_json(body: &[u8]) -> Value {
    let payload: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return json!({"json": false}),
    };
    let mut summary = Map::new();
    summary.insert("json".into(), Value::Bool(true));
    let obj = match payload.as_object() {
        Some(o) => o,
        None => return Value::Object(summary),
    };
    for key in ["id", "model", "object"] {
        if let Some(v) = obj.get(key) {
            summary.insert(key.into(), v.clone());
        }
    }
    if let Some(usage) = obj.get("usage") {
        if usage.is_object() {
            summary.insert("usage".into(), usage.clone());
        }
    }
    let choices = obj
        .get("choices")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let mut finish: BTreeSet<String> = BTreeSet::new();
    let mut tool_calls = 0usize;
    for c in &choices {
        if let Some(reason) = c.get("finish_reason").filter(|v| truthy(Some(v))) {
            finish.insert(value_to_string(reason));
        }
        if let Some(calls) = c
            .get("message")
            .and_then(|m| m.get("tool_calls"))
            .and_then(|v| v.as_array())
        {
            tool_calls += calls.len();
        }
    }
    summary.insert(
        "finish_reasons".into(),
        json!(finish.into_iter().collect::<Vec<_>>()),
    );
    summary.insert("tool_calls".into(), json!(tool_calls));
    if obj.get("object").and_then(|v| v.as_str()) == Some("response")
        || (obj.contains_key("output") && obj.contains_key("status"))
    {
        let mut recorder = StreamSummary::new();
        let wrapper = json!({"type": "response.completed", "response": payload});
        recorder.payload(&wrapper);
        if let Value::Object(map) = recorder.as_dict() {
            for (k, v) in map {
                summary.insert(k, v);
            }
        }
    }
    let messages: Value = obj
        .get("messages")
        .filter(|v| truthy(Some(v)))
        .or_else(|| obj.get("input").filter(|v| truthy(Some(v))))
        .cloned()
        .unwrap_or_else(|| json!([]));
    match &messages {
        Value::String(s) => {
            summary.insert("input_text_chars".into(), json!(s.chars().count()));
        }
        Value::Array(items) => {
            summary.insert("input_items".into(), json!(items.len()));
        }
        _ => {}
    }
    if let Value::Array(items) = &messages {
        let mut roles: Map<String, Value> = Map::new();
        let mut tool_result_ids: Vec<String> = Vec::new();
        for message in items {
            let m = match message.as_object() {
                Some(m) => m,
                None => continue,
            };
            let role = m
                .get("role")
                .map(value_to_string)
                .unwrap_or_else(|| "unknown".into());
            let entry = roles.entry(role.clone()).or_insert_with(|| json!(0));
            *entry = json!(entry.as_u64().unwrap_or(0) + 1);
            if role == "tool" {
                if let Some(id) = m.get("tool_call_id").filter(|v| truthy(Some(v))) {
                    tool_result_ids.push(value_to_string(id));
                }
            }
        }
        summary.insert("message_roles".into(), Value::Object(roles));
        summary.insert("tool_result_ids".into(), json!(tool_result_ids));
    }
    if let Some(tools) = obj.get("tools").and_then(|v| v.as_array()) {
        let mut declared: Vec<String> = Vec::new();
        for tool in tools {
            let t = match tool.as_object() {
                Some(t) => t,
                None => continue,
            };
            let name = t.get("name").filter(|v| truthy(Some(v))).or_else(|| {
                t.get("function")
                    .and_then(|f| f.get("name"))
                    .filter(|v| truthy(Some(v)))
            });
            declared.push(name.map(value_to_string).unwrap_or_else(|| "None".into()));
        }
        summary.insert("declared_tools".into(), json!(declared));
    }
    Value::Object(summary)
}
