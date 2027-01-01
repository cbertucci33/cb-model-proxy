#!/usr/bin/env python3
"""OpenAI-compatible telemetry proxy with a stable client model alias."""

from __future__ import annotations

import argparse
import asyncio
import errno
import hashlib
import json
import time
import uuid
from bounded_capture import BoundedCapture
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from aiohttp import ClientOSError, ClientSession, ClientTimeout, TCPConnector, web

__version__ = "0.1.0"

HOP_HEADERS = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailer", "transfer-encoding", "upgrade", "content-length",
}
SECRET_HEADER_PARTS = ("authorization", "api-key", "apikey", "token", "cookie")

REASONING_EFFORT_REWRITES = {
    "glm": {"high": "high"},
    "qwen": {"high": "xhigh"},
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def safe_headers(headers: Any) -> dict[str, str]:
    result: dict[str, str] = {}
    for key, value in headers.items():
        lower = key.lower()
        result[key] = "[REDACTED]" if any(p in lower for p in SECRET_HEADER_PARTS) else value
    return result


def forward_headers(headers: Any) -> dict[str, str]:
    return {k: v for k, v in headers.items() if k.lower() not in HOP_HEADERS and k.lower() != "host"}


async def discover_backend_model(session: ClientSession, upstream: str) -> str:
    url = upstream.rstrip("/") + "/v1/models"
    async with session.get(url, headers={"Accept-Encoding": "identity"}) as response:
        response.raise_for_status()
        payload = await response.json()
    model_ids = {
        item.get("id")
        for item in payload.get("data", [])
        if isinstance(item, dict) and isinstance(item.get("id"), str) and item["id"]
    }
    if len(model_ids) != 1:
        raise RuntimeError(
            f"backend must expose exactly one model through /v1/models; found {sorted(model_ids)!r}"
        )
    return model_ids.pop()


def backend_model_family(backend_model: str) -> str | None:
    normalized = backend_model.casefold()
    for family in REASONING_EFFORT_REWRITES:
        if family in normalized:
            return family
    return None


def rewrite_model(body: bytes, backend_model: str) -> tuple[bytes, str | None]:
    try:
        payload = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return body, None
    if not isinstance(payload, dict) or not isinstance(payload.get("model"), str):
        return body, None
    client_model = payload["model"]
    payload["model"] = backend_model
    family = backend_model_family(backend_model)
    if family is not None:
        rewrites = REASONING_EFFORT_REWRITES[family]
        for container, key in (
            (payload, "reasoning_effort"),
            (payload.get("reasoning"), "effort"),
            (payload.get("chat_template_kwargs"), "reasoning_effort"),
        ):
            if not isinstance(container, dict):
                continue
            replacement = rewrites.get(container.get(key))
            if replacement is not None:
                container[key] = replacement
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(), client_model


def rewrite_response_identity(
    payload: dict[str, Any], client_model: str, *, models_route: bool = False
) -> None:
    """Replace backend model identities at the public proxy boundary."""
    if isinstance(payload.get("model"), str):
        payload["model"] = client_model
    response = payload.get("response")
    if isinstance(response, dict) and isinstance(response.get("model"), str):
        response["model"] = client_model
    if models_route:
        for item in payload.get("data") or []:
            if not isinstance(item, dict):
                continue
            if isinstance(item.get("id"), str):
                item["id"] = client_model
            if isinstance(item.get("root"), str):
                item["root"] = client_model
            if "parent" in item:
                item["parent"] = None


def rewrite_json_response(body: bytes, client_model: str, *, models_route: bool = False) -> bytes:
    try:
        payload = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return body
    if not isinstance(payload, dict):
        return body
    rewrite_response_identity(payload, client_model, models_route=models_route)
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()


class StreamSummary:
    def __init__(self) -> None:
        self.buffer = b""
        self.events = 0
        self.json_events = 0
        self.response_ids: set[str] = set()
        self.finish_reasons: set[str] = set()
        self.content_chars = 0
        self.reasoning_chars = 0
        self.tool_fragments = 0
        self.tool_calls: dict[str, dict[str, Any]] = {}
        self.raw_tool_markers = 0
        self.replacement_chars = 0
        self.done = False
        self.terminal_response_status: str | None = None
        self.response_statuses: set[str] = set()
        self.response_usage: dict[str, Any] | None = None
        self.response_output_count = 0
        self.response_output_types: dict[str, int] = {}
        self.response_items: dict[int, dict[str, Any]] = {}
        self.response_parts: dict[tuple[int, str, int], str] = {}
        self.first_answer_ns: int | None = None
        self.first_reasoning_ns: int | None = None
        self.observed_ns: int | None = None
        self.is_responses = False
        self.first_tool_ns = None
        self.protocol_anomalies = set()
        self.terminal_error = None
        self.incomplete_details = None

    def feed(self, chunk: bytes, observed_ns: int | None = None) -> None:
        self.observed_ns = observed_ns
        self.raw_tool_markers += chunk.count(b"<tool_call>")
        self.buffer += chunk
        while b"\n" in self.buffer:
            line, self.buffer = self.buffer.split(b"\n", 1)
            self._line(line.rstrip(b"\r"))

    def finish(self) -> None:
        if self.buffer:
            self._line(self.buffer.rstrip(b"\r"))
            self.buffer = b""

    def _line(self, line: bytes) -> None:
        if not line.startswith(b"data:"):
            return
        self.events += 1
        data = line[5:].strip()
        if data == b"[DONE]":
            self.done = True
            return
        try:
            payload = json.loads(data)
        except (UnicodeDecodeError, json.JSONDecodeError):
            return
        self.json_events += 1
        self._payload(payload)

    def _response_item(self, index: int, item: dict[str, Any]) -> None:
        current = self.response_items.setdefault(index, {})
        for field in ('id', 'call_id'):
            if current.get(field) and item.get(field) and current[field] != item[field]:
                self.protocol_anomalies.add('tool_identity_mismatch')
        kind = item.get('type', current.get('type'))
        field = 'arguments' if kind == 'function_call' else 'input'
        prior = self.response_parts.get((index, field, 0))
        if field in item and prior is not None and item[field] != prior:
            self.protocol_anomalies.add('tool_arguments_representation_mismatch')
        current.update(item)
        kind = item.get("type")
        if kind in {"function_call", "custom_tool_call"}:
            field = "arguments" if kind == "function_call" else "input"
            if isinstance(item.get(field), str):
                self.response_parts[index, field, 0] = item[field]
        for field, channel in (("content", "text"), ("summary", "summary")):
            for part_index, part in enumerate(item.get(field) or []):
                text = part.get("text", part.get("refusal"))
                if isinstance(text, str):
                    part_channel = "reasoning" if kind == "reasoning" and field == "content" else channel
                    self.response_parts[index, part_channel, part_index] = text

    def _response_delta(self, payload: dict[str, Any]) -> None:
        event_type = payload.get("type")
        channels = {
            "response.output_text.delta": "text",
            "response.refusal.delta": "text",
            "response.reasoning_text.delta": "reasoning",
            "response.reasoning_summary_text.delta": "summary",
            "response.function_call_arguments.delta": "arguments",
            "response.custom_tool_call_input.delta": "input",
        }
        if event_type not in channels:
            return
        index = payload.get("output_index")
        delta = payload.get("delta")
        if not isinstance(index, int) or not isinstance(delta, str):
            return
        channel = channels[event_type]
        part_index = payload.get("content_index", payload.get("summary_index", 0))
        key = (index, channel, part_index)
        self.response_parts[key] = self.response_parts.get(key, "") + delta
        item = self.response_items.setdefault(index, {})
        if payload.get("item_id"):
            if item.get("id") and item["id"] != payload["item_id"]:
                self.protocol_anomalies.add("tool_identity_mismatch")
            item["id"] = payload["item_id"]
        if delta and channel == "text" and self.first_answer_ns is None:
            self.first_answer_ns = self.observed_ns
        if delta and channel in {"reasoning", "summary"} and self.first_reasoning_ns is None:
            self.first_reasoning_ns = self.observed_ns
        if channel in {"arguments", "input"}:
            self.tool_fragments += 1
            if self.first_tool_ns is None:
                self.first_tool_ns = self.observed_ns

    def _payload(self, payload: dict[str, Any]) -> None:
        # Chat streaming usage is top-level, including choices: [] terminal chunks.
        # Preserve nested cache details and explicit zeros; absent/null is unknown.
        usage = payload.get("usage")
        if isinstance(usage, dict):
            self.response_usage = usage
        if isinstance(payload.get("id"), str):
            self.response_ids.add(payload["id"])
        event_type = payload.get("type")
        response = payload.get("response")
        if isinstance(event_type, str) and event_type.startswith("response."):
            self.is_responses = True
            self._response_delta(payload)
            if event_type in {"response.output_item.added", "response.output_item.done"}:
                index, item = payload.get("output_index"), payload.get("item")
                if isinstance(index, int) and isinstance(item, dict):
                    self._response_item(index, item)
        if event_type in {'response.completed', 'response.failed', 'response.incomplete', 'response.cancelled', 'error'}:
            self.done = True
            self.terminal_response_status = event_type.removeprefix('response.')
            if event_type == 'error':
                self.terminal_error = payload.get('error', payload)
                self.protocol_anomalies.add('sse_error')
        if event_type in {'response.function_call_arguments.done', 'response.custom_tool_call_input.done'}:
            field = 'arguments' if event_type == 'response.function_call_arguments.done' else 'input'
            prior = self.response_parts.get((payload.get('output_index'), field, 0))
            if prior is not None and payload.get(field) != prior:
                self.protocol_anomalies.add('tool_arguments_representation_mismatch')
        if isinstance(response, dict):
            response_id = response.get("id")
            if isinstance(response_id, str):
                self.response_ids.add(response_id)
            response_status = response.get("status")
            if isinstance(response_status, str):
                self.response_statuses.add(response_status)
                if event_type in {'response.completed', 'response.failed', 'response.incomplete', 'response.cancelled'}:
                    self.terminal_response_status = response_status
                    self.terminal_error = response.get('error')
                    self.incomplete_details = response.get('incomplete_details')
            usage = response.get("usage")
            if isinstance(usage, dict):
                self.response_usage = usage
            output = response.get("output")
            if isinstance(output, list):
                self.response_output_count = len(output)
                output_types: dict[str, int] = {}
                for item in output:
                    if not isinstance(item, dict):
                        continue
                    item_type = item.get("type")
                    if isinstance(item_type, str):
                        output_types[item_type] = output_types.get(item_type, 0) + 1
                self.response_output_types = output_types
                for index, item in enumerate(output):
                    if isinstance(item, dict):
                        self._response_item(index, item)
        for choice in payload.get("choices") or []:
            reason = choice.get("finish_reason")
            if reason:
                self.finish_reasons.add(str(reason))
            message = choice.get("delta") or choice.get("message") or {}
            content = message.get("content")
            reasoning = message.get("reasoning") or message.get("reasoning_content")
            if isinstance(content, str):
                if content and self.first_answer_ns is None:
                    self.first_answer_ns = self.observed_ns
                self.content_chars += len(content)
                self.replacement_chars += content.count("\ufffd")
            if isinstance(reasoning, str):
                if reasoning and self.first_reasoning_ns is None:
                    self.first_reasoning_ns = self.observed_ns
                self.reasoning_chars += len(reasoning)
                self.replacement_chars += reasoning.count("\ufffd")
            self.tool_fragments += len(message.get("tool_calls") or [])
            for call in message.get("tool_calls") or []:
                key = str(call.get("index", len(self.tool_calls)))
                current = self.tool_calls.setdefault(key, {"id": None, "name": None, "arguments": ""})
                if call.get("id"):
                    current["id"] = call["id"]
                function = call.get("function") or {}
                if function.get("name"):
                    current["name"] = function["name"]
                if isinstance(function.get("arguments"), str):
                    current["arguments"] += function["arguments"]

    def as_dict(self) -> dict[str, Any]:
        tool_calls = []
        for index, call in sorted(self.tool_calls.items()):
            arguments = call["arguments"]
            try:
                json.loads(arguments)
                valid_json = True
            except (TypeError, json.JSONDecodeError):
                valid_json = False
            tool_calls.append({
                "index": index, "id": call["id"], "name": call["name"],
                "argument_chars": len(arguments),
                "arguments_sha256": hashlib.sha256(arguments.encode()).hexdigest(),
                "arguments_json_valid": valid_json,
            })
        content_chars = self.content_chars
        reasoning_chars = self.reasoning_chars
        replacement_chars = self.replacement_chars
        content_anomalies = []
        if self.is_responses:
            content = "".join(text for (_, channel, _), text in self.response_parts.items() if channel == "text")
            reasoning = "".join(text for (_, channel, _), text in self.response_parts.items() if channel == "reasoning")
            summaries = "".join(text for (_, channel, _), text in self.response_parts.items() if channel == "summary")
            content_chars, reasoning_chars = len(content), len(reasoning)
            replacement_chars = sum(text.count("\ufffd") for text in (content, reasoning, summaries))
            output_types: dict[str, int] = {}
            tool_calls = []
            for index, item in sorted(self.response_items.items()):
                kind = item.get("type")
                if isinstance(kind, str):
                    output_types[kind] = output_types.get(kind, 0) + 1
                if kind not in {"function_call", "custom_tool_call"}:
                    continue
                field = "arguments" if kind == "function_call" else "input"
                value = self.response_parts.get((index, field, 0), "")
                valid_json = None
                if kind == "function_call":
                    try:
                        json.loads(value)
                        valid_json = True
                    except (TypeError, json.JSONDecodeError):
                        valid_json = False
                tool_calls.append({
                    "index": index, "id": item.get("id"), "call_id": item.get("call_id"),
                    "type": kind, "name": item.get("name"), "argument_chars": len(value),
                    "arguments_sha256": hashlib.sha256(value.encode()).hexdigest(),
                    "arguments_json_valid": valid_json,
                })
            self.response_output_count = len(self.response_items)
            self.response_output_types = output_types
            if self.terminal_response_status == "completed" and not any(
                kind.endswith("_call") for kind in output_types
            ):
                # A reasoning-only or silent response is not proof of a missing answer.
                if output_types.get("message") and not content.strip():
                    content_anomalies.append("empty_completed_message")
                if content.strip() == "</｜end▁of▁thinking｜>":
                    content_anomalies.append("reasoning_marker_only_answer")
        content_anomalies.extend(sorted(self.protocol_anomalies))
        if self.done and any(call.get('arguments_json_valid') is False for call in tool_calls):
            content_anomalies.append('malformed_tool_call_arguments')
        return {
            "terminal_error": self.terminal_error,
            "incomplete_details": self.incomplete_details,
            "sse_events": self.events,
            "sse_json_events": self.json_events,
            "sse_done": self.done,
            "terminal_response_status": self.terminal_response_status,
            "response_ids": sorted(self.response_ids),
            "response_statuses": sorted(self.response_statuses),
            "response_usage": self.response_usage,
            "response_output_count": self.response_output_count,
            "response_output_types": dict(sorted(self.response_output_types.items())),
            "finish_reasons": sorted(self.finish_reasons),
            "content_chars": content_chars,
            "reasoning_chars": reasoning_chars,
            "reasoning_summary_chars": len(summaries) if self.is_responses else 0,
            "content_anomalies": content_anomalies,
            "tool_fragments": self.tool_fragments,
            "tool_calls": tool_calls,
            "raw_tool_markers": self.raw_tool_markers,
            "replacement_chars": replacement_chars,
        }


class ResponsesIdentityNormalizer:
    """Build terminal output from the exact items completed by the stream."""

    def __init__(self, client_model: str) -> None:
        self.buffer = b""
        self.client_model = client_model
        self.completed_items: dict[int, dict[str, Any]] = {}

    def feed(self, chunk: bytes) -> bytes:
        self.buffer += chunk
        output = bytearray()
        while b"\n" in self.buffer:
            line, self.buffer = self.buffer.split(b"\n", 1)
            output.extend(self._line(line))
            output.extend(b"\n")
        return bytes(output)

    def finish(self) -> bytes:
        tail = self._line(self.buffer) if self.buffer else b""
        self.buffer = b""
        return tail

    def _line(self, line: bytes) -> bytes:
        suffix = b"\r" if line.endswith(b"\r") else b""
        content = line[:-1] if suffix else line
        if not content.startswith(b"data:"):
            return line
        data = content[5:].strip()
        if not data or data == b"[DONE]":
            return line
        try:
            payload = json.loads(data)
        except (UnicodeDecodeError, json.JSONDecodeError):
            return line
        if not isinstance(payload, dict):
            return line
        rewrite_response_identity(payload, self.client_model)
        event_type = payload.get("type")
        if event_type == "response.output_item.done":
            output_index = payload.get("output_index")
            item = payload.get("item")
            if isinstance(output_index, int) and isinstance(item, dict):
                self.completed_items[output_index] = item
        if event_type == "response.completed" and self.completed_items:
            response = payload.get("response")
            if isinstance(response, dict):
                last_index = max(self.completed_items)
                if set(self.completed_items) == set(range(last_index + 1)):
                    response["output"] = [
                        self.completed_items[output_index]
                        for output_index in range(last_index + 1)
                    ]
        encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()
        return b"data: " + encoded + suffix


def summarize_json(body: bytes) -> dict[str, Any]:
    try:
        payload = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {"json": False}
    summary: dict[str, Any] = {"json": True}
    if isinstance(payload, dict):
        for key in ("id", "model", "object"):
            if key in payload:
                summary[key] = payload[key]
        if isinstance(payload.get("usage"), dict):
            summary["usage"] = payload["usage"]
        choices = payload.get("choices") or []
        summary["finish_reasons"] = sorted({str(c.get("finish_reason")) for c in choices if c.get("finish_reason")})
        summary["tool_calls"] = sum(len(((c.get("message") or {}).get("tool_calls") or [])) for c in choices)
        if payload.get("object") == "response" or (
            "output" in payload and "status" in payload
        ):
            recorder = StreamSummary()
            recorder._payload({"type": "response.completed", "response": payload})
            summary.update(recorder.as_dict())
        messages = payload.get('messages') or payload.get('input') or []
        if isinstance(messages, str):
            summary['input_text_chars'] = len(messages)
        elif isinstance(messages, list):
            summary['input_items'] = len(messages)
        if isinstance(messages, list):
            roles: dict[str, int] = {}
            tool_result_ids = []
            for message in messages:
                if not isinstance(message, dict):
                    continue
                role = str(message.get("role", "unknown"))
                roles[role] = roles.get(role, 0) + 1
                if role == "tool" and message.get("tool_call_id"):
                    tool_result_ids.append(str(message["tool_call_id"]))
            summary["message_roles"] = roles
            summary["tool_result_ids"] = tool_result_ids
        if isinstance(payload.get("tools"), list):
            summary["declared_tools"] = [
                str(tool.get("name") or (tool.get("function") or {}).get("name"))
                for tool in payload["tools"] if isinstance(tool, dict)
            ]
    return summary


async def create_app(args: argparse.Namespace) -> web.Application:
    writer = BoundedCapture(Path(args.data_dir), StreamSummary, args.capture_limit,
                            args.max_connections, quota=getattr(args, 'quota_bytes', 20 * 1024**3),
                            queue_bytes=getattr(args, 'queue_bytes', 64 * 1024**2))
    writer.json_summary = summarize_json
    timeout = ClientTimeout(total=None, connect=args.connect_timeout, sock_read=None)
    session = ClientSession(timeout=timeout, connector=TCPConnector(limit=args.max_connections,
                            keepalive_timeout=args.upstream_keepalive), auto_decompress=False)
    app = web.Application(client_max_size=args.max_request_bytes)
    app['session'], app['writer'] = session, writer
    backend_model_state = {'value': None, 'checked': 0.0}
    backend_model_lock = asyncio.Lock()
    model_refresh_s = float(getattr(args, 'model_refresh_seconds', 300.0))
    app['active_requests'] = 0

    async def get_backend_model():
        # Re-discover the upstream model id periodically so a backend swap behind the
        # same upstream URL needs no proxy restart. A failed probe keeps the last
        # known id instead of failing requests.
        now = time.monotonic()
        value = backend_model_state['value']
        if value is not None and now - backend_model_state['checked'] < model_refresh_s:
            return value
        async with backend_model_lock:
            value = backend_model_state['value']
            now = time.monotonic()
            if value is not None and now - backend_model_state['checked'] < model_refresh_s:
                return value
            try:
                fresh = await discover_backend_model(session, args.upstream)
            except Exception:
                backend_model_state['checked'] = time.monotonic()
                if value is not None:
                    return value
                raise
            if fresh != value:
                print(f"[cb-model-proxy] backend model: {value!r} -> {fresh!r}", flush=True)
            backend_model_state['value'] = fresh
            backend_model_state['checked'] = time.monotonic()
            return fresh

    async def close_session(_):
        await session.close()
        await asyncio.to_thread(writer.close)
    app.on_cleanup.append(close_session)

    async def health(_):
        try:
            backend_model = await get_backend_model()
        except Exception as exc:
            return web.json_response({'ok': False, 'upstream': args.upstream,
                'client_model': args.client_model, 'backend_model': None,
                'error_type': type(exc).__name__, 'telemetry': writer.health()}, status=503)
        return web.json_response({'ok': True, 'upstream': args.upstream,
            'client_model': args.client_model, 'backend_model': backend_model,
            'active_requests': app['active_requests'], 'telemetry': writer.health()})

    async def proxy(request):
        client_trace = request.headers.get('X-Flight-Trace-Id')
        capture_key = uuid.uuid4().hex
        trace_id = client_trace or capture_key
        started_ns = time.monotonic_ns()
        body = await request.read()
        admitted = True
        app['active_requests'] += 1
        status, content_type = None, ''
        first_byte_ns = None
        client_disconnected = False
        anomalies = []
        successful_bytes = attempted_bytes = 0
        observed_chunks = 0
        downstream = None
        backend_model = None
        request_recorded = False

        def record(kind, **kwargs):
            nonlocal admitted
            accepted = writer.submit(capture_key, kind, trace_id=trace_id, **kwargs)
            admitted = admitted and accepted

        async def deliver(data):
            nonlocal attempted_bytes, successful_bytes, client_disconnected
            if not data or client_disconnected:
                return
            attempted_bytes += len(data)
            before = time.monotonic_ns()
            try:
                await downstream.write(data)
                successful_bytes += len(data)
                record('write', bytes=len(data), write_start_ns=before,
                       write_end_ns=time.monotonic_ns(), outcome='transport_write_returned')
            except (ConnectionResetError, RuntimeError):
                client_disconnected = True
                record('write', bytes=len(data), write_start_ns=before,
                       write_end_ns=time.monotonic_ns(), outcome='failed')

        try:
            backend_model = await get_backend_model()
            upstream_body, client_model = rewrite_model(body, backend_model)
            record('request', payload=body, other=upstream_body, method=request.method,
                   path_qs=request.path_qs, peer=request.remote, headers=safe_headers(request.headers),
                   client_trace_id=client_trace, client_model=client_model, backend_model=backend_model,
                   started_ns=started_ns, ts=utc_now())
            request_recorded = True
            headers = forward_headers(request.headers)
            headers['X-Flight-Trace-Id'] = trace_id
            headers['Accept-Encoding'] = 'identity'
            record('forwarded_headers', headers=safe_headers(headers))
            upstream = None
            for attempt in range(2):
                try:
                    upstream = await session.request(request.method, args.upstream.rstrip('/') + request.path_qs,
                        headers=headers, data=upstream_body, allow_redirects=False)
                    break
                except ClientOSError as exc:
                    if attempt > 0 or exc.errno != errno.EPIPE:
                        raise
                    record('upstream_retry', attempt=attempt + 1, error_type=type(exc).__name__)
            async with upstream:
                status = upstream.status
                content_type = upstream.headers.get('Content-Type', '')
                is_sse = 'text/event-stream' in content_type
                response_headers = {k:v for k,v in upstream.headers.items()
                    if k.lower() not in HOP_HEADERS and k.lower() != 'content-encoding'}
                response_headers['X-Flight-Trace-Id'] = trace_id
                downstream = web.StreamResponse(status=status, reason=upstream.reason, headers=response_headers)
                await downstream.prepare(request)
                record('upstream_headers', status=status, headers=safe_headers(upstream.headers))
                normalizer = ResponsesIdentityNormalizer(args.client_model)
                buffered_json = bytearray()
                async for chunk in upstream.content.iter_chunked(64 * 1024):
                    observed_chunks += 1
                    if first_byte_ns is None:
                        first_byte_ns = time.monotonic_ns()
                    if is_sse:
                        delivered = normalizer.feed(chunk)
                    else:
                        buffered_json.extend(chunk)
                        delivered = b''
                    record('chunk', payload=chunk, other=delivered,
                           chunk_index=observed_chunks, content_type=content_type)
                    await deliver(delivered)
                    if client_disconnected:
                        break
                tail = normalizer.finish() if is_sse else rewrite_json_response(bytes(buffered_json),
                    args.client_model, models_route=request.path == '/v1/models')
                if tail and not client_disconnected:
                    record('chunk', payload=b'', other=tail, chunk_index=observed_chunks + 1, content_type=content_type)
                    await deliver(tail)
                if not client_disconnected:
                    try:
                        await downstream.write_eof()
                    except (ConnectionResetError, RuntimeError):
                        client_disconnected = True
                if client_disconnected:
                    anomalies.append('client_disconnected')
                if status >= 400:
                    anomalies.append(f'http_{status}')
                return downstream
        except asyncio.CancelledError:
            anomalies.append('request_cancelled')
            raise
        except Exception as exc:
            anomalies.append('proxy_error')
            record('proxy_error', error_type=type(exc).__name__, error=str(exc))
            if downstream is not None:
                # A second HTTP status cannot be sent after streaming headers.
                # Preserve the captured prefix and close the failed transport.
                downstream.force_close()
                if request.transport is not None:
                    request.transport.close()
                return downstream
            raise web.HTTPBadGateway(text='upstream request failed', headers={'X-Flight-Trace-Id': trace_id})
        finally:
            if not request_recorded:
                record('request', payload=body, other=None, method=request.method,
                       path_qs=request.path_qs, peer=request.remote, headers=safe_headers(request.headers),
                       started_ns=started_ns, ts=utc_now(), forwarded=False)
            app['active_requests'] -= 1
            record('finish', status=status, content_type=content_type, capture_admitted=admitted,
                   anomalies=anomalies, client_disconnected=client_disconnected,
                   attempted_downstream_bytes=attempted_bytes, successful_write_bytes=successful_bytes,
                   observed_chunks=observed_chunks, started_ns=started_ns,
                   elapsed_ms=(time.monotonic_ns()-started_ns)/1e6,
                   ttfb_ms=None if first_byte_ns is None else (first_byte_ns-started_ns)/1e6,
                   ts=utc_now())

    app.router.add_get('/recorder/health', health)
    app.router.add_route('*', '/{tail:.*}', proxy)
    return app


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.add_argument("--upstream", required=True)
    parser.add_argument("--listen", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--data-dir", default="./data")
    parser.add_argument("--capture-limit", type=int, default=64 * 1024 * 1024)
    parser.add_argument("--max-request-bytes", type=int, default=128 * 1024 * 1024)
    parser.add_argument("--connect-timeout", type=float, default=30)
    parser.add_argument("--max-connections", type=int, default=16)
    parser.add_argument("--upstream-keepalive", type=float, default=4.0)
    parser.add_argument("--client-model", default="local-model")
    parser.add_argument("--model-refresh-seconds", type=float, default=300.0,
                        help="How often to re-check the upstream model id (0 = every request)")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    web.run_app(create_app(args), host=args.listen, port=args.port, access_log=None)


if __name__ == "__main__":
    main()
