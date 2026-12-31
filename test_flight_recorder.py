#!/usr/bin/env python3
from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import subprocess
import sys
import tarfile
import tempfile
import time
from pathlib import Path

from aiohttp import ClientSession, web

from flight_recorder import create_app


async def bind(app: web.Application) -> tuple[web.AppRunner, int]:
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    sockets = site._server.sockets  # type: ignore[union-attr]
    return runner, sockets[0].getsockname()[1]


async def main() -> None:
    received_authorization = False
    backend_id = {"id": "mock"}
    seen_model = {}

    async def upstream(request: web.Request) -> web.StreamResponse:
        nonlocal received_authorization
        received_authorization = request.headers.get("Authorization") == "Bearer test-secret"
        if request.path == "/v1/models":
            return web.json_response({
                "object": "list",
                "data": [{
                    "id": backend_id["id"], "root": backend_id["id"], "parent": None, "object": "model",
                }],
            })
        body = await request.json()
        seen_model["model"] = body.get("model")
        if request.path == "/v1/responses" and body.get("stream"):
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(request)
            chunks = [
                b'data: {"type":"response.created","response":{"id":"resp-test","model":"mock","output":[]}}\n\n',
                b'data: {"type":"response.output_item.done","output_index":0,"item":{"id":"msg-test","type":"message"}}\n\n',
                b'data: {"type":"response.completed","response":{"id":"resp-test","model":"mock","status":"completed","output":[]}}\n\n',
                b"data: [DONE]\n\n",
            ]
            for chunk in chunks:
                await response.write(chunk)
            await response.write_eof()
            return response
        if body.get("stream"):
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(request)
            chunks = [
                b'data: {"id":"chatcmpl-test","model":"mock","choices":[{"delta":{"reasoning":"think"}}]}\n\n',
                b'data: {"id":"chatcmpl-test","model":"mock","choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{}"}}]}}]}\n\n',
                b'data: {"id":"chatcmpl-test","model":"mock","choices":[{"delta":{"content":"ok"},"finish_reason":"tool_calls"}]}\n\n',
                b"data: [DONE]\n\n",
            ]
            for chunk in chunks:
                await response.write(chunk)
                await asyncio.sleep(0.01)
            await response.write_eof()
            return response
        return web.json_response({
            "id": "chatcmpl-json", "model": "mock", "object": "chat.completion",
            "choices": [{"message": {"content": "ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 3, "completion_tokens": 1},
        })

    upstream_app = web.Application()
    upstream_app.router.add_route("*", "/{tail:.*}", upstream)
    upstream_runner, upstream_port = await bind(upstream_app)

    with tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
        args = argparse.Namespace(
            upstream=f"http://127.0.0.1:{upstream_port}", data_dir=temp,
            capture_limit=1024 * 1024, max_connections=4, connect_timeout=5,
            upstream_keepalive=4.0, client_model="test-public",
            max_request_bytes=1024 * 1024, listen="127.0.0.1", port=0,
            model_refresh_seconds=0.05,
        )
        proxy_runner, proxy_port = await bind(await create_app(args))
        try:
            headers = {"Authorization": "Bearer test-secret", "Content-Type": "application/json"}
            async with ClientSession() as client:
                async with client.get(
                    f"http://127.0.0.1:{proxy_port}/v1/models", headers=headers,
                ) as response:
                    assert response.status == 200
                    raw_models = await response.read()
                    models = json.loads(raw_models)
                    assert models["data"][0]["id"] == "test-public"
                    assert models["data"][0]["root"] == "test-public"
                    assert b'"mock"' not in raw_models
                async with client.post(
                    f"http://127.0.0.1:{proxy_port}/v1/chat/completions",
                    headers=headers, json={"model": "mock", "messages": [], "stream": False},
                ) as response:
                    assert response.status == 200
                    raw_json = await response.read()
                    completion = json.loads(raw_json)
                    assert completion["id"] == "chatcmpl-json"
                    assert completion["model"] == "test-public"
                    assert b'"mock"' not in raw_json
                    assert response.headers["X-Flight-Trace-Id"]
                async with client.post(
                    f"http://127.0.0.1:{proxy_port}/v1/chat/completions",
                    headers=headers, json={"model": "mock", "messages": [], "stream": True},
                ) as response:
                    streamed = await response.read()
                    assert streamed.endswith(b"data: [DONE]\n\n")
                    assert b'"tool_calls"' in streamed
                    assert b'"model":"test-public"' in streamed
                    assert b'"model":"mock"' not in streamed
                async with client.post(
                    f"http://127.0.0.1:{proxy_port}/v1/responses",
                    headers=headers, json={"model": "mock", "input": "test", "stream": True},
                ) as response:
                    responses_stream = await response.read()
                    assert b'"model":"test-public"' in responses_stream
                    assert b'"model":"mock"' not in responses_stream
                    terminal = next(
                        json.loads(line[5:]) for line in responses_stream.splitlines()
                        if line.startswith(b"data:") and b'"response.completed"' in line
                    )
                    assert terminal["response"]["output"] == [
                        {"id": "msg-test", "type": "message"},
                    ]
            assert received_authorization
            event_file = next(Path(temp).glob("events-*.jsonl"))
            deadline = time.monotonic() + 5
            events = []
            while time.monotonic() < deadline:
                events = [json.loads(line) for line in event_file.read_text().splitlines()]
                if len(events) >= 8:
                    break
                await asyncio.sleep(0.02)
            assert len(events) == 8
            assert all(e.get("headers", {}).get("Authorization") != "Bearer test-secret" for e in events)
            ends = [e for e in events if e["event"] == "request_end"]
            stream_end = next(e for e in ends if e["response_summary"].get("sse_events"))
            summary = stream_end["response_summary"]
            assert summary["sse_done"] is True
            assert summary["reasoning_chars"] == 5
            assert summary["content_chars"] == 2
            assert summary["tool_fragments"] == 1
            assert summary["tool_calls"][0]["arguments_json_valid"] is True
            assert summary["tool_calls"][0]["argument_chars"] == 2
            assert summary["finish_reasons"] == ["tool_calls"]
            for event in ends:
                capture = Path(event["capture"]["path"])
                assert capture.stat().st_mode & 0o777 == 0o600
                assert gzip.open(capture, "rb").read()
            bundle = Path(temp) / "bundle.tar.gz"
            trace_id = stream_end["trace_id"]
            subprocess.run([
                sys.executable, str(Path(__file__).with_name("anomaly_bundle.py")),
                "--root", temp, "--trace-id", trace_id, "--output", str(bundle),
            ], check=True, capture_output=True, text=True)
            assert bundle.stat().st_mode & 0o777 == 0o600
            with tarfile.open(bundle, "r:gz") as archive:
                names = archive.getnames()
                assert any(name.endswith("manifest.json") for name in names)
                assert any("captures/" in name for name in names)

            # backend model change behind the same upstream needs no restart
            backend_id["id"] = "mock2"
            await asyncio.sleep(0.1)
            async with ClientSession() as client:
                async with client.post(
                    f"http://127.0.0.1:{proxy_port}/v1/chat/completions",
                    headers=headers, json={"model": "mock", "messages": [], "stream": False},
                ) as response:
                    assert response.status == 200
            assert seen_model.get("model") == "mock2"

            # quota accounting must reconcile with disk: retention (another process) deletes
            # files, and a pure in-memory counter would otherwise wedge capture silently.
            from bounded_capture import BoundedCapture
            from flight_recorder import StreamSummary
            with tempfile.TemporaryDirectory(dir=Path.cwd()) as qdir:
                writer = BoundedCapture(qdir, StreamSummary, 1 << 20, 2,
                                        quota=1 << 20, queue_bytes=1 << 20)
                target = Path(qdir) / "journal" / "x.jsonl.gz"
                assert writer._append(target, b"a" * 100)
                writer.used = writer.quota          # pretend the counter hit the cap
                target.unlink()                     # ...but the file is gone from disk
                assert writer._append(target, b"a" * 100)
                writer.close()
            print("flight recorder mock tests: PASS")
        finally:
            await proxy_runner.cleanup()
            await upstream_runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
