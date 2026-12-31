---
name: cb-model-proxy
description: Run, configure, and use CB Model Proxy (model flight recorder): a stable OpenAI-compatible facade over one upstream model with request/response telemetry and local capture for triage.
---

# CB Model Proxy

A local proxy that keeps an agent harness pointed at one stable model name while
you swap inference backends underneath, recording per-request telemetry and
exact captures for triage.

## When to use

- Swap runners/models without touching harness config (alias stays fixed).
- Measure latency/token telemetry per request.
- Investigate a bad response: anomalies, SSE integrity, captured bytes.

## Run

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python flight_recorder.py --upstream http://UPSTREAM:8320 \
  --listen 127.0.0.1 --port 8000 --client-model my-model --data-dir ./data
```

Point the agent at `http://HOST:8000/v1` with model `my-model`.

## Switch backends

Change `UPSTREAM` (env file) and restart the proxy service. The harness keeps
using `my-model`. Upstream must be OpenAI-compatible and expose exactly one
model via `/v1/models`; context size, tools, vision and reasoning fields must
match: the alias cannot fake those.

## Check health

`curl http://HOST:8000/recorder/health` (this endpoint is served by the proxy;
other unknown paths like `/health` are proxied upstream).
Look at `active_requests` and `telemetry`: `queue_bytes`, `dropped_jobs`,
`quota_drops`, `charged_bytes`, `worker_alive`.

## Read captures

Data dir layout: `events-YYYYMMDD.jsonl` (one line per request start/end:
ttfb_ms, elapsed_ms, usage, anomalies, capture path) and
`journal/YYYYMMDD/<sha256>.jsonl.gz` (full records; read with
`bounded_capture.read_records`). `*.pin` marks anomaly traces and is kept by
retention.

## Triage one trace

```bash
.venv/bin/python anomaly_bundle.py --root <data-root> --trace-id <id> --output bundle.tar.gz
```

## Ops notes

- Retention: `retention.py --root <data-root> --days 3 --max-gib 20`; anomaly
  pins and their journals survive. The writer has its own quota and reconciles
  it against disk before refusing writes.
- If captures stop but the proxy still serves: check last `request_end`'s
  `writer_health.charged_bytes` vs `quota_bytes`; restarting the proxy resets
  the accounting.
- Exact bodies are captured (prompts, tool output), so treat the data dir
  as sensitive; files are 0600 under 0700 dirs.
- Tests: `.venv/bin/python test_flight_recorder.py`.
