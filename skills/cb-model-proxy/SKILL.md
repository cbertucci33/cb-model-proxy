---
name: cb-model-proxy
description: Run, configure, and use CB Model Proxy: a stable OpenAI-compatible facade over local inference backends with live metrics, per-request telemetry, and local capture for triage.
---

# CB Model Proxy

A local proxy that keeps an agent harness pointed at one stable model name while you switch inference backends underneath. It records per-request telemetry and exact captures for triage.

## When to use

- Swap runners or models without touching harness config (alias stays fixed).
- Measure latency, tokens and anomalies through `/recorder/metrics`.
- Investigate a bad response through trace lookup, journals and bundles.

## Run

```bash
cargo build --release
./target/release/cb-model-proxy --upstream http://UPSTREAM:8320 \\
  --listen 127.0.0.1 --port 8000 --client-model my-model --data-dir ./data
```

Point the agent at `http://HOST:8000/v1` with model `my-model`. Add `--no-capture` for metrics without stored bodies.

## Switch backends

Named backends come from `--backend NAME=URL` flags or a `--config file.json` with a `backends` map. Switch at runtime:

```bash
curl -X POST http://HOST:8000/recorder/backend -d '{"name":"alt"}'
curl -X POST http://HOST:8000/recorder/backend -d '{"name":"alt","url":"http://new-host:8320"}'
curl http://HOST:8000/recorder/backends
```

The harness keeps using `my-model`. Each backend must expose exactly one model on `/v1/models`; context size, tools, vision and reasoning fields cannot be faked by the alias. Health shows the advertised capabilities.

Cloud endpoint: define a backend object with `url`, `model` (skips `/v1/models` discovery) and `api_key_env` (env var holding the key). Optional `api_key_header` defaults to `authorization` (Bearer format); use `api-key` or `x-api-key` for providers that want the raw key in that header. Single-backend flags: `--backend-model`, `--api-key-env`, `--api-key-header`.

## Check health and metrics

```bash
curl http://HOST:8000/recorder/health
curl http://HOST:8000/recorder/metrics
curl 'http://HOST:8000/recorder/requests?limit=20&since=2027-01-01T00:00:00Z'
curl http://HOST:8000/recorder/trace/TRACE_ID
```

Health shows active backend, upstream model, capabilities, inflight requests and writer health (`queue_bytes`, `dropped_jobs`, `quota_drops`, `charged_bytes`, `worker_alive`). Metrics adds counts, status codes, anomaly totals, latency percentiles and tokens/s.

## Read captures

Data dir layout: `events-YYYYMMDD.jsonl` (request start/end with timing, anomalies, summaries, capture path) and `journal/YYYYMMDD/<hash>.jsonl.gz` (gzip records with request and response bodies). `*.pin` marks anomaly traces and is kept by retention. With `--no-capture` no files are written.

## Triage one trace

```bash
./target/release/cb-anomaly-bundle --root <data-root> --trace-id <id> --output bundle.tar.gz
```

## Ops notes

- Retention: `cb-retention --root <data-root> --days 3 --max-gib 20`; anomaly pins and their journals survive. The writer has its own quota and reconciles against disk before refusing writes.
- If captures stop while the proxy keeps serving: check `writer_health.charged_bytes` vs `quota_bytes` and `last_error` in health or the last `request_end` event.
- `--slow-request-ms` and `--slow-ttfb-ms` add `slow_request` and `slow_ttfb` anomaly labels.
- Exact bodies are captured by default (prompts, tool output); treat the data dir as sensitive. Files are 0600 under 0700 dirs.
- Docker: `docker build -t cb-model-proxy:0.3.0 .` then run with `-v data:/data -p 127.0.0.1:8000:8000` and pass proxy flags as the command.
- Platforms: Linux, macOS and Windows for the proxy and tools; `cb-node-sampler` is Linux-only. Tests: `cargo test --release`. Legacy Python version: `legacy/`.
