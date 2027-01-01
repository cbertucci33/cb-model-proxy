# Legacy Python proxy (v0.1.0)

This directory is the original Python implementation of the model proxy, released as v0.1.0. It is kept for reference only. Current development and releases use the Rust code at the repository root (v0.3.0).

## What is here

- `flight_recorder.py`: proxy, alias rewriting, SSE and Responses identity, /recorder/health.
- `bounded_capture.py`: bounded capture queue, gzip journals, quota accounting.
- `node_sampler.py`: node telemetry sampler.
- `retention.py`: retention and quota pruning.
- `anomaly_bundle.py`: per-trace evidence bundle.
- `test_flight_recorder.py`: mock test suite for this version.
- `requirements.txt`: the single Python dependency (aiohttp).

Run it with Python 3 and aiohttp:

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python flight_recorder.py --upstream http://127.0.0.1:8320 --client-model my-model --data-dir ./data
```

## What the Rust version adds

| Area | Python v0.1.0 | Rust v0.3.0 |
|---|---|---|
| Runtime | Python 3 + aiohttp, 5 files | Four static binaries, no runtime dependency |
| Proxy overhead | ~675 us/req at conc 1, 40+ MB RSS | ~227 us/req, 7 to 11 MB RSS |
| Model alias and refresh | Fixed model id rewrite, refresh every 300 s | Same, plus capability snapshot and change warning |
| Backend switching | One upstream; URL change needs restart | Named backends from flags or JSON config; switch at runtime through POST /recorder/backend |
| HTTPS upstream | Supported by aiohttp | Supported in the default build (rustls); HTTP-only build available |
| Cloud endpoints | Client-supplied auth only; one discovered model required | Explicit backend model (skips discovery), API key injected from env into Authorization or custom header |
| Performance numbers | Read events JSONL and aggregate yourself | Live GET /recorder/metrics (counts, anomalies, latency percentiles, tokens/s) and GET /recorder/requests ring |
| Trace lookup | Search events files | GET /recorder/trace/{id} with capture path |
| Capture control | Always captures bodies and journals | --no-capture keeps metrics and summaries, writes no files |
| Anomaly labels | HTTP, disconnect, terminal, proxy error, unicode, tool mismatch, malformed tool args, empty message | Adds slow_request, slow_ttfb, finish_reason_length, missing_usage, capture_truncated, upstream_retry |
| Shutdown | Immediate on SIGTERM | Drains inflight requests and flushes the recorder queue on SIGTERM/SIGINT |
| Platforms | Linux (Python, /proc sampler, systemd) | Linux, macOS, Windows (proxy and tools); Docker image for any Docker host; sampler Linux-only |
| Code layout | One 735-line proxy file mixing all three functions | proxy, events, metrics, api, capture, summary modules; proxy core emits typed events |
| Journal and event format | v1 | Same v1 format; finish records add method and path_qs |
| Unknown /recorder paths | Proxied to the upstream | Return 404 JSON |

Both versions use the same data directory layout (`events-YYYYMMDD.jsonl`, `journal/YYYYMMDD/*.jsonl.gz`, `*.pin`), so existing captures and bundles remain readable.
