# Changelog

## 0.3.0 (2027-01-01)

Foundation release. Adds the feature set built on top of the Rust rewrite.

- Typed event bus between the proxy core and the recorder; metrics, capture and API modules split out.
- Live metrics API: GET /recorder/metrics (counts, status codes, anomalies, latency percentiles, tokens, tokens/s, inflight) and GET /recorder/requests (512-entry ring with limit, since, status, path, trace_id filters).
- GET /recorder/trace/{id} returns the request summary and resolved capture path.
- --no-capture / --metadata-only mode: metrics and summaries stay active, nothing is written to disk.
- Named backends (--backend NAME=URL, --active-backend, JSON --config file), runtime switch and upsert through GET /recorder/backends and POST /recorder/backend.
- Capability snapshot from /v1/models in health, with a warning log when capabilities change.
- HTTPS upstream support via rustls in the default feature set; --no-default-features builds HTTP-only.
- Anomaly rules added: slow_request, slow_ttfb (--slow-request-ms, --slow-ttfb-ms), finish_reason_length, missing_usage, capture_truncated, upstream_retry.
- Graceful SIGTERM/SIGINT drain and recorder flush.
- Unknown paths under /recorder/ return 404 JSON instead of being proxied.
- Finish records add method and path_qs fields; journal and event format remains v1 compatible.
- Cloud endpoint support: per-backend explicit model id (skips /v1/models discovery), API key injected from an environment variable into Authorization: Bearer or a custom header, backend config entries as URL strings or objects. Keys are redacted from captured headers.
- Python v0.1.0 sources moved to legacy.

## 0.2.0 (2027-01-01)

Rust rewrite of the Python v0.1.0 proxy with behavior and format parity.

- Rust crate with four binaries: cb-model-proxy, cb-retention, cb-node-sampler, cb-anomaly-bundle.
- Same proxy behavior: model alias rewrite, backend model refresh, SSE and Responses identity rebuild, bounded gzip journals, pins, retention, bundle, quota reconciliation.
- Roughly 3x lower per-request latency overhead and 7 to 11 MB RSS in local benchmarks.
- Unit and black-box parity suites; synthetic edge-case, fault injection and soak tests run before cutover.

## 0.1.0 (2026-12-31)

Initial release.

- OpenAI-compatible proxy over a single upstream: stable client model alias,
  model-ID rewriting both ways (request/response JSON, SSE, Responses API,
  /v1/models).
- Per-request telemetry in daily events files: TTFB, elapsed, first-answer /
  first-reasoning / first-tool latencies, usage, finish reasons, SSE
  completion, anomalies.
- Gzip per-trace journal capture with SHA-256 integrity, anomaly pins, retention
  (3 days / 20 GiB) and anomaly bundles.
- Optional node sampler (memory/swap/PSI/load/nvidia-smi/vmstat).
- Quota accounting reconciles against on-disk usage before refusing writes.
- Backend model id auto re-discovery (--model-refresh-seconds, default 300 s):
  switching the model behind the same upstream needs no proxy restart.
- systemd unit templates and an agent skill.
