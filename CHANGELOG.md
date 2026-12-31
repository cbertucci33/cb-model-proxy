# Changelog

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
