# Model Proxy

This service has two purposes:
- If you are using an agent harness or other app that calls a locally hosted llm model, this will hide the model from the agent so you can swap them out without having to change the settings on the agent. So if you're like me and constantly swapping models, you don't have to manage those changes in your config files.
- It captures telemetry to get better performance numbers and triage any issues you may have with your local inference.

We've also included an agent skill so your agent can manage this for you. (Obviously you can't have the agent that uses this model reset its own connection...)

## Functions and access

| Function | What it does | How to access it |
|---|---|---|
| Model alias | Clients see one fixed model name. The proxy rewrites ids to the backend model on requests and back to the alias on responses (JSON, SSE, `/v1/models`, OpenAI Responses). | Point the client at `http://<host>:<port>/v1` with `--client-model` as the model name. |
| Backend switching | Named backends, switch at runtime, no restart. The upstream model id is re-checked every `--model-refresh-seconds` (default 300). | `--backend NAME=URL`, `--active-backend`, `--config FILE`; `GET /recorder/backends`; `POST /recorder/backend`. |
| Cloud endpoints | Explicit upstream model id (no `/v1/models` discovery) and an API key read from an environment variable. | Backend object with `url`, `model`, `api_key_env`, `api_key_header`; or `--backend-model`, `--api-key-env`, `--api-key-header`. |
| Live metrics | Counters, status codes, anomaly totals, latency percentiles (last 2048 samples), token totals and tokens per second, inflight count. | `GET /recorder/metrics`. |
| Request ring | Last 512 finished requests with timing, usage, anomalies and trace id. Filters: `limit`, `since`, `status`, `path`, `trace_id`. | `GET /recorder/requests`. |
| Health | Active backend, backend model and advertised capabilities, capture flag, inflight requests, writer queue and quota health. | `GET /recorder/health`. |
| Capture | Exact request and response bytes in per-trace gzip journals with SHA-256 digests and boundary checks. Daily event log has timing and summaries. | Files under `--data-dir`: `events-YYYYMMDD.jsonl`, `journal/YYYYMMDD/<hash>.jsonl.gz`, `*.pin`. |
| Trace lookup | One request summary plus the resolved journal path. | `GET /recorder/trace/{id}`. |
| Evidence bundle | One trace packed with nearby node samples, selected journalctl and docker logs. | `cb-anomaly-bundle --root DIR --trace-id ID --output FILE.tar.gz`. |
| Capture modes | Full capture (default) or metadata and metrics only, with no files written. | `--no-capture` (alias `--metadata-only`). |
| Retention | Age and size pruning of the data directory. Pinned traces survive. The writer enforces its own 20 GiB quota. | `cb-retention --root DIR --days 3 --max-gib 20`; systemd timer template in `systemd/`. |
| Node sampler | Memory, swap, PSI, load, `nvidia-smi`, `vmstat`, container state and selected runner metrics as JSONL. Linux only. | `cb-node-sampler --output node.jsonl --interval 1`. |

## How the main pieces work

**Model alias and backend switching.** The proxy reads the backend model id from `/v1/models` (exactly one model required) and rewrites ids in both directions: request body to the backend id, responses (JSON, SSE chunks, `/v1/models` listing) back to the alias. For the OpenAI Responses API it rebuilds the final `response.completed` output from the streamed items. Tool calls and streamed bytes pass through unchanged. Discovery records any capability fields the backend advertises (`context_length`, `max_model_len`, `capabilities`, and similar) in health, and logs a warning when they change. Backends can be defined in a JSON config file with `backends` as URL strings or objects, then switched with `POST /recorder/backend`. HTTPS upstreams work in the default build.

**Cloud endpoints.** Give a backend an explicit model id and the proxy skips `/v1/models` discovery, since cloud APIs either block it or return many models. The API key comes from an environment variable named by `api_key_env`; the proxy injects `Authorization: Bearer <key>` (or the raw key under a custom header such as `api-key` or `x-api-key`) on discovery and request calls, replaces any client Authorization header for that upstream, and redacts the header in records. Use the provider base URL without `/v1`; the client path is forwarded as sent. Scope is OpenAI-compatible APIs; provider-native APIs are not translated.

**Telemetry.** Each finished request is summarised: time to first byte, total time, first-answer, first-reasoning and first-tool latencies, finish reasons, token usage, content and reasoning sizes, SSE completion, observed and saved bytes, tool-call fragments, and anomalies. `GET /recorder/metrics` serves live aggregates; `GET /recorder/requests` serves the recent ring. Both are updated when the recorder finishes a request, a few milliseconds after the response completes.

**Capture and triage.** Request and response bytes go into gzip member journals with SHA-256 digests and boundary checks. Anomaly labels: `http_<status>`, `client_disconnected`, `missing_sse_terminal`, `response_failed`/`response_incomplete`/`response_cancelled`, `proxy_error`, Unicode replacement, raw tool markup, `tool_identity_mismatch`, `tool_arguments_representation_mismatch`, malformed tool arguments, `empty_completed_message`, `reasoning_marker_only_answer`, `slow_request`, `slow_ttfb`, `finish_reason_length`, `missing_usage`, `capture_truncated`, `upstream_retry`, `sse_error`. Traces with anomalies get a `.pin` file and survive retention. `--slow-request-ms` and `--slow-ttfb-ms` set the latency thresholds. `X-Flight-Trace-Id` links client logs to proxy records; the proxy sets it on responses and forwards it upstream.

## Platforms and CPU types

| OS | x86_64 (amd64) | arm64 (aarch64) | Notes |
|---|---|---|---|
| Linux | native binary, systemd units | native binary, systemd units | Primary target. All tools work, including `cb-node-sampler`. Release assets are built on Ubuntu 24.04 (glibc 2.39). |
| macOS | build from source | build from source | Proxy, capture, retention and bundle compile and run. Run directly or under a launchd job; no systemd units. `cb-node-sampler` is Linux only. Needs Xcode command line tools for the TLS backend. |
| Windows | build from source | not tested | Proxy and tools compile (MSVC or MinGW toolchain with a C compiler for the TLS backend). Shutdown is Ctrl-C only. `cb-node-sampler` is Linux only. |
| Docker | `linux/amd64` image | `linux/arm64` image | Runs on any Docker host: native Linux, or Docker Desktop on macOS and Windows. Container runs the Linux build. |

Release assets provide Linux tarballs for x86_64 and arm64. On other platforms, build with the toolchain of that OS. `cargo check --no-default-features` is the quick portability check; TLS comes from rustls and ring, which build natively on macOS and Windows.

## Limits

- One active upstream at a time. Backends can be named and switched, but there is no load balancing or automatic failover.
- The backend must be OpenAI-compatible and match the traits the alias cannot fake: context size, tool calling, vision, reasoning fields. Capability logging is passive: it records what `/v1/models` advertises.
- Local diagnostic tool, not a public gateway. Exact bodies are captured unless `--no-capture` is set, and they contain prompts and tool output. Keep the data directory on trusted networks. Admin routes have no authentication, like the proxy itself.

## Build

Needs Rust 1.85+ and a C compiler for the TLS backend.

```bash
cargo build --release
```

Outputs in `target/release/`: `cb-model-proxy`, `cb-node-sampler`, `cb-retention`, `cb-anomaly-bundle`. For an HTTP-only build without rustls (2.0 MB instead of 3.5 MB):

```bash
cargo build --release --no-default-features
```

## Quick start

```bash
./target/release/cb-model-proxy \
  --upstream http://127.0.0.1:8320 \
  --listen 127.0.0.1 --port 8000 \
  --client-model my-model \
  --data-dir ./data
```

Point the agent harness at `http://<listen>:<port>/v1` with model `my-model`. Restart only to change flags; backend switching and backend model changes are live.

## Run in Docker

```bash
docker build -t cb-model-proxy:0.3.0 .
docker run --rm -p 127.0.0.1:8000:8000 -v proxy-data:/data cb-model-proxy:0.3.0 \
  --upstream http://host.docker.internal:8320 --client-model my-model
```

On Linux hosts add `--add-host=host.docker.internal:host-gateway` (or use `--network host` with `--listen 127.0.0.1`). `docker-compose.yml` has the same setup with a named data volume. The image listens on `0.0.0.0:8000` inside the container; publish it on `127.0.0.1` only. Multi-arch build: `docker buildx build --platform linux/amd64,linux/arm64 -t cb-model-proxy:0.3.0 .`. The container runs Linux under Docker Desktop on macOS and Windows. `cb-node-sampler` in the container samples the VM or container, not the host; run it on the host for host metrics.

## Configuration

| Flag | Default | Purpose |
|---|---|---|
| `--upstream` | (required without `--backend`) | URL of the `default` backend |
| `--backend NAME=URL` | none | Define a named backend (repeatable) |
| `--backend-model NAME` | discovery | Explicit upstream model id; skips `/v1/models` (use for cloud APIs) |
| `--api-key-env VAR` | none | Inject the key from env var `VAR` into the upstream auth header |
| `--api-key-header NAME` | `authorization` | Header used for the injected key (`authorization` sends `Bearer <key>`) |
| `--active-backend NAME` | `default`, or the only backend | Backend selected at startup |
| `--config FILE` | none | JSON config file; CLI flags override it |
| `--listen` / `--port` | `127.0.0.1` / `8000` | Proxy bind address |
| `--client-model` | `local-model` | Public model identity shown to clients |
| `--data-dir` | `./data` | Capture output directory |
| `--capture-limit` | 64 MiB | Max bytes saved per request/response body per side |
| `--max-request-bytes` | 128 MiB | Max accepted request body |
| `--max-connections` | 16 | Upstream connection pool size |
| `--connect-timeout` | 30 | Upstream connect timeout in seconds |
| `--upstream-keepalive` | 4 | Pooled upstream idle timeout in seconds |
| `--model-refresh-seconds` | 300 | Re-check the upstream model id at most this often (0 = every request) |
| `--no-capture` | off | Metadata and metrics only; no journals or events written |
| `--slow-request-ms` | 0 | Flag `slow_request` when total time exceeds this (0 = off) |
| `--slow-ttfb-ms` | 0 | Flag `slow_ttfb` when time to first byte exceeds this (0 = off) |

Example JSON config passed with `--config /etc/cb-model-proxy.json`:

```json
{
  "listen": "127.0.0.1",
  "port": 8000,
  "client_model": "my-model",
  "data_dir": "/var/lib/cb-model-proxy/data",
  "backends": {
    "main": "http://127.0.0.1:8320",
    "alt": "https://gpu-host.example:8443",
    "cloud": {
      "url": "https://api.example.com",
      "model": "provider-model-id",
      "api_key_env": "PROVIDER_API_KEY"
    }
  },
  "active_backend": "main",
  "model_refresh_seconds": 300,
  "capture_bodies": true,
  "slow_request_ms": 0,
  "slow_ttfb_ms": 0
}
```

Backend entries are either a URL string or an object with `url`, plus optional `model`, `api_key_env` and `api_key_header`. Other file keys: `upstream`, `capture_limit`, `max_request_bytes`, `connect_timeout`, `max_connections`, `upstream_keepalive`, `no_capture`, `active_backend`, `backend_model`, `api_key_env`, `api_key_header`.

The systemd proxy unit uses `UPSTREAM`, `LISTEN`, `PORT`, `CLIENT_MODEL`, `DATA_DIR` variables. The sampler and retention units use the paths under `/opt/cb-model-proxy/`.

## HTTP surface

- All paths outside `/recorder/` are proxied to the active upstream after identity rewriting: chat completions, completions, embeddings, the Responses API, `/v1/models` and unknown paths.
- `GET /recorder/health`
- `GET /recorder/metrics`
- `GET /recorder/requests`
- `GET /recorder/trace/{id}`
- `GET /recorder/backends`
- `POST /recorder/backend` with `{"name":"alt"}` or `{"name":"alt","url":"https://..."}`
- Unknown paths under `/recorder/` return 404 JSON.

## Capture layout

Under `--data-dir`:

- `events-YYYYMMDD.jsonl`: one JSON line per request start and end with timing, anomalies, summaries and capture path.
- `journal/YYYYMMDD/<sha256(capture_id)>.jsonl.gz`: gzip members with the full record stream: request and forwarded headers (auth redacted), exact bodies, response chunks, writer health.
- `*.pin`: small markers for traces with anomalies, protected from retention.
- Optional `node-YYYYMMDD.jsonl` from the sampler.

With `--no-capture` none of these files are written and `capture_complete` stays false; metrics and summaries still work.

## Retention, quota, privacy

- Retention removes files older than `--days` and then removes oldest unprotected files until the directory is under `--max-gib`. Traces with anomaly pins and their journals survive pruning. Default: 3 days, 20 GiB.
- The writer enforces a 20 GiB quota and reconciles its counter with disk usage before refusing a write.
- Authorization, API key, cookie and token headers are redacted from event logs. The configured upstream auth header is also redacted. Exact bodies contain prompts and tool output; treat the data directory as sensitive. Files are 0600 inside 0700 directories.

## Agent skill

`skills/cb-model-proxy/SKILL.md` covers the common jobs: run, switch backends, check health and metrics, read captures, and triage a trace. Copy it into your agent skills folder, or point the agent at the file.

## Version

Current release: **0.3.0** (see `CHANGELOG.md`). `--version` prints it.

## Development

```bash
cargo test --release
```

The tests cover identity rewriting, the Responses normalizer, stream summaries, capture, config parsing, backends and metrics. `legacy/` holds the original Python 0.1 implementation (see `legacy/README.md`).

## License

MIT. See `LICENSE`.
