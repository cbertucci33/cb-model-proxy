# Model Proxy

This service has two purposes:
- If you are using an agent harness or other app that calls a locally hosted llm model, this will hide the model from the agent so you can swap them out without having to change the settings on the agent. So if you're like me and constantly swapping models, you don't have to manage those changes in your config files.
- It captures telemetry to get better performance numbers and triage any issues you may have with your local inference.

We've also included an agent skill so your agent can manage this for you. (Obviously you can't have the agent that uses this model reset its own connection...)

## What it does

**Model alias and backend swap.** Clients use one fixed model name. The proxy reads the backend model id from the upstream `/v1/models` (it must list exactly one model) and rewrites ids in both directions: request body to the backend id, responses (JSON, SSE chunks, `/v1/models` listing) back to your alias. For the OpenAI Responses API it rebuilds the final `response.completed` output from the streamed items. Everything else, including tool calls and streamed bytes, passes through unchanged.

Backends can be defined by name and switched at runtime through `POST /recorder/backend`, with no restart and no client change. The backend model id is re-checked every `--model-refresh-seconds` (default 300), so a model change behind the same URL also needs no restart. Discovery records the capability fields a backend advertises in `/v1/models` (`context_length`, `capabilities`, and similar) in health, and logs a warning when they change. HTTPS upstreams work in the default build.

OpenAI-compatible cloud endpoints work as backends too. Give the backend an explicit model id (`--backend-model` or the `model` key of a backend object); this skips `/v1/models` discovery, which cloud APIs either block or answer with many models. Use the provider base URL without `/v1` (for example `https://api.openai.com`), since the proxy forwards the client request path. Put the API key in an environment variable and name that variable with `--api-key-env`; the proxy injects `Authorization: Bearer <key>` (or the raw key under `--api-key-header`, for example `api-key` or `x-api-key`) on both discovery and request calls, and replaces any client Authorization header for that upstream. Secrets stay in the environment and are redacted from captured headers.

**Telemetry.** Every request is summarised: time to first byte, total time, first-answer, first-reasoning and first-tool latencies, finish reasons, token usage, content and reasoning sizes, SSE completion, observed and saved bytes, tool-call fragments, anomalies. `GET /recorder/metrics` serves live aggregates: request and error counts, status codes, anomaly totals, latency percentiles, token totals and tokens per second, inflight requests. `GET /recorder/requests` returns a recent request ring with filters. The optional node sampler records memory, swap, PSI, load, `nvidia-smi`, `vmstat`, container state and selected runner metrics.

**Triage.** Request and response bytes go into per-trace gzip journals with SHA-256 digests and boundary checks. Anomaly labels cover HTTP errors, client disconnects, missing SSE terminals, failed or cancelled responses, proxy errors, Unicode replacement, raw tool markup, tool-call identity and argument mismatches, malformed tool arguments, empty completed messages, latency thresholds, `finish_reason: length`, missing usage, capture truncation and upstream retries. Traces with anomalies are pinned against retention. `GET /recorder/trace/{id}` returns one request summary and its capture path. `cb-anomaly-bundle` packs a trace with nearby node samples and logs. `X-Flight-Trace-Id` links client logs to proxy records.

`--no-capture` (alias `--metadata-only`) computes metrics and summaries without writing bodies or journals.

## Limits

- One active upstream at a time. Backends can be named and switched, but there is no load balancing or automatic failover.
- The backend must be OpenAI-compatible and match the traits the alias cannot fake: context size, tool calling, vision, reasoning fields. Capability logging is passive: it records what `/v1/models` advertises. Provider-specific APIs that are not OpenAI-compatible (Anthropic messages, Gemini native) are not translated.
- Local diagnostic tool, not a public gateway. Exact bodies are captured unless `--no-capture` is set, and they contain prompts and tool output. Keep the data directory on trusted networks. Admin routes have no authentication, like the proxy itself.
- Platforms: Linux is the primary target (systemd units included). The proxy and tools build for macOS and Windows; on Windows it handles Ctrl-C only, and `cb-node-sampler` reads `/proc` so it is Linux-only. The container image runs on any Docker host.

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

On Linux hosts add `--add-host=host.docker.internal:host-gateway` (or use `--network host` with `--listen 127.0.0.1`). `docker-compose.yml` has the same setup with a named data volume. The image listens on `0.0.0.0:8000` inside the container; publish it on `127.0.0.1` only. Multi-arch build: `docker buildx build --platform linux/amd64,linux/arm64 -t cb-model-proxy:0.3.0 .`. The container runs Linux under Docker Desktop on macOS and Windows. `cb-node-sampler` in the container samples the VM/container, not the host; run it on the host for host metrics.

## Configuration

| Flag | Default | Purpose |
|---|---|---|
| `--upstream` | (required without `--backend`) | URL of the `default` backend |
| `--backend-model NAME` | discovery | Explicit upstream model id; skips `/v1/models` (use for cloud APIs) |
| `--api-key-env VAR` | none | Inject the key from env var `VAR` into the upstream auth header |
| `--api-key-header NAME` | `authorization` | Header used for the injected key (`authorization` sends `Bearer <key>`) |
| `--backend NAME=URL` | none | Define a named backend (repeatable) |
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

The systemd proxy unit still uses `UPSTREAM`, `LISTEN`, `PORT`, `CLIENT_MODEL`, `DATA_DIR` variables. The sampler and retention units use the paths under `/opt/cb-model-proxy/`.

## HTTP surface

- All paths outside `/recorder/` are proxied to the active upstream after identity rewriting. This covers chat completions, completions, embeddings, the Responses API, `/v1/models` and unknown paths.
- `GET /recorder/health`: version, active backend and backend list, upstream URL, backend model and capabilities, capture flag, active requests, writer health.
- `GET /recorder/metrics`: live aggregates and latency percentiles (last 2048 samples).
- `GET /recorder/requests`: recent ring (last 512); query `limit`, `since`, `status`, `path`, `trace_id`.
- `GET /recorder/trace/{id}`: one request summary plus `capture_path` when the journal exists.
- `GET /recorder/backends`: configured backends and the active one.
- `POST /recorder/backend`: `{"name":"alt"}` switches; `{"name":"alt","url":"https://..."}` adds or replaces and switches. Returns the new health view.
- Unknown paths under `/recorder/` return 404 JSON.

## Capture layout

Under `--data-dir`:

- `events-YYYYMMDD.jsonl`: one JSON line per request start and end with timing, anomalies, summaries and capture path.
- `journal/YYYYMMDD/<sha256(capture_id)>.jsonl.gz`: gzip members with the full record stream: request and forwarded headers (auth redacted), exact bodies, response chunks, writer health.
- `*.pin`: small markers for traces with anomalies, protected from retention.
- Optional `node-YYYYMMDD.jsonl` from the sampler.

With `--no-capture` none of these files are written and `capture_complete` stays false; metrics and summaries still work.

## Retention, quota, privacy

- Default retention: 3 days and 20 GiB (`cb-retention --root <dir> --days 3 --max-gib 20`, run hourly by the timer). Traces with anomaly pins and their journals survive pruning. Other files are removed oldest first until the total is under the limit.
- The writer enforces a 20 GiB quota and reconciles its counter with disk usage before refusing a write.
- Authorization, API key, cookie and token headers are redacted from event logs. Exact bodies contain prompts and tool output; treat the data directory as sensitive. Files are 0600 inside 0700 directories.

## Agent skill

`skills/cb-model-proxy/SKILL.md` covers the common jobs: run, switch backends, check health and metrics, read captures, and triage a trace. Copy it into your agent's skills folder, or point the agent at the file.

## Version

Current release: **0.3.0** (see `CHANGELOG.md`). `--version` prints it.

## Development

```bash
cargo test --release
```

The tests cover identity rewriting, the Responses normalizer, stream summaries, capture, config parsing, backends and metrics. `legacy/` holds the original Python 0.1 implementation (see `legacy/README.md`).

## License

MIT. See `LICENSE`.
