# CB Model Proxy

A local, runner-independent OpenAI-compatible facade that keeps an agent
harness pointed at one stable model identity while you swap inference backends
underneath, and records complete, privacy-conscious traces of every request
for performance telemetry and incident triage.

## What it does

- **Stable model identity / runner swap.** Clients keep one fixed model name
  forever. The proxy discovers the backend model ID from the upstream
  `/v1/models` (exactly one model must be listed), rewrites the model ID in
  both directions — request body to the backend ID, response JSON and SSE
  chunks back to your alias, including the `/v1/models` listing — and rebuilds
  the final `response.completed` output for the OpenAI Responses API from the
  streamed items. Everything else (tool calls, streaming bytes, headers) passes
  through unchanged. The backend model ID is re-checked every
  `--model-refresh-seconds` (default 300 s, i.e. 5 minutes), so a different model
  behind the same upstream URL needs no proxy restart; changing the upstream URL itself is an
  env change and a restart. The harness never notices.
- **Performance telemetry.** Per request: time to first byte, total time,
  first-answer / first-reasoning / first-tool latency, finish reasons, token
  usage, reasoning vs content sizes, SSE completion, observed/saved bytes,
  tool-call fragments. Optional node sampler: unified memory, swap, PSI, load,
  nvidia-smi, vmstat, container state, selected runner metrics.
- **Incident triage.** Exact request/response bytes are captured in gzip
  per-trace journals (SHA-256 and boundary integrity), with explicit anomaly
  labels (`http_4xx/5xx`, `client_disconnected`, `missing_sse_terminal`,
  `request_cancelled`, `proxy_error`, response statuses, Unicode replacement,
  raw tool markup, ...). Anomaly traces are pinned against retention, and
  `anomaly_bundle.py` packages one trace with nearby node samples and logs.
  Traces correlate both ways via the `X-Flight-Trace-Id` header.

## What it is not

- Not a load balancer or a multi-backend router: one upstream per instance.
- Not a compatibility shim for capability differences. The backend must be
  OpenAI-compatible and match the traits the alias cannot fake — context size,
  tool calling, vision, reasoning fields.
- Not a public gateway. It is a local diagnostic component: it captures exact
  request and response bodies (prompts, tool results) and should never be
  exposed to untrusted networks.

## Quick start

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

.venv/bin/python flight_recorder.py \
  --upstream http://127.0.0.1:8320 \
  --listen 127.0.0.1 --port 8000 \
  --client-model my-model \
  --data-dir ./data
```

Point the agent harness at `http://<listen>:<port>/v1` with model `my-model`.

## Configuration

Per instance flags (or environment via the systemd units' env files):

| Flag | Default | Purpose |
|---|---|---|
| `--upstream` | (required) | Base URL of the OpenAI-compatible backend |
| `--listen` / `--port` | `127.0.0.1` / `8000` | Proxy bind address |
| `--client-model` | `local-model` | Public model identity shown to clients |
| `--data-dir` | `./data` | Capture output directory |
| `--capture-limit` | 64 MiB | Max bytes saved per request/response body |
| `--max-request-bytes` | 128 MiB | Max accepted request body |
| `--max-connections` | 16 | Upstream connection pool size |
| `--model-refresh-seconds` | 300 | Re-check the upstream model id at most this often (0 = every request) |

Example env file `/etc/cb-model-proxy.env`:

```text
UPSTREAM=http://127.0.0.1:8320
LISTEN=127.0.0.1
PORT=8000
CLIENT_MODEL=my-model
DATA_DIR=/var/lib/cb-model-proxy/data
```

`systemd/` has example units (proxy, optional node sampler, hourly retention
timer). Adjust user, paths and env files to your host.

## HTTP surface

- Every path is proxied to the upstream after identity rewriting
  (`* /{tail:.*}`), so chat completions, Responses API, `/v1/models`, etc. work.
- `GET /recorder/health` (served by the proxy itself) reports upstream model,
  active request count and writer health: queue bytes, dropped jobs, quota
  accounting, last error.

## Capture layout

Under `--data-dir`:

- `events-YYYYMMDD.jsonl` — one JSON line per request start/end: timing,
  anomalies, usage summaries, capture path.
- `journal/YYYYMMDD/<sha256(trace)>.jsonl.gz` — gzip members with the full
  record stream: request/forwarded headers (auth redacted), exact bodies,
  response chunks, writer health. `read_records()` in `bounded_capture.py`
  recovers completed members.
- `*.pin` — small markers for traces with anomalies; protected from retention.
- Optional `node.jsonl` from the sampler.

Anomaly labels include: `http_<status>`, `client_disconnected`,
`missing_sse_terminal`, `request_cancelled`, `proxy_error`, response statuses,
Unicode replacement characters, raw tool markup that escaped parsing.

## Retention, quota, privacy

- Default retention: 3 days / 20 GiB (`retention.py`, run hourly by the timer).
  Anomaly pins (and their journals) are preserved. Remaining files are removed
  oldest-first until under the limit.
- The writer keeps a 20 GiB quota and reconciles against actual disk usage when
  a write would exceed it.
- Authorization, API key, cookie and token headers are redacted in event logs.
  Exact bodies are saved (they contain prompts/tool output) — treat the data
  dir as sensitive. Files are created 0600 under 0700 directories; keep the
  data local.

## Agent skill

`skills/cb-model-proxy/SKILL.md` is an agent skill (OpenClaw/Claude Code
style) covering the common jobs: run, switch backends, check
`/recorder/health`, read captures, and triage a trace with
`anomaly_bundle.py`. Copy that directory into your agent's skills folder, or
point the agent at the file.

## Version

Current release: **0.1.0** (see `CHANGELOG.md`). `--version` prints it.

## Development

```bash
.venv/bin/python test_flight_recorder.py
```

The test spins a mock upstream and exercises model identity rewriting
(chat + Responses SSE), header redaction, anomaly labels, retention and
`anomaly_bundle.py`.

## License

MIT — see `LICENSE`.
