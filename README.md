# Model Proxy

This service has two purposes:
- If you are using an agent harness or other app that calls a locally hosted llm model, this will hide the model from the agent so you can swap them out without having to change the settings on the agent. So if you're like me and constantly swapping models, you don't have to manage those changes in your config files.
- It captures telemetry to get better performance numbers and triage any issues you may have with your local inference.

We've also included an agent skill so your agent can manage this for you. (Obviously you can't have the agent that uses this model reset its own connection...)

## What it does

**Model alias and backend swap.** Clients use one fixed model name. The proxy
reads the backend model id from the upstream `/v1/models` (it must list exactly
one model) and rewrites ids in both directions: request body to the backend id,
responses (JSON, SSE chunks, `/v1/models` listing) back to your alias. For the
OpenAI Responses API it rebuilds the final `response.completed` output from the
streamed items. Everything else, including tool calls and streamed bytes,
passes through unchanged. The backend model id is re-checked every
`--model-refresh-seconds` (default 300); a different model behind the same
upstream URL needs no restart. Changing the upstream URL is an env change plus a
restart.

**Telemetry.** Per request: time to first byte, total time, first-answer,
first-reasoning and first-tool latencies, finish reasons, token usage,
reasoning and content sizes, SSE completion, observed and saved bytes, and
tool-call fragment counts. The optional node sampler records unified memory,
swap, PSI, load, `nvidia-smi`, `vmstat`, container state and selected runner
metrics.

**Triage.** Request and response bytes go into per-trace gzip journals with
SHA-256 digests and boundary checks. Anomaly labels cover HTTP errors, client
disconnects, missing SSE terminals, cancelled requests, proxy errors, Unicode
replacement and raw tool markup. Traces with anomalies are pinned against
retention, and `anomaly_bundle.py` packs one trace with nearby node samples and
logs. `X-Flight-Trace-Id` links client logs to proxy records.

## Limits

- One upstream per instance; no load balancing or multi-backend routing.
- The backend must be OpenAI-compatible and match the traits the alias cannot
  fake: context size, tool calling, vision, reasoning fields.
- Local diagnostic tool, not a public gateway. It captures exact request and
  response bodies (prompts and tool output included); keep it on trusted
  networks.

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

- `events-YYYYMMDD.jsonl`: one JSON line per request start/end with timing,
  anomalies, usage summaries and capture path.
- `journal/YYYYMMDD/<sha256(trace)>.jsonl.gz`: gzip members with the full
  record stream: request/forwarded headers (auth redacted), exact bodies,
  response chunks, writer health. `read_records()` in `bounded_capture.py`
  recovers completed members.
- `*.pin`: small markers for traces with anomalies; protected from retention.
- Optional `node.jsonl` from the sampler.

Anomaly labels include: `http_<status>`, `client_disconnected`,
`missing_sse_terminal`, `request_cancelled`, `proxy_error`, response statuses,
Unicode replacement characters, raw tool markup that escaped parsing.

## Retention, quota, privacy

- Default retention: 3 days and 20 GiB (`retention.py`, run hourly by the
  timer). Traces with anomaly pins, and their journals, survive retention.
  Other files are removed oldest first until the total is under the limit.
- The writer enforces a 20 GiB quota and reconciles its counter with disk usage
  before refusing a write.
- Authorization, API key, cookie and token headers are redacted from event logs.
  Exact bodies are saved and contain prompts and tool output; treat the data
  directory as sensitive. Files are written 0600 inside 0700 directories.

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

MIT. See `LICENSE`.
