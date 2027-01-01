#!/usr/bin/env python3
"""Low-overhead JSONL sampler for unified memory, PSI, containers, and metrics."""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def read_kv(path: str) -> dict[str, int | str]:
    result: dict[str, int | str] = {}
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            key, value = line.rstrip().split(":", 1)
            parts = value.split()
            result[key] = int(parts[0]) if parts and parts[0].isdigit() else value.strip()
    return result


def command(args: list[str], timeout: float = 5) -> dict[str, Any]:
    try:
        proc = subprocess.run(args, text=True, capture_output=True, timeout=timeout, check=False)
        return {"rc": proc.returncode, "stdout": proc.stdout[-16384:], "stderr": proc.stderr[-4096:]}
    except (OSError, subprocess.TimeoutExpired) as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}


def fetch_metrics(url: str) -> dict[str, Any]:
    try:
        with urllib.request.urlopen(url, timeout=5) as response:
            body = response.read(8 * 1024 * 1024)
        keep = []
        needles = (
            "num_requests_running", "num_requests_waiting", "kv_cache_usage",
            "prefix_cache", "preempt", "time_to_first_token", "time_per_output_token",
            "spec_decode", "prompt_tokens", "generation_tokens",
        )
        for line in body.decode("utf-8", "replace").splitlines():
            if not line.startswith("#") and any(needle in line for needle in needles):
                keep.append(line)
        return {"selected": keep, "bytes": len(body)}
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}


def sample(args: argparse.Namespace, sequence: int) -> dict[str, Any]:
    mem = read_kv("/proc/meminfo")
    event: dict[str, Any] = {
        "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        "monotonic_ns": time.monotonic_ns(), "sequence": sequence,
        "host": socket.gethostname(), "loadavg": os.getloadavg(),
        "memory_kb": {k: mem.get(k) for k in (
            "MemTotal", "MemFree", "MemAvailable", "Cached", "SReclaimable",
            "AnonPages", "SwapTotal", "SwapFree")},
        "psi_memory": Path("/proc/pressure/memory").read_text(encoding="utf-8").strip(),
    }
    if args.container:
        event["container"] = command([
            "docker", "stats", "--no-stream", "--format",
            "{{json .}}", args.container,
        ])
        event["container_state"] = command([
            "docker", "inspect", "--format",
            "{{json .State}}", args.container,
        ])
    if args.metrics_url:
        event["metrics"] = fetch_metrics(args.metrics_url)
    if sequence % args.slow_every == 0:
        event["nvidia_smi"] = command(["nvidia-smi", "-q", "-x"], timeout=10)
        event["vmstat"] = command(["vmstat", "1", "2"], timeout=5)
    return event


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--container")
    parser.add_argument("--metrics-url")
    parser.add_argument("--slow-every", type=int, default=60)
    args = parser.parse_args()
    base_path = Path(args.output)
    base_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(base_path.parent, 0o700)
    sequence = 0
    while True:
        started = time.monotonic()
        path = base_path.with_name(f"{base_path.stem}-{datetime.now(timezone.utc):%Y%m%d}{base_path.suffix}")
        with path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(sample(args, sequence), separators=(",", ":")) + "\n")
        os.chmod(path, 0o600)
        sequence += 1
        time.sleep(max(0.0, args.interval - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
