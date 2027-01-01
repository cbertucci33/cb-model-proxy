#!/usr/bin/env python3
"""Build a bounded local evidence bundle for one flight trace."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import tarfile
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any


def parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def run(command: list[str], output: Path) -> None:
    proc = subprocess.run(command, text=True, capture_output=True, timeout=60, check=False)
    output.write_text(proc.stdout + ("\nSTDERR:\n" + proc.stderr if proc.stderr else ""), encoding="utf-8")
    os.chmod(output, 0o600)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True)
    parser.add_argument("--trace-id", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--margin-seconds", type=int, default=60)
    parser.add_argument("--journal-unit", action="append", default=[])
    parser.add_argument("--container", action="append", default=[])
    args = parser.parse_args()
    root = Path(args.root).resolve(strict=True)
    if root == Path("/") or len(root.parts) < 4:
        raise SystemExit(f"refusing unsafe telemetry root: {root}")
    output = Path(args.output).resolve()

    matched: list[dict[str, Any]] = []
    for event_file in root.rglob("events-*.jsonl"):
        for line in event_file.read_text(encoding="utf-8").splitlines():
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if event.get("trace_id") == args.trace_id:
                matched.append(event)
    if not matched:
        raise SystemExit(f"trace not found: {args.trace_id}")
    times = [parse_ts(event["ts"]) for event in matched]
    start = min(times) - timedelta(seconds=args.margin_seconds)
    end = max(times) + timedelta(seconds=args.margin_seconds)

    with tempfile.TemporaryDirectory() as temp:
        stage = Path(temp) / f"trace-{args.trace_id}"
        stage.mkdir(mode=0o700)
        (stage / "events.json").write_text(json.dumps(matched, indent=2), encoding="utf-8")
        captures = stage / "captures"
        captures.mkdir(mode=0o700)
        for event in matched:
            path_value = (event.get("capture") or {}).get("path")
            if not path_value:
                continue
            source = Path(path_value).resolve()
            if source.is_file() and source.is_relative_to(root):
                shutil.copy2(source, captures / source.name)

        samples_out = stage / "samples.jsonl"
        with samples_out.open("w", encoding="utf-8") as handle:
            for sample_file in root.rglob("node-*.jsonl"):
                for line in sample_file.read_text(encoding="utf-8").splitlines():
                    try:
                        sample = json.loads(line)
                        ts = parse_ts(sample["ts"])
                    except (json.JSONDecodeError, KeyError, ValueError):
                        continue
                    if start <= ts <= end:
                        handle.write(json.dumps(sample, separators=(",", ":")) + "\n")
        for unit in args.journal_unit:
            run(["journalctl", "-u", unit, "--since", start.isoformat(), "--until", end.isoformat(), "--no-pager"], stage / f"journal-{unit}.log")
        for container in args.container:
            run(["docker", "logs", "--since", start.isoformat(), "--until", end.isoformat(), container], stage / f"docker-{container}.log")
        manifest = {
            "trace_id": args.trace_id, "start": start.isoformat(), "end": end.isoformat(),
            "event_count": len(matched), "capture_count": len(list(captures.iterdir())),
        }
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        for path in stage.rglob("*"):
            if path.is_file():
                os.chmod(path, 0o600)
        output.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        with tarfile.open(output, "w:gz") as archive:
            archive.add(stage, arcname=stage.name)
        os.chmod(output, 0o600)
        print(output)


if __name__ == "__main__":
    main()
