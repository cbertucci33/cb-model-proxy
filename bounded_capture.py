"""Loss-explicit asynchronous capture; no filesystem work on forwarding loop.

Storage ceiling covers all regular files below root by max(logical, allocated)
rounded to filesystem blocks, plus directory allocation. External writers are
not admitted by this manager; all recorder writes use the single owner thread.
"""
from __future__ import annotations
import base64
import gzip
import hashlib
import json
import math
import os
import queue
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

QUOTA = 20 * 1024**3  # Existing deployed retention budget, not a new allocation.
QUEUE_BYTES = 64 * 1024**2  # Existing capture bound; see sizing receipt.


def charged(path):
    st = path.stat(follow_symlinks=False)
    return max(st.st_blocks * 512, math.ceil(st.st_size / 4096) * 4096)


def inventory(root):
    return sum(charged(p) for p in [root, *root.rglob('*')] if not p.is_symlink())


class BoundedCapture:
    def __init__(self, data_dir, summary_factory, capture_limit, max_connections=16,
                 quota=QUOTA, queue_bytes=QUEUE_BYTES, quota_root=None):
        self.data_dir = Path(data_dir)
        self.root = Path(quota_root) if quota_root else (self.data_dir.parent if self.data_dir.name == 'proxy' else self.data_dir)
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.data_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.quota, self.queue_limit = quota, queue_bytes
        self.capture_limit = capture_limit
        self.summary_limit = min(capture_limit, queue_bytes // max(1, max_connections))
        self.summary_factory = summary_factory
        self.json_summary = None
        self.jobs = queue.Queue()
        self.lock = threading.Lock()
        self.queued_bytes = 0
        self.peak_queued_bytes = 0
        self.dropped_jobs = 0
        self.dropped_bytes = 0
        self.quota_drops = 0
        self.io_errors = 0
        self.used = inventory(self.root)
        self.states = {}
        self.max_states = max_connections
        self.last_error = None
        self.closed = False
        self.worker = threading.Thread(target=self._run, name='recorder-persistence', daemon=True)
        self.worker.start()

    def health(self):
        return dict(queue_bytes=self.queued_bytes, queue_limit_bytes=self.queue_limit,
                    peak_queue_bytes=self.peak_queued_bytes, dropped_jobs=self.dropped_jobs,
                    dropped_bytes=self.dropped_bytes, quota_drops=self.quota_drops,
                    io_errors=self.io_errors, charged_bytes=self.used, quota_bytes=self.quota,
                    summary_limit_bytes=self.summary_limit, last_error=self.last_error,
                    worker_alive=self.worker.is_alive())

    def submit(self, trace, kind, *, payload=b'', other=None, **meta):
        # Byte accounting includes metadata; no waiting and no disk/compression here.
        cost = len(payload) + (len(other) if other is not None and other is not payload else 0) + len(json.dumps(meta).encode()) * 2 + 4096
        with self.lock:
            if self.closed or self.queued_bytes + cost > self.queue_limit:
                self.dropped_jobs += 1
                self.dropped_bytes += len(payload) + (len(other) if other else 0)
                return False
            self.queued_bytes += cost
            self.peak_queued_bytes = max(self.peak_queued_bytes, self.queued_bytes)
        self.jobs.put_nowait((cost, trace, kind, payload, other, meta, time.monotonic_ns()))
        return True

    def close(self):
        self.closed = True
        self.jobs.put(None)
        self.worker.join()

    def _path(self, trace):
        # Never use caller-controlled paths. Valid external IDs may still be recorded in metadata.
        key = hashlib.sha256(trace.encode()).hexdigest()
        folder = self.data_dir / 'journal' / datetime.now(timezone.utc).strftime('%Y%m%d')
        return folder / f'{key}.jsonl.gz'

    def _append(self, path, data):
        # Only persistence thread calls this. Rescan detects retention/external usage.
        # Scans happen off-loop; if slow, bounded queue drops capture, not inference.
        missing_dirs = sum(1 for p in path.parents if p.is_relative_to(self.root) and not p.exists())
        reserve = math.ceil(len(data) / 4096) * 4096 + missing_dirs * 8192 + (8192 if not path.exists() else 0)
        if self.used + reserve > self.quota:
            # The counter only grows in-process, but retention (and humans) delete files
            # on disk. Reconcile with the real usage before refusing a write, otherwise
            # capture silently stops forever once cumulative writes reach the quota.
            self.used = inventory(self.root)
            if self.used + reserve > self.quota:
                self.quota_drops += 1
                return False
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, 'ab', buffering=0) as f:
            f.write(data)
        self.used += reserve
        return True

    def _record(self, path, record):
        blob = json.dumps(record, ensure_ascii=False, separators=(',', ':')).encode() + b'\n'
        # Independent gzip members preserve every completed record after crash/truncation.
        return self._append(path, gzip.compress(blob, compresslevel=1, mtime=0))

    def _state(self, trace, initial):
        state = self.states.get(trace)
        if state is None:
            # A dropped finish must not retain an unlimited number of summaries.
            if len(self.states) >= self.max_states:
                self.states.pop(next(iter(self.states)))
            state = dict(path=self._path(trace), summaries=[self.summary_factory(), self.summary_factory()],
                         seen=[0, 0], saved=[0, 0], seq=0, complete=initial, summary_complete=initial,
                         io_complete=True, json_buffers=[bytearray(), bytearray()])
            self.states[trace] = state
        return state

    def _run(self):
        while True:
            job = self.jobs.get()
            if job is None:
                self.jobs.task_done()
                break
            cost, trace, kind, payload, other, meta, observed = job
            try:
                state = self._state(trace, kind == "request")
                state['seq'] += 1
                record = dict(trace_id=trace, capture_id=trace, kind=kind, sequence=state['seq'], observed_ns=observed)
                record.update(meta)
                if kind in {'request', 'chunk'}:
                    labels = ('client_request', 'forwarded_request') if kind == 'request' else ('raw_upstream', 'normalized_downstream')
                    for index, (label, value) in enumerate(zip(labels, (payload, other))):
                        if value is None:
                            continue
                        total = len(value)
                        if kind == 'chunk':
                            state['seen'][index] += total
                            available = max(0, self.capture_limit - state['saved'][index])
                            value = value[:available]
                            state['saved'][index] += len(value)
                            if state['seen'][index] <= self.summary_limit and state['summary_complete']:
                                if 'text/event-stream' in meta.get('content_type', 'text/event-stream'):
                                    state['summaries'][index].feed(value, observed_ns=observed)
                                else:
                                    state['json_buffers'][index].extend(value)
                            else:
                                state['summary_complete'] = False
                        else:
                            value = value[:self.capture_limit]
                        entry = dict(bytes=total, saved_bytes=len(value), truncated=len(value) != total,
                                     sha256=hashlib.sha256(value).hexdigest(), hash_scope='saved_bytes')
                        if index == 1 and value == payload[:len(value)] and len(value) == min(len(payload), self.capture_limit):
                            entry['same_record_boundary'] = labels[0]
                        else:
                            entry['base64'] = base64.b64encode(value).decode('ascii')
                        record[label] = entry
                        if len(value) != total:
                            state['complete'] = False
                if kind == 'finish':
                    for summary in state['summaries']:
                        summary.finish()
                    summaries = [s.as_dict() for s in state['summaries']]
                    if 'text/event-stream' not in meta.get('content_type', '') and self.json_summary:
                        summaries = [self.json_summary(bytes(b)) for b in state['json_buffers']]
                    record.update(raw_summary=summaries[0], response_summary=summaries[1],
                                  capture_complete=state['complete'] and meta.get('capture_admitted', False) and state['io_complete'],
                                  summary_complete=state['summary_complete'], observed_bytes=state['seen'], saved_bytes=state['saved'],
                                  writer_health=self.health())
                    anomalies = list(dict.fromkeys(meta.get('anomalies', []) + summaries[0].get('content_anomalies', []) + summaries[1].get('content_anomalies', [])))
                    if meta.get('content_type', '').startswith('text/event-stream') and state['summary_complete']:
                        if not summaries[0].get('sse_done'):
                            anomalies.append('missing_sse_terminal')
                        terminal = summaries[0].get('terminal_response_status')
                        if terminal in {'failed', 'incomplete', 'cancelled'}:
                            anomalies.append('response_' + terminal)
                    record['anomalies'] = anomalies
                    start = meta.get('started_ns', observed)
                    for label, field in [('first_answer_ms', 'first_answer_ns'), ('first_reasoning_ms', 'first_reasoning_ns'), ('first_tool_ms', 'first_tool_ns')]:
                        value = getattr(state['summaries'][1], field, None)
                        record[label] = None if value is None else (value - start) / 1e6
                    if anomalies:
                        # Small reference only. Pins consume the SAME aggregate quota.
                        pin = state['path'].with_suffix('.pin')
                        self._append(pin, json.dumps(dict(trace_id=trace, journal=state['path'].name, anomalies=anomalies)).encode())
                    self.states.pop(trace, None)
                if kind in {'request', 'finish'}:
                    # Keep small daily summaries for existing operations; journal owns payloads.
                    event = {k:v for k,v in record.items() if k not in {'client_request', 'forwarded_request'}}
                    event['event'] = 'request_start' if kind == 'request' else 'request_end'
                    event['capture'] = {'path': str(state['path']), 'format': 'gzip-member-journal-v1'}
                    event_path = self.data_dir / f"events-{datetime.now(timezone.utc):%Y%m%d}.jsonl"
                    if not self._append(event_path, json.dumps(event, separators=(',', ':')).encode() + b'\n'):
                        state['io_complete'] = False
                if not self._record(state['path'], record):
                    state['io_complete'] = False
            except Exception as exc:
                state["io_complete"] = False
                self.io_errors += 1
                self.last_error = type(exc).__name__
            finally:
                with self.lock:
                    self.queued_bytes -= cost
                self.jobs.task_done()


def read_records(path):
    """Recover all completed gzip members, including from an interrupted journal."""
    import zlib
    data = Path(path).read_bytes()
    while data:
        decoder = zlib.decompressobj(31)
        try:
            out = decoder.decompress(data)
        except zlib.error:
            return
        if not decoder.eof:
            return
        for line in out.splitlines():
            yield json.loads(line)
        data = decoder.unused_data


def boundary_chunks(path, label):
    """Yield exact saved bytes at one boundary, verifying in-record references."""
    for record in read_records(path):
        entry = record.get(label)
        if not isinstance(entry, dict):
            continue
        source = record[entry['same_record_boundary']] if 'same_record_boundary' in entry else entry
        data = base64.b64decode(source.get('base64', ''), validate=True)
        if len(data) != entry['saved_bytes'] or hashlib.sha256(data).hexdigest() != entry['sha256']:
            raise ValueError('capture boundary integrity failure')
        yield data
