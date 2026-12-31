#!/usr/bin/env python3
"""Existing retention policy, with quota-accounted incident references protected."""
import argparse
import time
from pathlib import Path
from bounded_capture import charged, inventory

def prune(root, days, limit):
    root = Path(root).resolve(strict=True)
    if root == Path('/') or len(root.parts) < 4:
        raise ValueError('unsafe telemetry root')
    files = [p for p in root.rglob('*') if p.is_file() and not p.is_symlink()]
    protected = {p for p in files if p.suffix == '.pin'}
    protected.update(p.with_suffix('.gz') for p in list(protected))
    cutoff = time.time() - days * 86400
    removed = 0
    for p in files:
        if p not in protected and p.exists() and p.stat().st_mtime < cutoff:
            p.unlink(); removed += 1
    total = inventory(root)
    for p in sorted((p for p in files if p not in protected and p.exists()), key=lambda p:p.stat().st_mtime):
        if total <= limit:
            break
        size = charged(p)
        p.unlink(); total -= size; removed += 1
    return {'charged_bytes': inventory(root), 'limit_bytes': limit, 'removed': removed,
            'pinned_files': len(protected), 'at_capacity': total >= limit}

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--root', required=True)
    parser.add_argument('--days', type=int, default=3)
    parser.add_argument('--max-gib', type=float, default=20)
    a=parser.parse_args()
    print(prune(a.root,a.days,int(a.max_gib*1024**3)))
if __name__=='__main__': main()
