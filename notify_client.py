"""
Thin client for theta's notification queue (stdlib only).

  # producer: queue one
  python3 notify_client.py send --task-id bestbuy_iphone_scan --title "..." \\
      [--body ...] [--payload '{"sku": "6443133"}'] [--dedupe-key ...]

  # consumer: claim -> deliver -> ack, forever
  python3 notify_client.py run [--exec 'cmd reading JSON on stdin'] [--interval 10]

Delivery: with ``--exec`` the notification JSON is piped to that command and
acked only if it exits 0 (otherwise the lease expires and it's retried).
Without ``--exec`` it's printed as one JSON line and acked.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.request
from typing import Any


def _call(base: str, method: str, path: str, body: dict | None = None) -> tuple[int, Any]:
    req = urllib.request.Request(
        base.rstrip("/") + path, method=method,
        data=json.dumps(body).encode() if body is not None else b"",
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        raw = r.read()
        return r.status, json.loads(raw) if raw else None


def send(base: str, task_id: str, title: str, body: str = "",
         payload: dict | None = None, dedupe_key: str | None = None) -> dict:
    """Queue a notification.

    Returns:
        ``{"id": int | None, "deduped": bool}``.
    """
    return _call(base, "POST", "/notifications", {
        "task_id": task_id, "title": title, "body": body,
        "payload": payload or {}, "dedupe_key": dedupe_key})[1]


def run_once(base: str, exec_cmd: str | None) -> dict | None:
    """Claim one notification, deliver it, ack on success. Returns it, or None if the queue is empty."""
    status, note = _call(base, "POST", "/notifications/claim")
    if status == 204:
        return None
    line = json.dumps(note)
    if exec_cmd:
        if subprocess.run(exec_cmd, shell=True, input=line, text=True).returncode != 0:
            print(f"deliver failed id={note['id']}; will retry after lease", file=sys.stderr, flush=True)
            return note
    else:
        print(line, flush=True)
    _call(base, "POST", f"/notifications/{note['id']}/ack")
    return note


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    p.add_argument("--base-url", default=os.environ.get("THETA_URL", "http://127.0.0.1:8765"))
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("send")
    s.add_argument("--task-id", required=True)
    s.add_argument("--title", required=True)
    s.add_argument("--body", default="")
    s.add_argument("--payload", default="{}", help="JSON object")
    s.add_argument("--dedupe-key")
    r = sub.add_parser("run")
    r.add_argument("--exec", dest="exec_cmd")
    r.add_argument("--interval", type=float, default=10.0)
    r.add_argument("--once", action="store_true", help="drain the queue then exit")
    a = p.parse_args(argv)

    if a.cmd == "send":
        print(json.dumps(send(a.base_url, a.task_id, a.title, a.body,
                              json.loads(a.payload), a.dedupe_key)))
        return 0
    while True:
        try:
            while run_once(a.base_url, a.exec_cmd):
                pass
        except OSError as e:  # server down / restarting: keep polling
            print(f"poll error: {e}", file=sys.stderr, flush=True)
        if a.once:
            return 0
        time.sleep(a.interval)


if __name__ == "__main__":
    sys.exit(main())
