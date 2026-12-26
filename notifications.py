"""Pending-notification queue in theta's SQLite db.

The API process is the only writer. Producers ``enqueue``; a delivery client
``claim``s one row at a time (atomic, so two clients never get the same row),
pushes it, then ``ack``s. A row claimed but not acked within ``lease_s`` goes
back to pending, so a crashed client doesn't strand it.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from typing import Any

_SCHEMA = """
CREATE TABLE IF NOT EXISTS notifications (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id    TEXT NOT NULL,
    dedupe_key TEXT UNIQUE,
    title      TEXT NOT NULL,
    body       TEXT NOT NULL DEFAULT '',
    payload    TEXT NOT NULL DEFAULT '{}',
    status     TEXT NOT NULL DEFAULT 'pending',
    created_at TEXT NOT NULL
)
"""


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(d: datetime) -> str:
    return d.isoformat(timespec="seconds")


class NotificationStore:
    """SQLite-backed queue; one short connection per call, like SqliteLedgerStore."""

    def __init__(self, path: str, lease_s: int = 300) -> None:
        self.path = path
        self.lease_s = lease_s
        with self._connect() as conn:
            conn.execute(_SCHEMA)
            cols = {r[1] for r in conn.execute("PRAGMA table_info(notifications)")}
            if "claimed_at" not in cols:
                conn.execute("ALTER TABLE notifications ADD COLUMN claimed_at TEXT")

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, isolation_level=None, timeout=5.0)
        conn.row_factory = sqlite3.Row
        return conn

    @staticmethod
    def _row(r: sqlite3.Row) -> dict[str, Any]:
        d = dict(r)
        d["payload"] = json.loads(d["payload"])
        return d

    def enqueue(self, body: dict[str, Any]) -> int | None:
        """Insert a pending row.

        Args:
            body: ``task_id`` and ``title`` required; ``body``, ``payload``,
                ``dedupe_key`` optional.

        Returns:
            The new id, or None if ``dedupe_key`` already exists.

        Raises:
            KeyError: ``task_id`` or ``title`` missing.
        """
        with self._connect() as conn:
            cur = conn.execute(
                "INSERT OR IGNORE INTO notifications"
                " (task_id, dedupe_key, title, body, payload, created_at)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (body["task_id"], body.get("dedupe_key"), body["title"],
                 body.get("body", ""), json.dumps(body.get("payload") or {}),
                 _iso(_now())),
            )
            return cur.lastrowid if cur.rowcount else None

    def claim(self) -> dict[str, Any] | None:
        """Atomically take the oldest pending (or lease-expired) row."""
        now = _now()
        stale = _iso(now - timedelta(seconds=self.lease_s))
        with self._connect() as conn:
            r = conn.execute(
                "UPDATE notifications SET status='sending', claimed_at=?"
                " WHERE id = (SELECT id FROM notifications"
                "   WHERE status='pending' OR (status='sending' AND claimed_at < ?)"
                "   ORDER BY id LIMIT 1)"
                " RETURNING *",
                (_iso(now), stale),
            ).fetchone()
        return self._row(r) if r else None

    def ack(self, nid: int) -> bool:
        """Mark a claimed row sent. Returns False if it wasn't in ``sending``."""
        with self._connect() as conn:
            cur = conn.execute(
                "UPDATE notifications SET status='sent'"
                " WHERE id=? AND status='sending'", (nid,))
            return cur.rowcount == 1

    def list(self, status: str | None = None) -> list[dict[str, Any]]:
        q, args = "SELECT * FROM notifications", ()
        if status:
            q, args = q + " WHERE status=?", (status,)
        with self._connect() as conn:
            return [self._row(r) for r in conn.execute(q + " ORDER BY id", args)]
