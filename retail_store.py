"""Retailer browsing activity (visits + open tabs) in theta's SQLite db.

Fed by ``scripts/retail_collector.py``, which runs where Chrome runs and strips
URLs before they leave that machine. Visits are idempotent on ``id``; open tabs
are replaced wholesale per device.
"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from typing import Any

_SCHEMA = """
CREATE TABLE IF NOT EXISTS retail_visits (
    id TEXT PRIMARY KEY, visited_at TEXT NOT NULL, retailer TEXT NOT NULL,
    kind TEXT NOT NULL, url TEXT NOT NULL, title TEXT NOT NULL DEFAULT '');
CREATE INDEX IF NOT EXISTS retail_visits_at ON retail_visits (visited_at);
CREATE TABLE IF NOT EXISTS retail_tabs (
    device TEXT NOT NULL, position INTEGER NOT NULL, retailer TEXT NOT NULL,
    kind TEXT NOT NULL, url TEXT NOT NULL, title TEXT NOT NULL DEFAULT '',
    active INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (device, position));
CREATE TABLE IF NOT EXISTS retail_devices (device TEXT PRIMARY KEY, synced_at TEXT NOT NULL);
"""


class RetailStore:
    """SQLite-backed retail activity; one short connection per call."""

    def __init__(self, path: str) -> None:
        self.path = path
        with self._connect() as conn:
            conn.executescript(_SCHEMA)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=5.0)
        conn.row_factory = sqlite3.Row
        return conn

    def sync(self, body: dict[str, Any]) -> dict[str, Any]:
        """Apply one collector push atomically.

        Args:
            body: ``device`` required; ``visits`` adds rows; ``tabs`` replaces
                the device's open tabs, and is left alone when absent (the
                collector couldn't read them).

        Returns:
            ``{"new_visits": int, "tabs": int | None}``.

        Raises:
            KeyError: A required field is missing.
        """
        device, added = body["device"], 0
        tabs = body.get("tabs")
        with self._connect() as conn:
            for v in body.get("visits") or []:
                added += conn.execute(
                    "INSERT OR IGNORE INTO retail_visits VALUES (?,?,?,?,?,?)",
                    (v["id"], v["visited_at"], v["retailer"], v["kind"], v["url"],
                     v.get("title", "")),
                ).rowcount
            if tabs is not None:
                conn.execute("DELETE FROM retail_tabs WHERE device=?", (device,))
                conn.executemany(
                    "INSERT INTO retail_tabs VALUES (?,?,?,?,?,?,?)",
                    [(device, i, t["retailer"], t["kind"], t["url"],
                      t.get("title", ""), int(bool(t.get("active"))))
                     for i, t in enumerate(tabs)],
                )
            conn.execute(
                "INSERT OR REPLACE INTO retail_devices VALUES (?,?)",
                (device, datetime.now(timezone.utc).isoformat(timespec="seconds")),
            )
        return {"new_visits": added, "tabs": None if tabs is None else len(tabs)}

    def snapshot(self, limit: int = 1000) -> dict[str, Any]:
        """Return open tabs, recent visits, per-retailer counts and device freshness."""
        with self._connect() as conn:
            rows = lambda q, *a: [dict(r) for r in conn.execute(q, a)]  # noqa: E731
            return {
                "tabs": rows("SELECT * FROM retail_tabs ORDER BY device, position"),
                "visits": rows("SELECT * FROM retail_visits ORDER BY visited_at DESC LIMIT ?", limit),
                "retailers": rows(
                    "SELECT retailer, COUNT(*) AS visits, MAX(visited_at) AS last_visit,"
                    " SUM(kind='purchase') AS purchases"
                    " FROM retail_visits GROUP BY retailer ORDER BY last_visit DESC"),
                "devices": rows("SELECT * FROM retail_devices ORDER BY synced_at DESC"),
            }
