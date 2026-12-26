"""Uploaded statement documents in theta's SQLite db.

A document is registered at version N, extracted, then applied to the ledger.
Every later write is fenced on the version it was computed from.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from typing import Any

STATUSES = ("registered", "extracted", "failed", "applied")
REGISTERED, EXTRACTED, FAILED, APPLIED = STATUSES

_SCHEMA = """
CREATE TABLE IF NOT EXISTS documents (
    id                 TEXT PRIMARY KEY,
    filename           TEXT,
    content_type       TEXT,
    sha256             TEXT,
    content            BLOB,
    options            TEXT,
    version            INTEGER,
    status             TEXT,
    error              TEXT,
    extraction         TEXT,
    extraction_version INTEGER,
    applied            TEXT DEFAULT '[]',
    created_at         TEXT,
    updated_at         TEXT
)
"""

_COLUMNS = ("id, filename, content_type, sha256, options, version, status, error,"
            " extraction, extraction_version, applied, created_at, updated_at")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class DocumentStore:
    """SQLite-backed documents; one short connection per call."""

    def __init__(self, path: str) -> None:
        self.path = path
        with self._connect() as conn:
            conn.execute(_SCHEMA)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, isolation_level=None, timeout=5.0)
        conn.row_factory = sqlite3.Row
        return conn

    @staticmethod
    def _row(r: sqlite3.Row) -> dict[str, Any]:
        d = dict(r)
        for key in ("options", "extraction", "applied"):
            if d[key] is not None:
                d[key] = json.loads(d[key])
        return d

    def register(self, doc_id: str, filename: str, content_type: str,
                 content: bytes, options: dict[str, Any]) -> dict[str, Any]:
        """Insert a document at version 1, or replace it at the next version.

        Re-registering the same bytes, filename and options changes nothing.
        The filename counts because its extension picks the reader.
        """
        now = _now()
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO documents (id, filename, content_type, sha256, content,"
                " options, version, status, created_at, updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?)"
                " ON CONFLICT(id) DO UPDATE SET filename=excluded.filename,"
                " content_type=excluded.content_type, sha256=excluded.sha256,"
                " content=excluded.content, options=excluded.options,"
                " version=version+1, status=excluded.status, error=NULL,"
                " extraction=NULL, extraction_version=NULL,"
                " updated_at=excluded.updated_at"
                " WHERE sha256 != excluded.sha256 OR options != excluded.options"
                " OR filename != excluded.filename",
                (doc_id, filename, content_type, hashlib.sha256(content).hexdigest(),
                 content, json.dumps(options, sort_keys=True), REGISTERED, now, now),
            )
        return self.get(doc_id)

    def _fenced_update(self, doc_id: str, version: int, **fields: Any) -> bool:
        sets = ", ".join(f"{name}=?" for name in fields)
        with self._connect() as conn:
            cur = conn.execute(
                f"UPDATE documents SET {sets}, updated_at=? WHERE id=? AND version=?",
                (*fields.values(), _now(), doc_id, version),
            )
            return cur.rowcount == 1

    def record_extraction(self, doc_id: str, version: int,
                          rows: list[dict[str, Any]]) -> bool:
        """Store extracted rows. Returns False if the document has moved on."""
        return self._fenced_update(
            doc_id, version, extraction=json.dumps(rows),
            extraction_version=version, status=EXTRACTED, error=None)

    def record_failure(self, doc_id: str, version: int, error: str) -> bool:
        """Store why extraction failed. Returns False if the document has moved on."""
        return self._fenced_update(doc_id, version, status=FAILED, error=error)

    def record_intended(self, doc_id: str, version: int,
                        keys: list[list[str]]) -> bool:
        """Store the ledger keys that may exist. Returns False if the document has moved on."""
        return self._fenced_update(doc_id, version, applied=json.dumps(keys))

    def record_applied(self, doc_id: str, version: int,
                       applied: list[list[str]]) -> bool:
        """Store the ledger keys written. Returns False if the document has moved on."""
        return self._fenced_update(
            doc_id, version, applied=json.dumps(applied), status=APPLIED)

    def get(self, doc_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            r = conn.execute(
                f"SELECT {_COLUMNS} FROM documents WHERE id=?", (doc_id,)).fetchone()
        return self._row(r) if r else None

    def content(self, doc_id: str) -> bytes | None:
        with self._connect() as conn:
            r = conn.execute(
                "SELECT content FROM documents WHERE id=?", (doc_id,)).fetchone()
        return r["content"] if r else None

    def list(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            return [self._row(r) for r in conn.execute(
                f"SELECT {_COLUMNS} FROM documents ORDER BY created_at, id")]

    def delete(self, doc_id: str) -> dict[str, Any] | None:
        """Remove a document and return the row that was removed."""
        with self._connect() as conn:
            rows = conn.execute(
                f"DELETE FROM documents WHERE id=? RETURNING {_COLUMNS}",
                (doc_id,)).fetchall()
        return self._row(rows[0]) if rows else None
