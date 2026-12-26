"""
Statement document service
==========================

Stdlib HTTP server that takes a CSV/XLSX statement, previews the ledger
entries it would create, and writes them to a theta server over HTTP.

  GET    /, /upload             upload page
  GET    /healthz
  PUT    /documents/<id>        body: file bytes; ?filename=&card_id=&invert=1
  GET    /documents[/<id>]      list uploads, or one with its extracted rows
  POST   /documents/<id>/apply  body: {"version": N}; write rows to theta
  DELETE /documents/<id>        remove an upload and the entries it applied

Run directly:
    DOCUMENTS_DB_PATH=documents.db python3 document_service.py [host] [port]

theta is reached at LEDGER_BASE_URL (default http://127.0.0.1:8765).
"""

from __future__ import annotations

import http.client
import json
import os
import re
import sys
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from client import LedgerClient, LedgerClientError, LedgerHTTPError
from documents import APPLIED, EXTRACTED, DocumentStore
from statement_extract import extract

_PAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "frontend", "upload.html")
_MAX_UPLOAD_BYTES = 10 * 1024 * 1024
_DOC_ID = re.compile(r"[A-Za-z0-9._-]{1,80}")
# LedgerClient lets a connection dropped mid-response through as OSError/HTTPException.
_THETA_ERRORS = (LedgerClientError, OSError, http.client.HTTPException)


def make_handler(docs: DocumentStore, ledger: LedgerClient):
    # An apply writes many ledger rows; keep re-uploads and deletes out of it.
    docs_lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        server_version = "DocumentService/0.1"

        def log_message(self, format, *args):  # quiet default logging
            if os.environ.get("LEDGER_API_VERBOSE"):
                super().log_message(format, *args)

        def _send_json(self, status: int, payload: Any) -> None:
            self._send_bytes(status, json.dumps(payload).encode(), "application/json")

        def _send_bytes(self, status: int, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _route(self) -> tuple[list[str], str]:
            """Path segments and query string."""
            path, _, query = self.path.partition("?")
            return [p for p in path.split("/") if p], query

        def do_GET(self) -> None:  # noqa: N802
            parts, _ = self._route()
            if parts in ([], ["upload"]):
                with open(_PAGE, "rb") as f:
                    return self._send_bytes(200, f.read(), "text/html; charset=utf-8")
            if parts == ["healthz"]:
                return self._send_json(200, {"ok": True})
            if parts == ["documents"]:
                items = docs.list()
                for item in items:
                    rows = item.pop("extraction") or []
                    item["row_count"] = len(rows)
                    item["error_count"] = sum(1 for r in rows if r["error"])
                return self._send_json(200, items)
            if len(parts) == 2 and parts[0] == "documents":
                doc = docs.get(parts[1])
                if doc:
                    return self._send_json(200, doc)
            self._send_json(404, {"error": "not found"})

        def do_PUT(self) -> None:  # noqa: N802
            parts, query = self._route()
            if len(parts) != 2 or parts[0] != "documents":
                return self._send_json(404, {"error": "bad route"})
            doc_id, params = parts[1], urllib.parse.parse_qs(query)
            if not _DOC_ID.fullmatch(doc_id):
                return self._send_json(400, {"error": "id must match [A-Za-z0-9._-]{1,80}"})
            filename = params.get("filename", [""])[0]
            if not filename:
                return self._send_json(400, {"error": "filename is required"})
            content = self._read_upload()
            if content is None:
                return
            card_id = params.get("card_id", ["default"])[0]
            invert = params.get("invert", ["0"])[0] == "1"
            with docs_lock:
                doc = docs.register(
                    doc_id, filename, self.headers.get("Content-Type", ""),
                    content, {"card_id": card_id, "invert": invert})
                if doc["status"] not in (EXTRACTED, APPLIED):
                    try:
                        rows = extract(content, filename, doc_id=doc_id,
                                       card_id=card_id, invert=invert)
                    except ValueError as e:
                        docs.record_failure(doc_id, doc["version"], str(e))
                    else:
                        docs.record_extraction(doc_id, doc["version"], rows)
                    doc = docs.get(doc_id)
            self._send_json(200, doc)

        def do_POST(self) -> None:  # noqa: N802
            parts, _ = self._route()
            if len(parts) != 3 or parts[0] != "documents" or parts[2] != "apply":
                return self._send_json(404, {"error": "bad route"})
            length = int(self.headers.get("Content-Length") or 0)
            try:
                body = json.loads(self.rfile.read(length) or b"{}")
            except ValueError as e:
                return self._send_json(400, {"error": f"bad json: {e}"})
            if not isinstance(body, dict) or not isinstance(body.get("version"), int):
                return self._send_json(400, {"error": "version (integer) is required"})
            with docs_lock:
                self._apply(parts[1], body["version"])

        def do_DELETE(self) -> None:  # noqa: N802
            parts, _ = self._route()
            if len(parts) != 2 or parts[0] != "documents":
                return self._send_json(404, {"error": "bad route"})
            with docs_lock:
                doc = docs.get(parts[1])
                if doc is None:
                    return self._send_json(404, {"error": "not found"})
                try:
                    removed = sum(ledger.delete(kind, eid) for kind, eid in doc["applied"])
                except _THETA_ERRORS as e:
                    return self._send_json(502, {"error": f"theta: {e}"})
                docs.delete(parts[1])
            self._send_json(200, {"deleted": True, "removed": removed})

        def _read_upload(self) -> bytes | None:
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                length = 0
            if length > _MAX_UPLOAD_BYTES:
                self._send_json(413, {"error": "file is larger than 10 MB"})
                return None
            content = self.rfile.read(length) if length > 0 else b""
            if not content or len(content) != length:
                self._send_json(400, {"error": "empty or truncated body"})
                return None
            return content

        def _apply(self, doc_id: str, version: int) -> None:
            doc = docs.get(doc_id)
            if doc is None:
                return self._send_json(404, {"error": "not found"})
            if (doc["status"] not in (EXTRACTED, APPLIED)
                    or not version == doc["version"] == doc["extraction_version"]):
                return self._send_json(409, {"error": "stale version", "version": doc["version"]})
            applied: list[list[str]] = []
            errors: list[dict[str, Any]] = []
            intended = list(doc["applied"])
            for row in doc["extraction"]:
                key = [row["kind"], row["entry_id"]]
                if not row["error"] and key not in intended:
                    intended.append(key)
            docs.record_intended(doc_id, version, intended)
            try:
                for row in doc["extraction"]:
                    if row["error"]:
                        continue
                    try:
                        ledger.put(row["kind"], row["entry_id"], row["body"])
                    except LedgerHTTPError as e:
                        # Only 400 is about this row. Skipping on anything else
                        # would delete its earlier entry below.
                        if e.status != 400:
                            raise
                        errors.append({"index": row["index"], "error": e.api_error or str(e)})
                        continue
                    applied.append([row["kind"], row["entry_id"]])
                removed = sum(ledger.delete(kind, eid)
                              for kind, eid in doc["applied"] if [kind, eid] not in applied)
            except _THETA_ERRORS as e:
                return self._send_json(502, {"error": f"theta: {e}"})
            docs.record_applied(doc_id, version, applied)
            self._send_json(200, {"applied": len(applied), "removed": removed,
                                  "errors": errors, "version": version})

    return Handler


def build_server(host: str, port: int, docs: DocumentStore,
                 ledger_base_url: str) -> ThreadingHTTPServer:
    return ThreadingHTTPServer((host, port), make_handler(docs, LedgerClient(ledger_base_url)))


def main() -> None:
    db_path = os.environ.get("DOCUMENTS_DB_PATH")
    if not db_path:
        sys.exit("DOCUMENTS_DB_PATH is required")
    os.makedirs(os.path.dirname(db_path) or ".", exist_ok=True)
    ledger_base_url = os.environ.get("LEDGER_BASE_URL", "http://127.0.0.1:8765")
    host = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("HOST", "127.0.0.1")
    port = int(sys.argv[2]) if len(sys.argv) > 2 else int(os.environ.get("PORT", "8766"))
    server = build_server(host, port, DocumentStore(db_path), ledger_base_url)
    print(f"document service listening on http://{host}:{port}, ledger at {ledger_base_url}",
          flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()


if __name__ == "__main__":
    main()
