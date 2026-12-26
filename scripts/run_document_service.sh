#!/usr/bin/env bash
# Run the statement document service against a theta server.
# Env: DOCUMENTS_DB_PATH (required), LEDGER_BASE_URL, HOST, PORT.
set -euo pipefail

export PYTHONUNBUFFERED=1

cd "$(dirname "$0")/.."

exec python3 document_service.py "$@"
