import http.client
import io
import json
import threading
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import api
import document_service
from documents import DocumentStore
from statement_extract import extract

SIGNED_CSV = (b"Date,Description,Amount\n"
              b"2026-06-01,Coffee,-4.50\n"
              b"2026-06-02,Payroll,\"1,000.00\"\n"
              b"2026-06-03,Rent,($900.00)\n")


def _rows(content, filename="s.csv", **kw):
    return extract(content, filename, doc_id="d", **kw)


def _flat(rows):
    return [(r["kind"], r["body"]["amount"]) for r in rows]


def test_capital_one_360_type_column_sets_direction():
    rows = _rows(
        b"Account Number,Transaction Description,Transaction Date,"
        b"Transaction Type,Transaction Amount,Balance\n"
        b"1234,Grocer,06/01/26,Debit,52.10,900\n"
        b"1234,Interest,06/30/26,Credit,1.25,901\n")
    assert _flat(rows) == [("payment", "52.10"), ("equity", "1.25")]
    assert rows[0]["entry_id"] == "d-0001"
    assert rows[0]["body"] == {"payee": "Grocer", "amount": "52.10", "card_id": "default",
                               "txn_date": "2026-06-01", "memo": "statement:d"}
    assert rows[1]["body"]["received_on"] == "2026-06-30"


def test_card_csv_with_debit_credit_columns_and_category():
    rows = _rows(
        b"Transaction Date,Posted Date,Card No.,Description,Category,Debit,Credit\n"
        b"2026-06-01,2026-06-03,1,Grocer,Groceries,20.00,\n"
        b"2026-06-04,2026-06-05,1,Refund,,,5.00\n", card_id="sapphire")
    assert _flat(rows) == [("payment", "20.00"), ("equity", "5.00")]
    assert rows[0]["body"]["txn_date"] == "2026-06-01"
    assert rows[0]["body"]["expense_account"] == "Expenses:Groceries"
    assert rows[0]["body"]["card_id"] == "sapphire"


def test_signed_amount_and_invert():
    assert _flat(_rows(SIGNED_CSV)) == [
        ("payment", "4.50"), ("equity", "1000.00"), ("payment", "900.00")]
    assert _flat(_rows(SIGNED_CSV, invert=True)) == [
        ("equity", "4.50"), ("payment", "1000.00"), ("equity", "900.00")]


def test_preamble_blank_and_bad_rows():
    rows = _rows(
        b"My Bank export\nAccount: 1234\n\n"
        b"Posting Date,Description,Amount\n"
        b"06/01/2026,Coffee,-4.50\n\n"
        b"soon,Mystery,-1\n"
        b"06/02/2026,Nothing,0.00\n"
        b"06/03/2026,Garbage,NaN\n"
        b"06/04/2026,Tea,-3\n")
    assert [bool(r["error"]) for r in rows] == [False, True, True, True, False]
    assert rows[1]["raw"] == ["soon", "Mystery", "-1"]
    assert rows[2]["error"] == "zero amount"
    assert rows[4]["entry_id"] == "d-0005"


@pytest.mark.parametrize("content, filename, message", [
    (b"x", "s.pdf", r"supported: \.csv, \.xlsx"),
    (b"not a zip", "s.xlsx", "unreadable xlsx"),
    (b"a,b\n1,2\n", "s.csv", "no header row"),
])
def test_unreadable_files_raise_value_error(content, filename, message):
    with pytest.raises(ValueError, match=message):
        _rows(content, filename)


def _xlsx():
    main = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
    rel = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("xl/workbook.xml",
                   f'<workbook xmlns="{main}" xmlns:r="{rel}"><sheets>'
                   '<sheet name="S" sheetId="1" r:id="rId7"/></sheets></workbook>')
        z.writestr("xl/_rels/workbook.xml.rels",
                   '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                   '<Relationship Id="rId7" Target="worksheets/sheet3.xml"/></Relationships>')
        z.writestr("xl/sharedStrings.xml",
                   f'<sst xmlns="{main}"><si><t>Date</t></si><si><t>Description</t></si>'
                   '<si><t>Amount</t></si><si><r><t>Cof</t></r><r><t>fee</t></r></si></sst>')
        z.writestr("xl/worksheets/sheet3.xml",
                   f'<worksheet xmlns="{main}"><sheetData>'
                   '<row><c r="A1" t="s"><v>0</v></c><c r="B1" t="s"><v>1</v></c>'
                   '<c r="D1" t="s"><v>2</v></c></row>'
                   '<row><c r="A2"><v>46174</v></c><c r="B2" t="s"><v>3</v></c>'
                   '<c r="D2"><v>-4.5000000000000001</v></c></row>'
                   '<row><c r="A3"><v>46175</v></c><c r="B3" t="inlineStr"><is><t>Gift</t></is></c>'
                   '<c r="D3"><v>25</v></c></row>'
                   '</sheetData></worksheet>')
    return buf.getvalue()


def test_xlsx_shared_inline_sparse_and_serial_dates():
    rows = _rows(_xlsx(), "s.XLSX")
    assert _flat(rows) == [("payment", "4.50"), ("equity", "25.00")]
    assert rows[0]["body"]["payee"] == "Coffee"
    assert rows[0]["body"]["txn_date"] == "2026-06-01"
    assert rows[1]["body"]["source"] == "Gift"


def test_document_versions_and_fence(tmp_path):
    docs = DocumentStore(str(tmp_path / "d.db"))
    args = ("d", "s.csv", "text/csv")
    first = docs.register(*args, b"one", {"invert": False})
    assert (first["version"], first["status"], first["applied"]) == (1, "registered", [])
    assert docs.record_extraction("d", 1, [])
    assert docs.register(*args, b"one", {"invert": False})["status"] == "extracted"
    assert docs.record_applied("d", 1, [["payment", "d-0001"]])

    second = docs.register(*args, b"two", {"invert": False})
    assert (second["version"], second["status"], second["extraction"]) == (2, "registered", None)
    assert second["applied"] == [["payment", "d-0001"]]
    assert docs.register(*args, b"two", {"invert": True})["version"] == 3
    assert not docs.record_extraction("d", 2, [])
    assert docs.content("d") == b"two"
    assert "content" not in docs.list()[0]
    assert docs.delete("d")["version"] == 3 and docs.delete("d") is None


# ---------- document service against a real theta ----------

def _start(server):
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def _stop(server):
    server.shutdown()
    server.server_close()


def _call(port, method, path, body=None, headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    if isinstance(body, dict):
        body = json.dumps(body)
    conn.request(method, path, body=body, headers=headers or {})
    resp = conn.getresponse()
    data = resp.read()
    conn.close()
    is_json = resp.headers["Content-Type"] == "application/json"
    return resp.status, json.loads(data) if is_json else data


class Stack:
    def __init__(self, db_path):
        self.store = api.InMemoryLedgerStore()
        self.theta = _start(api.build_server("127.0.0.1", 0, store=self.store))
        self.theta_port = self.theta.server_port
        self.service = _start(document_service.build_server(
            "127.0.0.1", 0, DocumentStore(db_path),
            f"http://127.0.0.1:{self.theta_port}"))

    def call(self, *args, **kw):
        return _call(self.service.server_port, *args, **kw)

    def ledger(self):
        return _call(self.theta_port, "GET", "/ledger")[1]

    def ids(self):
        return sorted(i for entries in self.ledger().values() for i in entries)

    def theta_down(self):
        _stop(self.theta)

    def theta_up(self):
        self.theta = _start(api.build_server("127.0.0.1", self.theta_port, store=self.store))


@pytest.fixture
def stack(tmp_path, monkeypatch):
    for name in ("LEDGER_DB_PATH", "WALLET_PATH"):
        monkeypatch.delenv(name, raising=False)
    stack = Stack(str(tmp_path / "documents.db"))
    yield stack
    _stop(stack.service)
    _stop(stack.theta)


def test_upload_apply_replace_delete(stack):
    status, doc = stack.call("PUT", "/documents/june?filename=june.csv", SIGNED_CSV)
    assert (status, doc["status"], doc["version"], len(doc["extraction"])) == (200, "extracted", 1, 3)
    assert "content" not in doc and stack.ids() == []

    assert stack.call("POST", "/documents/june/apply", {"version": 1}) == (
        200, {"applied": 3, "removed": 0, "errors": [], "version": 1})
    ledger = stack.ledger()
    assert stack.ids() == ["june-0001", "june-0002", "june-0003"]
    assert list(ledger["equity"]) == ["june-0002"]
    assert stack.call("POST", "/documents/june/apply", {"version": 1})[1]["removed"] == 0
    assert stack.ledger() == ledger

    shorter = b"".join(SIGNED_CSV.splitlines(True)[:2])
    assert stack.call("PUT", "/documents/june?filename=june.csv", shorter)[1]["version"] == 2
    assert stack.call("POST", "/documents/june/apply", {"version": 1}) == (
        409, {"error": "stale version", "version": 2})
    assert stack.call("POST", "/documents/june/apply", {"version": 2})[1]["removed"] == 2
    assert stack.ids() == ["june-0001"]

    listed = stack.call("GET", "/documents")[1]
    assert (listed[0]["row_count"], listed[0]["error_count"]) == (1, 0)
    assert "extraction" not in listed[0]
    assert stack.call("DELETE", "/documents/june") == (200, {"deleted": True, "removed": 1})
    assert stack.ids() == []
    assert stack.call("GET", "/documents/june")[0] == 404
    assert stack.call("DELETE", "/documents/june")[0] == 404


def test_rejected_row_is_reported_and_the_rest_apply(stack):
    stack.call("PUT", "/documents/c?filename=c.csv&card_id=nope", SIGNED_CSV)
    result = stack.call("POST", "/documents/c/apply", {"version": 1})[1]
    assert result["applied"] == 1
    assert [e["index"] for e in result["errors"]] == [1, 3]
    assert "nope" in result["errors"][0]["error"]
    assert stack.ids() == ["c-0002"]


def test_theta_down_stays_unapplied_and_retry_converges(stack):
    stack.call("PUT", "/documents/j?filename=j.csv", SIGNED_CSV)
    stack.theta_down()
    status, body = stack.call("POST", "/documents/j/apply", {"version": 1})
    assert status == 502 and body["error"].startswith("theta:")
    doc = stack.call("GET", "/documents/j")[1]
    assert (doc["status"], len(doc["applied"])) == ("extracted", 3)

    stack.theta_up()
    assert stack.call("POST", "/documents/j/apply", {"version": 1})[1]["applied"] == 3

    stack.theta_down()
    assert stack.call("DELETE", "/documents/j")[0] == 502
    assert stack.call("GET", "/documents/j")[1]["status"] == "applied"
    stack.theta_up()
    assert stack.call("DELETE", "/documents/j") == (200, {"deleted": True, "removed": 3})


def _fail_put(stack, monkeypatch, entry_id):
    put = stack.store.put

    def flaky(kind, eid, value):
        if eid == entry_id:
            raise OSError("disk full")
        put(kind, eid, value)

    monkeypatch.setattr(stack.store, "put", flaky)


def test_delete_after_partial_apply_removes_written_rows(stack, monkeypatch):
    stack.call("PUT", "/documents/j?filename=j.csv", SIGNED_CSV)
    _fail_put(stack, monkeypatch, "j-0003")
    assert stack.call("POST", "/documents/j/apply", {"version": 1})[0] == 502
    assert stack.ids() == ["j-0001", "j-0002"]
    assert stack.call("GET", "/documents/j")[1]["status"] == "extracted"

    assert stack.call("DELETE", "/documents/j") == (200, {"deleted": True, "removed": 2})
    assert stack.ids() == []


def test_partial_apply_retry_and_shorter_reupload_converge(stack, monkeypatch):
    stack.call("PUT", "/documents/j?filename=j.csv", SIGNED_CSV)
    _fail_put(stack, monkeypatch, "j-0003")
    assert stack.call("POST", "/documents/j/apply", {"version": 1})[0] == 502
    shorter = b"".join(SIGNED_CSV.splitlines(True)[:2])
    stack.call("PUT", "/documents/j?filename=j.csv", shorter)
    assert stack.call("POST", "/documents/j/apply", {"version": 2})[1]["removed"] == 1
    assert stack.ids() == ["j-0001"]

    stack.call("PUT", "/documents/j?filename=j.csv", SIGNED_CSV)
    assert stack.call("POST", "/documents/j/apply", {"version": 3})[0] == 502
    monkeypatch.undo()
    assert stack.call("POST", "/documents/j/apply", {"version": 3}) == (
        200, {"applied": 3, "removed": 0, "errors": [], "version": 3})
    assert stack.ids() == ["j-0001", "j-0002", "j-0003"]


def test_theta_5xx_keeps_previously_applied_entries(tmp_path):
    seen = []

    class Unavailable(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _refuse(self):
            seen.append(self.command)
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            self.send_response(503)
            self.send_header("Content-Length", "0")
            self.end_headers()

        do_PUT = do_DELETE = _refuse

    theta = _start(ThreadingHTTPServer(("127.0.0.1", 0), Unavailable))
    docs = DocumentStore(str(tmp_path / "d.db"))
    docs.register("j", "j.csv", "", SIGNED_CSV, {})
    docs.record_extraction("j", 1, extract(SIGNED_CSV, "j.csv", doc_id="j"))
    docs.record_applied("j", 1, [["payment", "j-0001"]])
    service = _start(document_service.build_server(
        "127.0.0.1", 0, docs, f"http://127.0.0.1:{theta.server_port}"))
    try:
        assert _call(service.server_port, "POST", "/documents/j/apply", {"version": 1})[0] == 502
        assert seen == ["PUT"]
        assert docs.get("j")["applied"] == [
            ["payment", "j-0001"], ["equity", "j-0002"], ["payment", "j-0003"]]
    finally:
        _stop(service)
        _stop(theta)


def test_upload_boundary(stack):
    status, doc = stack.call("PUT", "/documents/p?filename=s.pdf", b"x")
    assert (status, doc["status"]) == (200, "failed")
    assert ".csv" in doc["error"]
    assert stack.call("POST", "/documents/p/apply", {"version": 1})[0] == 409
    assert stack.call("PUT", "/documents/p?filename=s.csv", b"x")[1]["version"] == 2

    assert stack.call("PUT", "/documents/bad%20id?filename=s.csv", b"x")[0] == 400
    assert stack.call("PUT", "/documents/a", b"x")[0] == 400
    assert stack.call("PUT", "/documents/a?filename=s.csv", b"")[0] == 400
    too_big = {"Content-Length": str(10 * 1024 * 1024 + 1)}
    assert stack.call("PUT", "/documents/a?filename=s.csv", headers=too_big)[0] == 413
    assert stack.call("POST", "/documents/a/apply", {"version": 1})[0] == 404
    assert stack.call("POST", "/documents/p/apply", {})[0] == 400
    for page in ("/", "/upload"):
        assert b"Upload statement" in stack.call("GET", page)[1]
    assert stack.call("GET", "/healthz") == (200, {"ok": True})
