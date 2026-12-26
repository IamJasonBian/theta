"""Turn a bank or card statement (CSV, XLSX) into proposed ledger entries."""

from __future__ import annotations

import csv
import io
import os
import posixpath
import re
import zipfile
import zlib
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any
from xml.etree import ElementTree as ET


class UnsupportedFormat(ValueError):
    pass


# Order within a field is preference: a transaction date beats a posting date.
COLUMN_ALIASES: dict[str, tuple[str, ...]] = {
    "date": ("date", "transaction date", "trans. date",
             "posting date", "posted date", "post date"),
    "description": ("description", "transaction description", "payee",
                    "merchant", "name"),
    "amount": ("amount", "transaction amount"),
    "debit": ("debit", "withdrawal", "withdrawals"),
    "credit": ("credit", "deposit", "deposits"),
    "type": ("transaction type", "type", "details"),
    "category": ("category",),
}

_HEADER_SCAN_ROWS = 10
_EXCEL_EPOCH = date(1899, 12, 30)

_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
_REL_ID = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"


# ---------- readers ----------

def read_csv(content: bytes) -> list[list[str]]:
    try:
        text = content.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = content.decode("latin-1")
    try:
        return list(csv.reader(io.StringIO(text, newline="")))
    except csv.Error as e:
        raise ValueError(f"unreadable csv: {e}") from e


def _text(node: ET.Element) -> str:
    """Text of a shared or inline string, including rich-text runs."""
    runs = node.findall(f"{_NS}t") + node.findall(f"{_NS}r/{_NS}t")
    return "".join(t.text or "" for t in runs)


def _column_index(ref: str) -> int:
    n = 0
    for ch in re.match(r"[A-Z]*", ref).group():
        n = n * 26 + ord(ch) - ord("A") + 1
    return n - 1


def _first_sheet_path(z: zipfile.ZipFile) -> str:
    sheet = ET.fromstring(z.read("xl/workbook.xml")).find(f"{_NS}sheets/{_NS}sheet")
    rels = ET.fromstring(z.read("xl/_rels/workbook.xml.rels"))
    targets = {r.get("Id"): r.get("Target") for r in rels}
    target = targets[sheet.get(_REL_ID)]
    if target.startswith("/"):
        return target.lstrip("/")
    return posixpath.normpath(posixpath.join("xl", target))


def _cell_value(cell: ET.Element, shared: list[str]) -> str:
    kind = cell.get("t")
    if kind == "inlineStr":
        return _text(cell.find(f"{_NS}is"))
    value = cell.findtext(f"{_NS}v") or ""
    return shared[int(value)] if kind == "s" and value else value


def _sheet_rows(z: zipfile.ZipFile) -> list[list[str]]:
    shared: list[str] = []
    if "xl/sharedStrings.xml" in z.namelist():
        root = ET.fromstring(z.read("xl/sharedStrings.xml"))
        shared = [_text(si) for si in root.findall(f"{_NS}si")]
    table = []
    sheet = ET.fromstring(z.read(_first_sheet_path(z)))
    for row in sheet.iter(f"{_NS}row"):
        cells: dict[int, str] = {}
        for cell in row.findall(f"{_NS}c"):
            ref = cell.get("r")
            col = _column_index(ref) if ref else len(cells)
            cells[col] = _cell_value(cell, shared)
        width = max(cells, default=-1) + 1
        table.append([cells.get(i, "") for i in range(width)])
    return table


def read_xlsx(content: bytes) -> list[list[str]]:
    """Read the first worksheet as strings; date cells stay as serial numbers."""
    try:
        with zipfile.ZipFile(io.BytesIO(content)) as z:
            return _sheet_rows(z)
    except (zipfile.BadZipFile, zlib.error, ET.ParseError, KeyError, IndexError,
            AttributeError, RuntimeError, NotImplementedError) as e:
        raise ValueError(f"unreadable xlsx: {e}") from e


READERS = {".csv": read_csv, ".xlsx": read_xlsx}


# ---------- cell parsing ----------

def _parse_date(cell: str) -> date:
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%m/%d/%y"):
        try:
            return datetime.strptime(cell, fmt).date()
        except ValueError:
            pass
    if re.fullmatch(r"\d{5}(\.\d+)?", cell):
        return _EXCEL_EPOCH + timedelta(days=int(float(cell)))
    raise ValueError(f"unrecognized date {cell!r}")


def _parse_amount(cell: str) -> Decimal:
    text = re.sub(r"[$,\s]", "", cell)
    negative = text.startswith("(") and text.endswith(")")
    if negative:
        text = text[1:-1]
    try:
        value = Decimal(text).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    except InvalidOperation:
        raise ValueError(f"unrecognized amount {cell!r}") from None
    if value.is_nan():
        raise ValueError(f"unrecognized amount {cell!r}")
    return -value if negative else value


# ---------- rows -> entries ----------

def _find_header(table: list[list[str]]) -> tuple[int, dict[str, list[int]]]:
    """Locate the header row and map each field to its column indexes, best first."""
    for i, row in enumerate(table[:_HEADER_SCAN_ROWS]):
        names: dict[str, int] = {}
        for col, cell in enumerate(row):
            names.setdefault(cell.strip().lower(), col)
        columns = {field: [names[a] for a in aliases if a in names]
                   for field, aliases in COLUMN_ALIASES.items()}
        if columns["date"] and (columns["amount"] or columns["debit"] or columns["credit"]):
            return i, columns
    raise ValueError("no header row with date and amount columns")


def _cell(row: list[str], cols: list[int]) -> str:
    return row[cols[0]].strip() if cols and cols[0] < len(row) else ""


def _signed_amount(row: list[str], columns: dict[str, list[int]], invert: bool) -> Decimal:
    """Amount of one row, negative meaning money out."""
    if columns["debit"] or columns["credit"]:
        debit, credit = (
            abs(_parse_amount(text)) if (text := _cell(row, columns[side])) else Decimal("0")
            for side in ("debit", "credit"))
        if debit and credit:
            raise ValueError("row has both a debit and a credit")
        return credit - debit
    amount = _parse_amount(_cell(row, columns["amount"]))
    for col in columns["type"]:
        direction = _cell(row, [col]).lower()
        if direction in ("debit", "credit"):
            return -abs(amount) if direction == "debit" else abs(amount)
    return -amount if invert else amount


def _entry(row: list[str], columns: dict[str, list[int]], *,
           doc_id: str, card_id: str, invert: bool) -> tuple[str, dict[str, Any]]:
    when = _parse_date(_cell(row, columns["date"])).isoformat()
    amount = _signed_amount(row, columns, invert)
    if not amount:
        raise ValueError("zero amount")
    who = _cell(row, columns["description"]) or "unknown"
    memo = f"statement:{doc_id}"
    if amount > 0:
        return "equity", {"source": who, "amount": str(amount),
                          "received_on": when, "memo": memo}
    body = {"payee": who, "amount": str(-amount), "card_id": card_id,
            "txn_date": when, "memo": memo}
    if category := _cell(row, columns["category"]):
        body["expense_account"] = f"Expenses:{category}"
    return "payment", body


def extract(content: bytes, filename: str, *, doc_id: str,
            card_id: str = "default", invert: bool = False) -> list[dict[str, Any]]:
    """Propose one ledger entry per data row of a statement.

    Args:
        content: Raw file bytes.
        filename: Its extension picks the reader.
        doc_id: Prefix for entry ids and memos.
        card_id: Card that money-out rows are charged to.
        invert: The file exports charges as positive signed amounts.

    Returns:
        Rows in file order. An unparseable row carries ``error`` and ``raw``
        instead of an entry.

    Raises:
        ValueError: The file is unsupported, unreadable or has no header row.
    """
    reader = READERS.get(os.path.splitext(filename)[1].lower())
    if reader is None:
        raise UnsupportedFormat(
            f"unsupported file type; supported: {', '.join(READERS)}")
    table = reader(content)
    header, columns = _find_header(table)
    data = (row for row in table[header + 1:] if any(c.strip() for c in row))
    out = []
    for n, row in enumerate(data, start=1):
        try:
            kind, body = _entry(row, columns, doc_id=doc_id, card_id=card_id,
                                invert=invert)
        except (ValueError, OverflowError) as e:
            out.append({"index": n, "kind": None, "entry_id": None, "body": None,
                        "error": str(e), "raw": row})
        else:
            out.append({"index": n, "kind": kind, "entry_id": f"{doc_id}-{n:04d}",
                        "body": body, "error": None})
    return out
