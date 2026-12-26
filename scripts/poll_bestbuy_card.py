"""
Push a My Best Buy Credit Card snapshot into the theta ledger as a debt entry.

Source: the JSON the bestbuy.com/services/ccdashboard page loads from
``/profile/rest/c/paymentinfo/creditcard/<cardId>/banklinkinfo``. That call
needs the signed-in browser session (Akamai bot cookies), so fetch it from
the logged-in Chrome tab and pipe the JSON here:

  // in the ccdashboard tab
  const u = performance.getEntriesByType('resource').map(e => e.name)
    .find(u => u.includes('/banklinkinfo'));
  copy(await (await fetch(u, {credentials: 'include'})).text());

  pbpaste | python3 scripts/poll_bestbuy_card.py --theta http://127.0.0.1:8765

Observed shape (2026-11-06)::

  {"accountNumber4": "...", "customerId": "...", "id": "...",
   "currentBillingSummary": {"accountBalance": 0, "lastPaymentAmount": 0,
                             "minPaymentDueAmount": 0, "openToBuyAmount": 0}}

The payload has no due date when the balance is $0, so a zero balance is
skipped, and a non-zero balance needs a due date from the payload or from
``--due-date``.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date
from typing import Any

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _ROOT)

from client import LedgerClient  # noqa: E402

_DUE_KEYS = ("paymentDueDate", "dueDate", "nextPaymentDueDate")


def normalize_bestbuy_card(
    payload: dict[str, Any], *, today: date, due_date: str | None = None,
) -> dict[str, Any] | None:
    """Map a banklinkinfo payload to an AddDebtOperator body.

    Args:
        payload: The banklinkinfo JSON.
        today: Valuation date written to ``as_of``.
        due_date: ISO due date; overrides any due date in the payload.

    Returns:
        The debt body with an ``id`` key, or None if nothing is owed.

    Raises:
        ValueError: The balance is non-zero but no due date is known.
    """
    s = payload["currentBillingSummary"]
    balance = s["accountBalance"]
    due = due_date or next((s.get(k) or payload.get(k) for k in _DUE_KEYS
                            if s.get(k) or payload.get(k)), None)
    if not balance and not due:
        return None
    if not due:
        raise ValueError(f"balance {balance} but no due date; pass --due-date")
    return {
        "id": f"bestbuy-card-{payload['accountNumber4']}",
        "creditor": "My Best Buy Credit Card",
        "principal": str(balance),
        "due_date": str(due)[:10],
        "as_of": today.isoformat(),
        "memo": (f"bestbuy-ccdashboard min={s.get('minPaymentDueAmount')}"
                 f" available={s.get('openToBuyAmount')}"
                 f" last_payment={s.get('lastPaymentAmount')}"),
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    p.add_argument("file", nargs="?", default="-", help="banklinkinfo JSON (default stdin)")
    p.add_argument("--theta", default=os.environ.get("THETA_URL", "http://127.0.0.1:8765"))
    p.add_argument("--due-date", help="ISO due date when the payload lacks one")
    p.add_argument("--dry-run", action="store_true", help="print the body, don't PUT")
    a = p.parse_args(argv)

    raw = sys.stdin.read() if a.file == "-" else open(a.file).read()
    row = normalize_bestbuy_card(json.loads(raw), today=date.today(), due_date=a.due_date)
    if row is None:
        print("balance $0 and no due date: nothing to sync")
        return 0
    if a.dry_run:
        print(json.dumps(row, indent=2))
        return 0
    rec = LedgerClient(a.theta).put("debt", row["id"], row)
    print(json.dumps(rec.data, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
