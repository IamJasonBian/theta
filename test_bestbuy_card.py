import os
import sys
from datetime import date

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "scripts"))

from poll_bestbuy_card import normalize_bestbuy_card  # noqa: E402

TODAY = date(2026, 11, 6)


def _payload(balance, **summary):
    return {"accountNumber4": "1234",
            "currentBillingSummary": {"accountBalance": balance, "minPaymentDueAmount": 30,
                                      "openToBuyAmount": 500, "lastPaymentAmount": 0, **summary}}


def test_zero_balance_without_due_date_is_skipped():
    assert normalize_bestbuy_card(_payload(0), today=TODAY) is None


def test_balance_with_payload_due_date_becomes_debt():
    row = normalize_bestbuy_card(_payload(120.5, paymentDueDate="2026-12-01T00:00:00Z"), today=TODAY)
    assert row == {"id": "bestbuy-card-1234", "creditor": "My Best Buy Credit Card",
                   "principal": "120.5", "due_date": "2026-12-01", "as_of": "2026-11-06",
                   "memo": "bestbuy-ccdashboard min=30 available=500 last_payment=0"}


def test_due_date_argument_overrides_payload():
    row = normalize_bestbuy_card(_payload(120.5, paymentDueDate="2026-12-01"), today=TODAY,
                                 due_date="2026-12-15")
    assert row["due_date"] == "2026-12-15"


def test_balance_without_due_date_raises():
    with pytest.raises(ValueError):
        normalize_bestbuy_card(_payload(120.5), today=TODAY)
