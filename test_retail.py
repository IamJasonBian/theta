import importlib.util
import os

from retail_store import RetailStore

_spec = importlib.util.spec_from_file_location(
    "retail_collector",
    os.path.join(os.path.dirname(__file__), "scripts", "retail_collector.py"),
)
rc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rc)


def test_clean_strips_everything_but_search_terms():
    c = rc.clean("https://www.bestbuy.com/site/searchpage.jsp?st=split+keyboard"
                 "&irclickid=SECRET&loc=Capital+One#frag")
    assert c == {"url": "https://www.bestbuy.com/site/searchpage.jsp?st=split+keyboard",
                 "retailer": "Best Buy", "kind": "search"}


def test_clean_drops_tokens_and_order_ids():
    c = rc.clean("https://www.bestbuy.com/checkout/thank-you?prefetch=true&orderId=abc")
    assert c["url"] == "https://www.bestbuy.com/checkout/thank-you" and c["kind"] == "purchase"
    c = rc.clean("https://capitaloneshopping.com/api/v1/redirectV2?token=eyJ&aff=x")
    assert "?" not in c["url"] and c["kind"] == "cashback"


def test_clean_rejects_non_retailers_and_lookalikes():
    for url in ("https://mail.google.com/mail/u/0/",
                "https://bestbuy.com.evil.example/cart",
                "https://notbestbuy.com/cart",
                "http://www.bestbuy.com/cart",
                "https://www.apple.com/iphone/",
                "chrome://settings"):
        assert rc.clean(url) is None, url
    assert rc.clean("https://www.apple.com/shop/buy-iphone")["retailer"] == "Apple"


def test_clean_marks_application_hosts_and_keeps_the_route():
    c = rc.clean("https://sws-gateway-nr.schwab.com/ui/host/?sid=SECRET#/personal-information")
    assert c == {"url": "https://sws-gateway-nr.schwab.com/ui/host/#/personal-information",
                 "retailer": "Schwab", "kind": "apply"}
    assert rc.clean("https://sws-gateway-nr.schwab.com/ui/host/#token=abc")["url"].endswith("/host/")
    assert rc.clean("https://client.schwab.com/app/accounts/summary/") is None


def _visit(i):
    return {"id": f"P:{i}", "visited_at": f"2026-11-06T21:5{i}:00+00:00", "retailer": "Best Buy",
            "kind": "cart", "url": "https://www.bestbuy.com/cart", "title": "Cart"}


def test_sync_is_idempotent_and_replaces_tabs_per_device(tmp_path):
    s = RetailStore(str(tmp_path / "r.db"))
    tab = {"retailer": "Best Buy", "kind": "cart", "url": "https://www.bestbuy.com/cart", "active": True}
    assert s.sync({"device": "a", "visits": [_visit(1), _visit(2)], "tabs": [tab, tab]}) == {"new_visits": 2, "tabs": 2}
    assert s.sync({"device": "a", "visits": [_visit(2), _visit(3)], "tabs": [tab]}) == {"new_visits": 1, "tabs": 1}
    s.sync({"device": "b", "tabs": [tab]})
    s.sync({"device": "a", "tabs": None})  # unreadable tabs leave the last snapshot alone

    snap = s.snapshot()
    assert [t["device"] for t in snap["tabs"]] == ["a", "b"]
    assert [v["id"] for v in snap["visits"]] == ["P:3", "P:2", "P:1"]
    assert snap["retailers"][0]["visits"] == 3 and {d["device"] for d in snap["devices"]} == {"a", "b"}
