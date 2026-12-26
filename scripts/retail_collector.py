"""
Send retailer browsing activity from this Mac's Chrome to theta on another host.

Only allowlisted retailer sites are read out, and URLs are reduced to host, path
and a few search params before leaving this machine, so affiliate tokens, order
ids and session values never do. Coach can't see this: Chrome isn't syncing
history to it, and SSH sessions can't drive its Chrome.

  python3 scripts/retail_collector.py --dry-run          # show what would be sent
  python3 scripts/retail_collector.py --days 30          # backfill once
  python3 scripts/retail_collector.py --loop             # keep tabs + visits current
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit

RETAILERS = {
    "bestbuy.com": "Best Buy", "amazon.com": "Amazon", "target.com": "Target",
    "walmart.com": "Walmart", "costco.com": "Costco", "newegg.com": "Newegg",
    "bhphotovideo.com": "B&H", "homedepot.com": "Home Depot", "lowes.com": "Lowe's",
    "microcenter.com": "Micro Center", "ebay.com": "eBay", "apple.com": "Apple",
    "capitaloneshopping.com": "Capital One Shopping",
}
KEEP_PARAMS = {"st", "skuId", "k", "q", "searchTerm", "_nkw"}
# Account-application flows: exact hosts only, every page is kind "apply", and
# the SPA route in the fragment is kept because it names the step.
APPLY_HOSTS = {"sws-gateway-nr.schwab.com": "Schwab"}

_KINDS = [
    ("cashback", r"/api/v1/redirect"),
    ("purchase", r"thank-?you|order-?confirmation|/buy/.*thankyou"),
    ("checkout", r"/checkout|/buy/|/gp/buy"),
    ("cart", r"/cart|/basket|/gp/cart"),
    ("search", r"/search|/s$|/sch/|searchpage"),
    ("account", r"/order|/purchasehistory|/account|/profile|/my-rewards|/customer|/identity|ccdashboard|/credit-card"),
    ("product", r"/product/|/site/.*\.p$|/dp/|/ip/|/p/|/itm/|/shop/buy"),
]
_EPOCH_DELTA_S = 11644473600  # Chrome timestamps count from 1601


def retailer_for(host: str, path: str) -> str | None:
    """Return the retailer label for a host, or None if it isn't allowlisted.

    Args:
        host: URL hostname.
        path: URL path; apple.com only counts under ``/shop``.

    Returns:
        Display name, or None.
    """
    host = host.lower()
    if host in APPLY_HOSTS:
        return APPLY_HOSTS[host]
    for domain, label in RETAILERS.items():
        if host == domain or host.endswith("." + domain):
            if domain == "apple.com" and not path.startswith("/shop"):
                return None
            return label
    return None


def clean(url: str) -> dict[str, str] | None:
    """Reduce a URL to safe fields.

    Args:
        url: Raw URL from Chrome.

    Returns:
        ``{"url", "retailer", "kind"}``, or None for anything not on the
        allowlist. The kept URL has only ``KEEP_PARAMS`` and no fragment,
        except the route on ``APPLY_HOSTS``.
    """
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname:
        return None
    retailer = retailer_for(parts.hostname, parts.path)
    if retailer is None:
        return None
    query = urlencode([(k, v) for k, v in parse_qsl(parts.query) if k in KEEP_PARAMS])
    url = f"https://{parts.hostname}{parts.path}" + (f"?{query}" if query else "")
    if parts.hostname in APPLY_HOSTS:
        kind = "apply"
        if re.fullmatch(r"/[\w/-]+", parts.fragment):
            url += f"#{parts.fragment}"
    else:
        kind = next((k for k, pat in _KINDS if re.search(pat, parts.path, re.I)), "other")
    return {
        "url": url,
        "retailer": retailer,
        "kind": kind,
    }


def read_visits(profile_dir: str, days: float) -> list[dict[str, str]]:
    """Read recent retailer visits from a copy of Chrome's locked History db.

    Args:
        profile_dir: Chrome profile directory.
        days: How far back to read.

    Returns:
        Cleaned visit dicts, oldest first.
    """
    since = datetime.now(timezone.utc) - timedelta(days=days)
    floor = int((since.timestamp() + _EPOCH_DELTA_S) * 1_000_000)
    profile = os.path.basename(profile_dir).replace(" ", "")
    with tempfile.TemporaryDirectory() as d:
        copy = os.path.join(d, "History")
        shutil.copy(os.path.join(profile_dir, "History"), copy)
        conn = sqlite3.connect(copy)
        try:
            rows = conn.execute(
                "SELECT v.id, v.visit_time, u.url, u.title FROM visits v"
                " JOIN urls u ON u.id = v.url WHERE v.visit_time >= ?"
                " ORDER BY v.visit_time", (floor,)).fetchall()
        finally:
            conn.close()
    out = []
    for vid, vtime, url, title in rows:
        c = clean(url)
        if c:
            at = datetime.fromtimestamp(vtime / 1_000_000 - _EPOCH_DELTA_S, timezone.utc)
            out.append({**c, "id": f"{profile}:{vid}", "title": title or "",
                        "visited_at": at.isoformat(timespec="seconds")})
    return out


_TABS_SCRIPT = """
if application "Google Chrome" is running then
  tell application "Google Chrome"
    set out to ""
    repeat with w in windows
      set ai to active tab index of w
      set i to 0
      repeat with t in tabs of w
        set i to i + 1
        set out to out & ((i = ai) as text) & (character id 9) & (URL of t) & (character id 9) & (title of t) & (character id 10)
      end repeat
    end repeat
    return out
  end tell
end if
return ""
"""


def read_tabs() -> list[dict[str, Any]] | None:
    """List open retailer tabs across all Chrome windows.

    Returns:
        Cleaned tab dicts, or None if Chrome couldn't be read.
    """
    r = subprocess.run(["osascript", "-e", _TABS_SCRIPT], capture_output=True, text=True)
    if r.returncode != 0:
        print(f"tabs unavailable: {r.stderr.strip()}", file=sys.stderr, flush=True)
        return None
    tabs = []
    for line in r.stdout.splitlines():
        parts = line.split("\t", 2)
        c = clean(parts[1]) if len(parts) == 3 else None
        if c:
            tabs.append({**c, "title": parts[2], "active": parts[0] == "true"})
    return tabs


def push(host: str, port: int, body: dict[str, Any]) -> dict[str, Any]:
    """POST to theta on ``host`` over SSH, so no tunnel has to stay up.

    Args:
        host: SSH host running theta on its loopback.
        port: theta's port on that host.
        body: The sync payload.

    Returns:
        The API's JSON response.

    Raises:
        subprocess.CalledProcessError: SSH or the API failed.
    """
    r = subprocess.run(
        ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", host,
         "curl -sS -f -m 20 -X POST -H 'Content-Type: application/json'"
         f" --data-binary @- http://127.0.0.1:{port}/retail/sync"],
        input=json.dumps(body), capture_output=True, text=True, check=True)
    return json.loads(r.stdout)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    p.add_argument("--host", default="coach-in-a-cave")
    p.add_argument("--port", type=int, default=int(os.environ.get("THETA_PORT", "8771")))
    p.add_argument("--profile", default="Profile 3", help="Chrome profile dir for history")
    p.add_argument("--days", type=float, default=1.0)
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--loop", action="store_true")
    p.add_argument("--interval", type=float, default=60.0)
    a = p.parse_args(argv)

    profile_dir = os.path.expanduser(
        f"~/Library/Application Support/Google/Chrome/{a.profile}")
    device = socket.gethostname().split(".")[0]
    while True:
        try:
            body = {"device": device, "visits": read_visits(profile_dir, a.days), "tabs": read_tabs()}
            if a.dry_run:
                print(json.dumps(body, indent=2))
                return 0
            print(datetime.now().isoformat(timespec="seconds"),
                  push(a.host, a.port, body), flush=True)
        except (OSError, sqlite3.Error, subprocess.CalledProcessError) as e:
            detail = getattr(e, "stderr", "") or e
            print(f"sync failed: {detail}", file=sys.stderr, flush=True)
            if not a.loop:
                return 1
        if not a.loop:
            return 0
        time.sleep(a.interval)


if __name__ == "__main__":
    sys.exit(main())
