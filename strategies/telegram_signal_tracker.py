"""
Telegram Signal Tracker Strategy
==================================
This script is designed to be uploaded to OpenAlgo's Python Strategy system
(via /python/upload) and run as a hosted background strategy.

What it does
------------
1. Polls the `telegram_signals` DB table for signals with status=ENTRY_PLACED.
2. For each, queries /api/v1/orderbook to detect when the entry SL-M order fills.
3. On fill → places a protective SL-M order at `stoploss` price and a LIMIT
   order at `targets[0]`.
4. Updates the signal status accordingly.

Usage (after uploading to OpenAlgo)
-------------------------------------
1. Go to OpenAlgo → Python Strategies → Upload this file.
2. Set env variables:
     OPENALGO_APIKEY   = your openalgo api key
     OPENALGO_HOST     = http://127.0.0.1:5000
     OPENALGO_DB_PATH  = db/openalgo.db      (relative to openalgo root)
3. Start the strategy. It will run until stopped.
4. The strategy polls every POLL_INTERVAL seconds (default: 10).
"""

import json
import logging
import os
import sqlite3
import sys
import time
from pathlib import Path

import requests
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env")

from broker.upstox.api.gtt_api import get_gtt_order_details
from database.auth_db import get_auth_token_broker

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("telegram_signal_tracker")

# ---------------------------------------------------------------------------
# Configuration (override via environment variables set in OpenAlgo UI)
# ---------------------------------------------------------------------------

OPENALGO_APIKEY = os.getenv("OPENALGO_APIKEY") or os.getenv("OPENALGO_API_KEY")
OPENALGO_HOST = os.getenv("OPENALGO_HOST") or os.getenv("HOST_SERVER", "http://127.0.0.1:5000")
DB_PATH = os.getenv("OPENALGO_DB_PATH", str(PROJECT_ROOT / "db" / "openalgo.db"))
POLL_INTERVAL = int(os.getenv("TRACKER_POLL_INTERVAL", "10"))    # seconds

HEADERS = {"Content-Type": "application/json"}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def db_connect():
    conn = sqlite3.connect(str(Path(DB_PATH)), check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def validate_environment():
    issues = []

    if not OPENALGO_APIKEY or OPENALGO_APIKEY.startswith("PASTE_"):
        issues.append("OPENALGO_APIKEY / OPENALGO_API_KEY is missing")

    db_file = Path(DB_PATH)
    if not db_file.is_absolute():
        db_file = PROJECT_ROOT / db_file
    if not db_file.exists():
        issues.append(f"OpenAlgo database not found at {db_file}")

    return issues


def get_pending_signals(conn):
    """Return all signals waiting for entry fill."""
    cur = conn.execute(
        "SELECT * FROM telegram_signals WHERE status = 'ENTRY_PLACED'"
    )
    return cur.fetchall()


def get_pending_gtt_signals(conn):
    """Return all Upstox GTT-backed signals that still need reconciliation."""
    cur = conn.execute(
        """
        SELECT * FROM telegram_signals
        WHERE execution_mode = 'UPSTOX_GTT'
          AND status IN ('PENDING', 'GTT_PLACED', 'ACTIVE')
          AND gtt_order_ids IS NOT NULL
        """
    )
    return cur.fetchall()


def update_status(conn, signal_id, status, **kwargs):
    fields = ", ".join(f"{k} = ?" for k in kwargs)
    values = list(kwargs.values()) + [signal_id]
    conn.execute(
        f"UPDATE telegram_signals SET status = ?, {fields} WHERE id = ?"
        if fields
        else "UPDATE telegram_signals SET status = ? WHERE id = ?",
        [status] + values if fields else [status, signal_id],
    )
    conn.commit()


def get_orderbook():
    """Fetch full orderbook from OpenAlgo."""
    try:
        resp = requests.post(
            f"{OPENALGO_HOST}/api/v1/orderbook",
            json={"apikey": OPENALGO_APIKEY},
            timeout=10,
        )
        if resp.ok:
            payload = resp.json().get("data", {})
            if isinstance(payload, dict):
                return payload.get("orders", [])
            return payload
        print(f"[tracker] orderbook fetch failed: {resp.status_code} {resp.text[:200]}")
    except Exception as e:
        print(f"[tracker] orderbook fetch error: {e}")
    return []


def find_order_in_book(orderbook, order_id):
    """Return the order dict if found, else None."""
    for o in orderbook:
        if str(o.get("orderid", "")) == str(order_id):
            return o
    return None


def place_order(payload: dict) -> str | None:
    """Call /api/v1/placeorder and return the new orderid or None."""
    payload["apikey"] = OPENALGO_APIKEY
    try:
        resp = requests.post(
            f"{OPENALGO_HOST}/api/v1/placeorder",
            json=payload,
            timeout=10,
        )
        if resp.ok:
            return resp.json().get("orderid")
        print(f"[tracker] placeorder failed: {resp.text}")
    except Exception as e:
        print(f"[tracker] placeorder exception: {e}")
    return None


def place_protective_orders(conn, signal):
    """
    After entry fill: place SL-M at stoploss and LIMIT at targets[0].
    Returns (sl_order_id, target_order_ids_json).
    """
    action = signal["action"]
    symbol = signal["openalgo_symbol"]
    exchange = signal["exchange"]
    quantity = signal["quantity"]
    product = signal["product"]
    strategy = signal["strategy_name"]
    stoploss = signal["stoploss"]
    targets_raw = signal["targets"]

    try:
        targets = json.loads(targets_raw) if targets_raw else []
    except Exception:
        targets = []

    # Inverse action for exit orders
    exit_action = "SELL" if action.upper() == "BUY" else "BUY"

    # --- Stoploss: SL-M order ---
    # For a BUY trade: SL-M SELL triggers when price falls below stoploss
    # For a SELL trade: SL-M BUY triggers when price rises above stoploss
    sl_trigger = stoploss
    sl_payload = {
        "strategy": strategy,
        "symbol": symbol,
        "exchange": exchange,
        "action": exit_action,
        "product": product,
        "pricetype": "SL-M",
        "quantity": str(quantity),
        "price": "0",
        "trigger_price": str(sl_trigger),
        "disclosed_quantity": "0",
    }
    sl_order_id = place_order(sl_payload)
    if sl_order_id:
        print(f"[tracker] SL order placed: {sl_order_id} @ {sl_trigger}")

    # --- Target: LIMIT order at targets[0] ---
    target_order_ids = []
    if targets:
        target_price = targets[0]
        tgt_payload = {
            "strategy": strategy,
            "symbol": symbol,
            "exchange": exchange,
            "action": exit_action,
            "product": product,
            "pricetype": "LIMIT",
            "quantity": str(quantity),
            "price": str(target_price),
            "trigger_price": "0",
            "disclosed_quantity": "0",
        }
        tgt_order_id = place_order(tgt_payload)
        if tgt_order_id:
            target_order_ids.append(tgt_order_id)
            print(f"[tracker] Target order placed: {tgt_order_id} @ {target_price}")

    return sl_order_id, json.dumps(target_order_ids)


def reconcile_gtt_once(conn):
    auth_token, broker = get_auth_token_broker(OPENALGO_APIKEY)
    if not auth_token or broker != "upstox":
        print("[tracker] GTT reconciliation skipped: valid Upstox auth token not available")
        return

    signals = get_pending_gtt_signals(conn)
    if not signals:
        return

    for signal in signals:
        signal_id = signal["id"]
        try:
            gtt_ids = json.loads(signal["gtt_order_ids"] or "[]")
        except Exception:
            gtt_ids = []

        if not gtt_ids:
            continue

        for gtt_id in gtt_ids:
            response, _ = get_gtt_order_details(str(gtt_id), auth_token)
            if response.get("status") != "success":
                print(f"[tracker] GTT details fetch failed for signal {signal_id}: {response.get('message')}")
                continue

            data = response.get("data", {}) or {}
            upstox_status = str(data.get("status", "")).lower()
            rules = data.get("rules") or []
            entry_price = None
            exit_price = None
            exit_reason = None

            for rule in rules:
                strategy = str(rule.get("strategy", "")).upper()
                rule_status = str(rule.get("status", "")).lower()
                fill_price = float(rule.get("price") or rule.get("trigger_price") or 0)

                if strategy == "ENTRY" and rule_status == "triggered":
                    entry_price = fill_price
                elif strategy == "TARGET" and rule_status == "triggered":
                    exit_price = fill_price
                    exit_reason = "TARGET1_HIT"
                elif strategy == "STOPLOSS" and rule_status == "triggered":
                    exit_price = fill_price
                    exit_reason = "STOPLOSS_HIT"

            if upstox_status == "active":
                update_status(conn, signal_id, "GTT_PLACED", gtt_status=upstox_status)
                continue

            if entry_price and signal["status"] in ("PENDING", "GTT_PLACED"):
                update_status(
                    conn,
                    signal_id,
                    "ACTIVE",
                    entry_price_actual=entry_price,
                    gtt_status=upstox_status,
                )
                print(f"[tracker] GTT entry active for signal {signal_id} @ {entry_price}")

            if exit_price and exit_reason:
                action = str(signal["action"]).upper()
                quantity = float(signal["quantity"] or 0)
                actual_entry = entry_price or signal["entry_price_actual"] or signal["gtt_place_price"] or 0
                direction = 1 if action == "BUY" else -1
                pnl = round((exit_price - actual_entry) * quantity * direction, 2)
                update_status(
                    conn,
                    signal_id,
                    "CLOSED",
                    exit_price_actual=exit_price,
                    pnl=pnl,
                    exit_reason=exit_reason,
                    gtt_status=upstox_status,
                    notes=f"GTT resolved via {exit_reason}",
                )
                print(
                    f"[tracker] GTT exit for signal {signal_id}: {exit_reason} "
                    f"entry={actual_entry} exit={exit_price} pnl={pnl}"
                )
                continue

            if upstox_status == "cancelled":
                update_status(
                    conn,
                    signal_id,
                    "CLOSED",
                    exit_reason="CANCELLED",
                    gtt_status=upstox_status,
                    notes="GTT cancelled in Upstox",
                )
                print(f"[tracker] GTT cancelled for signal {signal_id}")
            elif upstox_status == "expired":
                update_status(
                    conn,
                    signal_id,
                    "CLOSED",
                    exit_reason="EXPIRED",
                    gtt_status=upstox_status,
                    notes="GTT expired in Upstox",
                )
                print(f"[tracker] GTT expired for signal {signal_id}")


# ---------------------------------------------------------------------------
# Main monitoring loop
# ---------------------------------------------------------------------------

def monitor_once(conn):
    reconcile_gtt_once(conn)

    signals = get_pending_signals(conn)
    if not signals:
        return

    orderbook = get_orderbook()

    for signal in signals:
        signal_id = signal["id"]
        order_id = signal["entry_order_id"]

        if not order_id:
            continue

        order = find_order_in_book(orderbook, order_id)
        if not order:
            continue

        status_str = str(order.get("status", "")).upper()
        # Common broker statuses for a filled order
        if any(s in status_str for s in ["COMPLETE", "FILLED", "TRADED", "EXECUTED"]):
            avg_price = float(order.get("average_price") or order.get("price") or 0)
            print(
                f"[tracker] Entry FILLED for signal {signal_id} "
                f"({signal['instrument']} {signal['strike']}{signal['option_type']}) "
                f"@ {avg_price}"
            )

            # Update to FILLED first
            update_status(conn, signal_id, "FILLED", entry_price_actual=avg_price)

            # Place protective orders
            sl_order_id, target_ids_json = place_protective_orders(conn, signal)

            # Update status
            update_status(
                conn,
                signal_id,
                "SL_PLACED",
                sl_order_id=sl_order_id or "",
                target_order_ids=target_ids_json,
            )
            print(f"[tracker] Signal {signal_id} → SL_PLACED")

        elif any(s in status_str for s in ["CANCEL", "REJECT", "EXPIRED"]):
            update_status(conn, signal_id, "CLOSED", notes=f"Entry order {status_str}")
            print(f"[tracker] Signal {signal_id} entry order {status_str} → CLOSED")


def main():
    issues = validate_environment()
    if issues:
        print("[tracker] Startup failed:")
        for issue in issues:
            print(f"[tracker] - {issue}")
        sys.exit(1)

    print("[tracker] Telegram Signal Tracker started")
    print(f"[tracker] OpenAlgo host: {OPENALGO_HOST}")
    print(f"[tracker] DB path: {DB_PATH}")
    print(f"[tracker] Poll interval: {POLL_INTERVAL}s")

    conn = db_connect()

    while True:
        try:
            monitor_once(conn)
        except Exception as e:
            print(f"[tracker] Error in monitor loop: {e}")
        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
