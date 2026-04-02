"""
Telegram Signals Blueprint
===========================
Receives structured trading signals from TelegramGateKeeper, resolves the
option symbol via the master-contract DB, and queues SL-M entry orders through
OpenAlgo's /api/v1/placeorder endpoint.

Architecture:
  TelegramGateKeeper  →  POST /telegram_signals/webhook/<api_key>
                          ↓ (queue)
                         /api/v1/placeorder  (SL-M entry trigger)
                          ↓ (on fill, handled by signal tracker strategy)
                         /api/v1/placeorder  (SL-M stoploss + LIMIT target)

The SL-M entry order sits in the broker's order book and triggers automatically
when the market price crosses the trigger level — equivalent to a GTT entry rule
but fully visible in the OpenAlgo dashboard.
"""

import json
import os
import queue
import re
import threading
import time as time_module
from collections import deque
from datetime import datetime
from time import time

import pytz
import requests
from flask import Blueprint, jsonify, redirect, request, session, url_for

from broker.upstox.api.gtt_api import fetch_ltp, place_gtt_order_api
from database.auth_db import (
    get_api_key_for_tradingview,
    get_auth_token_broker,
    get_broker_name,
    verify_api_key,
)
from database.settings_db import get_analyze_mode
from database.symbol import fno_search_symbols_db
from database.token_db import get_token
from database.telegram_signals_db import (
    create_signal,
    get_recent_signals,
    signal_exists,
    update_signal_entry_placed,
    update_signal_gtt_placed,
    update_signal_failed,
)
from limiter import limiter
from utils.logging import get_logger
from utils.session import check_session_validity

logger = get_logger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

WEBHOOK_RATE_LIMIT = os.getenv("WEBHOOK_RATE_LIMIT", "100 per minute")
BASE_URL = os.getenv("HOST_SERVER", "http://127.0.0.1:5000")

# Default order config (can be overridden by webhook payload)
DEFAULT_QUANTITY = int(os.getenv("TELEGRAM_SIGNAL_QUANTITY", "1"))
DEFAULT_LOTS = int(os.getenv("TELEGRAM_SIGNAL_DEFAULT_LOTS", "1"))
DEFAULT_PRODUCT = os.getenv("TELEGRAM_SIGNAL_PRODUCT", "MIS")
DEFAULT_STRATEGY = os.getenv("TELEGRAM_SIGNAL_STRATEGY", "telegram_signals")
SQUAREOFF_TIME = os.getenv("TELEGRAM_SIGNAL_SQUAREOFF", "15:15")   # IST HH:MM
EXECUTION_MODE = os.getenv("TELEGRAM_SIGNAL_EXECUTION_MODE", "AUTO").strip().upper()
REJECT_IF_LTP_OUTSIDE_RANGE = os.getenv(
    "TELEGRAM_SIGNAL_REJECT_IF_LTP_OUTSIDE_RANGE", "TRUE"
).strip().lower() in ("true", "1", "yes", "on")
STRICT_TEMPLATE_ENABLED = os.getenv("STRICT_TEMPLATE_ENABLED", "FALSE").strip().lower() in (
    "true",
    "1",
    "yes",
    "on",
)
SIGNAL_TEMPLATE_DELIMITER = os.getenv("SIGNAL_TEMPLATE_DELIMITER", "|")

# Instrument → exchange mapping
INSTRUMENT_EXCHANGE = {
    "NIFTY": "NFO",
    "BANKNIFTY": "NFO",
    "FINNIFTY": "NFO",
    "MIDCPNIFTY": "NFO",
    "SENSEX": "BFO",
    "BANKEX": "BFO",
}

# ---------------------------------------------------------------------------
# Blueprint + queue infrastructure (mirrors chartink.py pattern)
# ---------------------------------------------------------------------------

telegram_signals_bp = Blueprint("telegram_signals_bp", __name__, url_prefix="/telegram_signals")

signal_order_queue = queue.Queue()
order_processor_running = False
order_processor_lock = threading.Lock()

# Rate-limit tracker: max 10 regular orders per second
last_regular_orders = deque(maxlen=10)

_OPTION_RE = re.compile(r"^(?P<strike>\d+)(?P<option_type>CE|PE)$", re.IGNORECASE)


def process_orders():
    """Background thread: drain the signal queue and call /api/v1/placeorder."""
    global order_processor_running

    while True:
        try:
            now = time()

            # Evict timestamps older than 1 second
            while last_regular_orders and now - last_regular_orders[0] > 1:
                last_regular_orders.popleft()

            if len(last_regular_orders) < 10:
                try:
                    item = signal_order_queue.get_nowait()
                    if item is None:  # poison pill
                        break

                    payload = item["payload"]
                    signal_id = item.get("signal_id")

                    try:
                        resp = requests.post(
                            f"{BASE_URL}/api/v1/placeorder",
                            json=payload,
                            timeout=10,
                        )
                        if resp.ok:
                            data = resp.json()
                            order_id = data.get("orderid", "")
                            logger.info(
                                f"Entry order placed for {payload['symbol']} "
                                f"@ trigger {payload.get('trigger_price')} | orderid={order_id}"
                            )
                            if signal_id and order_id:
                                update_signal_entry_placed(signal_id, order_id)
                        else:
                            logger.error(
                                f"Entry order failed for {payload['symbol']}: {resp.text}"
                            )
                            if signal_id:
                                update_signal_failed(signal_id, f"placeorder error: {resp.text[:200]}")
                    except Exception as e:
                        logger.exception(f"Exception placing entry order: {e}")
                        if signal_id:
                            update_signal_failed(signal_id, str(e)[:200])

                    last_regular_orders.append(now)

                except queue.Empty:
                    time_module.sleep(0.05)
            else:
                time_module.sleep(0.1)

        except Exception as e:
            logger.exception(f"Order processor error: {e}")
            time_module.sleep(0.1)

    with order_processor_lock:
        order_processor_running = False


def ensure_order_processor():
    """Start the background order processor if not already running."""
    global order_processor_running
    with order_processor_lock:
        if not order_processor_running:
            order_processor_running = True
            t = threading.Thread(target=process_orders, daemon=True)
            t.start()


def parse_strict_template(template_text: str) -> dict | None:
    """
    Parse compact production template:
        ENTRY|SENSEX|72700PE|230|240|200|270|2026-04-02|1
    """
    if not template_text or SIGNAL_TEMPLATE_DELIMITER not in template_text:
        return None

    parts = [part.strip() for part in template_text.strip().split(SIGNAL_TEMPLATE_DELIMITER)]
    if len(parts) < 8:
        return None

    verb, instrument, option_value, entry_low, entry_high, stoploss, target1, expiry = parts[:8]
    lots = parts[8] if len(parts) >= 9 else str(DEFAULT_LOTS)
    match = _OPTION_RE.match(option_value)
    if not match:
        return None

    verb = verb.upper()
    if verb not in ("ENTRY", "SIGNAL", "BUY", "SELL"):
        return None

    return {
        "instrument": instrument.upper(),
        "strike": match.group("strike"),
        "option_type": match.group("option_type").upper(),
        "action": "BUY" if verb in ("ENTRY", "SIGNAL") else verb,
        "entry_low": float(entry_low),
        "entry_high": float(entry_high),
        "stoploss": float(stoploss),
        "targets": [float(target1)],
        "expiry": expiry,
        "lots": int(lots),
        "template_message": template_text.strip(),
    }


def resolve_lot_size(instrument: str, option_type: str) -> int:
    option_type = option_type.upper()
    instrument = instrument.upper()
    specific_key = f"LOT_SIZE_{instrument}_{option_type}"
    fallback_key = f"LOT_SIZE_{instrument}"
    raw_value = os.getenv(specific_key) or os.getenv(fallback_key)
    if raw_value:
        try:
            lot_size = int(raw_value)
            if lot_size > 0:
                return lot_size
        except ValueError:
            logger.warning(f"Invalid lot size override in {specific_key}/{fallback_key}: {raw_value}")
    return 1


def compute_signal_quantity(instrument: str, option_type: str, lots: int | None, quantity: int | None) -> tuple[int, int]:
    if quantity:
        return int(quantity), int(lots or DEFAULT_LOTS)

    lots_value = int(lots or DEFAULT_LOTS)
    if lots_value <= 0:
        raise ValueError("lots must be greater than 0")

    lot_size = resolve_lot_size(instrument, option_type)
    return lot_size * lots_value, lots_value


# ---------------------------------------------------------------------------
# Symbol resolution helpers
# ---------------------------------------------------------------------------

def _normalize_expiry(expiry_str: str) -> str | None:
    """
    Convert TelegramGateKeeper expiry format to master-contract DB format.

    Examples:
        "7th NOVEMBER"  → "07-NOV-24"
        "13th NOVEMBER" → "13-NOV-24"
        "06NOV25"       → "06-NOV-25"
        ""              → None (caller will skip expiry filter)
    """
    if not expiry_str:
        return None

    expiry_str = expiry_str.strip()

    # Format: "7th NOVEMBER", "13th DECEMBER" etc.
    import re
    m = re.match(
        r"(\d{1,2})(?:st|nd|rd|th)?\s+([A-Za-z]+)(?:\s+(\d{2,4}))?",
        expiry_str,
        re.IGNORECASE,
    )
    if m:
        day = int(m.group(1))
        month_str = m.group(2)[:3].upper()
        year_str = m.group(3)
        if year_str:
            year = int(year_str) % 100  # take last 2 digits
        else:
            # Use current or next year based on month
            now = datetime.now(pytz.timezone("Asia/Kolkata"))
            month_map = {
                "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4,
                "MAY": 5, "JUN": 6, "JUL": 7, "AUG": 8,
                "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
            }
            m_num = month_map.get(month_str, now.month)
            y = now.year
            if m_num < now.month or (m_num == now.month and day < now.day):
                y += 1
            year = y % 100
        return f"{day:02d}-{month_str}-{year:02d}"

    # Format: "06NOV25" or "06NOV2025"
    m2 = re.match(r"(\d{2})([A-Za-z]{3})(\d{2,4})", expiry_str.strip())
    if m2:
        day = m2.group(1)
        month = m2.group(2).upper()
        yr = int(m2.group(3)) % 100
        return f"{day}-{month}-{yr:02d}"

    return None


def resolve_option_symbol(instrument: str, strike: str, option_type: str, expiry_str: str):
    """
    Look up the canonical OpenAlgo symbol from the master-contract DB.

    Returns (symbol, exchange) or (None, None) on failure.
    """
    instrument = instrument.upper().strip()
    option_type = option_type.upper().strip()  # CE or PE
    exchange = INSTRUMENT_EXCHANGE.get(instrument)

    if not exchange:
        logger.warning(f"Unknown instrument for exchange mapping: {instrument}")
        return None, None

    expiry_db = _normalize_expiry(expiry_str)
    strike_val = float(strike)

    results = fno_search_symbols_db(
        underlying=instrument,
        exchange=exchange,
        expiry=expiry_db,
        instrumenttype=option_type,
        strike_min=strike_val - 0.5,
        strike_max=strike_val + 0.5,
        limit=5,
    )

    if not results:
        # Retry without expiry filter (market may not have loaded weekly expiries yet)
        logger.warning(
            f"Symbol not found with expiry '{expiry_db}' — retrying without expiry filter"
        )
        results = fno_search_symbols_db(
            underlying=instrument,
            exchange=exchange,
            instrumenttype=option_type,
            strike_min=strike_val - 0.5,
            strike_max=strike_val + 0.5,
            limit=5,
        )

    if results:
        first = results[0]
        symbol = first.get("symbol") or first.get("brsymbol")
        exch = first.get("exchange", exchange)
        return symbol, exch

    return None, None


# ---------------------------------------------------------------------------
# Order payload builder
# ---------------------------------------------------------------------------

def build_entry_order(
    api_key: str,
    symbol: str,
    exchange: str,
    action: str,
    entry_low: float,
    entry_high: float,
    quantity: int,
    product: str,
    strategy_name: str,
) -> dict:
    """
    Build the /api/v1/placeorder payload for the entry SL-M trigger.

    For BUY signals: trigger when price rises above entry_high  → trigger_price = entry_high
    For SELL signals: trigger when price falls below entry_low  → trigger_price = entry_low

    SL-M orders sit in the broker's book and execute at market when triggered,
    mimicking a GTT ENTRY rule.
    """
    trigger_price = entry_high if action.upper() == "BUY" else entry_low

    return {
        "apikey": api_key,
        "strategy": strategy_name,
        "symbol": symbol,
        "exchange": exchange,
        "action": action.upper(),
        "product": product,
        "pricetype": "SL-M",
        "quantity": str(quantity),
        "price": "0",
        "trigger_price": str(trigger_price),
        "disclosed_quantity": "0",
    }


# ---------------------------------------------------------------------------
# Webhook endpoint
# ---------------------------------------------------------------------------

REQUIRED_FIELDS = ["instrument", "strike", "option_type", "action", "stoploss", "targets"]


@telegram_signals_bp.route("/webhook/<api_key>", methods=["POST"])
@limiter.limit(WEBHOOK_RATE_LIMIT)
def webhook(api_key):
    """
    Receive a structured trading signal from TelegramGateKeeper.

    Expected JSON payload:
    {
      "instrument": "NIFTY",
      "strike": "25600",
      "option_type": "CE",
      "action": "BUY",
      "entry_low": "350",
      "entry_high": "360",
      "stoploss": "345",
      "targets": "390/450/574",
      "expiry": "7th NOVEMBER",
      "signal_hash": "abc123...",
      "event_type": "NEW",
      "quantity": 1,          (optional, overrides DEFAULT_QUANTITY)
      "product": "MIS",       (optional, overrides DEFAULT_PRODUCT)
      "strategy": "my_strat"  (optional, overrides DEFAULT_STRATEGY)
    }
    """
    try:
        # 1. Validate API key
        user_details = verify_api_key(api_key)
        if not user_details:
            logger.warning(f"Invalid API key in telegram_signals webhook")
            return jsonify({"status": "error", "message": "Invalid API key"}), 401

        # 2. Parse payload
        data = request.get_json(silent=True)
        if not data:
            return jsonify({"status": "error", "message": "No JSON payload"}), 400

        # Optional fast path for deterministic production template
        if data.get("message"):
            parsed_template = parse_strict_template(str(data["message"]))
            if parsed_template:
                merged = data.copy()
                merged.update(parsed_template)
                data = merged
            elif STRICT_TEMPLATE_ENABLED:
                return jsonify({
                    "status": "error",
                    "message": "Signal does not match the configured strict template",
                }), 400

        # 3. Validate required fields
        missing = [f for f in REQUIRED_FIELDS if not data.get(f)]
        if missing:
            return jsonify({
                "status": "error",
                "message": f"Missing required fields: {', '.join(missing)}",
            }), 400

        instrument = data["instrument"].upper()
        strike = str(data["strike"])
        option_type = data["option_type"].upper()
        action = data["action"].upper()
        entry_low = float(data.get("entry_low") or data.get("stoploss", 0))
        entry_high = float(data.get("entry_high") or data.get("entry_low") or 0)
        stoploss = float(data["stoploss"])
        targets_raw = data["targets"]  # "390/450/574" or [390, 450, 574]
        expiry = data.get("expiry", "")
        signal_hash = data.get("signal_hash", "")
        event_type = data.get("event_type", "NEW")
        lots = int(data.get("lots") or DEFAULT_LOTS)
        quantity, lots = compute_signal_quantity(
            instrument=instrument,
            option_type=option_type,
            lots=lots,
            quantity=int(data["quantity"]) if data.get("quantity") else None,
        )
        product = data.get("product") or DEFAULT_PRODUCT
        strategy_name = data.get("strategy") or DEFAULT_STRATEGY

        # Normalise targets to JSON string
        if isinstance(targets_raw, list):
            targets_json = json.dumps([float(t) for t in targets_raw])
        else:
            targets_json = json.dumps([float(t) for t in str(targets_raw).split("/")])

        # 4. Squareoff time check (don't accept new entries too late in the day)
        ist = pytz.timezone("Asia/Kolkata")
        now_ist = datetime.now(ist)
        squareoff_dt = datetime.strptime(SQUAREOFF_TIME, "%H:%M").time()
        if now_ist.time() >= squareoff_dt and not get_analyze_mode():
            return jsonify({
                "status": "error",
                "message": f"Past squareoff time ({SQUAREOFF_TIME} IST), signal rejected",
            }), 400

        # 5. Deduplication — skip if already processed
        if signal_hash and signal_exists(signal_hash):
            return jsonify({"status": "success", "message": "Duplicate signal, skipped"}), 200

        # 6. Resolve option symbol from master contract DB
        symbol, exchange = resolve_option_symbol(instrument, strike, option_type, expiry)
        if not symbol:
            err = f"Symbol not found: {instrument} {strike}{option_type} expiry={expiry}"
            logger.error(err)
            # Persist failed signal so it shows in dashboard
            if signal_hash:
                create_signal(
                    signal_hash=signal_hash or f"FAIL_{instrument}_{strike}_{option_type}",
                    instrument=instrument, strike=strike, option_type=option_type,
                    action=action, entry_low=entry_low, entry_high=entry_high,
                    stoploss=stoploss, targets=targets_json, expiry=expiry,
                    event_type=event_type, notes=err, quantity=quantity,
                    product=product, strategy_name=strategy_name,
                )
            return jsonify({"status": "error", "message": err}), 404

        # 7. Get API key for the authenticated user
        user_id = user_details.get("user_id") if isinstance(user_details, dict) else user_details
        user_api_key = get_api_key_for_tradingview(user_id)
        if not user_api_key:
            return jsonify({"status": "error", "message": "No API key configured for user"}), 401

        broker_name = get_broker_name(user_api_key) or get_broker_name(api_key)
        broker_execution_mode = EXECUTION_MODE
        if broker_execution_mode == "AUTO":
            broker_execution_mode = "UPSTOX_GTT" if broker_name == "upstox" else "OPENALGO_ORDER"

        target_price = min(json.loads(targets_json))
        trigger_price = entry_low if action == "BUY" else entry_low
        entry_rule = "ABOVE" if action == "BUY" else "BELOW"

        # 8. Persist signal record
        sig = create_signal(
            signal_hash=signal_hash or f"{instrument}_{strike}_{option_type}_{int(time())}",
            instrument=instrument, strike=strike, option_type=option_type,
            action=action, entry_low=entry_low, entry_high=entry_high,
            stoploss=stoploss, targets=targets_json, expiry=expiry,
            event_type=event_type, openalgo_symbol=symbol, exchange=exchange,
            quantity=quantity, lots=lots, product=product, strategy_name=strategy_name,
            execution_mode=broker_execution_mode, trigger_price=trigger_price,
            entry_rule=entry_rule, target_price=target_price,
        )

        # 9. Upstox broker-side GTT path
        if broker_execution_mode == "UPSTOX_GTT":
            auth_token, resolved_broker = get_auth_token_broker(user_api_key)
            if not auth_token or resolved_broker != "upstox":
                err = "Upstox auth token is not available for this user"
                if sig:
                    update_signal_failed(sig.id, err)
                return jsonify({"status": "error", "message": err}), 401

            instrument_token = get_token(symbol, exchange)
            current_ltp = fetch_ltp(instrument_token, auth_token) if instrument_token else None
            if (
                REJECT_IF_LTP_OUTSIDE_RANGE
                and action == "BUY"
                and entry_high
                and current_ltp is not None
                and float(current_ltp) > float(entry_high)
            ):
                message = (
                    f"Signal rejected because LTP {current_ltp} is already above entry_high {entry_high}"
                )
                if sig:
                    update_signal_failed(sig.id, message[:500])
                return jsonify({"status": "error", "message": message}), 409

            gtt_request = {
                "symbol": symbol,
                "exchange": exchange,
                "action": action,
                "entry_low": entry_low,
                "entry_high": entry_high,
                "stoploss": stoploss,
                "target_price": target_price,
                "quantity": quantity,
                "product": product,
                "strategy": strategy_name,
            }
            gtt_response, status_code = place_gtt_order_api(gtt_request, auth_token)
            if gtt_response.get("status") != "success":
                err = gtt_response.get("message", "Upstox GTT placement failed")
                if sig:
                    update_signal_failed(sig.id, err[:500])
                return jsonify({"status": "error", "message": err}), status_code

            ltp_at_placement = gtt_response.get("ltp_at_placement")
            gtt_ids = gtt_response.get("data", {}).get("gtt_order_ids", [])
            latency_meta = gtt_response.get("metadata", {}) or {}
            update_signal_gtt_placed(
                sig.id if sig else None,
                gtt_order_ids_json=json.dumps(gtt_ids),
                gtt_status=gtt_response.get("data", {}).get("status", "active"),
                gtt_place_price=ltp_at_placement,
                broker_ack_at=datetime.now(pytz.UTC),
                end_to_end_latency_ms=latency_meta.get("client_latency_ms"),
                broker_latency_ms=latency_meta.get("latency"),
                broker_order_response=json.dumps(gtt_response)[:1000],
            )

            logger.info(
                f"GTT placed: {action} {symbol} entry={entry_low}-{entry_high} "
                f"SL={stoploss} target={target_price} qty={quantity} lots={lots} gtt_ids={gtt_ids}"
            )

            return jsonify({
                "status": "success",
                "message": f"GTT placed for {symbol} ({exchange})",
                "symbol": symbol,
                "exchange": exchange,
                "execution_mode": broker_execution_mode,
                "gtt_order_ids": gtt_ids,
                "trigger_price": trigger_price,
                "target_price": target_price,
                "ltp_at_placement": ltp_at_placement,
                "latency_ms": latency_meta.get("client_latency_ms"),
            })

        # 10. Legacy OpenAlgo order queue path
        order_payload = build_entry_order(
            api_key=user_api_key,
            symbol=symbol,
            exchange=exchange,
            action=action,
            entry_low=entry_low,
            entry_high=entry_high,
            quantity=quantity,
            product=product,
            strategy_name=strategy_name,
        )

        ensure_order_processor()
        signal_order_queue.put({
            "payload": order_payload,
            "signal_id": sig.id if sig else None,
        })

        logger.info(
            f"Signal queued: {action} {instrument} {strike}{option_type} "
            f"entry={entry_low}-{entry_high} SL={stoploss} targets={targets_raw} expiry={expiry} "
            f"qty={quantity} lots={lots} mode={broker_execution_mode}"
        )

        return jsonify({
            "status": "success",
            "message": f"Entry order queued for {symbol} ({exchange})",
            "symbol": symbol,
            "exchange": exchange,
            "execution_mode": broker_execution_mode,
            "trigger_price": entry_high if action == "BUY" else entry_low,
        })

    except Exception as e:
        logger.exception(f"Error in telegram_signals webhook: {e}")
        return jsonify({"status": "error", "message": str(e)}), 500


# ---------------------------------------------------------------------------
# Dashboard routes
# ---------------------------------------------------------------------------

@telegram_signals_bp.route("/")
@check_session_validity
def index():
    """Signal dashboard — served by React SPA."""
    user_id = session.get("user")
    if not user_id:
        return redirect(url_for("auth.login"))

    # React SPA handles all UI routes; serve it from the dist build
    from blueprints.react_app import serve_react_app
    return serve_react_app()


@telegram_signals_bp.route("/api/signals")
@check_session_validity
def api_signals():
    """JSON API: recent signals for React/AJAX consumption."""
    user_id = session.get("user")
    if not user_id:
        return jsonify({"status": "error", "message": "Session expired"}), 401

    signals = get_recent_signals(limit=100)

    return jsonify({
        "status": "success",
        "signals": [
            {
                "id": s.id,
                "instrument": s.instrument,
                "strike": s.strike,
                "option_type": s.option_type,
                "action": s.action,
                "entry_low": s.entry_low,
                "entry_high": s.entry_high,
                "stoploss": s.stoploss,
                "targets": s.targets,
                "expiry": s.expiry,
                "event_type": s.event_type,
                "openalgo_symbol": s.openalgo_symbol,
                "exchange": s.exchange,
                "quantity": s.quantity,
                "lots": s.lots,
                "product": s.product,
                "strategy_name": s.strategy_name,
                "execution_mode": s.execution_mode,
                "status": s.status,
                "entry_order_id": s.entry_order_id,
                "sl_order_id": s.sl_order_id,
                "gtt_order_ids": s.gtt_order_ids,
                "gtt_status": s.gtt_status,
                "gtt_place_price": s.gtt_place_price,
                "trigger_price": s.trigger_price,
                "entry_rule": s.entry_rule,
                "target_price": s.target_price,
                "entry_price_actual": s.entry_price_actual,
                "exit_price_actual": s.exit_price_actual,
                "pnl": s.pnl,
                "exit_reason": s.exit_reason,
                "end_to_end_latency_ms": s.end_to_end_latency_ms,
                "broker_latency_ms": s.broker_latency_ms,
                "notes": s.notes,
                "created_at": s.created_at.isoformat() if s.created_at else None,
                "received_at": s.received_at.isoformat() if s.received_at else None,
                "broker_ack_at": s.broker_ack_at.isoformat() if s.broker_ack_at else None,
            }
            for s in signals
        ],
    })
