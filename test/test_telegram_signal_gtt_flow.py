import importlib
import json
import os
import sqlite3
import sys
from pathlib import Path

import pytest
from flask import Flask


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

os.environ.setdefault("DATABASE_URL", "sqlite:///:memory:")
os.environ.setdefault("APP_KEY", "test-key")
os.environ.setdefault("API_KEY_PEPPER", "0123456789abcdef0123456789abcdef")


def _build_blueprint_app(blueprint_module):
    app = Flask(__name__)
    app.secret_key = "test"
    app.config["TESTING"] = True
    blueprint_module.limiter.init_app(app)
    app.register_blueprint(blueprint_module.telegram_signals_bp)
    return app


def test_ai_parser_strict_template_fast_path():
    from telegram_listener.ai_signal_parser import AISignalParser

    parser = AISignalParser(api_key=None, provider="OPENAI")
    signal = parser.parse("ENTRY|SENSEX|72700PE|230|240|200|270|2026-04-02|2")

    assert signal is not None
    assert signal.instrument == "SENSEX"
    assert signal.strike == "72700"
    assert signal.option_type == "PE"
    assert signal.entry_price == (230.0, 240.0)
    assert signal.stoploss == 200.0
    assert signal.targets == [270.0]
    assert signal.expiry == "2026-04-02"
    assert signal.lots == 2
    assert signal.ai_latency_ms == 0.0


def test_ai_parser_should_filter_noise():
    from telegram_listener.ai_signal_parser import AISignalParser

    parser = AISignalParser(api_key=None, provider="OPENAI")

    assert parser.should_process("BUY SENSEX 72700PE ENTRY 230-240 SL 200 TARGET 270") is True
    assert parser.should_process("TARGET 1 DONE IN SENSEX 72700PE") is False
    assert parser.should_process("Random chat message") is False


def test_parse_strict_template_and_quantity_resolution(monkeypatch):
    import blueprints.telegram_signals as telegram_signals

    monkeypatch.setenv("LOT_SIZE_SENSEX_PE", "20")
    monkeypatch.setattr(telegram_signals, "DEFAULT_LOTS", 1, raising=False)

    parsed = telegram_signals.parse_strict_template(
        "ENTRY|SENSEX|72700PE|230|240|200|270|2026-04-02|3"
    )
    quantity, lots = telegram_signals.compute_signal_quantity("SENSEX", "PE", 3, None)

    assert parsed["lots"] == 3
    assert parsed["targets"] == [270.0]
    assert quantity == 60
    assert lots == 3


def test_webhook_places_upstox_gtt_when_broker_is_upstox(monkeypatch):
    import blueprints.telegram_signals as telegram_signals

    app = _build_blueprint_app(telegram_signals)
    client = app.test_client()

    monkeypatch.setattr(telegram_signals, "EXECUTION_MODE", "AUTO", raising=False)
    monkeypatch.setattr(telegram_signals, "REJECT_IF_LTP_OUTSIDE_RANGE", True, raising=False)
    monkeypatch.setattr(telegram_signals, "verify_api_key", lambda api_key: "user1")
    monkeypatch.setattr(telegram_signals, "get_api_key_for_tradingview", lambda user_id: "oa-key")
    monkeypatch.setattr(telegram_signals, "get_broker_name", lambda api_key: "upstox")
    monkeypatch.setattr(telegram_signals, "get_auth_token_broker", lambda api_key: ("auth-token", "upstox"))
    monkeypatch.setattr(
        telegram_signals,
        "resolve_option_symbol",
        lambda instrument, strike, option_type, expiry: ("SENSEX02APR2672700PE", "BFO"),
    )
    monkeypatch.setattr(telegram_signals, "signal_exists", lambda signal_hash: False)
    monkeypatch.setattr(telegram_signals, "get_token", lambda symbol, exchange: "BSE_FO|867445")
    monkeypatch.setattr(telegram_signals, "fetch_ltp", lambda instrument_token, auth: 235.0)

    created = {}

    class DummySignal:
        id = 101

    def fake_create_signal(**kwargs):
        created.update(kwargs)
        return DummySignal()

    placed = {}

    def fake_place_gtt_order_api(data, auth):
        placed["data"] = data
        placed["auth"] = auth
        return (
            {
                "status": "success",
                "data": {"gtt_order_ids": ["GTT-1"], "status": "active"},
                "metadata": {"client_latency_ms": 142.5, "latency": 88.0},
                "ltp_at_placement": 235.0,
            },
            200,
        )

    updates = {}

    def fake_update_signal_gtt_placed(signal_id, **kwargs):
        updates["signal_id"] = signal_id
        updates.update(kwargs)
        return True

    monkeypatch.setattr(telegram_signals, "create_signal", fake_create_signal)
    monkeypatch.setattr(telegram_signals, "place_gtt_order_api", fake_place_gtt_order_api)
    monkeypatch.setattr(telegram_signals, "update_signal_gtt_placed", fake_update_signal_gtt_placed)

    response = client.post(
        "/telegram_signals/webhook/test-openalgo-api-key",
        json={
            "message": "ENTRY|SENSEX|72700PE|230|240|200|270|2026-04-02|2",
            "signal_hash": "sig-1",
        },
    )

    body = response.get_json()
    assert response.status_code == 200
    assert body["status"] == "success"
    assert body["execution_mode"] == "UPSTOX_GTT"
    assert body["gtt_order_ids"] == ["GTT-1"]
    assert created["quantity"] == 2
    assert created["lots"] == 2
    assert created["execution_mode"] == "UPSTOX_GTT"
    assert placed["data"]["entry_low"] == 230.0
    assert placed["data"]["target_price"] == 270.0
    assert updates["signal_id"] == 101
    assert json.loads(updates["gtt_order_ids_json"]) == ["GTT-1"]


def test_webhook_places_sell_upstox_gtt_with_sell_action(monkeypatch):
    import blueprints.telegram_signals as telegram_signals

    app = _build_blueprint_app(telegram_signals)
    client = app.test_client()

    monkeypatch.setattr(telegram_signals, "EXECUTION_MODE", "UPSTOX_GTT", raising=False)
    monkeypatch.setattr(telegram_signals, "verify_api_key", lambda api_key: "user1")
    monkeypatch.setattr(telegram_signals, "get_api_key_for_tradingview", lambda user_id: "oa-key")
    monkeypatch.setattr(telegram_signals, "get_broker_name", lambda api_key: "upstox")
    monkeypatch.setattr(telegram_signals, "get_auth_token_broker", lambda api_key: ("auth-token", "upstox"))
    monkeypatch.setattr(
        telegram_signals,
        "resolve_option_symbol",
        lambda instrument, strike, option_type, expiry: ("NIFTY02APR2522700CE", "NFO"),
    )
    monkeypatch.setattr(telegram_signals, "signal_exists", lambda signal_hash: False)
    monkeypatch.setattr(telegram_signals, "get_token", lambda symbol, exchange: "NSE_FO|12345")
    monkeypatch.setattr(telegram_signals, "fetch_ltp", lambda instrument_token, auth: 118.0)
    monkeypatch.setattr(telegram_signals, "create_signal", lambda **kwargs: type("Dummy", (), {"id": 404})())

    placed = {}
    def fake_place_gtt_order_api(data, auth):
        placed["payload"] = data
        return (
            {
                "status": "success",
                "data": {"gtt_order_ids": ["GTT-SELL"], "status": "active"},
                "metadata": {"client_latency_ms": 90.0, "latency": 45.0},
                "ltp_at_placement": 118.0,
            },
            200,
        )

    monkeypatch.setattr(telegram_signals, "place_gtt_order_api", fake_place_gtt_order_api)
    monkeypatch.setattr(telegram_signals, "update_signal_gtt_placed", lambda signal_id, **kwargs: True)

    response = client.post(
        "/telegram_signals/webhook/test-openalgo-api-key",
        json={
            "instrument": "NIFTY",
            "strike": "22700",
            "option_type": "CE",
            "action": "SELL",
            "entry_low": "120",
            "entry_high": "125",
            "stoploss": "130",
            "targets": "100/95",
            "expiry": "2026-04-02",
            "signal_hash": "sig-sell",
            "quantity": 10,
        },
    )

    body = response.get_json()
    assert response.status_code == 200
    assert body["execution_mode"] == "UPSTOX_GTT"
    assert placed["payload"]["action"] == "SELL"
    assert placed["payload"]["entry_low"] == 120.0
    assert placed["payload"]["target_price"] == 95.0


def test_webhook_rejects_stale_buy_signal_before_gtt(monkeypatch):
    import blueprints.telegram_signals as telegram_signals

    app = _build_blueprint_app(telegram_signals)
    client = app.test_client()

    monkeypatch.setattr(telegram_signals, "EXECUTION_MODE", "UPSTOX_GTT", raising=False)
    monkeypatch.setattr(telegram_signals, "REJECT_IF_LTP_OUTSIDE_RANGE", True, raising=False)
    monkeypatch.setattr(telegram_signals, "verify_api_key", lambda api_key: "user1")
    monkeypatch.setattr(telegram_signals, "get_api_key_for_tradingview", lambda user_id: "oa-key")
    monkeypatch.setattr(telegram_signals, "get_auth_token_broker", lambda api_key: ("auth-token", "upstox"))
    monkeypatch.setattr(telegram_signals, "get_broker_name", lambda api_key: "upstox")
    monkeypatch.setattr(
        telegram_signals,
        "resolve_option_symbol",
        lambda instrument, strike, option_type, expiry: ("SENSEX02APR2672700PE", "BFO"),
    )
    monkeypatch.setattr(telegram_signals, "signal_exists", lambda signal_hash: False)
    monkeypatch.setattr(telegram_signals, "get_token", lambda symbol, exchange: "BSE_FO|867445")
    monkeypatch.setattr(telegram_signals, "fetch_ltp", lambda instrument_token, auth: 245.0)

    class DummySignal:
        id = 202

    failed = {}

    monkeypatch.setattr(telegram_signals, "create_signal", lambda **kwargs: DummySignal())
    monkeypatch.setattr(
        telegram_signals,
        "update_signal_failed",
        lambda signal_id, notes: failed.update({"signal_id": signal_id, "notes": notes}) or True,
    )

    response = client.post(
        "/telegram_signals/webhook/test-openalgo-api-key",
        json={
            "instrument": "SENSEX",
            "strike": "72700",
            "option_type": "PE",
            "action": "BUY",
            "entry_low": "230",
            "entry_high": "240",
            "stoploss": "200",
            "targets": "270",
            "expiry": "2026-04-02",
            "signal_hash": "sig-2",
            "lots": 1,
        },
    )

    body = response.get_json()
    assert response.status_code == 409
    assert body["status"] == "error"
    assert "above entry_high" in body["message"]
    assert failed["signal_id"] == 202


def test_webhook_falls_back_to_legacy_openalgo_order_queue(monkeypatch):
    import blueprints.telegram_signals as telegram_signals

    app = _build_blueprint_app(telegram_signals)
    client = app.test_client()

    monkeypatch.setattr(telegram_signals, "EXECUTION_MODE", "AUTO", raising=False)
    monkeypatch.setattr(telegram_signals, "verify_api_key", lambda api_key: "user1")
    monkeypatch.setattr(telegram_signals, "get_api_key_for_tradingview", lambda user_id: "oa-key")
    monkeypatch.setattr(telegram_signals, "get_broker_name", lambda api_key: "zerodha")
    monkeypatch.setattr(
        telegram_signals,
        "resolve_option_symbol",
        lambda instrument, strike, option_type, expiry: ("NIFTY02APR2522700PE", "NFO"),
    )
    monkeypatch.setattr(telegram_signals, "signal_exists", lambda signal_hash: False)

    queued = {}

    class DummySignal:
        id = 303

    monkeypatch.setattr(telegram_signals, "create_signal", lambda **kwargs: DummySignal())
    monkeypatch.setattr(telegram_signals, "ensure_order_processor", lambda: queued.setdefault("started", True))

    def fake_put(item):
        queued["item"] = item

    monkeypatch.setattr(telegram_signals.signal_order_queue, "put", fake_put)

    response = client.post(
        "/telegram_signals/webhook/test-openalgo-api-key",
        json={
            "instrument": "NIFTY",
            "strike": "22700",
            "option_type": "PE",
            "action": "BUY",
            "entry_low": "120",
            "entry_high": "125",
            "stoploss": "100",
            "targets": "150/180",
            "expiry": "2026-04-02",
            "signal_hash": "sig-3",
            "quantity": 5,
        },
    )

    body = response.get_json()
    assert response.status_code == 200
    assert body["execution_mode"] == "OPENALGO_ORDER"
    assert queued["started"] is True
    assert queued["item"]["signal_id"] == 303
    assert queued["item"]["payload"]["pricetype"] == "SL-M"
    assert queued["item"]["payload"]["trigger_price"] == "125.0"


def _create_tracker_db(path: Path):
    conn = sqlite3.connect(path)
    conn.execute(
        """
        CREATE TABLE telegram_signals (
            id INTEGER PRIMARY KEY,
            execution_mode TEXT,
            status TEXT,
            gtt_order_ids TEXT,
            action TEXT,
            quantity INTEGER,
            entry_price_actual REAL,
            gtt_place_price REAL,
            exit_price_actual REAL,
            pnl REAL,
            exit_reason TEXT,
            gtt_status TEXT,
            notes TEXT
        )
        """
    )
    conn.commit()
    conn.close()


def test_tracker_reconciles_upstox_gtt_entry_and_exit(monkeypatch, tmp_path):
    import strategies.telegram_signal_tracker as tracker

    db_path = tmp_path / "tracker.db"
    _create_tracker_db(db_path)

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        INSERT INTO telegram_signals
        (id, execution_mode, status, gtt_order_ids, action, quantity, entry_price_actual, gtt_place_price)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (1, "UPSTOX_GTT", "GTT_PLACED", json.dumps(["GTT-101"]), "BUY", 20, None, 232.0),
    )
    conn.commit()

    monkeypatch.setattr(tracker, "OPENALGO_APIKEY", "oa-key", raising=False)
    monkeypatch.setattr(tracker, "get_auth_token_broker", lambda api_key: ("auth-token", "upstox"))

    responses = [
        (
            {
                "status": "success",
                "data": {
                    "status": "triggered",
                    "rules": [
                        {"strategy": "ENTRY", "status": "triggered", "price": 233.0},
                        {"strategy": "TARGET", "status": "active", "trigger_price": 270.0},
                        {"strategy": "STOPLOSS", "status": "active", "trigger_price": 200.0},
                    ],
                },
            },
            200,
        ),
        (
            {
                "status": "success",
                "data": {
                    "status": "completed",
                    "rules": [
                        {"strategy": "ENTRY", "status": "triggered", "price": 233.0},
                        {"strategy": "TARGET", "status": "triggered", "price": 270.0},
                        {"strategy": "STOPLOSS", "status": "active", "trigger_price": 200.0},
                    ],
                },
            },
            200,
        ),
    ]

    def fake_get_gtt_order_details(gtt_id, auth_token):
        return responses.pop(0)

    monkeypatch.setattr(tracker, "get_gtt_order_details", fake_get_gtt_order_details)

    tracker.reconcile_gtt_once(conn)
    row = conn.execute("SELECT status, entry_price_actual, gtt_status FROM telegram_signals WHERE id = 1").fetchone()
    assert row["status"] == "ACTIVE"
    assert row["entry_price_actual"] == 233.0
    assert row["gtt_status"] == "triggered"

    tracker.reconcile_gtt_once(conn)
    row = conn.execute(
        "SELECT status, exit_price_actual, pnl, exit_reason, gtt_status FROM telegram_signals WHERE id = 1"
    ).fetchone()
    assert row["status"] == "CLOSED"
    assert row["exit_price_actual"] == 270.0
    assert row["pnl"] == 740.0
    assert row["exit_reason"] == "TARGET1_HIT"
    assert row["gtt_status"] == "completed"

    conn.close()
