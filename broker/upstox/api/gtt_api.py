import json
import time

import httpx

from broker.upstox.mapping.transform_data import map_product_type
from database.token_db import get_token
from utils.httpx_client import get_httpx_client
from utils.logging import get_logger

logger = get_logger(__name__)


def _headers(auth: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {auth}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }


def fetch_ltp(instrument_token: str, auth: str) -> float | None:
    """Fetch current LTP from Upstox for guardrails and monitoring."""
    try:
        client = get_httpx_client()
        response = client.get(
            "https://api.upstox.com/v2/market-quote/ltp",
            headers=_headers(auth),
            params={"instrument_key": instrument_token},
        )
        response.raise_for_status()
        data = response.json().get("data", {})
        for item in data.values():
            ltp = float(item.get("last_price") or 0)
            if ltp > 0:
                return ltp
    except Exception as e:
        logger.warning(f"Could not fetch LTP for {instrument_token}: {e}")
    return None


def place_gtt_order_api(data: dict, auth: str) -> tuple[dict, int]:
    """
    Place a MULTIPLE GTT order in Upstox for ENTRY + TARGET + STOPLOSS.

    Returns:
        tuple: (response_json, http_status)
    """
    try:
        token = get_token(data["symbol"], data["exchange"])
        if not token:
            return {"status": "error", "message": "Instrument token not found"}, 400

        action = data["action"].upper()
        entry_low = float(data["entry_low"])
        stoploss = float(data["stoploss"])
        target_price = float(data["target_price"])
        quantity = int(data["quantity"])
        if quantity <= 0:
            return {"status": "error", "message": "Quantity must be greater than 0"}, 400

        payload = {
            "type": "MULTIPLE",
            "quantity": quantity,
            "product": map_product_type(data["product"]),
            "rules": [
                {
                    "strategy": "ENTRY",
                    "trigger_type": "ABOVE" if action == "BUY" else "BELOW",
                    "trigger_price": entry_low,
                },
                {
                    "strategy": "TARGET",
                    "trigger_type": "IMMEDIATE",
                    "trigger_price": target_price,
                },
                {
                    "strategy": "STOPLOSS",
                    "trigger_type": "IMMEDIATE",
                    "trigger_price": stoploss,
                },
            ],
            "instrument_token": token,
            "transaction_type": action,
        }

        # Optional defensive features
        market_protection = data.get("market_protection")
        trailing_gap = data.get("trailing_gap")
        if market_protection is not None:
            payload["rules"][0]["market_protection"] = float(market_protection)
        if trailing_gap is not None:
            payload["rules"][2]["trailing_gap"] = float(trailing_gap)

        client = get_httpx_client()
        started_at = time.perf_counter()
        response = client.post(
            "https://api.upstox.com/v3/order/gtt/place",
            headers=_headers(auth),
            content=json.dumps(payload),
        )
        elapsed_ms = (time.perf_counter() - started_at) * 1000.0
        response.raise_for_status()
        body = response.json()
        body.setdefault("metadata", {})
        body["metadata"]["client_latency_ms"] = round(elapsed_ms, 2)
        body["instrument_token"] = token
        body["ltp_at_placement"] = fetch_ltp(token, auth)
        body["request_payload"] = payload
        return body, response.status_code
    except httpx.HTTPStatusError as e:
        try:
            return e.response.json(), e.response.status_code
        except Exception:
            return {"status": "error", "message": e.response.text}, e.response.status_code
    except Exception as e:
        logger.exception("Unexpected error while placing Upstox GTT order")
        return {"status": "error", "message": str(e)}, 500


def get_gtt_order_details(gtt_order_id: str, auth: str) -> tuple[dict, int]:
    try:
        client = get_httpx_client()
        response = client.get(
            f"https://api.upstox.com/v3/order/gtt/{gtt_order_id}",
            headers={"Accept": "application/json", "Authorization": f"Bearer {auth}"},
        )
        response.raise_for_status()
        return response.json(), response.status_code
    except httpx.HTTPStatusError as e:
        try:
            return e.response.json(), e.response.status_code
        except Exception:
            return {"status": "error", "message": e.response.text}, e.response.status_code
    except Exception as e:
        logger.exception(f"Unexpected error while fetching GTT details for {gtt_order_id}")
        return {"status": "error", "message": str(e)}, 500

