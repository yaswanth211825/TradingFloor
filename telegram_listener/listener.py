"""
AI-Powered Telegram Signal Listener
=====================================
Lives inside the OpenAlgo folder at openalgo/telegram_listener/listener.py

Run from the openalgo root directory:
    uv run telegram_listener/listener.py
  OR
    cd telegram_listener && python listener.py

Reads all config from the OpenAlgo root .env file.
"""
import os
import sys
import asyncio
import logging
from pathlib import Path
from dotenv import load_dotenv
from telethon import TelegramClient, events

# All files are in the same folder — simple relative imports
try:
    from entity_finder import resolve_entity
    from ai_signal_parser import AISignalParser
except ImportError:
    from telegram_listener.entity_finder import resolve_entity
    from telegram_listener.ai_signal_parser import AISignalParser

import time
import traceback

# Load from OpenAlgo root .env (one level up from this file)
_listener_dir = Path(__file__).resolve().parent
_env_path = _listener_dir.parent / ".env"
load_dotenv(dotenv_path=_env_path)

# --- Configuration ---
TELEGRAM_API_ID = int(os.getenv("TELEGRAM_API_ID", "0"))
TELEGRAM_API_HASH = os.getenv("TELEGRAM_API_HASH")
TELEGRAM_PHONE = os.getenv("TELEGRAM_PHONE")
GROUP_ENTITY_NAME = os.getenv("GROUP_ENTITY_NAME", "")
AI_PROVIDER = os.getenv("AI_PROVIDER", "GEMINI").upper()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
AI_MODEL = os.getenv("AI_MODEL")
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_STREAM_KEY = os.getenv("REDIS_STREAM_KEY", "raw_trade_signals")
STRICT_TEMPLATE_ENABLED = os.getenv("STRICT_TEMPLATE_ENABLED", "false").lower() in (
    "1",
    "true",
    "yes",
    "on",
)

# OpenAlgo webhook — sends parsed signal directly into OpenAlgo
OPENALGO_WEBHOOK_URL = os.getenv("OPENALGO_WEBHOOK_URL", "http://127.0.0.1:5000/telegram_signals/webhook")
OPENALGO_API_KEY = os.getenv("OPENALGO_API_KEY", "")

# Session file lives next to this script
SESSION_PATH = str(_listener_dir / "session_name")

# Configure logging
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("telegram_listener")

redis_client = None


async def ensure_session_interactive():
    """Create and persist the Telethon session interactively if it does not already exist."""
    if not all([TELEGRAM_API_ID, TELEGRAM_API_HASH, TELEGRAM_PHONE]):
        raise RuntimeError(
            "Missing Telegram credentials in .env (TELEGRAM_API_ID / TELEGRAM_API_HASH / TELEGRAM_PHONE)"
        )

    client = TelegramClient(SESSION_PATH, TELEGRAM_API_ID, TELEGRAM_API_HASH)
    try:
        await client.start(phone=TELEGRAM_PHONE)
        logger.info("Telegram session established at %s.session", SESSION_PATH)
    finally:
        await client.disconnect()


async def connect_to_redis():
    """Establishes persistent Redis connection"""
    global redis_client
    try:
        import redis.asyncio as redis

        redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
        await redis_client.ping()
        logging.info("✅ Redis connection established")
        return redis_client
    except ImportError:
        logging.warning("⚠️  redis package not installed: Redis stream backup disabled")
        return None
    except Exception as e:
        logging.warning(f"⚠️  Redis not available: {e}  (signals will still go to OpenAlgo via HTTP)")
        return None


async def main():
    if not all([TELEGRAM_API_ID, TELEGRAM_API_HASH, TELEGRAM_PHONE]):
        logging.critical("Missing Telegram credentials in .env  (TELEGRAM_API_ID / TELEGRAM_API_HASH / TELEGRAM_PHONE)")
        return

    if not STRICT_TEMPLATE_ENABLED:
        if AI_PROVIDER == "GEMINI" and not GEMINI_API_KEY:
            logging.critical("Missing GEMINI_API_KEY in .env")
            return
        if AI_PROVIDER == "OPENAI" and not OPENAI_API_KEY:
            logging.critical("Missing OPENAI_API_KEY in .env")
            return

    if not OPENALGO_API_KEY:
        logging.warning("⚠️  OPENALGO_API_KEY not set — signals won't reach OpenAlgo until it's configured")

    # 1. Connect to Redis (optional — if not running, signals still go to OpenAlgo)
    r = await connect_to_redis()

    # 2. Initialize Telegram Client
    client = TelegramClient(SESSION_PATH, TELEGRAM_API_ID, TELEGRAM_API_HASH)
    try:
        await client.start(phone=TELEGRAM_PHONE)
        logging.info("✅ Telegram client connected")
    except Exception as e:
        session_file = f"{SESSION_PATH}.session"
        if not os.path.exists(session_file):
            logging.critical(
                "❌ Error starting Telegram: no saved Telethon session found at %s. "
                "Run telegram_listener/listener.py once interactively to complete Telegram login, "
                "then app.py can auto-start it.",
                session_file,
            )
        else:
            logging.critical(f"❌ Error starting Telegram: {e}")
        return

    # 3. Resolve target group/channel
    try:
        group = await resolve_entity(client, GROUP_ENTITY_NAME)
        if not group:
            logging.critical(f"Could not find group: {GROUP_ENTITY_NAME}")
            await client.disconnect()
            return
        logging.info(f"📡 Monitoring: {getattr(group, 'title', GROUP_ENTITY_NAME)} ({group.id})")
    except Exception as e:
        logging.critical(f"❌ Error resolving group: {e}")
        await client.disconnect()
        return

    # 4. Initialize AI Parser
    api_key = GEMINI_API_KEY if AI_PROVIDER == "GEMINI" else OPENAI_API_KEY
    parser = AISignalParser(api_key=api_key, provider=AI_PROVIDER, model=AI_MODEL)

    # Redis deduplication settings
    DEDUPE_ZSET = os.getenv("REDIS_DEDUPE_KEY", "processed_signals_zset")
    MAX_DEDUPE = int(os.getenv("REDIS_MAX_DEDUPE", "5000"))

    @client.on(events.NewMessage(chats=group))
    async def signal_handler(event):
        """
        Flow:
        1. Quick regex pre-filter (skip non-signal noise — saves ~95% of AI API calls)
        2. AI parsing with Gemini/OpenAI
        3. Validation (stoploss + targets must be present)
        4. Deduplication via Redis hash
        5. POST to OpenAlgo webhook (PRIMARY execution path)
        6. Publish to Redis stream (BACKUP / audit trail)
        """
        message_text = event.message.text
        if not message_text:
            return

        # Quick pre-filter: skip if doesn't look like a trading signal
        if not parser.should_process(message_text):
            logging.debug("Message filtered (not a signal)")
            return

        # Pre-dedup by Telegram message ID (prevents duplicate processing)
        msg_dedup_key = f"msg:{group.id}:{event.message.id}"
        now_ms_pre = int(time.time() * 1000)
        if r:
            try:
                msg_added = await r.zadd(DEDUPE_ZSET, {msg_dedup_key: now_ms_pre}, nx=True)
                if msg_added == 0:
                    logging.info(f"Message already processed, skipping: {msg_dedup_key}")
                    return
            except Exception:
                pass

        try:
            # Parse signal using AI
            signal = parser.parse(message_text)

            if not signal:
                return

            try:
                if getattr(signal, 'ai_latency_ms', None) is not None:
                    logging.info(f"⏱️  AI parse latency: {signal.ai_latency_ms:.0f} ms")
            except Exception:
                pass

            # Deduplication check using signal hash
            now_ms = int(time.time() * 1000)
            if r:
                try:
                    added = await r.zadd(DEDUPE_ZSET, {signal.signal_hash: now_ms}, nx=True)
                    if added == 0:
                        logging.info(f"🔄 Duplicate signal, skipping: {signal.to_one_line()}")
                        return
                    # Trim dedupe set to bounded size
                    count = await r.zcard(DEDUPE_ZSET)
                    if count > MAX_DEDUPE:
                        await r.zremrangebyrank(DEDUPE_ZSET, 0, int(count - MAX_DEDUPE) - 1)
                except Exception as e:
                    logging.error(f"Redis dedupe error: {e}")

            # Build stream/webhook payload
            cleaned = signal.to_one_line()
            stream_payload = {
                'timestamp': str(int(time.time())),
                'message': cleaned,
                'hash': signal.signal_hash,
                'event_type': signal.event_type,
                'priority': 'HIGH' if signal.event_type == 'REENTRY' else 'NORMAL',
                'action': signal.action,
                'instrument': signal.instrument,
                'strike': signal.strike,
                'option_type': signal.option_type,
                'entry_low': str(int(signal.entry_price[0])) if signal.entry_price else '',
                'entry_high': str(int(signal.entry_price[1])) if signal.entry_price else '',
                'stoploss': str(int(signal.stoploss)) if signal.stoploss is not None else '',
                'targets': "/".join(str(int(t)) for t in signal.targets) if signal.targets else '',
                'expiry': signal.expiry or '',
                'group_id': str(group.id),
                'message_id': str(event.message.id),
                'sender_id': str(event.message.sender_id or '')
            }

            # PRIMARY: POST to OpenAlgo webhook
            if OPENALGO_WEBHOOK_URL and OPENALGO_API_KEY:
                openalgo_payload = {
                    "instrument": stream_payload["instrument"],
                    "strike": stream_payload["strike"],
                    "option_type": stream_payload["option_type"],
                    "action": stream_payload["action"],
                    "entry_low": stream_payload["entry_low"],
                    "entry_high": stream_payload["entry_high"],
                    "stoploss": stream_payload["stoploss"],
                    "targets": stream_payload["targets"],
                    "expiry": stream_payload["expiry"],
                    "signal_hash": stream_payload["hash"],
                    "event_type": stream_payload["event_type"],
                }
                if getattr(signal, "lots", None):
                    openalgo_payload["lots"] = signal.lots
                try:
                    webhook_url = f"{OPENALGO_WEBHOOK_URL}/{OPENALGO_API_KEY}"
                    import httpx

                    async with httpx.AsyncClient(timeout=5.0) as http:
                        resp = await http.post(webhook_url, json=openalgo_payload)
                    logging.info(f"🔗 OpenAlgo: {resp.status_code} — {resp.text[:100]}")
                    print(f"🔗 OpenAlgo webhook: {resp.status_code}  {cleaned}")
                except Exception as e:
                    logging.error(f"❌ OpenAlgo webhook failed: {e}")
            else:
                logging.warning("OpenAlgo webhook not configured — set OPENALGO_API_KEY in .env")

            # BACKUP: Publish to Redis stream
            if r:
                try:
                    msgid = await r.xadd(REDIS_STREAM_KEY, stream_payload)
                    logging.info(f"✅ Redis stream: {REDIS_STREAM_KEY}  id={msgid}")
                except Exception as e:
                    logging.error(f"❌ Redis publish failed: {e}")

            print(f"✅ SIGNAL: {cleaned}")

        except Exception as e:
            logging.error(f"Unexpected error in handler: {e}")
            logging.error(traceback.format_exc())

    logging.info("🚀 Telegram Signal Listener running")
    logging.info(f"   Provider : {AI_PROVIDER}")
    logging.info(f"   Group    : {getattr(group, 'title', GROUP_ENTITY_NAME)}")
    logging.info(f"   OpenAlgo : {OPENALGO_WEBHOOK_URL}")
    await client.run_until_disconnected()


if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("🛑 Listener shutting down")
    except Exception as e:
        logging.critical(f"Fatal error: {e}")
        logging.critical(traceback.format_exc())
        sys.exit(1)
