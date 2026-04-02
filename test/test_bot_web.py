#!/usr/bin/env python3
"""
Test script to verify bot starts properly from web UI
"""

import time

from database.telegram_db import get_bot_config
from services.telegram_bot_service import (
    get_telegram_bot,
    init_bot_sync,
    start_bot_sync,
    stop_bot_sync,
)


def main():
    config = get_bot_config()

    bot_token = config.get("bot_token") or config.get("token")
    if not bot_token:
        print("[ERROR] No bot token configured")
        raise SystemExit(1)

    print(f"[INFO] Bot token found: {bot_token[:10]}...")

    print("[INFO] Initializing bot...")
    success, message = init_bot_sync(bot_token, None)
    if not success:
        print(f"[ERROR] Failed to initialize: {message}")
        raise SystemExit(1)

    print(f"[OK] {message}")

    print("[INFO] Starting bot in polling mode...")
    success, message = start_bot_sync()
    if not success:
        print(f"[ERROR] Failed to start: {message}")
        raise SystemExit(1)

    print(f"[OK] {message}")

    bot = get_telegram_bot()
    print(f"[STATUS] Bot running: {bot.is_running}")

    print("[INFO] Bot is running. Press Ctrl+C to stop.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n[INFO] Stopping bot...")
        success, message = stop_bot_sync()
        print(f"[OK] {message}")


if __name__ == "__main__":
    main()
