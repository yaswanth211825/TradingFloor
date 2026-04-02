import os
from datetime import datetime, timezone

from sqlalchemy import Column, DateTime, Float, Integer, String, create_engine
from sqlalchemy import inspect, text
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import scoped_session, sessionmaker
from sqlalchemy.pool import NullPool
from sqlalchemy.sql import func

from utils.logging import get_logger

logger = get_logger(__name__)

DATABASE_URL = os.getenv("DATABASE_URL")

if DATABASE_URL and "sqlite" in DATABASE_URL:
    engine = create_engine(
        DATABASE_URL, poolclass=NullPool, connect_args={"check_same_thread": False}
    )
else:
    engine = create_engine(DATABASE_URL, pool_size=50, max_overflow=100, pool_timeout=10)

db_session = scoped_session(sessionmaker(autocommit=False, autoflush=False, bind=engine))
Base = declarative_base()
Base.query = db_session.query_property()


class TelegramSignal(Base):
    """Tracks every signal received from Telegram and its order lifecycle."""

    __tablename__ = "telegram_signals"

    id = Column(Integer, primary_key=True)
    signal_hash = Column(String(32), unique=True, nullable=False)

    # Signal details
    instrument = Column(String(20))       # NIFTY, BANKNIFTY, SENSEX
    strike = Column(String(10))           # e.g. "25600"
    option_type = Column(String(2))       # CE or PE
    action = Column(String(4))            # BUY or SELL
    entry_low = Column(Float)
    entry_high = Column(Float)
    stoploss = Column(Float)
    targets = Column(String(200))         # JSON array string e.g. "[390, 450, 574]"
    expiry = Column(String(20))           # e.g. "7th NOVEMBER"
    event_type = Column(String(10))       # NEW or REENTRY

    # OpenAlgo resolved symbol
    openalgo_symbol = Column(String(50))  # e.g. "NIFTY25APR2525600CE"
    exchange = Column(String(10))         # NFO or BFO

    # Order config
    quantity = Column(Integer)
    lots = Column(Integer)
    product = Column(String(10))          # MIS, NRML, I
    strategy_name = Column(String(100))
    execution_mode = Column(String(30), default="OPENALGO_ORDER")

    # Order lifecycle
    # PENDING       → signal received, waiting for entry order placement
    # ENTRY_PLACED  → SL-M entry order sent to broker
    # FILLED        → entry order triggered/filled
    # SL_PLACED     → stoploss order placed after fill
    # TARGET_PLACED → target order placed after fill
    # CLOSED        → position fully resolved (SL hit or target hit)
    # FAILED        → symbol lookup failed or order placement error
    status = Column(String(20), default="PENDING")

    entry_order_id = Column(String(50))
    sl_order_id = Column(String(50))
    target_order_ids = Column(String(200))  # JSON array of order IDs
    gtt_order_ids = Column(String(200))     # JSON array of Upstox GTT IDs
    gtt_status = Column(String(50))
    gtt_place_price = Column(Float)
    trigger_price = Column(Float)
    entry_rule = Column(String(20))
    target_price = Column(Float)
    broker_order_response = Column(String(1000))

    # Price tracking
    entry_price_actual = Column(Float)
    exit_price_actual = Column(Float)
    pnl = Column(Float)
    exit_reason = Column(String(50))

    # Error / notes
    notes = Column(String(500))
    received_at = Column(DateTime(timezone=True), server_default=func.now())
    broker_ack_at = Column(DateTime(timezone=True))
    end_to_end_latency_ms = Column(Float)
    broker_latency_ms = Column(Float)

    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), onupdate=func.now())


def init_db():
    """Initialize the Telegram signals table."""
    from database.db_init_helper import init_db_with_logging

    init_db_with_logging(Base, engine, "Telegram Signals DB", logger)
    _run_migrations()


def _run_migrations():
    inspector = inspect(engine)
    columns = {col["name"] for col in inspector.get_columns("telegram_signals")}

    migrations = {
        "lots": "ALTER TABLE telegram_signals ADD COLUMN lots INTEGER",
        "execution_mode": "ALTER TABLE telegram_signals ADD COLUMN execution_mode VARCHAR(30) DEFAULT 'OPENALGO_ORDER'",
        "gtt_order_ids": "ALTER TABLE telegram_signals ADD COLUMN gtt_order_ids VARCHAR(200)",
        "gtt_status": "ALTER TABLE telegram_signals ADD COLUMN gtt_status VARCHAR(50)",
        "gtt_place_price": "ALTER TABLE telegram_signals ADD COLUMN gtt_place_price FLOAT",
        "trigger_price": "ALTER TABLE telegram_signals ADD COLUMN trigger_price FLOAT",
        "entry_rule": "ALTER TABLE telegram_signals ADD COLUMN entry_rule VARCHAR(20)",
        "target_price": "ALTER TABLE telegram_signals ADD COLUMN target_price FLOAT",
        "broker_order_response": "ALTER TABLE telegram_signals ADD COLUMN broker_order_response VARCHAR(1000)",
        "pnl": "ALTER TABLE telegram_signals ADD COLUMN pnl FLOAT",
        "exit_reason": "ALTER TABLE telegram_signals ADD COLUMN exit_reason VARCHAR(50)",
        "received_at": "ALTER TABLE telegram_signals ADD COLUMN received_at DATETIME",
        "broker_ack_at": "ALTER TABLE telegram_signals ADD COLUMN broker_ack_at DATETIME",
        "end_to_end_latency_ms": "ALTER TABLE telegram_signals ADD COLUMN end_to_end_latency_ms FLOAT",
        "broker_latency_ms": "ALTER TABLE telegram_signals ADD COLUMN broker_latency_ms FLOAT",
    }

    with engine.begin() as connection:
        for column_name, ddl in migrations.items():
            if column_name in columns:
                continue
            try:
                connection.execute(text(ddl))
                logger.info(f"Telegram Signals DB: added missing column '{column_name}'")
            except Exception as e:
                logger.warning(f"Telegram Signals DB migration skipped for '{column_name}': {e}")


# ---------------------------------------------------------------------------
# CRUD helpers
# ---------------------------------------------------------------------------

def create_signal(
    signal_hash,
    instrument,
    strike,
    option_type,
    action,
    entry_low,
    entry_high,
    stoploss,
    targets,
    expiry,
    event_type,
    openalgo_symbol=None,
    exchange=None,
    quantity=None,
    lots=None,
    product=None,
    strategy_name=None,
    execution_mode="OPENALGO_ORDER",
    trigger_price=None,
    entry_rule=None,
    target_price=None,
    notes=None,
):
    """Insert a new signal record. Returns the created TelegramSignal or None."""
    try:
        signal = TelegramSignal(
            signal_hash=signal_hash,
            instrument=instrument,
            strike=str(strike),
            option_type=option_type,
            action=action,
            entry_low=float(entry_low) if entry_low else None,
            entry_high=float(entry_high) if entry_high else None,
            stoploss=float(stoploss) if stoploss else None,
            targets=targets,
            expiry=expiry,
            event_type=event_type,
            openalgo_symbol=openalgo_symbol,
            exchange=exchange,
            quantity=quantity,
            lots=lots,
            product=product,
            strategy_name=strategy_name,
            execution_mode=execution_mode,
            trigger_price=float(trigger_price) if trigger_price is not None else None,
            entry_rule=entry_rule,
            target_price=float(target_price) if target_price is not None else None,
            notes=notes,
            status="PENDING",
            received_at=datetime.now(timezone.utc),
        )
        db_session.add(signal)
        db_session.commit()
        return signal
    except Exception as e:
        db_session.rollback()
        logger.error(f"Error creating telegram signal: {e}")
        return None


def update_signal_entry_placed(signal_id, entry_order_id):
    """Mark signal as ENTRY_PLACED after SL-M order is sent."""
    try:
        signal = db_session.get(TelegramSignal, signal_id)
        if signal:
            signal.status = "ENTRY_PLACED"
            signal.entry_order_id = entry_order_id
            db_session.commit()
            return True
    except Exception as e:
        db_session.rollback()
        logger.error(f"Error updating signal entry placed: {e}")
    return False


def update_signal_gtt_placed(
    signal_id,
    gtt_order_ids_json,
    gtt_status=None,
    gtt_place_price=None,
    broker_ack_at=None,
    end_to_end_latency_ms=None,
    broker_latency_ms=None,
    broker_order_response=None,
):
    """Mark signal as GTT_PLACED after Upstox accepts the broker-side rule set."""
    try:
        signal = db_session.get(TelegramSignal, signal_id)
        if signal:
            signal.status = "GTT_PLACED"
            signal.gtt_order_ids = gtt_order_ids_json
            signal.gtt_status = gtt_status or "active"
            signal.gtt_place_price = gtt_place_price
            signal.broker_ack_at = broker_ack_at
            signal.end_to_end_latency_ms = end_to_end_latency_ms
            signal.broker_latency_ms = broker_latency_ms
            signal.broker_order_response = broker_order_response
            db_session.commit()
            return True
    except Exception as e:
        db_session.rollback()
        logger.error(f"Error updating signal GTT placed: {e}")
    return False


def update_signal_filled(signal_id, entry_price_actual):
    """Mark signal as FILLED after entry order triggers."""
    try:
        signal = db_session.get(TelegramSignal, signal_id)
        if signal:
            signal.status = "ACTIVE" if signal.execution_mode == "UPSTOX_GTT" else "FILLED"
            signal.entry_price_actual = entry_price_actual
            db_session.commit()
            return True
    except Exception as e:
        db_session.rollback()
        logger.error(f"Error updating signal filled: {e}")
    return False


def update_signal_sl_placed(signal_id, sl_order_id, target_order_ids_json):
    """Mark signal as SL_PLACED/TARGET_PLACED after protective orders sent."""
    try:
        signal = db_session.get(TelegramSignal, signal_id)
        if signal:
            signal.status = "SL_PLACED"
            signal.sl_order_id = sl_order_id
            signal.target_order_ids = target_order_ids_json
            db_session.commit()
            return True
    except Exception as e:
        db_session.rollback()
        logger.error(f"Error updating signal SL placed: {e}")
    return False


def update_signal_closed(signal_id, exit_price_actual, notes=None):
    """Mark signal as CLOSED."""
    try:
        signal = db_session.get(TelegramSignal, signal_id)
        if signal:
            signal.status = "CLOSED"
            signal.exit_price_actual = exit_price_actual
            if notes:
                signal.notes = notes
            db_session.commit()
            return True
    except Exception as e:
        db_session.rollback()
        logger.error(f"Error updating signal closed: {e}")
    return False


def update_signal_gtt_reconciled(
    signal_id,
    status,
    gtt_status=None,
    entry_price_actual=None,
    exit_price_actual=None,
    pnl=None,
    exit_reason=None,
    notes=None,
):
    """Persist broker reconciliation for a GTT-backed signal."""
    try:
        signal = db_session.get(TelegramSignal, signal_id)
        if signal:
            signal.status = status
            if gtt_status is not None:
                signal.gtt_status = gtt_status
            if entry_price_actual is not None:
                signal.entry_price_actual = entry_price_actual
            if exit_price_actual is not None:
                signal.exit_price_actual = exit_price_actual
            if pnl is not None:
                signal.pnl = pnl
            if exit_reason is not None:
                signal.exit_reason = exit_reason
            if notes:
                signal.notes = notes
            db_session.commit()
            return True
    except Exception as e:
        db_session.rollback()
        logger.error(f"Error updating signal GTT reconciliation: {e}")
    return False


def update_signal_failed(signal_id, notes):
    """Mark signal as FAILED."""
    try:
        signal = db_session.get(TelegramSignal, signal_id)
        if signal:
            signal.status = "FAILED"
            signal.notes = notes
            db_session.commit()
            return True
    except Exception as e:
        db_session.rollback()
        logger.error(f"Error updating signal failed: {e}")
    return False


def get_signals_for_monitoring():
    """Return all ENTRY_PLACED signals that need fill monitoring."""
    try:
        return (
            TelegramSignal.query.filter(
                TelegramSignal.status == "ENTRY_PLACED"
            ).all()
        )
    except Exception as e:
        logger.error(f"Error fetching signals for monitoring: {e}")
        return []


def get_gtt_signals_for_monitoring():
    """Return all GTT-backed signals that still need broker reconciliation."""
    try:
        return (
            TelegramSignal.query.filter(
                TelegramSignal.execution_mode == "UPSTOX_GTT",
                TelegramSignal.status.in_(["PENDING", "GTT_PLACED", "ACTIVE"]),
            ).all()
        )
    except Exception as e:
        logger.error(f"Error fetching GTT signals for monitoring: {e}")
        return []


def get_recent_signals(limit=50):
    """Return the most recent signals for the dashboard."""
    try:
        return (
            TelegramSignal.query.order_by(TelegramSignal.created_at.desc())
            .limit(limit)
            .all()
        )
    except Exception as e:
        logger.error(f"Error fetching recent signals: {e}")
        return []


def signal_exists(signal_hash):
    """Check if a signal with this hash has already been processed."""
    try:
        return TelegramSignal.query.filter_by(signal_hash=signal_hash).first() is not None
    except Exception as e:
        logger.error(f"Error checking signal existence: {e}")
        return False
