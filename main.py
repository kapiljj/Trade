from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel
import uvicorn
import asyncio
from binance.client import Client
from binance.exceptions import BinanceAPIException
import logging
import os
from typing import Optional
import re
from decimal import Decimal, ROUND_DOWN, InvalidOperation
import sqlite3
import json as _json
from datetime import datetime, timezone, timedelta

app = FastAPI(title="TradingView to Binance Bot")

# Normalize paths like //webhook -> /webhook to avoid 404s from duplicate slashes
from starlette.middleware.base import BaseHTTPMiddleware


class NormalizeDoubleSlashMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request, call_next):
        path = request.scope.get("path", "")
        if "//" in path:
            import re as _re
            request.scope["path"] = _re.sub(r"/+", "/", path)
        response = await call_next(request)
        return response


app.add_middleware(NormalizeDoubleSlashMiddleware)
app.router.redirect_slashes = True

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Ensure hardcoded key constants exist even if removed elsewhere


# WARNING: Hardcoding API credentials is insecure. Use environment variables in production.
HARDCODED_BINANCE_API_KEY = "VwSsWLqexlNIL1upZy1iIqwupuQdTeES7tFp9LxWCnH2rs9yeLhRYgmd8NTN284n"
HARDCODED_BINANCE_API_SECRET = "DHCsFIYKFVdW5C6Bc8bgwvfnJLDKrRqgy4WIKrRlnTvH92sPWDy7r1xn3unvobO8"

def sanitize_symbol(symbol: str) -> str:
    s = (symbol or "").upper().strip()
    # Remove exchange prefix like BINANCE:BTCUSDT.P
    if ":" in s:
        s = s.split(":")[-1]
    # Strip common TV suffixes for perpetuals
    for suffix in (".P", ".PERP", "PERP"):
        if s.endswith(suffix):
            s = s[: -len(suffix)]
    # Remove remaining dots/hyphens/underscores
    s = s.replace(".", "").replace("-", "").replace("_", "")
    return s

def build_order_html_table(order: dict) -> str:
    def rows(d, prefix=""):
        html_rows = []
        for k, v in d.items():
            key = f"{prefix}{k}"
            if isinstance(v, dict):
                html_rows.extend(rows(v, prefix=f"{key}."))
            else:
                html_rows.append(f"<tr><td>{key}</td><td>{v}</td></tr>")
        return html_rows

    body = "".join(rows(order))
    return (
        "<table border=1 cellspacing=0 cellpadding=6>"
        "<thead><tr><th>Field</th><th>Value</th></tr></thead>"
        f"<tbody>{body}</tbody>"
        "</table>"
    )

# ---------- SQLite persistence ----------
DB_PATH = os.path.join(os.path.dirname(__file__), "trades.db")

def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

TZ_UTC_MINUS_8 = timezone(timedelta(hours=-8))

def _to_utc_minus_8(ts_iso: str) -> str:
    if not ts_iso:
        return ts_iso
    try:
        dt = datetime.fromisoformat(ts_iso)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(TZ_UTC_MINUS_8).isoformat()
    except Exception:
        return ts_iso

def init_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    # Optimize SQLite for faster concurrent writes
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA temp_store=MEMORY;")
        conn.execute("PRAGMA mmap_size=134217728;")
    except Exception:
        pass
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS executions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            received_at TEXT NOT NULL,
            executed_at TEXT,
            action TEXT,
            symbol TEXT,
            qty_requested REAL,
            qty_executed REAL,
            order_type TEXT,
            leverage INTEGER,
            position_side TEXT,
            reduce_only INTEGER,
            status TEXT NOT NULL,
            error TEXT,
            order_json TEXT,
            raw_request TEXT
        )
        """
    )
    conn.commit()
    return conn

db_conn = init_db()

def db_insert_received(raw_request: str, action: str, symbol: str, qty_req: Optional[float], order_type: str, leverage: Optional[int], position_side: Optional[str], reduce_only: Optional[bool]) -> int:
    cur = db_conn.cursor()
    cur.execute(
        """
        INSERT INTO executions (received_at, action, symbol, qty_requested, order_type, leverage, position_side, reduce_only, status, raw_request)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'received', ?)
        """,
        (
            _utc_now_iso(),
            action,
            symbol,
            float(qty_req) if qty_req is not None else None,
            order_type,
            int(leverage) if leverage is not None else None,
            position_side,
            1 if reduce_only else 0 if reduce_only is not None else None,
            raw_request,
        ),
    )
    db_conn.commit()
    return int(cur.lastrowid)

def db_update_success(row_id: int, qty_exec: Optional[float], order_obj: dict):
    cur = db_conn.cursor()
    cur.execute(
        """
        UPDATE executions
        SET executed_at = ?, qty_executed = ?, status = 'success', order_json = ?
        WHERE id = ?
        """,
        (
            _utc_now_iso(),
            float(qty_exec) if qty_exec is not None else None,
            _json.dumps(order_obj, ensure_ascii=False),
            row_id,
        ),
    )
    db_conn.commit()

def db_update_error(row_id: int, error_msg: str):
    cur = db_conn.cursor()
    cur.execute(
        """
        UPDATE executions
        SET executed_at = ?, status = 'error', error = ?
        WHERE id = ?
        """,
        (
            _utc_now_iso(),
            error_msg,
            row_id,
        ),
    )
    db_conn.commit()

class TradingViewSignal(BaseModel):
    action: str  # "buy" or "sell"
    symbol: str  # e.g., "BTCUSDT"
    quantity: Optional[float] = None
    price: Optional[float] = None
    order_type: str = "market"  # "market" or "limit"
    token: Optional[str] = None  # optional shared secret from TradingView
    leverage: Optional[int] = None  # futures leverage
    positionSide: Optional[str] = None  # LONG/SHORT (requires hedge mode to differ from BOTH)
    reduce_only: Optional[bool] = None  # reduceOnly flag for futures

class BinanceTrader:
    def __init__(self):
        # Prefer environment variables; fallback to hardcoded keys
        self.api_key = os.getenv("BINANCE_API_KEY") or HARDCODED_BINANCE_API_KEY
        self.api_secret = os.getenv("BINANCE_API_SECRET") or HARDCODED_BINANCE_API_SECRET
        use_testnet_env = os.getenv("BINANCE_USE_TESTNET", "1").lower()
        self.use_testnet = use_testnet_env in ("1", "true", "yes", "on")

        # Local caches to reduce latency on hot paths
        self._exchange_info = None
        self._exchange_info_last_loaded = 0.0
        self._exchange_info_ttl_seconds = 300.0
        self._filters_cache = {}
        self._price_cache = {}
        self._price_ttl_seconds = 1.0

        # Initialize client only if credentials are provided
        if self.api_key and self.api_secret:
            self.client = Client(self.api_key, self.api_secret, testnet=self.use_testnet)
            # Ensure futures testnet base URL when in testnet mode
            if self.use_testnet:
                # python-binance uses these attributes for futures endpoints
                try:
                    self.client.FUTURES_URL = "https://testnet.binancefuture.com/fapi"
                    self.client.FUTURES_DATA_URL = "https://testnet.binancefuture.com/fapi"
                except Exception:
                    pass
        else:
            self.client = None
            logger.warning("Binance API credentials not found - trading disabled")

    def _get_symbol_filters(self, symbol: str):
        # Use cached exchange info and per-symbol cache to avoid repeated lookups
        if symbol in self._filters_cache:
            return self._filters_cache[symbol]
        info = self._exchange_info or {}
        sym = next((s for s in info.get("symbols", []) if s.get("symbol") == symbol), None)
        if not sym:
            raise HTTPException(status_code=400, detail=f"Unknown futures symbol: {symbol}")
        lot_size = next((f for f in sym.get("filters", []) if f.get("filterType") == "LOT_SIZE"), None)
        min_notional = next((f for f in sym.get("filters", []) if f.get("filterType") in ("NOTIONAL", "MIN_NOTIONAL")), None)
        self._filters_cache[symbol] = (lot_size, min_notional)
        return self._filters_cache[symbol]

    async def ensure_exchange_info(self):
        # Load and cache exchange info with TTL
        import time
        now = time.time()
        if self._exchange_info and (now - self._exchange_info_last_loaded) < self._exchange_info_ttl_seconds:
            return
        if not self.client:
            return
        try:
            info = await asyncio.to_thread(self.client.futures_exchange_info)
            self._exchange_info = info or {}
            self._exchange_info_last_loaded = now
            self._filters_cache.clear()
        except Exception as e:
            logger.warning(f"Failed to refresh exchange info: {e}")

    async def get_cached_price(self, symbol: str) -> Decimal:
        # Return cached last price (TTL) as Decimal
        import time
        now = time.time()
        entry = self._price_cache.get(symbol)
        if entry and (now - entry[1]) < self._price_ttl_seconds:
            return entry[0]
        if not self.client:
            return Decimal("0")
        try:
            resp = await asyncio.to_thread(self.client.futures_symbol_ticker, symbol=symbol)
            price = Decimal(str(resp.get("price", "0")))
            self._price_cache[symbol] = (price, now)
            return price
        except Exception:
            return Decimal("0")

    def _normalize_quantity(self, symbol: str, quantity: object, last_price: Decimal = None) -> str:
        try:
            if isinstance(quantity, str):
                qty_dec = Decimal(quantity.replace(',', '.').strip())
            else:
                qty_dec = Decimal(str(quantity))
        except (InvalidOperation, TypeError):
            raise HTTPException(status_code=400, detail="Invalid quantity format")

        lot_size, min_notional = self._get_symbol_filters(symbol)
        step_size = Decimal(lot_size.get("stepSize", "0.0001")) if lot_size else Decimal("0.0001")
        min_qty = Decimal(lot_size.get("minQty", "0.0001")) if lot_size else Decimal("0.0001")

        # floor to grid
        normalized = (qty_dec // step_size) * step_size
        if normalized < min_qty:
            # bump to minimum on grid
            steps = (min_qty / step_size).to_integral_value(rounding=ROUND_DOWN)
            normalized = steps * step_size

        # enforce min notional if provided
        try:
            if min_notional:
                min_notional_val = Decimal(str(min_notional.get("minNotional") or min_notional.get("notional") or "0"))
                if min_notional_val > 0 and last_price is not None and last_price > 0:
                    if normalized * last_price < min_notional_val:
                        required_qty = (min_notional_val / last_price)
                        steps = (required_qty / step_size).to_integral_value(rounding=ROUND_DOWN)
                        normalized = (steps + (0 if steps * step_size == required_qty else 1)) * step_size
        except Exception:
            pass

        s = format(normalized.normalize(), 'f')
        if '.' in s:
            s = s.rstrip('0').rstrip('.') or '0'
        return s

    async def execute_trade(self, signal: TradingViewSignal):
        try:
            side = "BUY" if signal.action.lower() == "buy" else "SELL" if signal.action.lower() == "sell" else None
            if side is None:
                raise ValueError(f"Invalid action: {signal.action}")

            if not signal.quantity:
                raise ValueError("Quantity required for futures orders")

            # Ensure cached exchange info is ready
            await self.ensure_exchange_info()

            # Optional: set leverage before order (offloaded to thread)
            if signal.leverage:
                try:
                    await asyncio.to_thread(self.client.futures_change_leverage, symbol=signal.symbol, leverage=int(signal.leverage))
                except BinanceAPIException as e:
                    logger.warning(f"Could not change leverage: {e}")

            # Fetch price once and pass into normalization to avoid extra request
            last_price = await self.get_cached_price(signal.symbol)
            qty = self._normalize_quantity(signal.symbol, signal.quantity, last_price)

            order_params = {
                "symbol": signal.symbol,
                "side": side,
                "type": "MARKET" if signal.order_type == "market" else "LIMIT",
                "quantity": qty,
                "newOrderRespType": "RESULT",
            }
            if signal.order_type != "market":
                order_params.update({"price": str(signal.price), "timeInForce": "GTC"})
            if signal.positionSide:
                order_params["positionSide"] = signal.positionSide.upper()
            if signal.reduce_only is not None:
                order_params["reduceOnly"] = bool(signal.reduce_only)

            order = await asyncio.to_thread(self.client.futures_create_order, **order_params)

            logger.info(f"Order executed: {order}")
            return order

        except BinanceAPIException as e:
            logger.error(f"Binance API error: {e}")
            raise HTTPException(status_code=400, detail=f"Binance API error: {e}")
        except Exception as e:
            logger.error(f"Trade execution error: {e}")
            raise HTTPException(status_code=500, detail=f"Trade execution error: {e}")

trader = BinanceTrader()

@app.post("/webhook")
async def receive_tradingview_signal(request: Request):
    row_id = None
    try:
        logger.info("Received webhook request")

        # Read body once for parsing and persistence
        body_bytes = await request.body()
        body_text = body_bytes.decode("utf-8", errors="ignore").strip()

        content_type = request.headers.get("content-type", "").lower()
        parsed_action = None
        parsed_symbol = None
        parsed_qty = None
        parsed_order_type = "market"

        if content_type.startswith("application/json"):
            payload = _json.loads(body_text or "{}")
            parsed_action = str(payload.get("action", "")).lower() or None
            parsed_symbol = payload.get("symbol") or payload.get("ticker") or None
            if parsed_symbol:
                parsed_symbol = sanitize_symbol(parsed_symbol)
            parsed_qty = payload.get("quantity") or payload.get("contracts") or payload.get("size")
            parsed_order_type = payload.get("order_type", "market")
        elif content_type.startswith("text/plain"):
            action_match = re.search(r"\border\s+(BUY|SELL)\b", body_text, re.IGNORECASE)
            symbol_match = re.search(r"\bon\s+([A-Z0-9:_-]{3,})\b", body_text)
            qty_match = re.search(r"@\s*([0-9]*\.?[0-9]+)", body_text)
            if action_match:
                parsed_action = action_match.group(1).lower()
            if symbol_match:
                parsed_symbol = sanitize_symbol(symbol_match.group(1))
            if qty_match:
                try:
                    parsed_qty = float(qty_match.group(1))
                except Exception:
                    parsed_qty = None
        else:
            # Best-effort: try JSON, else treat as text
            try:
                payload = _json.loads(body_text or "{}")
                parsed_action = str(payload.get("action", "")).lower() or None
                parsed_symbol = payload.get("symbol") or payload.get("ticker") or None
                if parsed_symbol:
                    parsed_symbol = sanitize_symbol(parsed_symbol)
                parsed_qty = payload.get("quantity") or payload.get("contracts") or payload.get("size")
                parsed_order_type = payload.get("order_type", "market")
            except Exception:
                action_match = re.search(r"\border\s+(BUY|SELL)\b", body_text, re.IGNORECASE)
                symbol_match = re.search(r"\bon\s+([A-Z0-9:_-]{3,})\b", body_text)
                qty_match = re.search(r"@\s*([0-9]*\.?[0-9]+)", body_text)
                if action_match:
                    parsed_action = action_match.group(1).lower()
                if symbol_match:
                    parsed_symbol = sanitize_symbol(symbol_match.group(1))
                if qty_match:
                    try:
                        parsed_qty = float(qty_match.group(1))
                    except Exception:
                        parsed_qty = None

        if not parsed_action or not parsed_symbol:
            raise HTTPException(status_code=400, detail="Missing or unparseable action/symbol in alert")

        signal = TradingViewSignal(
            action=parsed_action,
            symbol=parsed_symbol,
            quantity=parsed_qty,
            order_type=parsed_order_type,
        )

        # Persist receipt row with timestamps
        row_id = db_insert_received(
            raw_request=body_text,
            action=signal.action,
            symbol=signal.symbol,
            qty_req=signal.quantity,
            order_type=signal.order_type,
            leverage=getattr(signal, 'leverage', None),
            position_side=getattr(signal, 'positionSide', None),
            reduce_only=getattr(signal, 'reduce_only', None),
        )

        # If no Binance credentials, just log the signal
        if not trader.client:
            db_update_success(row_id, None, {"note": "no-credentials"})
            return {
                "status": "success",
                "message": "Signal received (trading disabled - no API credentials)",
                "signal": signal.dict()
            }

        # Execute the trade
        order_result = await trader.execute_trade(signal)

        # Return both JSON and an HTML table for convenient viewing
        html_table = build_order_html_table(order_result)
        # Extract executed quantity if available
        exec_qty = None
        try:
            exec_qty = float(order_result.get("executedQty") or order_result.get("origQty") or 0)
        except Exception:
            pass
        if row_id is not None:
            db_update_success(row_id, exec_qty, order_result)
        return {
            "status": "success",
            "message": "Trade executed successfully",
            "order": order_result,
            "order_table_html": html_table
        }

    except Exception as e:
        logger.error(f"Error processing signal: {e}")
        try:
            if row_id is not None:
                db_update_error(row_id, str(e))
            else:
                # Log as a new row if we failed before insert
                db_insert_received(raw_request=(await request.body()).decode("utf-8", errors="ignore"), action=None, symbol=None, qty_req=None, order_type=None, leverage=None, position_side=None, reduce_only=None)
        except Exception:
            pass
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/")
async def root():
    return {"message": "TradingView to Binance Bot is running"}

@app.get("/account")
async def get_account_info():
    try:
        balances = trader.client.futures_account_balance()
        return {"balances": balances}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/orders")
async def list_orders(limit: int = 50):
    try:
        cur = db_conn.cursor()
        cur.execute(
            "SELECT id, received_at, executed_at, action, symbol, qty_requested, qty_executed, order_type, leverage, position_side, reduce_only, status, error FROM executions ORDER BY id DESC LIMIT ?",
            (limit,)
        )
        cols = [c[0] for c in cur.description]
        rows = []
        for r in cur.fetchall():
            d = dict(zip(cols, r))
            d["received_at_utc_minus_8"] = _to_utc_minus_8(d.get("received_at"))
            d["executed_at_utc_minus_8"] = _to_utc_minus_8(d.get("executed_at"))
            rows.append(d)
        return {"rows": rows}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/last-order")
async def last_order():
    try:
        cur = db_conn.cursor()
        cur.execute("SELECT order_json, received_at, executed_at FROM executions WHERE status='success' ORDER BY id DESC LIMIT 1")
        row = cur.fetchone()
        if not row or not row[0]:
            return {"message": "No successful orders yet"}
        order = _json.loads(row[0])
        received_at, executed_at = row[1], row[2]
        return {
            "order": order,
            "received_at": received_at,
            "executed_at": executed_at,
            "received_at_utc_minus_8": _to_utc_minus_8(received_at),
            "executed_at_utc_minus_8": _to_utc_minus_8(executed_at),
            "order_table_html": build_order_html_table(order)
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

if __name__ == "__main__":
    # Warm caches on startup to reduce first-request latency
    try:
        async def _warmup():
            await trader.ensure_exchange_info()
        asyncio.run(_warmup())
    except Exception:
        pass
    uvicorn.run(app, host="0.0.0.0", port=8000)