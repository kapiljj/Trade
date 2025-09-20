from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel
import uvicorn
import asyncio
from binance.client import Client
from binance.exceptions import BinanceAPIException
import logging
from typing import Optional, List
import re
from decimal import Decimal, ROUND_DOWN, InvalidOperation
import sqlite3
import json as _json
from datetime import datetime, timezone, timedelta
from functools import partial

app = FastAPI(title="TradingView Multi-Account Bot")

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

# --- Network Selection ---
# Set this to False to use your LIVE Binance account (Mainnet).
# Set this to True to use the test environment (Testnet).
# This setting applies to ALL accounts.
USE_TESTNET = True

# --- Account 1 Credentials ---
HARDCODED_BINANCE_API_KEY_1 = "VwSsWLqexlNIL1upZy1iIqwupuQdTeES7tFp9LxWCnH2rs9yeLhRYgmd8NTN284n"
HARDCODED_BINANCE_API_SECRET_1 = "DHCsFIYKFVdW5C6Bc8bgwvfnJLDKrRqgy4WIKrRlnTvH92sPWDy7r1xn3unvobO8"



# --- Account 2 Credentials ---
HARDCODED_BINANCE_API_KEY_2 = "rMKj7aEVUYfd4FsE2MEBuhYtw4WEKqazA78QtCE910qjcf76b687LXRSyrFMPZft"
HARDCODED_BINANCE_API_SECRET_2 = "IraLRcuFoqfyTgp4cpb28uLcSwmMlE1aIYzSMdEJguj5lzfXqj76wen7i3F4ccG3"




def sanitize_symbol(symbol: str) -> str:
    s = (symbol or "").upper().strip()
    if ":" in s: s = s.split(":")[-1]
    for suffix in (".P", ".PERP", "PERP"):
        if s.endswith(suffix): s = s[: -len(suffix)]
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
DB_PATH = "trades.db"

def init_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
    except Exception: pass
    
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS executions (
            id INTEGER PRIMARY KEY AUTOINCREMENT, account_name TEXT NOT NULL,
            received_at TEXT NOT NULL, executed_at TEXT, action TEXT,
            symbol TEXT, qty_requested REAL, qty_executed REAL,
            order_type TEXT, leverage INTEGER, position_side TEXT,
            reduce_only INTEGER, status TEXT NOT NULL, error TEXT,
            order_json TEXT, raw_request TEXT
        )
        """
    )
    try:
        conn.execute("SELECT account_name FROM executions LIMIT 1;")
    except sqlite3.OperationalError:
        logger.info("Adding 'account_name' column to database.")
        conn.execute("ALTER TABLE executions ADD COLUMN account_name TEXT DEFAULT 'default';")

    conn.commit()
    return conn

db_conn = init_db()

def db_insert_received(account_name: str, raw_request: str, action: Optional[str], symbol: Optional[str], qty_req: Optional[float], order_type: Optional[str]) -> int:
    cur = db_conn.cursor()
    cur.execute(
        "INSERT INTO executions (account_name, received_at, action, symbol, qty_requested, order_type, status, raw_request) VALUES (?, ?, ?, ?, ?, ?, 'received', ?)",
        (account_name, datetime.now(timezone.utc).isoformat(), action, symbol, float(qty_req) if qty_req is not None else None, order_type, raw_request)
    )
    db_conn.commit()
    return int(cur.lastrowid)

def db_update_success(row_id: int, qty_exec: Optional[float], order_obj: dict):
    cur = db_conn.cursor()
    cur.execute(
        "UPDATE executions SET executed_at = ?, qty_executed = ?, status = 'success', order_json = ? WHERE id = ?",
        (datetime.now(timezone.utc).isoformat(), float(qty_exec) if qty_exec is not None else None, _json.dumps(order_obj), row_id)
    )
    db_conn.commit()

def db_update_error(row_id: int, error_msg: str):
    cur = db_conn.cursor()
    cur.execute(
        "UPDATE executions SET executed_at = ?, status = 'error', error = ? WHERE id = ?",
        (datetime.now(timezone.utc).isoformat(), error_msg, row_id)
    )
    db_conn.commit()


class TradingViewSignal(BaseModel):
    action: str
    symbol: str
    quantity: Optional[float] = None
    order_type: str = "market"
    leverage: Optional[int] = None
    positionSide: Optional[str] = None
    reduce_only: Optional[bool] = None

class BinanceTrader:
    def __init__(self, api_key: str, api_secret: str, account_name: str):
        self.account_name = account_name
        self.api_key = api_key
        self.api_secret = api_secret
        self.use_testnet = USE_TESTNET
        self._exchange_info = None
        self._exchange_info_last_loaded = 0.0
        self._exchange_info_ttl_seconds = 300.0
        self._filters_cache = {}
        self._price_cache = {}
        self._price_ttl_seconds = 1.0

        if self.api_key and self.api_secret and "REPLACE" not in self.api_key:
            self.client = Client(self.api_key, self.api_secret, testnet=self.use_testnet)
            if self.use_testnet:
                logger.info(f"Account '{self.account_name}' configured for TESTNET.")
                self.client.FUTURES_URL = "https://testnet.binancefuture.com/fapi"
            else:
                logger.warning(f"Account '{self.account_name}' configured for LIVE MAINNET.")
        else:
            self.client = None
            logger.warning(f"Credentials for '{self.account_name}' are missing or placeholders. This trader is disabled.")

    def _get_symbol_filters(self, symbol: str):
        if symbol in self._filters_cache: return self._filters_cache[symbol]
        info = self._exchange_info or {}
        sym = next((s for s in info.get("symbols", []) if s.get("symbol") == symbol), None)
        if not sym: raise HTTPException(status_code=400, detail=f"Unknown futures symbol: {symbol}")
        lot_size = next((f for f in sym.get("filters", []) if f.get("filterType") == "LOT_SIZE"), None)
        min_notional = next((f for f in sym.get("filters", []) if f.get("filterType") in ("NOTIONAL", "MIN_NOTIONAL")), None)
        self._filters_cache[symbol] = (lot_size, min_notional)
        return self._filters_cache[symbol]

    async def ensure_exchange_info(self):
        import time
        if self._exchange_info and (time.time() - self._exchange_info_last_loaded) < self._exchange_info_ttl_seconds: return
        if not self.client: return
        try:
            self._exchange_info = await asyncio.to_thread(self.client.futures_exchange_info)
            self._exchange_info_last_loaded = time.time()
            self._filters_cache.clear()
        except Exception as e:
            logger.warning(f"Failed to refresh exchange info for '{self.account_name}': {e}")

    def _normalize_quantity(self, symbol: str, quantity: object, last_price: Decimal) -> str:
        qty_dec = Decimal(str(quantity))
        lot_size, min_notional = self._get_symbol_filters(symbol)
        step_size = Decimal(lot_size.get("stepSize", "0.0001"))
        min_qty = Decimal(lot_size.get("minQty", "0.0001"))
        normalized = (qty_dec // step_size) * step_size
        if normalized < min_qty:
            normalized = (min_qty // step_size) * step_size
        return f"{normalized.normalize():f}"

    async def execute_trade(self, signal: TradingViewSignal):
        if not self.client:
            raise ValueError("Trader is not initialized with valid credentials.")
        
        await self.ensure_exchange_info()
        last_price = Decimal("0") # Not used in this version but can be added back for min notional filter

        qty = self._normalize_quantity(signal.symbol, signal.quantity, last_price)
        side = "BUY" if signal.action.lower() == "buy" else "SELL"

        params = {
            "symbol": signal.symbol, "side": side, "type": "MARKET",
            "quantity": qty, "newOrderRespType": "RESULT"
        }
        
        order_func = partial(self.client.futures_create_order, **params)
        order = await asyncio.to_thread(order_func)
        
        logger.info(f"Order executed for '{self.account_name}': {order}")
        return order


# --- Trader Instances ---
trader1 = BinanceTrader(
    api_key=HARDCODED_BINANCE_API_KEY_1,
    api_secret=HARDCODED_BINANCE_API_SECRET_1,
    account_name="Account 1"
)
trader2 = BinanceTrader(
    api_key=HARDCODED_BINANCE_API_KEY_2,
    api_secret=HARDCODED_BINANCE_API_SECRET_2,
    account_name="Account 2"
)
all_traders = [t for t in [trader1, trader2] if t.client]


async def execute_and_log(trader: BinanceTrader, signal: TradingViewSignal, raw_request: str):
    row_id = None
    try:
        row_id = db_insert_received(
            account_name=trader.account_name, raw_request=raw_request,
            action=signal.action, symbol=signal.symbol,
            qty_req=signal.quantity, order_type=signal.order_type
        )
        order_result = await trader.execute_trade(signal)
        exec_qty = float(order_result.get("executedQty") or 0)
        db_update_success(row_id, exec_qty, order_result)
        return {"account": trader.account_name, "status": "success", "order": order_result}
    except Exception as e:
        error_message = str(getattr(e, 'detail', str(e)))
        if row_id:
            db_update_error(row_id, error_message)
        logger.error(f"Failed trade for {trader.account_name}: {error_message}")
        return {"account": trader.account_name, "status": "error", "detail": error_message}

@app.post("/webhook")
async def receive_tradingview_signal(request: Request):
    if not all_traders:
        raise HTTPException(status_code=500, detail="No traders are configured or initialized correctly.")
    
    body_text = (await request.body()).decode("utf-8", errors="ignore").strip()
    
    try:
        payload = _json.loads(body_text or "{}")
        signal = TradingViewSignal(**payload)
        signal.symbol = sanitize_symbol(signal.symbol)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Invalid JSON payload or missing fields: {e}")

    tasks = [execute_and_log(trader, signal, body_text) for trader in all_traders]
    results = await asyncio.gather(*tasks)
    
    return results

@app.get("/")
async def root():
    return {
        "message": "TradingView Multi-Account Bot is running",
        "active_accounts": [t.account_name for t in all_traders],
        "network": "Testnet" if USE_TESTNET else "Mainnet (Live)"
    }

if __name__ == "__main__":
    async def _warmup():
        logger.info(f"Warming up caches for {len(all_traders)} active traders...")
        await asyncio.gather(*(t.ensure_exchange_info() for t in all_traders))
    
    try:
        asyncio.run(_warmup())
    except Exception as e:
        logger.error(f"Error during startup warmup: {e}")

    uvicorn.run(app, host="0.0.0.0", port=8000)