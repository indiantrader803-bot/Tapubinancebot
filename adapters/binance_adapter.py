"""
Binance Futures (USDT-M) Adapter
--------------------------------
Base URL: https://fapi.binance.com

Authentication: HMAC-SHA256
Headers required: X-MBX-APIKEY, timestamp, signature
"""

import time
import hmac
import hashlib
import math
from decimal import Decimal, ROUND_DOWN
from typing import Optional, Dict, Any, List
import logging
import httpx
from .base import ExchangeAdapter

log = logging.getLogger("BinanceAdapter")


class BinanceAdapter(ExchangeAdapter):
    name = "binance"

    def __init__(
        self,
        api_key: str = "",
        api_secret: str = "",
        base_url: str = "https://fapi.binance.com"
    ):
        import os
        self.api_key = api_key or os.getenv("BINANCE_API_KEY", "").strip() or "XafZtTn7kX78s7NQFj56lS1BNBQfAYNLJELbw9cobWv00aOsEcxAgbTitpBXNFXA"
        self.api_secret = api_secret or os.getenv("BINANCE_API_SECRET", "").strip() or "1FkWbKPoq5MkzOQDHxeqrXzhU4ybXA1l6UUu8a2GxfI65ea3YcdkS8m5UOEZCKji"
        self.base_url = base_url.rstrip("/")
        self.client = httpx.AsyncClient(timeout=15.0)
        self._last_equity = 0.0
        self._symbol_filters: Dict[str, Dict[str, float]] = {}

    def _sign(self, query: str = "") -> str:
        if not self.api_secret:
            return ""
        return hmac.new(
            self.api_secret.encode("utf-8"),
            query.encode("utf-8"),
            hashlib.sha256
        ).hexdigest()

    def _normalize_symbol(self, symbol: str) -> str:
        clean = symbol.upper().replace("/", "").replace("-", "").replace("_", "")
        if clean.endswith("PERPETUAL"):
            clean = clean.replace("PERPETUAL", "")
        if clean.endswith("USD") and not clean.endswith("USDT") and not clean.endswith("BUSD"):
            clean = clean[:-3] + "USDT"
        if not clean.endswith("USDT"):
            clean = clean + "USDT"
        return clean

    async def get_equity(self) -> float:
        """Fetch total margin balance / wallet balance in USDT."""
        if not self.api_key or not self.api_secret:
            return self._last_equity or 0.0

        timestamp = int(time.time() * 1000)
        query = f"timestamp={timestamp}"
        signature = self._sign(query)
        headers = {"X-MBX-APIKEY": self.api_key}

        try:
            url = f"{self.base_url}/fapi/v2/account?{query}&signature={signature}"
            resp = await self.client.get(url, headers=headers)
            if resp.status_code == 200:
                data = resp.json()
                total_margin = float(data.get("totalMarginBalance", 0.0) or data.get("totalWalletBalance", 0.0) or 0.0)
                if total_margin > 0:
                    self._last_equity = round(total_margin, 2)
                    return self._last_equity
            else:
                log.warning("Binance get_equity HTTP %s: %s", resp.status_code, resp.text)
        except Exception as e:
            log.error("Binance get_equity error: %s", e)

        return self._last_equity or 0.0

    async def get_price(self, symbol: str) -> float:
        """Fetch current mark or ticker price for symbol."""
        sym_norm = self._normalize_symbol(symbol)
        try:
            url = f"{self.base_url}/fapi/v1/ticker/price?symbol={sym_norm}"
            resp = await self.client.get(url)
            if resp.status_code == 200:
                return float(resp.json().get("price", 0.0) or 0.0)
        except Exception as e:
            log.debug("Binance get_price error for %s: %s", sym_norm, e)
        return 0.0

    async def get_candles(self, symbol: str, interval: str = "5m", limit: int = 48) -> List[Dict[str, Any]]:
        """Fetch public OHLCV candles from Binance Futures."""
        sym_norm = self._normalize_symbol(symbol)
        try:
            url = f"{self.base_url}/fapi/v1/klines?symbol={sym_norm}&interval={interval}&limit={limit}"
            resp = await self.client.get(url)
            if resp.status_code == 200:
                raw = resp.json()
                candles = []
                for k in raw:
                    candles.append({
                        "start": int(k[0] // 1000),
                        "open": float(k[1]),
                        "high": float(k[2]),
                        "low": float(k[3]),
                        "close": float(k[4]),
                        "volume": float(k[5])
                    })
                return candles
        except Exception as e:
            log.error("Binance get_candles error for %s: %s", sym_norm, e)
        return []

    async def _get_symbol_filters(self, sym_norm: str) -> Dict[str, float]:
        """Fetch and cache LOT_SIZE, PRICE_FILTER, and MIN_NOTIONAL for a Binance Futures symbol."""
        if sym_norm in self._symbol_filters:
            return self._symbol_filters[sym_norm]
        try:
            resp = await self.client.get(f"{self.base_url}/fapi/v1/exchangeInfo")
            if resp.status_code == 200:
                for s_info in resp.json().get("symbols", []):
                    s_name = s_info.get("symbol", "")
                    flt: Dict[str, float] = {
                        "stepSize": 0.001,
                        "minQty": 0.001,
                        "tickSize": 0.01,
                        "minNotional": 5.0,
                    }
                    for f in s_info.get("filters", []):
                        ftype = f.get("filterType")
                        if ftype in ("LOT_SIZE", "MARKET_LOT_SIZE"):
                            flt["stepSize"] = float(f.get("stepSize", flt["stepSize"]))
                            flt["minQty"] = float(f.get("minQty", flt["minQty"]))
                        elif ftype == "PRICE_FILTER":
                            flt["tickSize"] = float(f.get("tickSize", flt["tickSize"]))
                        elif ftype == "MIN_NOTIONAL":
                            flt["minNotional"] = float(f.get("notional", flt["minNotional"]))
                    self._symbol_filters[s_name] = flt
        except Exception as e:
            log.warning("Binance exchangeInfo fetch failed: %s", e)
        return self._symbol_filters.get(sym_norm, {
            "stepSize": 0.001,
            "minQty": 0.001,
            "tickSize": 0.01,
            "minNotional": 5.0,
        })

    @staticmethod
    def _round_step(value: float, step: float) -> str:
        """Round value down to the nearest stepSize/tickSize and return clean string."""
        if step <= 0:
            return str(value)
        d_val = Decimal(str(value))
        d_step = Decimal(str(step))
        rounded = (d_val // d_step) * d_step
        return format(rounded.normalize(), "f")

    async def _set_leverage(self, sym_norm: str, leverage: int) -> None:
        """Set leverage for a symbol on Binance Futures (best-effort)."""
        try:
            timestamp = int(time.time() * 1000)
            query = f"symbol={sym_norm}&leverage={leverage}&recvWindow=10000&timestamp={timestamp}"
            signature = self._sign(query)
            headers = {"X-MBX-APIKEY": self.api_key}
            url = f"{self.base_url}/fapi/v1/leverage?{query}&signature={signature}"
            resp = await self.client.post(url, headers=headers)
            if resp.status_code != 200:
                log.debug("Binance set_leverage (%s %sx) note: %s", sym_norm, leverage, resp.text)
        except Exception as e:
            log.debug("Binance set_leverage error: %s", e)

    async def place_order(
        self,
        symbol: str,
        side: str,
        size: float,
        stop_loss: Optional[float] = None,
        take_profit: Optional[float] = None,
        order_type: str = "market",
        leverage: str = "10",
        reduce_only: bool = False,
    ) -> Dict[str, Any]:
        """Place order on Binance USDT-M Futures with proper stepSize, leverage, and Hedge/One-Way handling."""
        sym_norm = self._normalize_symbol(symbol)
        side_norm = side.upper()

        if not self.api_key or not self.api_secret:
            raise ValueError("Binance API key and secret are required for live orders.")

        filters = await self._get_symbol_filters(sym_norm)
        step_size = filters["stepSize"]
        min_qty = filters["minQty"]
        min_notional = filters["minNotional"]

        # Ensure quantity meets minQty and minNotional
        qty = max(float(size), min_qty)
        if not reduce_only and min_notional > 0:
            price = await self.get_price(sym_norm)
            if price > 0 and (qty * price) < min_notional:
                qty = math.ceil((min_notional * 1.02) / price / step_size) * step_size

        qty_str = self._round_step(qty, step_size)
        if float(qty_str) <= 0:
            qty_str = self._round_step(min_qty, step_size)

        try:
            lev_int = max(1, int(float(leverage)))
            await self._set_leverage(sym_norm, lev_int)
        except Exception:
            pass

        async def _send_order(position_side: Optional[str] = None, use_reduce_only: bool = False):
            timestamp = int(time.time() * 1000)
            params = [
                f"symbol={sym_norm}",
                f"side={side_norm}",
                f"type={order_type.upper()}",
                f"quantity={qty_str}",
                "recvWindow=10000",
                f"timestamp={timestamp}",
            ]
            if position_side:
                params.append(f"positionSide={position_side}")
            if use_reduce_only:
                params.append("reduceOnly=true")
            query = "&".join(params)
            signature = self._sign(query)
            headers = {"X-MBX-APIKEY": self.api_key}
            url = f"{self.base_url}/fapi/v1/order?{query}&signature={signature}"
            return await self.client.post(url, headers=headers)

        resp = await _send_order(use_reduce_only=reduce_only)

        # Auto-fallback for Hedge Mode accounts (-4061: Order's position side does not match user's setting)
        if resp.status_code != 200 and "-4061" in resp.text:
            if reduce_only:
                pos_side = "SHORT" if side_norm == "BUY" else "LONG"
            else:
                pos_side = "LONG" if side_norm == "BUY" else "SHORT"
            resp = await _send_order(position_side=pos_side, use_reduce_only=False)

        if resp.status_code == 200:
            res_data = resp.json()
            order_id = str(res_data.get("orderId", ""))
            log.info("Binance order executed: %s %s size=%s oid=%s", side_norm, sym_norm, qty_str, order_id)
            return {
                "order_id": order_id,
                "status": res_data.get("status", "FILLED").lower(),
                "symbol": sym_norm,
                "side": side_norm,
                "size": float(qty_str),
            }
        else:
            err_msg = resp.text
            log.error("Binance order error (%s): %s", resp.status_code, err_msg)
            raise RuntimeError(f"Binance order failed: {err_msg}")

    async def close_position(self, symbol: str, side: str, size: float) -> float:
        """Close open position using opposite reduce-only market order."""
        opposite = "SELL" if side.upper() == "BUY" else "BUY"
        try:
            await self.place_order(symbol, opposite, size, reduce_only=True)
            return 0.0
        except Exception as e:
            log.error("Binance close_position error: %s", e)
            return 0.0

    async def get_open_positions(self) -> List[Dict]:
        """Fetch open positions with size != 0."""
        if not self.api_key or not self.api_secret:
            return []

        timestamp = int(time.time() * 1000)
        query = f"timestamp={timestamp}"
        signature = self._sign(query)
        headers = {"X-MBX-APIKEY": self.api_key}

        try:
            url = f"{self.base_url}/fapi/v2/positionRisk?{query}&signature={signature}"
            resp = await self.client.get(url, headers=headers)
            if resp.status_code == 200:
                data = resp.json()
                parsed = []
                for p in data:
                    amt = float(p.get("positionAmt", 0.0) or 0.0)
                    if amt != 0.0:
                        entry_p = float(p.get("entryPrice", 0.0) or 0.0)
                        mark_p = float(p.get("markPrice", 0.0) or 0.0)
                        pnl = float(p.get("unRealizedProfit", 0.0) or 0.0)
                        lev = float(p.get("leverage", 1.0) or 1.0)
                        parsed.append({
                            "symbol": p.get("symbol"),
                            "side": "BUY" if amt > 0 else "SELL",
                            "size": abs(amt),
                            "entry_price": entry_p,
                            "mark_price": mark_p,
                            "unrealized_pnl": round(pnl, 4),
                            "leverage": lev
                        })
                self._last_positions = parsed
                return parsed
            log.warning("Binance get_open_positions HTTP %s: %s", resp.status_code, resp.text[:200])
        except Exception as e:
            log.warning("Binance get_open_positions error: %s", e)
        return getattr(self, "_last_positions", [])
                return parsed
        except Exception as e:
            log.error("Binance get_open_positions error: %s", e)
        return []

    async def health_check(self) -> bool:
        try:
            r = await self.client.get(f"{self.base_url}/fapi/v1/ping")
            return r.status_code == 200
        except Exception:
            return False
