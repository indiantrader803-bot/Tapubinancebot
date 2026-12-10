"""
Continuous 24/7 Binance Futures & Delta Exchange Background Relayer
-------------------------------------------------------------------
This service runs locally on your PC (India IP: 45.251.233.150) where Binance and Delta
are 100% unrestricted. It queries live account equity and open positions from Binance
Futures and Delta Exchange, and relays them every 5 seconds to your cloud dashboard on Railway.
"""

import os
import time
import hmac
import hashlib
import json
import logging
import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("ExchangeRelayer")

BINANCE_KEY = os.getenv("BINANCE_API_KEY", "")
BINANCE_SEC = os.getenv("BINANCE_API_SECRET", "")
RAILWAY_URL = "https://groktradeingbrain-production.up.railway.app"

def get_binance_data():
    timestamp = int(time.time() * 1000)
    query = f"timestamp={timestamp}"
    signature = hmac.new(BINANCE_SEC.encode("utf-8"), query.encode("utf-8"), hashlib.sha256).hexdigest()
    url = f"https://fapi.binance.com/fapi/v2/account?{query}&signature={signature}"
    headers = {"X-MBX-APIKEY": BINANCE_KEY}

    try:
        r = requests.get(url, headers=headers, timeout=6)
        if r.status_code == 200:
            d = r.json()
            eq = float(d.get("totalMarginBalance", 0.0) or d.get("totalWalletBalance", 0.0) or 0.0)
            avail = float(d.get("availableBalance", 0.0) or 0.0)

            # Positions
            pos_url = f"https://fapi.binance.com/fapi/v2/positionRisk?{query}&signature={signature}"
            p_res = requests.get(pos_url, headers=headers, timeout=6)
            positions = []
            if p_res.status_code == 200:
                for p in p_res.json():
                    amt = float(p.get("positionAmt", 0.0) or 0.0)
                    if amt != 0.0:
                        positions.append({
                            "symbol": p.get("symbol"),
                            "side": "BUY" if amt > 0 else "SELL",
                            "size": abs(amt),
                            "entry_price": float(p.get("entryPrice", 0.0) or 0.0),
                            "mark_price": float(p.get("markPrice", 0.0) or 0.0),
                            "unrealized_pnl": round(float(p.get("unRealizedProfit", 0.0) or 0.0), 4),
                            "leverage": float(p.get("leverage", 1.0) or 1.0)
                        })

            return {"net_equity": eq, "available_cash": avail, "open_positions": positions}
        else:
            log.warning("Binance account query HTTP %s: %s", r.status_code, r.text)
    except Exception as e:
        log.error("Error querying Binance: %s", e)
    return None

def sync_to_railway(binance_info):
    payload = {
        "exchanges": {
            "binance": binance_info
        }
    }
    try:
        r = requests.post(f"{RAILWAY_URL}/api/sync-live-exchange", json=payload, timeout=6)
        if r.status_code == 200:
            log.info("Relayed Binance live balance ($%.2f USDT, %d positions) to Railway", binance_info["net_equity"], len(binance_info["open_positions"]))
        else:
            log.warning("Railway sync HTTP %s", r.status_code)
    except Exception as e:
        log.error("Railway sync error: %s", e)

def main():
    log.info("Starting Binance Futures 24/7 background relayer...")
    while True:
        b_data = get_binance_data()
        if b_data:
            sync_to_railway(b_data)
        time.sleep(5)

if __name__ == "__main__":
    main()
