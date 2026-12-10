import os, json
from google import genai
from alpaca.trading.client import TradingClient
from alpaca.trading.requests import LimitOrderRequest
from alpaca.trading.enums import OrderSide, TimeInForce
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.requests import StockLatestQuoteRequest, StockLatestTradeRequest, StockBarsRequest
from alpaca.data.timeframe import TimeFrame

GEMINI_KEY = os.environ["GEMINI_KEY"]
ALPACA_KEY = os.environ["ALPACA_KEY"]
ALPACA_SECRET = os.environ["ALPACA_SECRET"]

WATCHLIST = ["SPY", "QQQ", "NVDA", "AAPL", "TSLA", "TTWO"]

ai = genai.Client(api_key=GEMINI_KEY)
alpaca_trade = TradingClient(ALPACA_KEY, ALPACA_SECRET, paper=True)
alpaca_data = StockHistoricalDataClient(ALPACA_KEY, ALPACA_SECRET)

# 1. Cancel stale orders & check Take-Profit (+2.5%) / Stop-Loss (-1.5%)
alpaca_trade.cancel_orders()
for pos in alpaca_trade.get_all_positions():
    pnl_pct = float(pos.unrealized_plpc) * 100
    if pnl_pct >= 2.5 or pnl_pct <= -1.5:
        side = OrderSide.SELL if pos.side == "long" else OrderSide.BUY
        last_trade = alpaca_data.get_stock_latest_trade(StockLatestTradeRequest(symbol_or_symbols=pos.symbol))[pos.symbol]
        alpaca_trade.submit_order(LimitOrderRequest(
            symbol=pos.symbol, qty=abs(int(float(pos.qty))), side=side,
            limit_price=round(last_trade.price, 2), time_in_force=TimeInForce.DAY, extended_hours=True
        ))
        print(f"Closed {pos.symbol} at {pnl_pct:.2f}% P&L")

# 2. Scan watchlist & trade
open_symbols = {p.symbol for p in alpaca_trade.get_all_positions()}
for sym in WATCHLIST:
    if sym in open_symbols:
        continue
    quote = alpaca_data.get_stock_latest_quote(StockLatestQuoteRequest(symbol_or_symbols=sym))[sym]
    last_trade = alpaca_data.get_stock_latest_trade(StockLatestTradeRequest(symbol_or_symbols=sym))[sym]
    bars = alpaca_data.get_stock_bars(StockBarsRequest(symbol_or_symbols=sym, timeframe=TimeFrame.Hour, limit=12)).df
    recent_prices = [round(p, 2) for p in bars["close"].tolist()] if not bars.empty else []

    bid = quote.bid_price if quote.bid_price > 0 else last_trade.price
    ask = quote.ask_price if quote.ask_price > 0 else last_trade.price

    prompt = f"""
    Trading desk evaluating {sym} (Day & 24/5 Overnight). Bid: ${bid}, Ask: ${ask}, Last: ${last_trade.price}.
    Last 12 hourly closes: {recent_prices}. Decide BUY, SELL, or HOLD 1 share.
    Respond ONLY in JSON: {{"reason": "...", "action": "BUY"}}
    """
    resp = ai.models.generate_content(model="gemini-3.5-flash-lite", contents=prompt, config={"response_mime_type": "application/json"})
    decision = json.loads(resp.text)
    action = decision["action"].upper()
    print(f"{sym} (${last_trade.price}) -> {action}: {decision['reason']}")

    if action in ["BUY", "SELL"]:
        side = OrderSide.BUY if action == "BUY" else OrderSide.SELL
        alpaca_trade.submit_order(LimitOrderRequest(
            symbol=sym, qty=1, side=side,
            limit_price=round(last_trade.price, 2), time_in_force=TimeInForce.DAY, extended_hours=True
        ))
