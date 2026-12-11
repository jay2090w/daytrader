import os, json, math
from google import genai
from alpaca.trading.client import TradingClient
from alpaca.trading.requests import LimitOrderRequest
from alpaca.trading.enums import OrderSide, TimeInForce
from alpaca.data.historical import StockHistoricalDataClient, NewsClient
from alpaca.data.requests import StockLatestQuoteRequest, StockLatestTradeRequest, StockBarsRequest, NewsRequest
from alpaca.data.timeframe import TimeFrame

GEMINI_KEY = os.environ["GEMINI_KEY"]
ALPACA_KEY = os.environ["ALPACA_KEY"]
ALPACA_SECRET = os.environ["ALPACA_SECRET"]

# Expanded high-liquidity 24/5 watchlist (12 top movers across tech, AI, & ETFs)
WATCHLIST = ["SPY", "QQQ", "IWM", "NVDA", "AMD", "PLTR", "AAPL", "TSLA", "AMZN", "META", "COIN", "TTWO"]
TRADE_BUDGET = 700.0
TAKE_PROFIT_PCT = 3.5
STOP_LOSS_PCT = -1.5

ai = genai.Client(api_key=GEMINI_KEY)
alpaca_trade = TradingClient(ALPACA_KEY, ALPACA_SECRET, paper=True)
alpaca_data = StockHistoricalDataClient(ALPACA_KEY, ALPACA_SECRET)
alpaca_news = NewsClient(ALPACA_KEY, ALPACA_SECRET)

def calculate_rsi(prices, period=14):
    if len(prices) < period + 1:
        return 50.0
    deltas = [prices[i] - prices[i - 1] for i in range(1, len(prices))]
    gains = [d if d > 0 else 0 for d in deltas[-period:]]
    losses = [-d if d < 0 else 0 for d in deltas[-period:]]
    avg_gain, avg_loss = sum(gains) / period, sum(losses) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return round(100 - (100 / (1 + rs)), 1)

# 1. Cancel stale orders & check Take-Profit / Stop-Loss
alpaca_trade.cancel_orders()
for pos in alpaca_trade.get_all_positions():
    pnl_pct = float(pos.unrealized_plpc) * 100
    if pnl_pct >= TAKE_PROFIT_PCT or pnl_pct <= STOP_LOSS_PCT:
        side = OrderSide.SELL if pos.side == "long" else OrderSide.BUY
        last_trade = alpaca_data.get_stock_latest_trade(StockLatestTradeRequest(symbol_or_symbols=pos.symbol))[pos.symbol]
        alpaca_trade.submit_order(LimitOrderRequest(
            symbol=pos.symbol, qty=abs(int(float(pos.qty))), side=side,
            limit_price=round(last_trade.price, 2), time_in_force=TimeInForce.DAY, extended_hours=True
        ))
        print(f"Closed {pos.symbol} at {pnl_pct:.2f}% P&L (${float(pos.unrealized_pl):.2f})")

# 2. Scan expanded watchlist with RSI + Live News
open_symbols = {p.symbol for p in alpaca_trade.get_all_positions()}
buying_power = float(alpaca_trade.get_account().buying_power)

for sym in WATCHLIST:
    if sym in open_symbols:
        continue
    quote = alpaca_data.get_stock_latest_quote(StockLatestQuoteRequest(symbol_or_symbols=sym))[sym]
    last_trade = alpaca_data.get_stock_latest_trade(StockLatestTradeRequest(symbol_or_symbols=sym))[sym]

    shares = max(1, math.floor(TRADE_BUDGET / last_trade.price))
    order_cost = shares * last_trade.price
    if order_cost > buying_power:
        continue

    bars = alpaca_data.get_stock_bars(StockBarsRequest(symbol_or_symbols=sym, timeframe=TimeFrame.Hour, limit=20)).df
    prices = [round(p, 2) for p in bars["close"].tolist()] if not bars.empty else []
    rsi = calculate_rsi(prices)

    # Fetch latest 2 news headlines for the stock
    news_items = alpaca_news.get_news(NewsRequest(symbols=sym, limit=2)).news
    headlines = [n.headline for n in news_items] if news_items else ["No recent headlines"]

    bid = quote.bid_price if quote.bid_price > 0 else last_trade.price
    ask = quote.ask_price if quote.ask_price > 0 else last_trade.price

    prompt = f"""
    Trading desk evaluating {sym} (Day & 24/5 Overnight).
    Bid: ${bid}, Ask: ${ask}, Last: ${last_trade.price} | 14-hr RSI: {rsi} (below 30=oversold, above 70=overbought)
    Last 12 hourly closes: {prices[-12:]}
    Latest News: {headlines}
    Decide BUY, SELL, or HOLD {shares} shares. Avoid buying if RSI > 72 unless major bullish news just broke.
    Respond ONLY in JSON: {{"reason": "...", "action": "BUY"}}
    """
    resp = ai.models.generate_content(model="gemini-3.5-flash-lite", contents=prompt, config={"response_mime_type": "application/json"})
    decision = json.loads(resp.text)
    action = decision["action"].upper()
    print(f"{sym} (${last_trade.price} | RSI {rsi}) -> {action}: {decision['reason']}")

    if action in ["BUY", "SELL"]:
        side = OrderSide.BUY if action == "BUY" else OrderSide.SELL
        alpaca_trade.submit_order(LimitOrderRequest(
            symbol=sym, qty=shares, side=side,
            limit_price=round(last_trade.price, 2), time_in_force=TimeInForce.DAY, extended_hours=True
        ))
        buying_power -= order_cost
