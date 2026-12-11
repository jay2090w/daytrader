import os, json, math
from datetime import datetime
from zoneinfo import ZoneInfo
from google import genai
from groq import Groq
from alpaca.trading.client import TradingClient
from alpaca.trading.requests import LimitOrderRequest, TakeProfitRequest, StopLossRequest
from alpaca.trading.enums import OrderSide, TimeInForce, OrderClass
from alpaca.data.historical import StockHistoricalDataClient, NewsClient
from alpaca.data.requests import StockLatestTradeRequest, StockBarsRequest, NewsRequest
from alpaca.data.timeframe import TimeFrame

GEMINI_KEY = os.environ.get("GEMINI_KEY", "")
GROQ_KEY = os.environ.get("GROQ_KEY", "")
ALPACA_KEY = os.environ["ALPACA_KEY"]
ALPACA_SECRET = os.environ["ALPACA_SECRET"]

WATCHLIST = ["NVDA", "AMD", "PLTR", "TSLA", "COIN", "HOOD", "MU", "AAPL", "AMZN", "TTWO"]
MAX_POSITIONS = 4
STOP_LOSS_PCT = -1.5
MAX_PROFIT_PCT = 5.0       # Instant broker-side take-profit target (+5.0%)
TRAIL_ACTIVATE_PCT = 2.5   # Backup profit lock for overnight positions
TRAIL_FLOOR_PCT = 1.5

gemini_ai = genai.Client(api_key=GEMINI_KEY) if GEMINI_KEY else None
groq_ai = Groq(api_key=GROQ_KEY) if GROQ_KEY else None
alpaca_trade = TradingClient(ALPACA_KEY, ALPACA_SECRET, paper=True)
alpaca_data = StockHistoricalDataClient(ALPACA_KEY, ALPACA_SECRET)
alpaca_news = NewsClient(ALPACA_KEY, ALPACA_SECRET)

def is_regular_market_hours():
    now_et = datetime.now(ZoneInfo("America/New_York"))
    mins = now_et.hour * 60 + now_et.minute
    return now_et.weekday() < 5 and (9 * 60 + 30) <= mins < (16 * 60)

def calculate_rsi(prices, period=14):
    if len(prices) < period + 1:
        return 50.0
    deltas = [prices[i] - prices[i - 1] for i in range(1, len(prices))]
    gains = [d if d > 0 else 0 for d in deltas[-period:]]
    losses = [-d if d < 0 else 0 for d in deltas[-period:]]
    avg_gain, avg_loss = sum(gains) / period, sum(losses) / period
    return 100.0 if avg_loss == 0 else round(100 - (100 / (1 + (avg_gain / avg_loss))), 1)

def ask_gemini(prompt):
    if not gemini_ai:
        return None
    try:
        resp = gemini_ai.models.generate_content(
            model="gemini-3.5-flash-lite", contents=prompt,
            config={"response_mime_type": "application/json"}
        )
        return json.loads(resp.text)
    except Exception as e:
        print(f"  [Gemini hiccup]: {e}")
        return None

def ask_groq(prompt):
    if not groq_ai:
        return None
    try:
        resp = groq_ai.chat.completions.create(
            model="openai/gpt-oss-120b",
            messages=[{"role": "user", "content": prompt}],
            response_format={"type": "json_object"}
        )
        return json.loads(resp.choices[0].message.content)
    except Exception as e:
        print(f"  [Groq hiccup]: {e}")
        return None

# 1. Cancel unfilled entry orders & manage overnight/unprotected exits
alpaca_trade.cancel_orders()
positions = alpaca_trade.get_all_positions()

for pos in positions:
    pnl_pct = float(pos.unrealized_plpc) * 100
    intraday_peak_pct = float(pos.unrealized_intraday_plpc) * 100
    if pnl_pct <= STOP_LOSS_PCT or pnl_pct >= MAX_PROFIT_PCT or (intraday_peak_pct >= TRAIL_ACTIVATE_PCT and pnl_pct <= TRAIL_FLOOR_PCT):
        last_trade = alpaca_data.get_stock_latest_trade(StockLatestTradeRequest(symbol_or_symbols=pos.symbol))[pos.symbol]
        alpaca_trade.submit_order(LimitOrderRequest(
            symbol=pos.symbol, qty=abs(int(float(pos.qty))), side=OrderSide.SELL,
            limit_price=round(last_trade.price, 2), time_in_force=TimeInForce.DAY, extended_hours=True
        ))
        print(f"Closed {pos.symbol} at {pnl_pct:.2f}% P&L (${float(pos.unrealized_pl):.2f})")

# 2. Long-Only Hybrid Math Filter + Two-AI Committee + Millisecond Bracket Protection
account = alpaca_trade.get_account()
equity = float(account.equity)
buying_power = float(account.buying_power)
dynamic_budget = round(equity / MAX_POSITIONS, 2)
open_symbols = {p.symbol for p in positions}
regular_hours = is_regular_market_hours()

for sym in WATCHLIST:
    if len(open_symbols) >= MAX_POSITIONS or sym in open_symbols:
        continue

    last_trade = alpaca_data.get_stock_latest_trade(StockLatestTradeRequest(symbol_or_symbols=sym))[sym]
    shares = max(1, math.floor(dynamic_budget / last_trade.price))
    order_cost = shares * last_trade.price
    if order_cost > buying_power:
        continue

    bars = alpaca_data.get_stock_bars(StockBarsRequest(symbol_or_symbols=sym, timeframe=TimeFrame.Hour, limit=24)).df
    if bars.empty or len(bars) < 20:
        continue

    prices = [round(p, 2) for p in bars["close"].tolist()]
    sma_20 = round(sum(prices[-20:]) / 20, 2)
    rsi = calculate_rsi(prices)

    # Long-only bullish trend filter
    if not (last_trade.price > sma_20 and 40 <= rsi <= 68):
        print(f"{sym} (${last_trade.price} | SMA ${sma_20} | RSI {rsi}) -> SKIP")
        continue

    try:
        news_set = alpaca_news.get_news(NewsRequest(symbols=sym, limit=2))
        raw_news = news_set.data.get("news", []) if hasattr(news_set, "data") else []
        headlines = [n.headline for n in raw_news] if raw_news else ["No recent headlines"]
    except Exception:
        headlines = ["No recent headlines"]

    prompt = f"""
    Evaluating a LONG BUY setup on {sym} at ${last_trade.price} (20-hr SMA: ${sma_20}, 14-hr RSI: {rsi}).
    Recent hourly prices: {prices[-8:]}
    Latest News: {headlines}
    Approve ONLY if upward momentum and news support a BUY without major trap risk.
    Respond ONLY in JSON: {{"reason": "short 1-sentence reason", "action": "BUY" or "HOLD"}}
    """

    g_vote = ask_gemini(prompt)
    q_vote = ask_groq(prompt)

    g_act = g_vote["action"].upper() if g_vote else None
    q_act = q_vote["action"].upper() if q_vote else None
    print(f"{sym} (${last_trade.price} | RSI {rsi}) -> Gemini: {g_act} | Groq: {q_act}")

    approved = (g_act == "BUY" and q_act == "BUY") or (g_act == "BUY" and q_act is None) or (q_act == "BUY" and g_act is None)

    if approved:
        entry = round(last_trade.price, 2)
        if regular_hours:
            # Attaches instant millisecond broker-side Take-Profit (+5%) & Stop-Loss (-1.5%)
            alpaca_trade.submit_order(LimitOrderRequest(
                symbol=sym, qty=shares, side=OrderSide.BUY, limit_price=entry,
                time_in_force=TimeInForce.DAY, order_class=OrderClass.BRACKET,
                take_profit=TakeProfitRequest(limit_price=round(entry * (1 + MAX_PROFIT_PCT / 100), 2)),
                stop_loss=StopLossRequest(stop_price=round(entry * (1 + STOP_LOSS_PCT / 100), 2))
            ))
            mode_tag = "BRACKET (Millisecond Exit)"
        else:
            alpaca_trade.submit_order(LimitOrderRequest(
                symbol=sym, qty=shares, side=OrderSide.BUY, limit_price=entry,
                time_in_force=TimeInForce.DAY, extended_hours=True
            ))
            mode_tag = "24/5 EXTENDED"

        buying_power -= order_cost
        open_symbols.add(sym)
        print(f"  -> APPROVED [{mode_tag}]: BUY {shares} {sym} @ ${entry}")
