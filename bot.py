import os, json, math
from google import genai
from groq import Groq
from alpaca.trading.client import TradingClient
from alpaca.trading.requests import LimitOrderRequest
from alpaca.trading.enums import OrderSide, TimeInForce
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
MAX_PROFIT_PCT = 8.0
TRAIL_ACTIVATE_PCT = 3.0
TRAIL_FLOOR_PCT = 1.8

gemini_ai = genai.Client(api_key=GEMINI_KEY) if GEMINI_KEY else None
groq_ai = Groq(api_key=GROQ_KEY) if GROQ_KEY else None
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
    return 100.0 if avg_loss == 0 else round(100 - (100 / (1 + (avg_gain / avg_loss))), 1)

def ask_gemini(prompt):
    if not gemini_ai:
        return None
    try:
        resp = gemini_ai.models.generate_content(
            model="gemini-3.5-flash-lite",
            contents=prompt,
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

# 1. Cancel stale orders & manage exits
alpaca_trade.cancel_orders()
positions = alpaca_trade.get_all_positions()

for pos in positions:
    pnl_pct = float(pos.unrealized_plpc) * 100
    intraday_peak_pct = float(pos.unrealized_intraday_plpc) * 100
    if pnl_pct <= STOP_LOSS_PCT or pnl_pct >= MAX_PROFIT_PCT or (intraday_peak_pct >= TRAIL_ACTIVATE_PCT and pnl_pct <= TRAIL_FLOOR_PCT):
        side = OrderSide.SELL if pos.side == "long" else OrderSide.BUY
        last_trade = alpaca_data.get_stock_latest_trade(StockLatestTradeRequest(symbol_or_symbols=pos.symbol))[pos.symbol]
        alpaca_trade.submit_order(LimitOrderRequest(
            symbol=pos.symbol,
            qty=abs(int(float(pos.qty))),
            side=side,
            limit_price=round(last_trade.price, 2),
            time_in_force=TimeInForce.DAY,
            extended_hours=True
        ))
        print(f"Closed {pos.symbol} at {pnl_pct:.2f}% P&L (${float(pos.unrealized_pl):.2f})")

# 2. Hybrid Math Pre-Filter + Two-AI Consensus Vote
account = alpaca_trade.get_account()
equity = float(account.equity)
buying_power = float(account.buying_power)
dynamic_budget = round(equity / MAX_POSITIONS, 2)
open_symbols = {p.symbol for p in positions}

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

    bullish_setup = (last_trade.price > sma_20 and 40 <= rsi <= 68)
    bearish_setup = (last_trade.price < sma_20 and 32 <= rsi <= 60)
    if not bullish_setup and not bearish_setup:
        print(f"{sym} (${last_trade.price} | SMA ${sma_20} | RSI {rsi}) -> SKIP (No math setup)")
        continue

    candidate = "BUY" if bullish_setup else "SELL"
    try:
        news_set = alpaca_news.get_news(NewsRequest(symbols=sym, limit=2))
        raw_news = news_set.data.get("news", []) if hasattr(news_set, "data") else []
        headlines = [n.headline for n in raw_news] if raw_news else ["No recent headlines"]
    except Exception:
        headlines = ["No recent headlines"]

    prompt = f"""
    Evaluating {candidate} setup on {sym} at ${last_trade.price} (20-hr SMA: ${sma_20}, 14-hr RSI: {rsi}).
    Recent hourly prices: {prices[-8:]}
    Latest News: {headlines}
    Approve ONLY if momentum and news support {candidate} without major trap risk.
    Respond ONLY in JSON: {{"reason": "short 1-sentence reason", "action": "{candidate}" or "HOLD"}}
    """

    g_vote = ask_gemini(prompt)
    q_vote = ask_groq(prompt)

    g_act = g_vote["action"].upper() if g_vote else None
    q_act = q_vote["action"].upper() if q_vote else None
    print(f"{sym} (${last_trade.price} | RSI {rsi}) -> Gemini: {g_act} | Groq: {q_act}")

    approved = (g_act == candidate and q_act == candidate) or (g_act == candidate and q_act is None) or (q_act == candidate and g_act is None)

    if approved:
        side = OrderSide.BUY if candidate == "BUY" else OrderSide.SELL
        alpaca_trade.submit_order(LimitOrderRequest(
            symbol=sym,
            qty=shares,
            side=side,
            limit_price=round(last_trade.price, 2),
            time_in_force=TimeInForce.DAY,
            extended_hours=True
        ))
        buying_power -= order_cost
        open_symbols.add(sym)
        print(f"  -> CONSENSUS APPROVED: Submitted {candidate} {shares} {sym} @ ${round(last_trade.price, 2)}")
