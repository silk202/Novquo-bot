import asyncio
import os
import pandas as pd
import numpy as np
import websockets
import json
from datetime import datetime
from dotenv import load_dotenv

# New Library Imports
from pocket_option import PocketOptionClient
from telegram import Bot
from telegram.error import BadRequest, TimedOut, NetworkError, TelegramError
from supabase import create_client
from sklearn.ensemble import GradientBoostingClassifier

# 1. Load Credentials from .env
load_dotenv()
DERIV_APP_ID = os.getenv("DERIV_APP_ID")
DERIV_TOKEN = os.getenv("DERIV_TOKEN")
SSID = os.getenv("POCKET_OPTION_SSID")  # Must match .env
BOT_TOKEN = os.getenv("TELEGRAM_TOKEN")
CHAT_ID = os.getenv("6625719267")
SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_KEY")
URL = "wss://ws.pocketoption.com/socket.io/?EIO=4&transport=websocket"

# ================= Initialize clients =================
DERIV_APP_ID = os.getenv("DERIV_APP_ID")
DERIV_TOKEN = os.getenv("DERIV_TOKEN")

DERIV_URL = f"wss://ws.derivws.com/websockets/v3?app_id={DERIV_APP_ID}"

ws = None  # global connection
api = PocketOptionClient()
tg_bot = Bot(token=BOT_TOKEN)
db = create_client(SUPABASE_URL, SUPABASE_KEY)


# ---------------- AUTO CHAT ID ----------------
async def get_chat_id():
    updates = await tg_bot.get_updates()

    if not updates:
        print("❌ No messages found. Send a message to your bot first.")
        return None

    chat_id = updates[-1].message.chat.id
    print(f"✅ Auto-detected CHAT_ID: {chat_id}")
    return chat_id

# ---------------- SAFE TELEGRAM SENDER ----------------
async def send_telegram_message(text):
    global CHAT_ID

    # Auto-detect if missing
    if not CHAT_ID:
        CHAT_ID = await get_chat_id()
        if not CHAT_ID:
            print("❌ Cannot send message: CHAT_ID missing")
            return False

    for attempt in range(3):
        try:
            await tg_bot.send_message(
                chat_id=int(CHAT_ID),
                text=text,
                parse_mode="Markdown"
            )
            return True

        except BadRequest as e:
            print("❌ BadRequest:", e)

            # Try re-detect chat_id
            CHAT_ID = await get_chat_id()
            if not CHAT_ID:
                return False

        except (TimedOut, NetworkError, TelegramError) as e:
            print(f"⚠️ Telegram error (attempt {attempt+1}):", e)
            await asyncio.sleep(2)

    print("❌ Failed to send message")
    return False

# --- BOT SETTINGS ---
TRADE_MODE = "auto"
TRADE_AMOUNT = 1
VOLATILITY_THRESHOLD = 0.0005
MIN_CONFIDENCE = 0.90

# ✅ ADD THIS RIGHT BELOW
semaphore = asyncio.Semaphore(10)  # limit to 10 parallel requests


# ==========================
# SYMBOL MAP (POCKET → DERIV)
# ==========================

SYMBOLS = {
    # ==========================
    # FOREX (Major & Minor)
    # ==========================
    "EURUSD_otc": "frxEURUSD",
    "GBPUSD_otc": "frxGBPUSD",
    "USDJPY_otc": "frxUSDJPY",
    "AUDUSD_otc": "frxAUDUSD",
    "USDCAD_otc": "frxUSDCAD",
    "USDCHF_otc": "frxUSDCHF",
    "NZDUSD_otc": "frxNZDUSD",

    "EURGBP_otc": "frxEURGBP",
    "EURJPY_otc": "frxEURJPY",
    "GBPJPY_otc": "frxGBPJPY",
    "EURCHF_otc": "frxEURCHF",
    "EURAUD_otc": "frxEURAUD",
    "EURNZD_otc": "frxEURNZD",
    "EURCAD_otc": "frxEURCAD",

    "GBPAUD_otc": "frxGBPAUD",
    "GBPCAD_otc": "frxGBPCAD",
    "GBPCHF_otc": "frxGBPCHF",
    "GBPNZD_otc": "frxGBPNZD",

    "AUDJPY_otc": "frxAUDJPY",
    "AUDCAD_otc": "frxAUDCAD",
    "AUDCHF_otc": "frxAUDCHF",
    "AUDNZD_otc": "frxAUDNZD",

    "CADJPY_otc": "frxCADJPY",
    "CADCHF_otc": "frxCADCHF",
    "CHFJPY_otc": "frxCHFJPY",
    "NZDJPY_otc": "frxNZDJPY",

    # ==========================
    # EXOTIC FOREX
    # ==========================
    "USDTRY_otc": "frxUSDTRY",
    "USDZAR_otc": "frxUSDZAR",
    "USDMXN_otc": "frxUSDMXN",
    "USDSEK_otc": "frxUSDSEK",
    "USDNOK_otc": "frxUSDNOK",

    "EURTRY_otc": "frxEURTRY",
    "EURZAR_otc": "frxEURZAR",
    "EURMXN_otc": "frxEURMXN",

    "GBPTRY_otc": "frxGBPTRY",
    "GBPZAR_otc": "frxGBPZAR",
    "GBPMXN_otc": "frxGBPMXN",

    # ==========================
    # CRYPTO
    # ==========================
    "BTCUSDT": "cryBTCUSD",
    "ETHUSDT": "cryETHUSD",
    "BNBUSDT": "cryBNBUSD",
    "XRPUSDT": "cryXRPUSD",
    "LTCUSDT": "cryLTCUSD",
    "ADAUSDT": "cryADAUSD",
    "SOLUSDT": "crySOLUSD",
    "DOTUSDT": "cryDOTUSD",
    "DOGEUSDT": "cryDOGEUSD",
    "MATICUSDT": "cryMATICUSD",
    "TRXUSDT": "cryTRXUSD",
    "AVAXUSDT": "cryAVAXUSD",

    # OTC-style crypto aliases
    "BTCUSD_otc": "cryBTCUSD",
    "ETHUSD_otc": "cryETHUSD",
    "LTCUSD_otc": "cryLTCUSD",
    "XRPUSD_otc": "cryXRPUSD",
    "BNBUSD_otc": "cryBNBUSD",

    # ==========================
    # COMMODITIES
    # ==========================
    "XAUUSD_otc": "frxXAUUSD",
    "XAGUSD_otc": "frxXAGUSD",
    "WTI_otc": "frxUSOIL",
    "BRENT_otc": "frxUKOIL",
}

# ---------------- PERFORMANCE TRACKER ----------------
class PerformanceTracker:
    def __init__(self):
        self.total_trades = 0
        self.wins = 0
        self.losses = 0

    def record_trade(self, result):
        self.total_trades += 1

        if result == "win":
            self.wins += 1
        else:
            self.losses += 1

    def win_rate(self):
        if self.total_trades == 0:
            return 0
        return (self.wins / self.total_trades) * 100

    def summary(self):
        return (
            f"📊 PERFORMANCE\n"
            f"Trades: {self.total_trades}\n"
            f"Wins: {self.wins}\n"
            f"Losses: {self.losses}\n"
            f"Win Rate: {self.win_rate():.2f}%"
        )

# ---------------- AI CLASS ----------------
class NeuralIntelligence:
    def __init__(self):
        self.model = GradientBoostingClassifier(n_estimators=100)
    
    def calculate_volatility(self, df):
        sma = df['close'].rolling(window=20).mean()
        std = df['close'].rolling(window=20).std()
        upper_band = sma + (std * 2)
        lower_band = sma - (std * 2)
        bb_width = (upper_band - lower_band) / sma
        return bb_width.iloc[-1]
    
    def analyze(self, candles):
        df = pd.DataFrame(candles)
        if df.empty or len(df) < 50: 
            return 0, 0, "WAIT"
        
        volatility = self.calculate_volatility(df)
        
        df['returns'] = df['close'].pct_change()
        df['target'] = (df['close'].shift(-1) > df['close']).astype(int)
        df = df.dropna()
        
        X = df[['returns']]
        y = df['target']
        self.model.fit(X[:-1], y[:-1])
        
        prob = self.model.predict_proba(X[-1:])[0]
        confidence = max(prob)
        direction = "BUY" if prob[1] > prob[0] else "SELL"
        
        return confidence, volatility, direction
    
# ---------------- TRADE TRACKER ----------------
class TradeTracker:
    def __init__(self):
        self.wins = 0
        self.losses = 0
    
    def record_trade(self, result):
        if result == "win":
            self.wins += 1
        elif result == "loss":
            self.losses += 1
    
    def summary(self):
        total = self.wins + self.losses
        if total == 0:
            return "No trades yet."
        win_rate = self.wins / total * 100
        return f"Trades: {total}, Wins: {self.wins}, Losses: {self.losses}, Win Rate: {win_rate:.2f}%"

# ---------------- SIGNAL GENERATOR ----------------
async def connect_with_retry(max_retries=5):
    delay = 5  # initial delay

# ✅ SET SESSION FIRST
    os.environ["POCKET_OPTION_SSID"] = SSID

    for attempt in range(max_retries):
        try:
            print(f"🔄 Attempting connection... ({attempt+1}/{max_retries})")

            await api.connect(URL)
            print("✅ Connected to Pocket Option")

            await send_telegram_message("✅ Connected to Pocket Option")

            return True

        except Exception as e:
            print(f"❌ Connection attempt {attempt+1} failed:", e)

            await send_telegram_message(
                f"⚠️ Connection attempt {attempt+1} failed:\n{e}"
            )

 # ✅ CLOSE SESSION (fix warning)
            try:
                await api.disconnect()
            except:
                pass

            await asyncio.sleep(delay)
            delay *= 2  # exponential backoff

    return False

async def get_signals():
    ai = NeuralIntelligence()

    async def analyze_symbol(ai, symbol):
        async with semaphore:  # ✅ LIMIT CONCURRENCY
            try:
                candles = await asyncio.to_thread(api.get_candles, symbol, 60, 100)

                if not candles:
                    return None

                conf, vol, side = ai.analyze(candles)

                if conf >= MIN_CONFIDENCE and vol > VOLATILITY_THRESHOLD:
                    return {
                        "symbol": symbol,
                        "direction": side,
                        "confidence": conf,
                        "volatility": vol,
                        "price": candles[-1]['close']
                    }

            except Exception as e:
                print(f"⚠️ Error analyzing {symbol}:", e)

            return None

    tasks = [analyze_symbol(ai, symbol) for symbol in SYMBOLS.keys()]

    results = await asyncio.gather(*tasks)

    signals = [r for r in results if r]

    return sorted(signals, key=lambda x: x['confidence'], reverse=True)

# ---------------- MAIN BOT LOOP ----------------
async def run_bot():
    tracker = TradeTracker()
    SSID = os.getenv("POCKET_OPTION_SSID")

    if not SSID:
        raise ValueError("❌ POCKET_OPTION_SSID missing in .env")

    os.environ["POCKET_OPTION_SSID"] = SSID

    connected = await connect_with_retry()

    await send_telegram_message("🤖 Bot started successfully!")

    if not connected:
        return

    while True:
        try:
            all_signals = await get_signals()

            if all_signals:
                best_pair = all_signals[0]
                risk_score = 1.0 - best_pair['confidence']

                if risk_score < 0.5:
                    now = datetime.now()
                    cooldown = 60 - now.second

                    # Prepare the message first
                async def notify_top_signal(best_pair, cooldown):
                    msg = (
                        f"🚀 **TOP SIGNAL: {best_pair['symbol']}**\n"
                        f"📈 Confidence: `{best_pair['confidence']*100:.1f}%`\n"
                        f"🌊 Volatility (BBW): `{best_pair['volatility']:.6f}`\n"
                        f"⏳ Entry in: `{cooldown}s`"
                    )

                    # Then send it with await
                    await send_telegram_message(msg)

                    if TRADE_MODE == "auto":
                        try:
                            result=await asyncio.to_thread(
                                api.buy,
                                TRADE_AMOUNT,
                                best_pair['symbol'],
                                best_pair['direction'].lower(),
                                60
                            )

                            # ⚠️ Adjust based on API response
                            if result and "win" in str(result).lower():
                                tracker.record_trade("win")
                            else:
                                tracker.record_trade("loss")
                        except Exception as e:
                            print(f"⚠️ Trade execution error: {e}")
                            tracker.record_trade("loss")
                      
                        # 📊 Send performance update
                        await send_telegram_message(tracker.summary())

                    # Save to Supabase
                    db.table("signals").insert({
                        "symbol": best_pair['symbol'],
                        "direction": best_pair['direction'],
                        "confidence": best_pair['confidence'],
                        "price": best_pair['price'],
                        "result": "win" if "win" in str(result).lower() else "loss"
                    }).execute()

            # Wait before next cycle
            await asyncio.sleep(180)

        except Exception as e:
            print("⚠️ Runtime error:", e)

            await tg_bot.send_message(
                chat_id=CHAT_ID,
                text=f"⚠️ Bot error:\n{e}\n🔄 Reconnecting..."
            )

            # 🔥 Force disconnect (safe)
            try:
                await api.disconnect()
            except:
                pass

            # 🔄 Attempt reconnect
            reconnected = await connect_with_retry()

            if not reconnected:
                print("❌ Failed to reconnect, retrying in 30s...")
                await asyncio.sleep(30)

# ---------------- RUN ----------------
if __name__ == "__main__":
    asyncio.run(run_bot())