# ==================================================
# TRADING SYSTEM - OPTIMIZED WEBSOCKET VERSION
# Context Gate + Risk Manager (Multi Tab)
# Semua datetime = naive WIB (UTC+7)
# ==================================================

import streamlit as st
import pandas as pd
import numpy as np
import requests
import os
import re
import time
import json
import threading
from datetime import datetime, timedelta
from streamlit_autorefresh import st_autorefresh
import concurrent.futures
import websocket
import queue
import logging

# ==================================================
# FILE PATHS
# ==================================================

BASE_DIR = "."
CONTEXT_JOURNAL_FILE = os.path.join(BASE_DIR, "context_gate_journal.csv")
TRADE_JOURNAL_FILE = os.path.join(BASE_DIR, "trade_journal.csv")

# ==================================================
# TIME CONTRACT — NAIVE WIB ONLY
# ==================================================

def now_wib():
    return datetime.utcnow() + timedelta(hours=7)

def format_wib(dt: datetime):
    return dt.strftime("%Y-%m-%d %H:%M")

# ==================================================
# CONTEXT GATE — JOURNAL SCHEMA (LOCKED)
# ==================================================

CONTEXT_COLUMNS = [
    "datetime_wib",
    "exchange",
    "pair",
    "inst_id",
    "session",
    "rv_label",
    "rvol_label",
    "oi_label",
    "behavior",
    "verdict",
    "decision",
    "note"
]

# ==================================================
# RISK MANAGER — TRADE JOURNAL SCHEMA (LOCKED)
# ==================================================

TRADE_COLUMNS = [
    "trade_id",
    "pair",
    "direction",
    "entry",
    "sl",
    "risk_percent",
    "risk_usd",
    "position_size",
    "margin",
    "status",
    "entry_time_wib",
    "exit_time_wib",
    "exit_reason",
    "result_r",
    "time_eval_min",
    "time_eval_done"
]

# ==================================================
# INIT CSV FILES (ONE TIME, SAFE)
# ==================================================

def init_csv(path, columns):
    if not os.path.exists(path):
        pd.DataFrame(columns=columns).to_csv(path, index=False)

init_csv(CONTEXT_JOURNAL_FILE, CONTEXT_COLUMNS)
init_csv(TRADE_JOURNAL_FILE, TRADE_COLUMNS)

# ==================================================
# SINGLE SOURCE OF TRUTH — LOAD & GUARD TRADE JOURNAL
# ==================================================

def load_trade_df():
    try:
        df = pd.read_csv(TRADE_JOURNAL_FILE)
    except Exception:
        df = pd.DataFrame(columns=TRADE_COLUMNS)

    for col in TRADE_COLUMNS:
        if col not in df.columns:
            df[col] = ""

    df = df[TRADE_COLUMNS]
    df.to_csv(TRADE_JOURNAL_FILE, index=False)
    return df

df_trade = load_trade_df()
st.session_state.trade_rows = df_trade.to_dict("records")

# ==================================================
# INIT CONTEXT JOURNAL STATE (WAJIB)
# ==================================================
if "context_rows" not in st.session_state:
    try:
        df_context = pd.read_csv(CONTEXT_JOURNAL_FILE)
        st.session_state.context_rows = df_context.to_dict("records")
    except Exception:
        st.session_state.context_rows = []


# ==================================================
# UTILITIES — SAFE SAVE
# ==================================================

def save_trades():
    pd.DataFrame(st.session_state.trade_rows, columns=TRADE_COLUMNS).to_csv(
        TRADE_JOURNAL_FILE, index=False
    )

def save_context():
    pd.DataFrame(st.session_state.context_rows).to_csv(
        CONTEXT_JOURNAL_FILE, index=False
    )

# ==================================================
# WEBSOCKET MANAGER - BARU (UNTUK DATA REAL-TIME)
# ==================================================

class WebSocketManager:
    """Manager untuk koneksi WebSocket ke berbagai exchange"""
    
    _instance = None
    _lock = threading.Lock()
    
    def __new__(cls):
        with cls._lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance._initialize()
            return cls._instance
    
    def _initialize(self):
        self.ws_connections = {}
        self.data_queues = {}
        self.subscriptions = {}
        self.running = True
        
    def get_websocket_url(self, exchange, base_asset):
        """Dapatkan URL WebSocket berdasarkan exchange"""
        if exchange == "OKX":
            return "wss://ws.okx.com:8443/ws/v5/public"
        elif exchange == "Binance":
            return f"wss://fstream.binance.com/ws/{base_asset.lower()}usdt@ticker"
        elif exchange == "Bybit":
            return "wss://stream.bybit.com/v5/public/linear"
        return None
    
    def start_connection(self, exchange, base_asset):
        """Mulai koneksi WebSocket (non-blocking)"""
        if exchange in self.ws_connections:
            return True
            
        ws_url = self.get_websocket_url(exchange, base_asset)
        if not ws_url:
            return False
            
        try:
            ws = websocket.WebSocketApp(
                ws_url,
                on_message=self._on_message,
                on_error=self._on_error,
                on_close=self._on_close
            )
            
            self.data_queues[exchange] = queue.Queue()
            self.subscriptions[exchange] = {"ticker": None, "candles": None}
            
            # Start WebSocket di thread terpisah
            thread = threading.Thread(target=ws.run_forever)
            thread.daemon = True
            thread.start()
            
            self.ws_connections[exchange] = ws
            time.sleep(1)  # Beri waktu koneksi terbentuk
            
            # Subscribe ke channel
            self._subscribe(exchange, base_asset)
            
            return True
        except Exception as e:
            st.error(f"Gagal koneksi ke {exchange}: {str(e)}")
            return False
    
    def _subscribe(self, exchange, base_asset):
        """Subscribe ke channel yang diperlukan"""
        if exchange == "OKX":
            subscribe_msg = {
                "op": "subscribe",
                "args": [
                    {"channel": "tickers", "instId": f"{base_asset}-USDT-SWAP"},
                    {"channel": "candle15m", "instId": f"{base_asset}-USDT-SWAP"}
                ]
            }
            self.ws_connections[exchange].send(json.dumps(subscribe_msg))
            
        elif exchange == "Binance":
            # Binance auto-subscribe via URL
            pass
            
        elif exchange == "Bybit":
            subscribe_msg = {
                "op": "subscribe",
                "args": [
                    f"tickers.{base_asset}USDT",
                    f"kline.15.{base_asset}USDT"
                ]
            }
            self.ws_connections[exchange].send(json.dumps(subscribe_msg))
    
    def _on_message(self, ws, message):
        """Handle incoming WebSocket messages"""
        try:
            data = json.loads(message)
            
            # Identifikasi exchange dari data
            exchange = self._identify_exchange(data)
            if exchange and exchange in self.data_queues:
                self.data_queues[exchange].put(data)
                
        except Exception as e:
            print(f"Error processing message: {e}")
    
    def _identify_exchange(self, data):
        """Identifikasi exchange dari struktur data"""
        if "arg" in data and "channel" in data["arg"]:
            return "OKX"
        elif "e" in data and data["e"] == "24hrTicker":
            return "Binance"
        elif "topic" in data:
            return "Bybit"
        return None
    
    def _on_error(self, ws, error):
        print(f"WebSocket Error: {error}")
    
    def _on_close(self, ws, close_status_code, close_msg):
        print("WebSocket closed")
    
    def get_latest_data(self, exchange, timeout=2):
        """Ambil data terbaru dari queue dengan timeout"""
        if exchange not in self.data_queues:
            return None
            
        try:
            return self.data_queues[exchange].get(timeout=timeout)
        except queue.Empty:
            return None
    
    def stop_all(self):
        """Hentikan semua koneksi WebSocket"""
        self.running = False
        for exchange, ws in self.ws_connections.items():
            try:
                ws.close()
            except:
                pass
        self.ws_connections.clear()
        self.data_queues.clear()

# ==================================================
# OPTIMIZED EXCHANGE ADAPTERS DENGAN WEBSOCKET
# ==================================================

class OptimizedExchangeAdapter:
    """Base adapter dengan WebSocket support"""
    
    def __init__(self, base_asset: str):
        self.base_asset = base_asset
        self.ws_manager = WebSocketManager()
        self.last_data = {}
        self.last_fetch_time = 0
        self.cache_duration = 5  # Cache 5 detik untuk REST fallback
    
    def get_data_via_websocket(self, exchange_name):
        """Coba ambil data via WebSocket terlebih dahulu"""
        try:
            # Start WebSocket connection
            if self.ws_manager.start_connection(exchange_name, self.base_asset):
                data = self.ws_manager.get_latest_data(exchange_name, timeout=1)
                if data:
                    self.last_data[exchange_name] = {
                        "data": data,
                        "timestamp": time.time()
                    }
                    return True, data
        except Exception as e:
            print(f"WebSocket error for {exchange_name}: {e}")
        
        return False, None
    
    def get_data_via_rest_fallback(self, exchange_name):
        """Fallback ke REST API jika WebSocket gagal"""
        pass

class OKXOptimizedAdapter(OptimizedExchangeAdapter):
    def __init__(self, base_asset: str):
        super().__init__(base_asset)
        self.name = "OKX"
        self.rest_base_url = "https://www.okx.com"
        self.pair_symbol = f"{base_asset}-USDT-SWAP"
        
    @st.cache_data(ttl=30)
    def get_candles_rest(_self, pair_symbol, limit=48):
        """REST fallback untuk candles"""
        try:
            r = requests.get(
                f"{_self.rest_base_url}/api/v5/market/candles",
                params={"instId": pair_symbol, "bar": "15m", "limit": limit},
                timeout=3
            ).json()
            return r.get("data", [])
        except Exception:
            return []
    
    @st.cache_data(ttl=15)
    def get_ticker_rest(_self, pair_symbol):
        """REST fallback untuk ticker"""
        try:
            r = requests.get(
                f"{_self.rest_base_url}/api/v5/market/ticker",
                params={"instId": pair_symbol},
                timeout=3
            ).json()
            return r.get("data", [None])[0]
        except Exception:
            return None
    
    def get_candles(self, limit=48):
        """Prioritaskan WebSocket, fallback ke REST"""
        ws_success, ws_data = self.get_data_via_websocket(self.name)
        if ws_success and ws_data and "data" in ws_data:
            candle_data = self._process_ws_candle_data(ws_data)
            if candle_data:
                return candle_data
        return self.get_candles_rest(self.pair_symbol, limit)
    
    def get_ticker(self):
        """Prioritaskan WebSocket, fallback ke REST"""
        ws_success, ws_data = self.get_data_via_websocket(self.name)
        if ws_success and ws_data:
            ticker_data = self._process_ws_ticker_data(ws_data)
            if ticker_data:
                return ticker_data
        return self.get_ticker_rest(self.pair_symbol)
    
    def _process_ws_candle_data(self, ws_data):
        if "arg" in ws_data and ws_data["arg"]["channel"] == "candle15m":
            candle = ws_data.get("data", [])
            if candle:
                return [candle[0]]
        return None
    
    def _process_ws_ticker_data(self, ws_data):
        if "arg" in ws_data and ws_data["arg"]["channel"] == "tickers":
            ticker = ws_data.get("data", [])
            if ticker:
                return {
                    "volCcy24h": ticker[0].get("volCcy24h", "0"),
                    "last": ticker[0].get("last", "0"),
                    "high24h": ticker[0].get("high24h", "0"),
                    "low24h": ticker[0].get("low24h", "0")
                }
        return None
    
    @st.cache_data(ttl=300)
    def get_oi_history(_self, limit=6):
        """Open Interest via REST"""
        try:
            r = requests.get(
                f"{_self.rest_base_url}/api/v5/public/open-interest-history",
                params={"instId": _self.pair_symbol, "period": "15m", "limit": limit},
                timeout=5
            ).json()
            return r.get("data", [])
        except Exception:
            return []
    
    def get_instrument_info(self):
        return f"OKX Futures: {self.pair_symbol}"

class BinanceOptimizedAdapter(OptimizedExchangeAdapter):
    def __init__(self, base_asset: str):
        super().__init__(base_asset)
        self.name = "Binance"
        self.rest_base_url = "https://fapi.binance.com"
        self.pair_symbol = f"{base_asset}USDT"
        self.oi_available = False  # Flag bahwa OI tidak tersedia
    
    @st.cache_data(ttl=30)
    def get_candles_rest(_self, pair_symbol, limit=48):
        """REST fallback untuk candles"""
        try:
            r = requests.get(
                f"{_self.rest_base_url}/fapi/v1/klines",
                params={"symbol": pair_symbol, "interval": "15m", "limit": limit},
                timeout=3
            ).json()
            
            # Konversi format Binance ke format OKX-like
            converted = []
            for candle in r:
                if len(candle) >= 6:
                    vol_quote = float(candle[7]) if len(candle) > 7 else float(candle[5]) * float(candle[4])
                    converted.append([
                        str(candle[0]),
                        candle[1], candle[2], candle[3], candle[4],
                        candle[5], "", str(vol_quote), "1"
                    ])
            return converted
        except Exception:
            return []
    
    @st.cache_data(ttl=15)
    def get_ticker_rest(_self, pair_symbol):
        """REST fallback untuk ticker"""
        try:
            r = requests.get(
                f"{_self.rest_base_url}/fapi/v1/ticker/24hr",
                params={"symbol": pair_symbol},
                timeout=3
            ).json()
            
            if "volume" in r:
                return {
                    "volCcy24h": str(float(r["quoteVolume"])),
                    "last": r["lastPrice"],
                    "high24h": r["highPrice"],
                    "low24h": r["lowPrice"]
                }
            return None
        except Exception:
            return None
    
    def get_candles(self, limit=48):
        """Binance via REST (WebSocket kurang stabil)"""
        return self.get_candles_rest(self.pair_symbol, limit)
    
    def get_ticker(self):
        """Binance via REST"""
        return self.get_ticker_rest(self.pair_symbol)
    
    @st.cache_data(ttl=300)
    def get_oi_history(_self, limit=6):
        """
        Binance tidak menyediakan OI history.
        Return list kosong untuk menandakan data tidak tersedia.
        """
        return []
    
    def get_instrument_info(self):
        return f"Binance Futures: {self.pair_symbol} (No OI History)"

class BybitOptimizedAdapter(OptimizedExchangeAdapter):
    def __init__(self, base_asset: str):
        super().__init__(base_asset)
        self.name = "Bybit"
        self.rest_base_url = "https://api.bybit.com"
        self.pair_symbol = f"{base_asset}USDT"
    
    @st.cache_data(ttl=30)
    def get_candles_rest(_self, pair_symbol, limit=48):
        """REST fallback untuk candles"""
        try:
            r = requests.get(
                f"{_self.rest_base_url}/v5/market/kline",
                params={
                    "category": "linear",
                    "symbol": pair_symbol,
                    "interval": "15",
                    "limit": limit
                },
                timeout=3
            ).json()
            
            if r.get("retCode") == 0:
                converted = []
                for candle in r["result"]["list"]:
                    converted.append([
                        candle[0], candle[1], candle[2], candle[3], candle[4],
                        candle[5], "", candle[6], "1"
                    ])
                return converted
            return []
        except Exception:
            return []
    
    @st.cache_data(ttl=15)
    def get_ticker_rest(_self, pair_symbol):
        """REST fallback untuk ticker"""
        try:
            r = requests.get(
                f"{_self.rest_base_url}/v5/market/tickers",
                params={"category": "linear", "symbol": pair_symbol},
                timeout=3
            ).json()
            
            if r.get("retCode") == 0 and len(r["result"]["list"]) > 0:
                ticker = r["result"]["list"][0]
                return {
                    "volCcy24h": ticker["turnover24h"],
                    "last": ticker["lastPrice"],
                    "high24h": ticker["highPrice24h"],
                    "low24h": ticker["lowPrice24h"]
                }
            return None
        except Exception:
            return None
    
    def get_candles(self, limit=48):
        """Bybit via REST"""
        return self.get_candles_rest(self.pair_symbol, limit)
    
    def get_ticker(self):
        """Bybit via REST"""
        return self.get_ticker_rest(self.pair_symbol)
    
    @st.cache_data(ttl=300)
    def get_oi_history(_self, limit=6):
        """Bybit OI history"""
        try:
            r = requests.get(
                f"{_self.rest_base_url}/v5/market/open-interest",
                params={
                    "category": "linear",
                    "symbol": _self.pair_symbol,
                    "interval": "15min",
                    "limit": limit
                },
                timeout=5
            ).json()
            
            if r.get("retCode") == 0:
                return [{"oi": str(item["openInterest"]), "ts": item["timestamp"]} 
                       for item in r["result"]["list"]]
            return []
        except Exception:
            return []
    
    def get_instrument_info(self):
        return f"Bybit Linear: {self.pair_symbol}"

# ==================================================
# PARALLEL EXCHANGE MANAGER - BARU
# ==================================================

class ParallelExchangeManager:
    """Exchange manager dengan parallel checking"""
    
    def __init__(self, base_asset: str):
        self.base_asset = base_asset
        self.adapters = {}
        self._init_adapters()
        self.available_exchanges = {}
        self.last_check = 0
        self.check_interval = 60
    
    def _init_adapters(self):
        """Initialize adapters"""
        self.adapters = {
            "OKX": OKXOptimizedAdapter(self.base_asset),
            "Binance": BinanceOptimizedAdapter(self.base_asset),
            "Bybit": BybitOptimizedAdapter(self.base_asset)
        }
    
    def check_exchange_parallel(self, exchange_name):
        """Check satu exchange (untuk parallel execution)"""
        adapter = self.adapters[exchange_name]
        try:
            # Coba WebSocket terlebih dahulu (khusus OKX)
            if exchange_name == "OKX":
                ws_success, _ = adapter.get_data_via_websocket(exchange_name)
                if ws_success:
                    return exchange_name, {"status": "AVAILABLE", "adapter": adapter}
            
            # Fallback: coba REST API cepat
            ticker = adapter.get_ticker()
            if ticker:
                return exchange_name, {"status": "AVAILABLE", "adapter": adapter}
            
            return exchange_name, {"status": "NO_DATA", "adapter": adapter}
            
        except Exception as e:
            return exchange_name, {"status": "ERROR", "error": str(e), "adapter": adapter}
    
    def detect_available_exchanges_parallel(self):
        """Deteksi exchange dengan parallel processing"""
        current_time = time.time()
        if current_time - self.last_check < self.check_interval and self.available_exchanges:
            return self.available_exchanges
        
        self.available_exchanges = {}
        
        # Gunakan ThreadPoolExecutor untuk parallel checking
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as executor:
            future_to_exchange = {
                executor.submit(self.check_exchange_parallel, exchange): exchange 
                for exchange in self.adapters.keys()
            }
            
            for future in concurrent.futures.as_completed(future_to_exchange):
                exchange_name, result = future.result()
                self.available_exchanges[exchange_name] = result
        
        self.last_check = current_time
        return self.available_exchanges
    
    def get_best_exchange_fast(self):
        """Dapatkan exchange terbaik dengan cepat"""
        available = self.detect_available_exchanges_parallel()
        
        # Priority order
        priority_order = ["OKX", "Binance", "Bybit"]
        
        for exchange in priority_order:
            if exchange in available and available[exchange]["status"] == "AVAILABLE":
                return exchange, available[exchange]["adapter"]
        
        for exchange, info in available.items():
            if info["status"] == "AVAILABLE":
                return exchange, info["adapter"]
        
        return None, None
    
    def get_data_fast(self, preferred_exchange=None):
        """Ambil data dengan cepat dari exchange yang tersedia"""
        if preferred_exchange and preferred_exchange in self.adapters:
            adapter = self.adapters[preferred_exchange]
            try:
                ticker = adapter.get_ticker()
                if ticker:
                    return preferred_exchange, adapter, ticker
            except:
                pass
        
        exchange_name, adapter = self.get_best_exchange_fast()
        if exchange_name and adapter:
            try:
                ticker = adapter.get_ticker()
                if ticker:
                    return exchange_name, adapter, ticker
            except:
                pass
        
        return None, None, None

# ==================================================
# PAGE CONFIG
# ==================================================

st.set_page_config(
    page_title="Futures Trading System",
    page_icon="📊",
    layout="centered"
)

# ==================================================
# TAB LAYOUT
# ==================================================

tab_context, tab_quick, tab_monitor = st.tabs([
    "🧭 Context Gate",
    "📱 Quick Trade",
    "🧠 Trade Monitor"
])

# ==================================================
# TRADE MONITOR — TIDAK BERUBAH
# ==================================================

with tab_monitor:
    st.title("🧠 Trade Monitor")
    st.caption("Multi trade aktif • Time status • Time stop • Close manual • Update R")

    st_autorefresh(interval=30 * 1000, key="trade_monitor_refresh")

    df_trade = pd.DataFrame(st.session_state.trade_rows, columns=TRADE_COLUMNS)

    if df_trade.empty:
        st.info("Belum ada trade.")

    df_trade["entry_time_wib"] = pd.to_datetime(
        df_trade["entry_time_wib"],
        format="%Y-%m-%d %H:%M",
        errors="coerce"
    )

    st.subheader("📋 Trade Journal")

    display_cols = [
        "trade_id",
        "pair",
        "direction",
        "status",
        "margin",
        "risk_usd",
        "entry_time_wib",
        "exit_reason",
        "result_r"
    ]

    st.dataframe(
        df_trade[display_cols],
        use_container_width=True
    )

    st.divider()
    st.subheader("🔴 Trade Aktif")

    active = df_trade[df_trade["status"] == "OPEN"]

    if active.empty:
        st.success("Tidak ada trade OPEN.")
    else:
        for idx, row in active.iterrows():
            elapsed_min = int(
                (now_wib() - row["entry_time_wib"]).total_seconds() / 60
            )

            time_eval_min = int(row["time_eval_min"])
            progress_ratio = elapsed_min / time_eval_min if time_eval_min > 0 else 0

            if row["time_eval_done"]:
                time_status = "🟢 EXTENDED"
                time_status_desc = "Trade dilanjutkan setelah evaluasi waktu."
            elif progress_ratio < 0.3:
                time_status = "🟢 LIVE"
                time_status_desc = "Ide masih layak diberi waktu."
            elif progress_ratio < 1.0:
                time_status = "🟡 STALL"
                time_status_desc = "Trade harus menunjukkan progres yang jelas."
            else:
                time_status = "🔴 TIME CHECK"
                time_status_desc = "Evaluasi ide secara objektif. Exit sah."

            with st.container():
                st.markdown(f"### {row['pair']} — {row['direction']}")
                st.markdown(f"""
- **Status Waktu** : {time_status}  
- **Catatan** : {time_status_desc}  
- **Margin** : ${row['margin']:,.2f}  
- **1R** : ${row['risk_usd']:,.2f}  
- **Trade berjalan** : {elapsed_min} menit  
- **Batas evaluasi** : {time_eval_min} menit
""")

                if (
                    not row["time_eval_done"]
                    and elapsed_min >= time_eval_min
                ):
                    st.warning("⏳ TIME CHECK — keputusan sadar diperlukan.")

                    col1, col2 = st.columns(2)

                    with col1:
                        if st.button(
                            f"✅ Lanjutkan Trade — {row['trade_id']}",
                            key=f"continue_{row['trade_id']}"
                        ):
                            st.session_state.trade_rows[idx]["time_eval_done"] = True
                            save_trades()
                            st.success("Trade dilanjutkan secara sadar.")
                            st.rerun()

                    with col2:
                        if st.button(
                            f"⛔ TIME STOP — {row['trade_id']}",
                            key=f"timestop_{row['trade_id']}"
                        ):
                            st.session_state.trade_rows[idx]["status"] = "CLOSED"
                            st.session_state.trade_rows[idx]["exit_reason"] = "TIME_STOP"
                            st.session_state.trade_rows[idx]["result_r"] = 0.0
                            st.session_state.trade_rows[idx]["exit_time_wib"] = format_wib(
                                now_wib()
                            )
                            save_trades()
                            st.error("Trade ditutup karena TIME STOP.")
                            st.rerun()

                if st.button(
                    f"🛑 Close Trade Manual — {row['trade_id']}",
                    key=f"manual_{row['trade_id']}"
                ):
                    st.session_state.trade_rows[idx]["status"] = "CLOSED"
                    st.session_state.trade_rows[idx]["exit_reason"] = "MANUAL_CLOSE"
                    st.session_state.trade_rows[idx]["exit_time_wib"] = format_wib(
                        now_wib()
                    )
                    save_trades()
                    st.warning("Trade ditutup manual.")
                    st.rerun()

                st.divider()

    st.divider()
    st.subheader("✏️ Update Result R")

    closed = df_trade[df_trade["status"] == "CLOSED"]

    if closed.empty:
        st.info("Belum ada trade CLOSED untuk diisi Result R.")
    else:
        closed = closed.copy()
        closed["label"] = (
            closed["trade_id"] + " | " +
            closed["pair"] + " | " +
            closed["exit_reason"].fillna("")
        )

        selected_label = st.selectbox(
            "Pilih Trade (CLOSED)",
            closed["label"].tolist()
        )

        selected_trade_id = selected_label.split(" | ")[0]

        r_options = [-1.0, -0.5, 0.0, 0.5, 1.0, 1.5, 2.0]
        r_val = st.selectbox("Result R", r_options)

        if st.button("💾 Simpan Result R"):
            idx = df_trade[df_trade["trade_id"] == selected_trade_id].index[0]
            st.session_state.trade_rows[idx]["result_r"] = r_val
            save_trades()
            st.success("Result R tersimpan.")
            st.rerun()

    st.divider()
    st.download_button(
        "⬇️ Download trade_journal.csv",
        pd.DataFrame(
            st.session_state.trade_rows,
            columns=TRADE_COLUMNS
        ).to_csv(index=False),
        "trade_journal.csv",
        "text/csv"
    )


# ==================================================
# CONTEXT GATE — VERSI OPTIMIZED DENGAN WEBSOCKET
# ==================================================

with tab_context:
    st.title("🧭 Context Gate — Optimized WebSocket")
    st.caption("WebSocket • Parallel Processing • Fast Fallback")
    
    # ------------------------------
    # LABEL TRANSLATION (DENGAN LABEL BARU)
    # ------------------------------
    LABEL_ID = {
        "ABOVE_USUAL": "Volume di atas kebiasaan",
        "NORMAL": "Volume normal",
        "BELOW_USUAL": "Volume di bawah kebiasaan",

        "EXPANDING": "Range melebar",
        "COMPRESSED": "Range menyempit",
        "RANGE_NORMAL": "Range normal",

        "OI_BUILDING": "Posisi futures sedang dibangun",
        "OI_UNWINDING": "Posisi futures sedang ditutup",
        "OI_INERT": "Minat futures stagnan",
        "OI_UNAVAILABLE": "Data Open Interest tidak tersedia",

        "ACCUMULATION_LIKE": "Indikasi akumulasi",
        "HEALTHY_PARTICIPATION": "Partisipasi sehat",
        "EXIT_LIKE": "Indikasi distribusi / exit",
        "LOW_ENGAGEMENT": "Partisipasi rendah",
        "MIXED": "Perilaku campuran",
        "ACCUMULATION_LIKE_NO_OI": "Indikasi akumulasi (tanpa konfirmasi OI)",
        "HEALTHY_PARTICIPATION_NO_OI": "Partisipasi sehat (tanpa konfirmasi OI)",
        "MIXED_NO_OI_CONFIRMATION": "Perilaku campuran (konfirmasi OI tidak tersedia)"
    }
    
    # ------------------------------
    # FAST INPUT & EXCHANGE SELECTION
    # ------------------------------
    base_asset = st.text_input(
        "Pair Futures (cukup simbol dasar, contoh: BTC, ETH, SOL)",
        value="BTC"
    ).upper().strip()

    if not re.match(r"^[A-Z]{2,10}$", base_asset):
        st.error("Format pair tidak valid.")
        st.stop()
    
    # Pilihan mode performa
    perf_mode = st.radio(
        "Mode Performa:",
        ["🚀 Ultra Fast (OKX Only)", "⚡ Fast (Auto Best)", "🔍 Detailed (All Exchanges)"],
        horizontal=True,
        index=0
    )
    
    # ------------------------------
    # PARALLEL EXCHANGE DETECTION
    # ------------------------------
    exchange_manager = ParallelExchangeManager(base_asset)
    
    if "Ultra Fast" in perf_mode:
        # Mode paling cepat: langsung coba OKX
        with st.spinner("🔄 Menghubungi OKX via WebSocket..."):
            adapter = OKXOptimizedAdapter(base_asset)
            # Coba WebSocket terlebih dahulu
            ws_success, _ = adapter.get_data_via_websocket("OKX")
            
            if ws_success:
                exchange_name = "OKX"
                st.success(f"✅ Terhubung ke OKX via WebSocket")
            else:
                # Fallback ke REST
                ticker = adapter.get_ticker_rest(adapter.pair_symbol)
                if ticker:
                    exchange_name = "OKX"
                    st.info(f"✅ Terhubung ke OKX via REST")
                else:
                    st.error("OKX tidak tersedia. Coba mode lain.")
                    st.stop()
    
    elif "Fast" in perf_mode:
        # Mode cepat: parallel check beberapa exchange
        with st.spinner("🔍 Mencari exchange tercepat..."):
            exchange_name, adapter = exchange_manager.get_best_exchange_fast()
            
            if not exchange_name:
                st.error("Tidak ada exchange yang tersedia.")
                st.stop()
                
            st.success(f"✅ Terhubung ke {exchange_name}")
    
    else:
        # Mode detailed: tampilkan semua exchange
        with st.spinner("Memindai semua exchange..."):
            available_exchanges = exchange_manager.detect_available_exchanges_parallel()
        
        st.subheader("🔍 Status Exchange")
        cols = st.columns(3)
        available_names = []
        
        for idx, (name, info) in enumerate(available_exchanges.items()):
            with cols[idx]:
                if info["status"] == "AVAILABLE":
                    st.success(f"✅ {name}")
                    available_names.append(name)
                elif info["status"] == "NO_DATA":
                    st.warning(f"⚠️ {name}")
                else:
                    st.error(f"❌ {name}")
        
        if not available_names:
            st.error("❌ Tidak ada exchange yang tersedia.")
            st.stop()
        
        exchange_options = available_names.copy()
        if len(available_names) > 1:
            exchange_options.insert(0, "Auto (Best)")
        
        selected_exchange = st.selectbox(
            "Pilih Exchange",
            exchange_options,
            index=0 if len(available_names) > 1 else 0
        )
        
        if selected_exchange == "Auto (Best)":
            exchange_name, adapter = exchange_manager.get_best_exchange_fast()
            st.info(f"🤖 Auto: {exchange_name}")
        else:
            exchange_name = selected_exchange
            adapter = exchange_manager.adapters[exchange_name]
    
    # Tampilkan warning untuk Binance
    if exchange_name == "Binance":
        st.warning("⚠️ **Catatan**: Binance tidak menyediakan data Open Interest history. Analisis berdasarkan Volume dan Volatilitas saja.")
    
    # ------------------------------
    # FAST DATA FETCHING
    # ------------------------------
    @st.cache_data(ttl=10, show_spinner=False)
    def fetch_market_data_fast(_adapter, _exchange_name, _base_asset):
        """Fetch data dengan caching singkat"""
        try:
            ticker = _adapter.get_ticker()
            candles = _adapter.get_candles(limit=48)
            oi_hist = _adapter.get_oi_history(limit=6)
            return candles, ticker, oi_hist
        except Exception as e:
            st.error(f"Error fetching data: {e}")
            return None, None, None
    
    with st.spinner(f"Mengambil data dari {exchange_name}..."):
        candles, ticker, oi_hist = fetch_market_data_fast(adapter, exchange_name, base_asset)
    
    if not candles or not ticker:
        st.error("❌ Gagal mengambil data market.")
        st.stop()
    
    st.caption(f"📊 Sumber: {adapter.get_instrument_info()}")
    
    # ------------------------------
    # DATA PROCESSING (DENGAN HANDLING OI_UNAVAILABLE)
    # ------------------------------
    df = pd.DataFrame(
        candles,
        columns=["ts","o","h","l","c","vol","volCcy","volQuote","confirm"]
    )
    df[["h","l","c","volQuote"]] = df[["h","l","c","volQuote"]].astype(float)
    df["range"] = df["h"] - df["l"]
    
    # Relative Volatility
    median_range = np.median(df["range"])
    avg_range = df["range"].mean()
    rvol_ratio = avg_range / median_range if median_range else 1.0

    if rvol_ratio > 1.2:
        rvol_label = "EXPANDING"
    elif rvol_ratio < 0.8:
        rvol_label = "COMPRESSED"
    else:
        rvol_label = "RANGE_NORMAL"
    
    # Relative Volume
    if ticker and "volCcy24h" in ticker:
        vol_24h = float(ticker["volCcy24h"])
    else:
        vol_24h = df["volQuote"].sum()
    
    median_vol = np.median(df["volQuote"]) * len(df) if len(df) > 0 else 1
    rv_ratio = vol_24h / median_vol if median_vol else 1.0

    if rv_ratio > 1.3:
        rv_label = "ABOVE_USUAL"
    elif rv_ratio < 0.8:
        rv_label = "BELOW_USUAL"
    else:
        rv_label = "NORMAL"
    
    # Open Interest Momentum (DENGAN HANDLING OI_UNAVAILABLE)
    if oi_hist and len(oi_hist) > 0:
        oi_df = pd.DataFrame(oi_hist)
        if "oi" in oi_df.columns:
            oi_df["oi"] = oi_df["oi"].astype(float)
            if len(oi_df) > 1:
                oi_delta = oi_df["oi"].iloc[0] - oi_df["oi"].iloc[-1]
            else:
                oi_delta = 0
            
            if oi_delta > 0:
                oi_label = "OI_BUILDING"
            elif oi_delta < 0:
                oi_label = "OI_UNWINDING"
            else:
                oi_label = "OI_INERT"
        else:
            oi_label = "OI_INERT"
    else:
        # KASUS BARU: OI data tidak tersedia
        oi_label = "OI_UNAVAILABLE"
    
    # Time Context
    now = now_wib()
    hour = now.hour

    if 7 <= hour < 14:
        session = "Asia"
    elif 14 <= hour < 19:
        session = "London"
    elif 19 <= hour < 23:
        session = "New York"
    else:
        session = "Off-hours"
    
    # Market Behavior (DENGAN HANDLING OI_UNAVAILABLE)
    if oi_label == "OI_UNAVAILABLE":
        # Tanpa data OI, kita hanya bisa analisis berdasarkan volume dan volatilitas
        if rv_label == "ABOVE_USUAL" and rvol_label == "COMPRESSED":
            behavior = "ACCUMULATION_LIKE_NO_OI"
        elif rv_label == "ABOVE_USUAL" and rvol_label == "EXPANDING":
            behavior = "HEALTHY_PARTICIPATION_NO_OI"
        elif rv_label == "BELOW_USUAL":
            behavior = "LOW_ENGAGEMENT"
        else:
            behavior = "MIXED_NO_OI_CONFIRMATION"
    elif rv_label == "ABOVE_USUAL" and rvol_label == "COMPRESSED" and oi_label == "OI_BUILDING":
        behavior = "ACCUMULATION_LIKE"
    elif rv_label == "ABOVE_USUAL" and rvol_label == "EXPANDING" and oi_label == "OI_BUILDING":
        behavior = "HEALTHY_PARTICIPATION"
    elif oi_label == "OI_UNWINDING":
        behavior = "EXIT_LIKE"
    elif rv_label == "BELOW_USUAL":
        behavior = "LOW_ENGAGEMENT"
    else:
        behavior = "MIXED"
    
    # Verdict
    if behavior in ["LOW_ENGAGEMENT", "EXIT_LIKE"]:
        verdict = "⛔ Tidak Layak Ditrade"
    elif behavior == "ACCUMULATION_LIKE":
        verdict = "⚠️ Amati Saja"
    else:
        verdict = "✅ Layak Dipantau"
    
    # ------------------------------
    # DISPLAY RESULTS
    # ------------------------------
    st.subheader("📊 Kondisi Pasar Saat Ini")
    st.markdown(f"""
**Exchange** : {exchange_name}  
**Pair** : {base_asset}  
**Instrumen** : {adapter.get_instrument_info()}  
**Session** : {session}  
**WIB** : {format_wib(now)}

• **Volume** : {LABEL_ID[rv_label]}  
• **Volatilitas** : {LABEL_ID[rvol_label]}  
• **Open Interest** : {LABEL_ID[oi_label]}
""")
    
    st.subheader("🧠 Interpretasi Perilaku Pasar")
    st.markdown(f"**{LABEL_ID[behavior]}**")

    st.subheader("🎯 Sikap yang Disarankan")
    st.markdown(f"### {verdict}")
    
    # ------------------------------
    # JOURNAL INPUT
    # ------------------------------
    st.divider()
    st.subheader("📝 Jurnal Keputusan")

    decision = st.radio("Keputusan", ["SKIPPED", "TAKEN"], horizontal=True)
    note = st.text_input("Catatan (opsional)")

    if st.button("💾 Simpan ke Jurnal Context"):
        st.session_state.context_rows.append({
            "datetime_wib": format_wib(now),
            "exchange": exchange_name,
            "pair": base_asset,
            "inst_id": adapter.get_instrument_info(),
            "session": session,
            "rv_label": rv_label,
            "rvol_label": rvol_label,
            "oi_label": oi_label,
            "behavior": behavior,
            "verdict": verdict,
            "decision": decision,
            "note": note
        })
        save_context()
        st.success("Context Gate tersimpan.")
    
    # ------------------------------
    # EXPORT
    # ------------------------------
    st.divider()
    context_df = pd.DataFrame(st.session_state.context_rows)
    if "exchange" not in context_df.columns and len(context_df) > 0:
        context_df["exchange"] = "OKX"
    
    st.download_button(
        "📤 Download context_gate_journal.csv",
        context_df.to_csv(index=False),
        "context_gate_journal.csv",
        "text/csv"
    )
    
    # ------------------------------
    # GLOSSARY
    # ------------------------------
    with st.expander("📘 Daftar Istilah Context Gate", expanded=False):
        st.markdown("""
### Kondisi Pasar Saat Ini

**Volume di atas kebiasaan**  
Aktivitas transaksi lebih ramai dari kondisi normal.

**Volume normal**  
Aktivitas pasar berada di level wajar.

**Volume di bawah kebiasaan**  
Minat pasar rendah, rawan noise.

**Range melebar**  
Volatilitas meningkat, pergerakan lebih agresif.

**Range menyempit**  
Harga terkonsolidasi, potensi build-up.

**Range normal**  
Pergerakan proporsional.

**Posisi futures sedang dibangun**  
Open Interest meningkat → partisipan masuk.

**Posisi futures sedang ditutup**  
Open Interest menurun → rawan whipsaw.

**Minat futures stagnan**  
Tidak ada konfirmasi partisipasi.

**Data Open Interest tidak tersedia**  
Exchange tidak menyediakan data historis Open Interest.

---

### Interpretasi Perilaku Pasar

**Indikasi akumulasi**  
Volume naik, range sempit, OI naik.

**Indikasi akumulasi (tanpa konfirmasi OI)**  
Volume naik, range sempit, namun data OI tidak tersedia.

**Partisipasi sehat**  
Volume & volatilitas naik seimbang.

**Partisipasi sehat (tanpa konfirmasi OI)**  
Volume & volatilitas naik seimbang, namun data OI tidak tersedia.

**Indikasi distribusi / exit**  
OI turun, rawan fake move.

**Partisipasi rendah**  
Edge kecil, lebih baik menunggu.

**Perilaku campuran**  
Tidak ada konteks dominan.

**Perilaku campuran (konfirmasi OI tidak tersedia)**  
Tidak ada konteks dominan, dan data OI tidak tersedia untuk konfirmasi.
""")


# ==================================================
# RISK MANAGER — QUICK TRADE (TIDAK BERUBAH)
# ==================================================

with tab_quick:
    st.title("📱 Quick Trade — Risk Manager")
    st.caption("Risk-first • Bias Filter • Futures")
    
    df_trade_badge = pd.DataFrame(st.session_state.trade_rows)
    active_count = 0
    if not df_trade_badge.empty:
        active_count = (df_trade_badge["status"] == "OPEN").sum()

    if active_count > 0:
        st.info(f"🟦 **Trade Aktif: {active_count}** — jaga fokus, hindari overtrade")
    else:
        st.success("🟢 Tidak ada trade aktif")

    st.divider()
    
    PIN_CODE = "313"
    pin = st.text_input("🔐 PIN Eksekusi", type="password", max_chars=4)
    if pin != PIN_CODE:
        st.stop()
    
    df_ctx = pd.DataFrame(st.session_state.context_rows)
    pair_options = []

    if not df_ctx.empty and "pair" in df_ctx.columns:
        if "exchange" not in df_ctx.columns:
            df_ctx["exchange"] = "OKX"
        
        df_ctx["datetime_wib"] = pd.to_datetime(
            df_ctx["datetime_wib"], format="%Y-%m-%d %H:%M", errors="coerce"
        )
        df_ctx["age_hours"] = (now_wib() - df_ctx["datetime_wib"]).dt.total_seconds() / 3600

        recent_taken = df_ctx[
            (df_ctx["decision"] == "TAKEN") &
            (df_ctx["age_hours"] <= 4)
        ].sort_values("datetime_wib", ascending=False)

        recent_taken["display"] = recent_taken["pair"] + " (" + recent_taken["exchange"] + ")"
        pair_options = recent_taken["display"].unique().tolist()

    if not pair_options:
        st.warning("Belum ada pair TAKEN dari Context Gate (≤ 4 jam).")
        pair = st.text_input("Pair manual (fallback)", "").upper().strip()
        exchange = st.selectbox("Pilih Exchange untuk pair manual", ["OKX", "Binance", "Bybit"])
    else:
        selected_display = st.selectbox("Pilih Pair dari Context Gate", pair_options)
        pair = selected_display.split(" (")[0]
        exchange = selected_display.split(" (")[1].replace(")", "")
    
    if not pair:
        st.stop()
    
    ctx_row = None
    if not df_ctx.empty:
        ctx_match = df_ctx[df_ctx["pair"] == pair].sort_values(
            "datetime_wib", ascending=False
        )
        if not ctx_match.empty:
            ctx_row = ctx_match.iloc[0]

    if ctx_row is not None:
        st.info(
            "🧭 **Context Terakhir**\n\n"
            f"- **Exchange** : {ctx_row.get('exchange', 'OKX')}\n"
            f"- **Session** : {ctx_row['session']}\n"
            f"- **Behavior** : {ctx_row['behavior']}\n"
            f"- **Verdict** : {ctx_row['verdict']}\n"
            f"- **Waktu** : {ctx_row['datetime_wib']} WIB"
        )
    
    st.divider()
    st.subheader("🧠 Bias Checklist (TF Besar ±15M)")

    c1 = st.checkbox("EMA searah (tidak saling silang)")
    with st.expander("Apa maksud EMA searah?", expanded=False):
        st.markdown("""
- EMA 21 / 55 / 89 / 144 **berurutan rapi**
- Tidak kusut, tidak saling lilit
- Sudut EMA jelas
- EMA kusut = **CHOPPY = NO TRADE**
""")

    c2 = st.checkbox("Harga konsisten di satu sisi EMA")
    with st.expander("Apa maksud satu sisi EMA?", expanded=False):
        st.markdown("""
- Harga dijaga **di atas EMA 21 & 55** (bullish)
- Atau **di bawah EMA 21 & 55** (bearish)
- Pullback → mantul
- Bolak-balik EMA = arah tidak dijaga
""")

    c3 = st.checkbox("Momentum ada (RSI tidak flat)")
    with st.expander("Apa maksud momentum ada?", expanded=False):
        st.markdown("""
- RSI dominan:
  - ≥ 55 → bullish
  - ≤ 45 → bearish
- RSI 45–55 bolak-balik = **tenaga habis**
""")

    c4 = st.checkbox("Market tidak choppy")
    with st.expander("Apa itu market choppy?", expanded=False):
        st.markdown("""
- Banyak doji
- Sumbu panjang
- Arah cepat berubah
- **Ragu = anggap choppy**
""")

    bias_score = sum([c1, c2, c3, c4])
    if bias_score < 3:
        st.error("❌ NO TRADE — Bias belum cukup kuat.")
        st.stop()
    
    st.divider()
    st.subheader("📐 Risk & Position")

    equity = st.number_input(
        "Equity (USD)",
        min_value=0.0,
        value=2500.0,
        step=100.0,
        format="%.2f"
    )

    risk_percent = st.number_input(
        "Risk per Trade (%)",
        min_value=0.1,
        step=0.1,
        value=1.0,
        format="%.1f"
    )

    entry = st.number_input("Entry Price", min_value=0.0, format="%.4f")
    sl = st.number_input("Stop Loss Price", min_value=0.0, format="%.4f")
    leverage = st.number_input("Leverage (x)", min_value=1, step=1)

    if entry == 0 or sl == 0 or entry == sl:
        st.stop()
    
    risk_usd = equity * (risk_percent / 100)
    sl_dist = abs(entry - sl)
    position_size = (risk_usd * entry) / sl_dist
    margin = position_size / leverage
    direction = "LONG" if entry > sl else "SHORT"
    
    st.divider()
    st.subheader("📌 Ringkasan Trade")
    st.markdown(f"""
- **Pair** : {pair}
- **Exchange** : {exchange}
- **Arah** : {direction}
- **Margin** : ${margin:,.2f}
- **1R** : ${risk_usd:,.2f}
""")
    
    submit_feedback = st.empty()
    
    if st.button("⚡ CATAT TRADE & AKTIFKAN MONITOR"):
        trade_id = f"T{int(time.time())}"

        st.session_state.trade_rows.append({
            "trade_id": trade_id,
            "pair": pair,
            "direction": direction,
            "entry": entry,
            "sl": sl,
            "risk_percent": risk_percent,
            "risk_usd": risk_usd,
            "position_size": position_size,
            "margin": margin,
            "status": "OPEN",
            "entry_time_wib": format_wib(now_wib()),
            "exit_time_wib": "",
            "exit_reason": "",
            "result_r": "",
            "time_eval_min": 30,
            "time_eval_done": False
        })

        save_trades()
        
        st.session_state.show_trade_success = True
        st.rerun()
    
    if st.session_state.get("show_trade_success"):
        submit_feedback.success("✅ Trade dicatat & dipantau.")
        st.session_state.show_trade_success = False

# ==================================================
# CLEANUP ON EXIT
# ==================================================

import atexit

def cleanup():
    """Bersihkan koneksi WebSocket saat aplikasi keluar"""
    try:
        ws_manager = WebSocketManager()
        ws_manager.stop_all()
    except:
        pass

atexit.register(cleanup)
