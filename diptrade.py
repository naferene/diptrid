# ==================================================
# TRADING SYSTEM - MULTI-EXCHANGE VERSION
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
from datetime import datetime, timedelta
from streamlit_autorefresh import st_autorefresh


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
# EXCHANGE ADAPTERS (NEW)
# ==================================================


class ExchangeAdapter:
    """Base class for exchange adapters"""

    def __init__(self, base_asset: str):
        self.base_asset = base_asset
        self.pair_symbol = None
        self.name = "Base"

    def get_candles(self, limit=96):
        raise NotImplementedError

    def get_ticker(self):
        raise NotImplementedError

    def get_oi_history(self, limit=6):
        raise NotImplementedError

    def get_instrument_info(self):
        raise NotImplementedError


class OKXAdapter(ExchangeAdapter):
    def __init__(self, base_asset: str):
        super().__init__(base_asset)
        self.name = "OKX"
        self.base_url = "https://www.okx.com"
        self.pair_symbol = f"{base_asset}-USDT-SWAP"

    def get_candles(self, limit=96):
        try:
            r = requests.get(
                f"{self.base_url}/api/v5/market/candles",
                params={"instId": self.pair_symbol,
                        "bar": "15m", "limit": limit},
                timeout=10
            ).json()
            return r["data"] if r.get("code") == "0" else []
        except Exception:
            return []

    def get_ticker(self):
        try:
            r = requests.get(
                f"{self.base_url}/api/v5/market/ticker",
                params={"instId": self.pair_symbol},
                timeout=10
            ).json()
            return r["data"][0] if r.get("code") == "0" else None
        except Exception:
            return None

    def get_oi_history(self, limit=6):
        try:
            r = requests.get(
                f"{self.base_url}/api/v5/public/open-interest-history",
                params={"instId": self.pair_symbol,
                        "period": "15m", "limit": limit},
                timeout=10
            ).json()
            return r["data"] if r.get("code") == "0" else []
        except Exception:
            return []

    def get_instrument_info(self):
        return f"OKX Futures: {self.pair_symbol}"


class BinanceAdapter(ExchangeAdapter):
    def __init__(self, base_asset: str):
        super().__init__(base_asset)
        self.name = "Binance"
        self.base_url = "https://fapi.binance.com"
        self.pair_symbol = f"{base_asset}USDT"

    def get_candles(self, limit=96):
        try:
            r = requests.get(
                f"{self.base_url}/fapi/v1/klines",
                params={
                    "symbol": self.pair_symbol,
                    "interval": "15m",
                    "limit": limit
                },
                timeout=10
            ).json()

            converted = []
            for candle in r:
                if len(candle) >= 6:
                    vol_quote = float(candle[7]) if len(
                        candle) > 7 else float(candle[5]) * float(candle[4])
                    converted.append([
                        str(candle[0]),
                        candle[1],
                        candle[2],
                        candle[3],
                        candle[4],
                        candle[5],
                        "",
                        str(vol_quote),
                        "1"
                    ])
            return converted
        except Exception:
            return []

    def get_ticker(self):
        try:
            r = requests.get(
                f"{self.base_url}/fapi/v1/ticker/24hr",
                params={"symbol": self.pair_symbol},
                timeout=10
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

    def get_oi_history(self, limit=6):
        try:
            r = requests.get(
                f"{self.base_url}/fapi/v1/openInterest",
                params={"symbol": self.pair_symbol},
                timeout=10
            ).json()

            if "openInterest" in r:
                current_oi = float(r["openInterest"])
                return [
                    {"oi": str(current_oi), "ts": str(
                        int(time.time() * 1000) - i * 900000)}
                    for i in range(limit)
                ]
            return []
        except Exception:
            return []

    def get_instrument_info(self):
        return f"Binance Futures: {self.pair_symbol}"


class BybitAdapter(ExchangeAdapter):
    def __init__(self, base_asset: str):
        super().__init__(base_asset)
        self.name = "Bybit"
        self.base_url = "https://api.bybit.com"
        self.pair_symbol = f"{base_asset}USDT"

    def get_candles(self, limit=96):
        try:
            r = requests.get(
                f"{self.base_url}/v5/market/kline",
                params={
                    "category": "linear",
                    "symbol": self.pair_symbol,
                    "interval": "15",
                    "limit": limit
                },
                timeout=10
            ).json()

            if r["retCode"] == 0:
                converted = []
                for candle in r["result"]["list"]:
                    converted.append([
                        candle[0],
                        candle[1],
                        candle[2],
                        candle[3],
                        candle[4],
                        candle[5],
                        "",
                        candle[6],
                        "1"
                    ])
                return converted
            return []
        except Exception:
            return []

    def get_ticker(self):
        try:
            r = requests.get(
                f"{self.base_url}/v5/market/tickers",
                params={"category": "linear", "symbol": self.pair_symbol},
                timeout=10
            ).json()

            if r["retCode"] == 0 and len(r["result"]["list"]) > 0:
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

    def get_oi_history(self, limit=6):
        try:
            r = requests.get(
                f"{self.base_url}/v5/market/open-interest",
                params={
                    "category": "linear",
                    "symbol": self.pair_symbol,
                    "interval": "15min",
                    "limit": limit
                },
                timeout=10
            ).json()

            if r["retCode"] == 0:
                return [{"oi": str(item["openInterest"]), "ts": item["timestamp"]}
                        for item in r["result"]["list"]]
            return []
        except Exception:
            return []

    def get_instrument_info(self):
        return f"Bybit Linear: {self.pair_symbol}"


def get_exchange_adapter(exchange_name: str, base_asset: str) -> ExchangeAdapter:
    adapters = {
        "OKX": OKXAdapter,
        "Binance": BinanceAdapter,
        "Bybit": BybitAdapter
    }

    if exchange_name in adapters:
        return adapters[exchange_name](base_asset)
    else:
        return OKXAdapter(base_asset)


class ExchangeManager:
    """Manajer exchange dengan auto-detection, fallback, dan comparative analysis"""

    def __init__(self, base_asset: str):
        self.base_asset = base_asset
        self.adapters = {
            "OKX": OKXAdapter(base_asset),
            "Binance": BinanceAdapter(base_asset),
            "Bybit": BybitAdapter(base_asset)
        }
        self.available_exchanges = {}
        self.last_check = None

    def detect_available_exchanges(self, force_check=False):
        if not force_check and self.last_check and (time.time() - self.last_check < 300):
            return self.available_exchanges

        self.available_exchanges = {}

        for name, adapter in self.adapters.items():
            try:
                candles = adapter.get_candles(limit=2)
                if candles and len(candles) > 0:
                    self.available_exchanges[name] = {
                        "adapter": adapter,
                        "status": "AVAILABLE",
                        "instrument": adapter.get_instrument_info()
                    }
                else:
                    self.available_exchanges[name] = {
                        "adapter": adapter,
                        "status": "NO_DATA",
                        "instrument": None
                    }
            except Exception as e:
                self.available_exchanges[name] = {
                    "adapter": adapter,
                    "status": "ERROR",
                    "error": str(e),
                    "instrument": None
                }

        self.last_check = time.time()
        return self.available_exchanges

    def get_best_exchange(self, preference_order=None):
        if preference_order is None:
            preference_order = ["OKX", "Binance", "Bybit"]

        available = self.detect_available_exchanges()

        for exchange in preference_order:
            if exchange in available and available[exchange]["status"] == "AVAILABLE":
                return exchange, available[exchange]["adapter"]

        for exchange, info in available.items():
            if info["status"] == "AVAILABLE":
                return exchange, info["adapter"]

        return None, None

    def get_data_with_fallback(self, exchange=None):
        if exchange and exchange in self.adapters:
            adapter = self.adapters[exchange]
            candles = adapter.get_candles()
            if candles:
                return exchange, adapter, candles

        available = self.detect_available_exchanges()
        for exch_name, info in available.items():
            if info["status"] == "AVAILABLE" and exch_name != exchange:
                adapter = info["adapter"]
                candles = adapter.get_candles()
                if candles:
                    return exch_name, adapter, candles

        return None, None, None

    def get_comparative_analysis(self):
        comparison = {}

        for name, adapter in self.adapters.items():
            try:
                ticker = adapter.get_ticker()
                candles = adapter.get_candles(limit=24)
                oi_data = adapter.get_oi_history(limit=2)

                if ticker and candles:
                    df = pd.DataFrame(
                        candles,
                        columns=["ts", "o", "h", "l", "c", "vol",
                                 "volCcy", "volQuote", "confirm"]
                    )
                    df[["h", "l", "c", "volQuote"]] = df[[
                        "h", "l", "c", "volQuote"]].astype(float)

                    last_price = float(ticker.get("last", 0))
                    volume_24h = float(ticker.get("volCcy24h", 0))

                    if len(df) > 0:
                        current_spread = df.iloc[-1]["h"] - df.iloc[-1]["l"]
                        avg_spread = (df["h"] - df["l"]).mean()
                    else:
                        current_spread = avg_spread = 0

                    oi_change = 0
                    if oi_data and len(oi_data) >= 2:
                        oi_df = pd.DataFrame(oi_data)
                        if "oi" in oi_df.columns:
                            oi_df["oi"] = oi_df["oi"].astype(float)
                            if oi_df["oi"].iloc[-1] != 0:
                                oi_change = (
                                    (oi_df["oi"].iloc[0] - oi_df["oi"].iloc[-1]) / oi_df["oi"].iloc[-1] * 100)

                    comparison[name] = {
                        "status": "AVAILABLE",
                        "last_price": last_price,
                        "volume_24h": volume_24h,
                        "current_spread": current_spread,
                        "avg_spread_6h": avg_spread,
                        "oi_change_pct": oi_change,
                        "instrument": adapter.get_instrument_info()
                    }
                else:
                    comparison[name] = {
                        "status": "NO_DATA",
                        "instrument": adapter.get_instrument_info()
                    }

            except Exception as e:
                comparison[name] = {
                    "status": "ERROR",
                    "error": str(e)[:50],
                    "instrument": adapter.get_instrument_info()
                }

        return comparison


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
# TRADE MONITOR — FINAL (WITH TIME STATUS UX)
# ==================================================

with tab_monitor:
    st.title("🧠 Trade Monitor")
    st.caption(
        "Multi trade aktif • Time status • Time stop • Close manual • Update R")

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
# CONTEXT GATE — MULTI-EXCHANGE VERSION
# ==================================================

with tab_context:
    st.title("🧭 Context Gate — Multi-Exchange Smart")
    st.caption("Auto-detection • Fallback • Comparative Analysis • Context-first")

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

        "ACCUMULATION_LIKE": "Indikasi akumulasi",
        "HEALTHY_PARTICIPATION": "Partisipasi sehat",
        "EXIT_LIKE": "Indikasi distribusi / exit",
        "LOW_ENGAGEMENT": "Partisipasi rendah",
        "MIXED": "Perilaku campuran"
    }

    base_asset = st.text_input(
        "Pair Futures (cukup simbol dasar, contoh: BTC, ETH, SOL)",
        value="BTC"
    ).upper().strip()

    if not re.match(r"^[A-Z]{2,10}$", base_asset):
        st.error("Format pair tidak valid.")
        st.stop()

    exchange_manager = ExchangeManager(base_asset)

    st.subheader("🔍 Exchange Selection")

    with st.spinner("Mendeteksi exchange yang tersedia..."):
        available_exchanges = exchange_manager.detect_available_exchanges()

    cols = st.columns(3)
    exchange_status = {}

    for idx, (name, info) in enumerate(available_exchanges.items()):
        with cols[idx]:
            if info["status"] == "AVAILABLE":
                st.success(f"✅ {name}")
                exchange_status[name] = "available"
            elif info["status"] == "NO_DATA":
                st.warning(f"⚠️ {name}")
                exchange_status[name] = "no_data"
            else:
                st.error(f"❌ {name}")
                exchange_status[name] = "error"

    available_names = [
        name for name, status in exchange_status.items() if status == "available"]

    if not available_names:
        st.error("❌ Tidak ada exchange yang tersedia untuk pair ini.")
        st.stop()

    exchange_options = available_names.copy()
    if len(available_names) > 1:
        exchange_options.insert(0, "Auto (Best)")

    selected_exchange = st.selectbox(
        "Pilih Exchange (atau biarkan Auto untuk pilihan terbaik)",
        exchange_options,
        index=0 if len(available_names) > 1 else 0
    )

    if selected_exchange == "Auto (Best)":
        exchange_name, adapter = exchange_manager.get_best_exchange()
        if not exchange_name:
            st.error("❌ Gagal mendapatkan data dari semua exchange.")
            st.stop()
        st.info(
            f"🤖 Mode Auto: Memilih **{exchange_name}** sebagai exchange terbaik")
    else:
        exchange_name, adapter, candles = exchange_manager.get_data_with_fallback(
            selected_exchange)
        if not exchange_name:
            st.warning(
                f"⚠️ {selected_exchange} tidak tersedia, mencoba exchange lain...")
            exchange_name, adapter = exchange_manager.get_best_exchange(
                [e for e in available_names if e != selected_exchange]
            )
            if exchange_name:
                st.info(f"🔄 Fallback ke **{exchange_name}**")
            else:
                st.error("❌ Gagal mendapatkan data dari semua exchange.")
                st.stop()

    with st.spinner(f"Mengambil data dari {exchange_name}..."):
        candles = adapter.get_candles()
        ticker = adapter.get_ticker()
        oi_hist = adapter.get_oi_history()

    if not candles:
        st.error(f"❌ Gagal mengambil data dari {exchange_name}.")
        st.stop()

    st.caption(f"Instrumen yang digunakan: {adapter.get_instrument_info()}")

    with st.expander("📊 Comparative Analysis (Multi-Exchange)", expanded=False):
        st.subheader("Perbandingan Exchange")

        col1, col2 = st.columns([3, 1])
        with col2:
            refresh_comp = st.button(
                "🔄 Refresh Comparison", key="refresh_comp")

        with st.spinner("Mengambil data perbandingan..."):
            comparison = exchange_manager.get_comparative_analysis()

        comp_data = []
        for exch, data in comparison.items():
            if data["status"] == "AVAILABLE":
                comp_data.append({
                    "Exchange": exch,
                    "Status": "✅ Available",
                    "Last Price": f"${data['last_price']:,.2f}" if data['last_price'] else "N/A",
                    "24h Volume": f"${data['volume_24h']:,.0f}" if data['volume_24h'] else "N/A",
                    "Current Spread": f"${data['current_spread']:,.2f}" if data['current_spread'] else "N/A",
                    "Avg Spread (6h)": f"${data['avg_spread_6h']:,.2f}" if data['avg_spread_6h'] else "N/A",
                    "OI Change": f"{data['oi_change_pct']:+.1f}%" if data['oi_change_pct'] is not None else "N/A",
                    "Instrument": data["instrument"]
                })
            elif data["status"] == "NO_DATA":
                comp_data.append({
                    "Exchange": exch,
                    "Status": "⚠️ No Data",
                    "Last Price": "N/A",
                    "24h Volume": "N/A",
                    "Current Spread": "N/A",
                    "Avg Spread (6h)": "N/A",
                    "OI Change": "N/A",
                    "Instrument": data.get("instrument", "N/A")
                })
            else:
                comp_data.append({
                    "Exchange": exch,
                    "Status": f"❌ Error",
                    "Last Price": "N/A",
                    "24h Volume": "N/A",
                    "Current Spread": "N/A",
                    "Avg Spread (6h)": "N/A",
                    "OI Change": "N/A",
                    "Instrument": data.get("instrument", "N/A")
                })

        if comp_data:
            comp_df = pd.DataFrame(comp_data)
            st.dataframe(
                comp_df,
                use_container_width=True,
                hide_index=True
            )

            st.markdown(f"**Current Exchange**: {exchange_name}")

            available_comps = [d for d in comp_data if "✅" in d["Status"]]
            if len(available_comps) > 1:
                volumes = []
                for d in available_comps:
                    vol_str = d["24h Volume"].replace("$", "").replace(",", "")
                    if vol_str != "N/A":
                        try:
                            volumes.append((d["Exchange"], float(vol_str)))
                        except:
                            pass

                if volumes:
                    best_exchange = max(volumes, key=lambda x: x[1])[0]
                    if best_exchange != exchange_name:
                        st.info(
                            f"💡 **Tip**: {best_exchange} memiliki volume 24h lebih tinggi. Pertimbangkan untuk beralih.")
        else:
            st.warning("Tidak ada data perbandingan yang tersedia.")

    df = pd.DataFrame(
        candles,
        columns=["ts", "o", "h", "l", "c", "vol",
                 "volCcy", "volQuote", "confirm"]
    )
    df[["h", "l", "c", "volQuote"]] = df[[
        "h", "l", "c", "volQuote"]].astype(float)
    df["range"] = df["h"] - df["l"]

    median_range = np.median(df["range"])
    avg_range = df["range"].mean()
    rvol_ratio = avg_range / median_range if median_range else 1.0

    if rvol_ratio > 1.2:
        rvol_label = "EXPANDING"
    elif rvol_ratio < 0.8:
        rvol_label = "COMPRESSED"
    else:
        rvol_label = "RANGE_NORMAL"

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

    if oi_hist:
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
        oi_label = "OI_INERT"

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

    if rv_label == "ABOVE_USUAL" and rvol_label == "COMPRESSED" and oi_label == "OI_BUILDING":
        behavior = "ACCUMULATION_LIKE"
    elif rv_label == "ABOVE_USUAL" and rvol_label == "EXPANDING" and oi_label == "OI_BUILDING":
        behavior = "HEALTHY_PARTICIPATION"
    elif oi_label == "OI_UNWINDING":
        behavior = "EXIT_LIKE"
    elif rv_label == "BELOW_USUAL":
        behavior = "LOW_ENGAGEMENT"
    else:
        behavior = "MIXED"

    if behavior in ["LOW_ENGAGEMENT", "EXIT_LIKE"]:
        verdict = "⛔ Tidak Layak Ditrade"
    elif behavior == "ACCUMULATION_LIKE":
        verdict = "⚠️ Amati Saja"
    else:
        verdict = "✅ Layak Dipantau"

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

---

### Interpretasi Perilaku Pasar

**Indikasi akumulasi**  
Volume naik, range sempit, OI naik.

**Partisipasi sehat**  
Volume & volatilitas naik seimbang.

**Indikasi distribusi / exit**  
OI turun, rawan fake move.

**Partisipasi rendah**  
Edge kecil, lebih baik menunggu.

**Perilaku campuran**  
Tidak ada konteks dominan.
""")


# ==================================================
# RISK MANAGER — QUICK TRADE (FINAL)
# ==================================================

with tab_quick:
    st.title("📱 Quick Trade — Risk Manager")
    st.caption("Risk-first • Bias Filter • Futures")

    df_trade_badge = pd.DataFrame(st.session_state.trade_rows)
    active_count = 0
    if not df_trade_badge.empty:
        active_count = (df_trade_badge["status"] == "OPEN").sum()

    if active_count > 0:
        st.info(
            f"🟦 **Trade Aktif: {active_count}** — jaga fokus, hindari overtrade")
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
        df_ctx["age_hours"] = (
            now_wib() - df_ctx["datetime_wib"]).dt.total_seconds() / 3600

        recent_taken = df_ctx[
            (df_ctx["decision"] == "TAKEN") &
            (df_ctx["age_hours"] <= 4)
        ].sort_values("datetime_wib", ascending=False)

        recent_taken["display"] = recent_taken["pair"] + \
            " (" + recent_taken["exchange"] + ")"
        pair_options = recent_taken["display"].unique().tolist()

    if not pair_options:
        st.warning("Belum ada pair TAKEN dari Context Gate (≤ 4 jam).")
        pair = st.text_input("Pair manual (fallback)", "").upper().strip()
        exchange = st.selectbox("Pilih Exchange untuk pair manual", [
                                "OKX", "Binance", "Bybit"])
    else:
        selected_display = st.selectbox(
            "Pilih Pair dari Context Gate", pair_options)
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
