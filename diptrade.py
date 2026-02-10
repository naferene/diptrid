# ==================================================
# EXCHANGE MANAGER (NEW) - Dengan auto-detection & fallback
# ==================================================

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
        """Deteksi exchange yang support pair ini"""
        if not force_check and self.last_check and (time.time() - self.last_check < 300):  # Cache 5 menit
            return self.available_exchanges
            
        self.available_exchanges = {}
        
        for name, adapter in self.adapters.items():
            try:
                candles = adapter.get_candles(limit=2)  # Cuma butuh 2 candle untuk cek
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
        """Dapatkan exchange terbaik berdasarkan preference order"""
        if preference_order is None:
            preference_order = ["OKX", "Binance", "Bybit"]
            
        available = self.detect_available_exchanges()
        
        for exchange in preference_order:
            if exchange in available and available[exchange]["status"] == "AVAILABLE":
                return exchange, available[exchange]["adapter"]
                
        # Fallback ke yang pertama tersedia
        for exchange, info in available.items():
            if info["status"] == "AVAILABLE":
                return exchange, info["adapter"]
                
        return None, None
        
    def get_data_with_fallback(self, exchange=None):
        """Dapatkan data dengan fallback otomatis"""
        if exchange and exchange in self.adapters:
            # Coba exchange yang diminta
            adapter = self.adapters[exchange]
            candles = adapter.get_candles()
            if candles:
                return exchange, adapter, candles
                
        # Fallback ke exchange lain
        available = self.detect_available_exchanges()
        for exch_name, info in available.items():
            if info["status"] == "AVAILABLE" and exch_name != exchange:
                adapter = info["adapter"]
                candles = adapter.get_candles()
                if candles:
                    return exch_name, adapter, candles
                    
        return None, None, None
        
    def get_comparative_analysis(self):
        """Dapatkan data perbandingan dari semua exchange yang tersedia"""
        comparison = {}
        
        for name, adapter in self.adapters.items():
            try:
                # Ambil data penting saja untuk efisiensi
                ticker = adapter.get_ticker()
                candles = adapter.get_candles(limit=24)  # 6 jam data
                oi_data = adapter.get_oi_history(limit=2)
                
                if ticker and candles:
                    # Hitung metrik sederhana
                    df = pd.DataFrame(
                        candles,
                        columns=["ts","o","h","l","c","vol","volCcy","volQuote","confirm"]
                    )
                    df[["h","l","c","volQuote"]] = df[["h","l","c","volQuote"]].astype(float)
                    
                    # Last price dan volume
                    last_price = float(ticker.get("last", 0))
                    volume_24h = float(ticker.get("volCcy24h", 0))
                    
                    # Spread (high-low dari candle terakhir)
                    if len(df) > 0:
                        current_spread = df.iloc[-1]["h"] - df.iloc[-1]["l"]
                        avg_spread = (df["h"] - df["l"]).mean()
                    else:
                        current_spread = avg_spread = 0
                    
                    # OI change
                    oi_change = 0
                    if oi_data and len(oi_data) >= 2:
                        oi_df = pd.DataFrame(oi_data)
                        if "oi" in oi_df.columns:
                            oi_df["oi"] = oi_df["oi"].astype(float)
                            oi_change = ((oi_df["oi"].iloc[0] - oi_df["oi"].iloc[-1]) / oi_df["oi"].iloc[-1] * 100) if oi_df["oi"].iloc[-1] != 0 else 0
                    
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
                    "error": str(e)[:50],  # Potong error message
                    "instrument": adapter.get_instrument_info()
                }
                
        return comparison


# ==================================================
# MODIFIKASI tab_context - Dengan semua fitur baru
# ==================================================

with tab_context:
    st.title("🧭 Context Gate — Multi-Exchange Smart")
    st.caption("Auto-detection • Fallback • Comparative Analysis • Context-first")
    
    # ------------------------------
    # 1. PAIR INPUT (SAMA)
    # ------------------------------
    base_asset = st.text_input(
        "Pair Futures (cukup simbol dasar, contoh: BTC, ETH, SOL)",
        value="BTC"
    ).upper().strip()

    if not re.match(r"^[A-Z]{2,10}$", base_asset):
        st.error("Format pair tidak valid.")
        st.stop()
    
    # ------------------------------
    # 2. INIT EXCHANGE MANAGER (NEW)
    # ------------------------------
    exchange_manager = ExchangeManager(base_asset)
    
    # ------------------------------
    # 3. AUTO-DETECTION & EXCHANGE SELECTION (NEW)
    # ------------------------------
    st.subheader("🔍 Exchange Selection")
    
    # Auto-detect available exchanges
    with st.spinner("Mendeteksi exchange yang tersedia..."):
        available_exchanges = exchange_manager.detect_available_exchanges()
    
    # Tampilkan status exchange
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
    
    # Pilihan exchange dengan rekomendasi
    available_names = [name for name, status in exchange_status.items() if status == "available"]
    
    if not available_names:
        st.error("❌ Tidak ada exchange yang tersedia untuk pair ini.")
        st.stop()
    
    # Tambahkan opsi "Auto (Best)" jika ada lebih dari 1 exchange
    exchange_options = available_names.copy()
    if len(available_names) > 1:
        exchange_options.insert(0, "Auto (Best)")
    
    selected_exchange = st.selectbox(
        "Pilih Exchange (atau biarkan Auto untuk pilihan terbaik)",
        exchange_options,
        index=0 if len(available_names) > 1 else 0
    )
    
    # ------------------------------
    # 4. GET DATA WITH FALLBACK (NEW)
    # ------------------------------
    if selected_exchange == "Auto (Best)":
        exchange_name, adapter = exchange_manager.get_best_exchange()
        if not exchange_name:
            st.error("❌ Gagal mendapatkan data dari semua exchange.")
            st.stop()
        st.info(f"🤖 Mode Auto: Memilih **{exchange_name}** sebagai exchange terbaik")
    else:
        exchange_name, adapter, candles = exchange_manager.get_data_with_fallback(selected_exchange)
        if not exchange_name:
            # Fallback otomatis
            st.warning(f"⚠️ {selected_exchange} tidak tersedia, mencoba exchange lain...")
            exchange_name, adapter = exchange_manager.get_best_exchange(
                [e for e in available_names if e != selected_exchange]
            )
            if exchange_name:
                st.info(f"🔄 Fallback ke **{exchange_name}**")
            else:
                st.error("❌ Gagal mendapatkan data dari semua exchange.")
                st.stop()
    
    # Ambil data lengkap
    with st.spinner(f"Mengambil data dari {exchange_name}..."):
        candles = adapter.get_candles()
        ticker = adapter.get_ticker()
        oi_hist = adapter.get_oi_history()
    
    if not candles:
        st.error(f"❌ Gagal mengambil data dari {exchange_name}.")
        st.stop()
    
    st.caption(f"Instrumen yang digunakan: {adapter.get_instrument_info()}")
    
    # ------------------------------
    # 5. COMPARATIVE ANALYSIS EXPANDER (NEW)
    # ------------------------------
    with st.expander("📊 Comparative Analysis (Multi-Exchange)", expanded=False):
        st.subheader("Perbandingan Exchange")
        
        col1, col2 = st.columns([3, 1])
        with col2:
            refresh_comp = st.button("🔄 Refresh Comparison", key="refresh_comp")
        
        with st.spinner("Mengambil data perbandingan..."):
            comparison = exchange_manager.get_comparative_analysis()
        
        # Buat dataframe untuk comparison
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
            
            # Highlight current exchange
            st.markdown(f"**Current Exchange**: {exchange_name}")
            
            # Recommendation based on comparison
            available_comps = [d for d in comp_data if "✅" in d["Status"]]
            if len(available_comps) > 1:
                # Cari exchange dengan volume terbesar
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
                        st.info(f"💡 **Tip**: {best_exchange} memiliki volume 24h lebih tinggi. Pertimbangkan untuk beralih.")
        else:
            st.warning("Tidak ada data perbandingan yang tersedia.")
    
    # ------------------------------
    # 6. DATA PROCESSING (SAMA DENGAN SEBELUMNYA)
    # ------------------------------
    # ... (kode processing sama seperti sebelumnya)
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
    
    # Open Interest Momentum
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
    
    # Market Behavior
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
    
    # Verdict
    if behavior in ["LOW_ENGAGEMENT", "EXIT_LIKE"]:
        verdict = "⛔ Tidak Layak Ditrade"
    elif behavior == "ACCUMULATION_LIKE":
        verdict = "⚠️ Amati Saja"
    else:
        verdict = "✅ Layak Dipantau"
    
    # ------------------------------
    # 7. DISPLAY (DENGAN INFO EXCHANGE)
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
    # 8. JOURNAL INPUT (DENGAN EXCHANGE INFO)
    # ------------------------------
    st.divider()
    st.subheader("📝 Jurnal Keputusan")

    decision = st.radio("Keputusan", ["SKIPPED", "TAKEN"], horizontal=True)
    note = st.text_input("Catatan (opsional)")

    if st.button("💾 Simpan ke Jurnal Context"):
        st.session_state.context_rows.append({
            "datetime_wib": format_wib(now),
            "exchange": exchange_name,  # NEW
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
    # 9. MODIFIKASI EXPORT UNTUK INCLUDE EXCHANGE
    # ------------------------------
    st.divider()
    # Tambahkan kolom exchange ke dataframe sebelum export
    context_df = pd.DataFrame(st.session_state.context_rows)
    if "exchange" not in context_df.columns and len(context_df) > 0:
        context_df["exchange"] = "OKX"  # Default untuk data lama
    
    st.download_button(
        "📤 Download context_gate_journal.csv",
        context_df.to_csv(index=False),
        "context_gate_journal.csv",
        "text/csv"
    )
