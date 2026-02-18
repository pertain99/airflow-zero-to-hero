"""
StockPulse Dashboard — Interactive stock analytics.
Reads from analytics.daily_metrics and quality.check_results.
"""

import os

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import create_engine, text

DB_URL = (
    f"postgresql://{os.environ.get('DB_USER', 'airflow')}"
    f":{os.environ.get('DB_PASSWORD', 'airflow')}"
    f"@{os.environ.get('DB_HOST', 'localhost')}"
    f":5432/{os.environ.get('DB_NAME', 'airflow')}"
)
engine = create_engine(DB_URL)

st.set_page_config(page_title="StockPulse Dashboard", page_icon="📈", layout="wide")
st.title("📈 StockPulse Dashboard")
st.markdown("*Real-time stock analytics powered by Apache Airflow*")

st.sidebar.header("Controls")

try:
    with engine.connect() as conn:
        symbols_df = pd.read_sql(
            text("SELECT DISTINCT symbol FROM analytics.daily_metrics ORDER BY symbol"),
            conn,
        )
except Exception as e:
    st.error(f"Cannot connect to database: {e}")
    st.info("Has the pipeline run at least once? Try triggering stockpulse_ingest first.")
    st.stop()

if symbols_df.empty:
    st.warning("No data yet. Trigger the stockpulse_ingest DAG and wait for it to complete.")
    st.stop()

all_symbols = symbols_df["symbol"].tolist()
selected = st.sidebar.multiselect("Select Stocks", all_symbols, default=all_symbols)
days = st.sidebar.slider("Days of History", min_value=7, max_value=90, value=30)

if not selected:
    st.warning("Select at least one stock symbol.")
    st.stop()

symbol_list = ",".join(f"'{s}'" for s in selected)
with engine.connect() as conn:
    df = pd.read_sql(
        text(
            f"SELECT * FROM analytics.daily_metrics "
            f"WHERE symbol IN ({symbol_list}) "
            f"AND trade_date > CURRENT_DATE - INTERVAL '{days} days' "
            f"ORDER BY symbol, trade_date"
        ),
        conn,
    )

if df.empty:
    st.error("No data for selected filters.")
    st.stop()

# Price History with Moving Averages
st.header("📊 Price History with Moving Averages")
for sym in selected:
    sym_df = df[df["symbol"] == sym]
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=sym_df["trade_date"], y=sym_df["close_price"],
                             name="Close", line=dict(width=2)))
    fig.add_trace(go.Scatter(x=sym_df["trade_date"], y=sym_df["ma_7"],
                             name="7-day MA", line=dict(width=1, dash="dash")))
    fig.add_trace(go.Scatter(x=sym_df["trade_date"], y=sym_df["ma_30"],
                             name="30-day MA", line=dict(width=1, dash="dot")))
    fig.update_layout(title=f"{sym} — Price & Moving Averages", height=400)
    st.plotly_chart(fig, use_container_width=True)

# Daily Returns
st.header("📉 Daily Returns")
returns_fig = px.bar(df, x="trade_date", y="daily_return", color="symbol",
                     barmode="group", title="Daily Returns by Symbol")
returns_fig.update_layout(height=400, yaxis_tickformat=".1%")
st.plotly_chart(returns_fig, use_container_width=True)

# Volatility
st.header("🌊 30-Day Rolling Volatility")
vol_fig = px.line(df, x="trade_date", y="volatility_30", color="symbol",
                  title="30-Day Rolling Volatility")
vol_fig.update_layout(height=400, yaxis_tickformat=".2%")
st.plotly_chart(vol_fig, use_container_width=True)

# Volume Ratio
st.header("📊 Volume Ratio (vs 30-Day Average)")
vr_fig = px.bar(df, x="trade_date", y="volume_ratio", color="symbol",
                barmode="group", title="Volume Ratio (1.0 = average)")
vr_fig.add_hline(y=1.0, line_dash="dash", line_color="gray", annotation_text="Average")
vr_fig.add_hline(y=3.0, line_dash="dash", line_color="red", annotation_text="Anomaly threshold")
vr_fig.update_layout(height=400)
st.plotly_chart(vr_fig, use_container_width=True)

# Data Quality Status
st.header("🔍 Data Quality Status")
try:
    with engine.connect() as conn:
        quality_df = pd.read_sql(
            text(
                "SELECT check_name, status, details, checked_at "
                "FROM quality.check_results "
                "WHERE check_date = (SELECT MAX(check_date) FROM quality.check_results) "
                "ORDER BY checked_at DESC"
            ),
            conn,
        )
    if not quality_df.empty:
        for _, row in quality_df.iterrows():
            icon = {"PASS": "✅", "WARN": "⚠️", "FAIL": "❌"}.get(row["status"], "❓")
            st.markdown(f"{icon} **{row['check_name']}**: {row['details']}")
    else:
        st.info("No quality check results yet. Run stockpulse_validate.")
except Exception:
    st.info("Quality checks table not yet populated.")

# Latest Prices Table
st.header("📋 Latest Prices")
with engine.connect() as conn:
    latest = pd.read_sql(
        text(
            f"SELECT symbol, trade_date, close_price, daily_return, "
            f"ma_7, ma_30, volatility_30, volume_ratio "
            f"FROM analytics.daily_metrics "
            f"WHERE trade_date = (SELECT MAX(trade_date) FROM analytics.daily_metrics) "
            f"AND symbol IN ({symbol_list}) ORDER BY symbol"
        ),
        conn,
    )
if not latest.empty:
    display = latest.copy()
    display["daily_return"] = display["daily_return"].apply(
        lambda x: f"{x:.2%}" if pd.notna(x) else "N/A")
    display["volatility_30"] = display["volatility_30"].apply(
        lambda x: f"{x:.2%}" if pd.notna(x) else "N/A")
    display["volume_ratio"] = display["volume_ratio"].apply(
        lambda x: f"{x:.1f}x" if pd.notna(x) else "N/A")
    st.dataframe(display, use_container_width=True)

st.markdown("---")
st.caption("StockPulse — Built with Apache Airflow & Streamlit | "
           "Airflow: Zero to Hero, Chapter 16")
