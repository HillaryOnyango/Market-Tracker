import os

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text

st.set_page_config(page_title="Market Tracker", page_icon="📈", layout="wide")

DB_URL = os.environ["MARKET_DB_URL"]


@st.cache_resource
def get_engine():
    return create_engine(DB_URL, pool_pre_ping=True)


@st.cache_data(ttl=300)
def load_prices() -> pd.DataFrame:
    query = text(
        "SELECT asset_type, symbol, name, snapshot_date, price_usd, "
        "change_24h_pct, market_cap, volume_24h FROM prices ORDER BY snapshot_date"
    )
    try:
        with get_engine().connect() as conn:
            df = pd.read_sql(query, conn)
    except Exception:
        return pd.DataFrame()
    for col in ["price_usd", "change_24h_pct", "market_cap", "volume_24h"]:
        df[col] = pd.to_numeric(df[col])
    df["snapshot_date"] = pd.to_datetime(df["snapshot_date"])
    return df


st.title("📈 Daily Market Tracker")
st.caption("Top 10 cryptocurrencies and 20 major stocks · refreshed daily by Apache Airflow")

df = load_prices()
if df.empty:
    st.info(
        "No data yet. Open Airflow at http://localhost:8080, unpause the "
        "`market_prices_daily` DAG and trigger a run."
    )
    st.stop()

latest_date = df["snapshot_date"].max()
st.sidebar.header("Filters")
asset_type = st.sidebar.radio("Asset class", ["crypto", "stock"], format_func=str.title)
subset = df[df["asset_type"] == asset_type]
symbols = sorted(subset["symbol"].unique())
selected = st.sidebar.multiselect("Symbols", symbols, default=symbols[:5])
st.sidebar.caption(f"Latest snapshot: {latest_date:%Y-%m-%d}")
if st.sidebar.button("Refresh data"):
    st.cache_data.clear()
    st.rerun()

# --- Latest snapshot table ---
latest = subset[subset["snapshot_date"] == subset["snapshot_date"].max()].copy()
st.subheader(f"Latest prices — {asset_type.title()}")
table = latest[["symbol", "name", "price_usd", "change_24h_pct", "volume_24h"]].rename(
    columns={
        "symbol": "Symbol", "name": "Name", "price_usd": "Price (USD)",
        "change_24h_pct": "24h change (%)", "volume_24h": "Volume",
    }
)
st.dataframe(
    table.sort_values("Symbol"),
    hide_index=True,
    use_container_width=True,
    column_config={
        "Price (USD)": st.column_config.NumberColumn(format="$%.2f"),
        "24h change (%)": st.column_config.NumberColumn(format="%.2f%%"),
        "Volume": st.column_config.NumberColumn(format="%d"),
    },
)

# --- Biggest movers ---
movers = latest.dropna(subset=["change_24h_pct"])
if not movers.empty:
    c1, c2 = st.columns(2)
    top = movers.loc[movers["change_24h_pct"].idxmax()]
    bottom = movers.loc[movers["change_24h_pct"].idxmin()]
    c1.metric(f"Top gainer: {top['symbol']}", f"${top['price_usd']:,.2f}", f"{top['change_24h_pct']:.2f}%")
    c2.metric(f"Top loser: {bottom['symbol']}", f"${bottom['price_usd']:,.2f}", f"{bottom['change_24h_pct']:.2f}%")

# --- History chart ---
st.subheader("Price history")
hist = subset[subset["symbol"].isin(selected)]
if hist.empty:
    st.warning("Select at least one symbol.")
else:
    normalize = st.checkbox("Normalize to 100 at start (compare performance)", value=len(selected) > 1)
    plot_df = hist.copy()
    y = "price_usd"
    if normalize:
        first = plot_df.sort_values("snapshot_date").groupby("symbol")["price_usd"].transform("first")
        plot_df["indexed"] = plot_df["price_usd"] / first * 100
        y = "indexed"
    fig = px.line(plot_df, x="snapshot_date", y=y, color="symbol", markers=True)
    fig.update_layout(xaxis_title=None, yaxis_title="Index (start = 100)" if normalize else "USD",
                      legend_title=None, margin=dict(l=0, r=0, t=10, b=0))
    st.plotly_chart(fig, use_container_width=True)
    if hist["snapshot_date"].nunique() < 2:
        st.caption("Only one day of data so far — history builds up with each daily run.")
