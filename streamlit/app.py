import os

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import create_engine, text

import analytics as an

st.set_page_config(page_title="Market Tracker", page_icon="📈", layout="wide")

DB_URL = os.environ["MARKET_DB_URL"]
PALETTE = px.colors.qualitative.Bold
UP, DOWN = "#2ecc71", "#e74c3c"
TYPE_COLORS = {"crypto": "#F7931A", "stock": "#4C78A8"}
WINDOW_OPTIONS = [30, 60, 90, 180, 250]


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
    except Exception as exc:
        st.error(f"Could not read from the database: {exc}")
        return pd.DataFrame()
    for col in ["price_usd", "change_24h_pct", "market_cap", "volume_24h"]:
        df[col] = pd.to_numeric(df[col])
    df["snapshot_date"] = pd.to_datetime(df["snapshot_date"])
    return df


@st.cache_data(ttl=300)
def compute_analytics(df: pd.DataFrame):
    prices = an.price_matrix(df)
    crypto, stocks = an.split_symbols(df)
    returns = an.trading_returns(prices, stocks)
    return prices, crypto, stocks, returns


st.title("📈 Daily Market Tracker")
st.caption("Top 10 cryptocurrencies and 20 major stocks · refreshed daily by Apache Airflow")

df = load_prices()
if df.empty:
    st.info(
        "No data yet. Open Airflow at http://localhost:8080, unpause the "
        "`market_prices_daily` DAG and trigger a run."
    )
    st.stop()

# ---------------- Sidebar ----------------
st.sidebar.header("Filters")
asset_type = st.sidebar.radio("Asset class", ["crypto", "stock"], format_func=str.title)
subset = df[df["asset_type"] == asset_type]
symbols = sorted(subset["symbol"].unique())
selected = st.sidebar.multiselect("Symbols", symbols, default=symbols[:5])

min_d, max_d = subset["snapshot_date"].min().date(), subset["snapshot_date"].max().date()
n_days_total = subset["snapshot_date"].nunique()
start_d, end_d = min_d, max_d
if n_days_total > 1:
    picked = st.sidebar.date_input("Date range", (min_d, max_d), min_value=min_d, max_value=max_d)
    if isinstance(picked, (tuple, list)) and len(picked) == 2:
        start_d, end_d = picked

view = st.sidebar.radio(
    "Chart view",
    ["Price (USD)", "Normalized (start = 100)", "% change since start"],
    index=1,
    disabled=n_days_total < 2,
)

st.sidebar.divider()
st.sidebar.subheader("Analysis")
window = st.sidebar.selectbox(
    "Window (trading days)", WINDOW_OPTIONS, index=2,
    help="Used by the Risk & return and Correlation tabs.",
)
st.sidebar.caption(f"Latest snapshot: {max_d:%Y-%m-%d}")
if st.sidebar.button("Refresh data"):
    st.cache_data.clear()
    st.rerun()

prices, crypto_syms, stock_syms, returns = compute_analytics(df)
window_df = subset[(subset["snapshot_date"].dt.date >= start_d) & (subset["snapshot_date"].dt.date <= end_d)]
latest = subset[subset["snapshot_date"] == subset["snapshot_date"].max()].copy()
type_of = df.drop_duplicates("symbol").set_index("symbol")["asset_type"]

tab_overview, tab_trends, tab_risk, tab_corr = st.tabs(
    ["Overview", "Trends", "Risk & return", "Correlation"]
)

# =============================== Overview ===============================
with tab_overview:
    movers = latest.dropna(subset=["change_24h_pct"])
    if not movers.empty:
        top = movers.loc[movers["change_24h_pct"].idxmax()]
        bottom = movers.loc[movers["change_24h_pct"].idxmin()]
        avg = movers["change_24h_pct"].mean()
        c1, c2, c3 = st.columns(3)
        c1.metric(f"Top gainer · {top['symbol']}", f"${top['price_usd']:,.2f}", f"{top['change_24h_pct']:+.2f}%")
        c2.metric(f"Top loser · {bottom['symbol']}", f"${bottom['price_usd']:,.2f}", f"{bottom['change_24h_pct']:+.2f}%")
        c3.metric(f"Average move · {len(movers)} assets", f"{avg:+.2f}%")

    st.subheader("Price history")
    hist = window_df[window_df["symbol"].isin(selected)].sort_values("snapshot_date")
    n_days = hist["snapshot_date"].nunique()

    if not selected:
        st.warning("Select at least one symbol in the sidebar.")
    elif n_days < 2:
        st.info(
            "Only one day of data so far, so there is no line to draw yet. Here is today's 24h "
            "move instead. Trigger the **market_prices_backfill** DAG in Airflow to load history."
        )
        today = latest[latest["symbol"].isin(selected)].dropna(subset=["change_24h_pct"]).sort_values("change_24h_pct")
        fig = go.Figure(go.Bar(
            x=today["change_24h_pct"], y=today["symbol"], orientation="h",
            marker_color=[UP if v >= 0 else DOWN for v in today["change_24h_pct"]],
            hovertemplate="%{y}: %{x:+.2f}%<extra></extra>",
        ))
        fig.update_layout(xaxis_title="24h change (%)", yaxis_title=None, margin=dict(l=0, r=0, t=10, b=0), height=380)
        st.plotly_chart(fig, width="stretch")
    else:
        plot_df = hist.copy()
        first = plot_df.groupby("symbol")["price_usd"].transform("first")
        if view.startswith("Normalized"):
            plot_df["y"] = plot_df["price_usd"] / first * 100
            y_title, hover_fmt = "Index (start = 100)", "%{y:,.2f}"
        elif view.startswith("%"):
            plot_df["y"] = (plot_df["price_usd"] / first - 1) * 100
            y_title, hover_fmt = "Change since start (%)", "%{y:+.2f}%"
        else:
            plot_df["y"] = plot_df["price_usd"]
            y_title, hover_fmt = "USD", "$%{y:,.2f}"

        fig = px.line(plot_df, x="snapshot_date", y="y", color="symbol", color_discrete_sequence=PALETTE)
        fig.update_traces(
            line=dict(width=2.2),
            mode="lines+markers" if n_days <= 31 else "lines",
            marker=dict(size=5),
            hovertemplate=hover_fmt + "<extra>%{fullData.name}</extra>",
        )
        if view.startswith(("Normalized", "%")):
            baseline = 100 if view.startswith("Normalized") else 0
            fig.add_hline(y=baseline, line_dash="dot", line_color="gray", opacity=0.6)
        buttons = [
            dict(count=7, label="1W", step="day", stepmode="backward"),
            dict(count=1, label="1M", step="month", stepmode="backward"),
            dict(count=3, label="3M", step="month", stepmode="backward"),
            dict(count=6, label="6M", step="month", stepmode="backward"),
            dict(step="all", label="All"),
        ]
        fig.update_xaxes(
            tickformat="%b %d\n%Y", showspikes=True, spikemode="across", spikethickness=1,
            rangeselector=dict(buttons=buttons, x=1, xanchor="right") if n_days > 7 else None,
        )
        fig.update_yaxes(title=y_title, showgrid=True, gridcolor="rgba(128,128,128,0.2)", zeroline=False)
        fig.update_layout(
            hovermode="x unified", xaxis_title=None, legend_title=None, height=520,
            legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0),
            margin=dict(l=0, r=0, t=40, b=0),
        )
        st.plotly_chart(fig, width="stretch")

    st.subheader(f"Latest prices — {asset_type.title()}")
    trend = window_df.sort_values("snapshot_date").groupby("symbol")["price_usd"].apply(list)
    table = latest[["symbol", "name", "price_usd", "change_24h_pct", "volume_24h"]].copy()
    table["trend"] = table["symbol"].map(trend)
    table = table.rename(columns={
        "symbol": "Symbol", "name": "Name", "price_usd": "Price (USD)",
        "change_24h_pct": "24h change (%)", "volume_24h": "Volume", "trend": "Trend",
    })
    st.dataframe(
        table.sort_values("Symbol"),
        hide_index=True,
        width="stretch",
        column_config={
            "Price (USD)": st.column_config.NumberColumn(format="$%.2f"),
            "24h change (%)": st.column_config.NumberColumn(format="%.2f%%"),
            "Volume": st.column_config.NumberColumn(format="%d"),
            "Trend": st.column_config.LineChartColumn(help="Price over the selected date range"),
        },
    )

# ================================ Trends ================================
with tab_trends:
    st.subheader("Trend with moving averages")
    all_symbols = crypto_syms + stock_syms
    default_sym = selected[0] if selected else all_symbols[0]
    c1, c2 = st.columns([1, 2])
    sym = c1.selectbox("Asset", all_symbols, index=all_symbols.index(default_sym))
    chosen_ma = c2.multiselect(
        "Moving averages", list(an.MA_WINDOWS), default=[7, 30],
        format_func=lambda w: f"{w}-day",
    )

    series = prices[sym].dropna()
    if len(series) < 8:
        st.info(f"{sym} has only {len(series)} day(s) of history, which is too little for a moving average. "
                "Run the backfill DAG, or wait for more daily runs.")
    else:
        ma = an.moving_averages(series, windows=tuple(chosen_ma)) if chosen_ma else pd.DataFrame(index=series.index)
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=series.index, y=series, name="Price", line=dict(width=2.4, color=TYPE_COLORS[type_of[sym]]),
            hovertemplate="$%{y:,.2f}<extra>Price</extra>",
        ))
        dashes = {7: "solid", 30: "dash", 90: "dot"}
        colors = {7: "#2ecc71", 30: "#9b59b6", 90: "#e74c3c"}
        for w in chosen_ma:
            col = f"SMA {w}"
            if col in ma and ma[col].notna().any():
                fig.add_trace(go.Scatter(
                    x=ma.index, y=ma[col], name=f"{w}-day average",
                    line=dict(width=1.8, dash=dashes[w], color=colors[w]),
                    hovertemplate="$%{y:,.2f}<extra>" + f"{w}-day avg</extra>",
                ))
        fig.update_xaxes(
            showspikes=True, spikemode="across", spikethickness=1,
            rangeselector=dict(x=1, xanchor="right", buttons=[
                dict(count=1, label="1M", step="month", stepmode="backward"),
                dict(count=3, label="3M", step="month", stepmode="backward"),
                dict(count=6, label="6M", step="month", stepmode="backward"),
                dict(step="all", label="All"),
            ]),
        )
        fig.update_yaxes(title="USD", showgrid=True, gridcolor="rgba(128,128,128,0.2)")
        fig.update_layout(
            hovermode="x unified", height=500, margin=dict(l=0, r=0, t=40, b=0),
            legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0),
        )
        st.plotly_chart(fig, width="stretch")

        pr = an.period_returns(prices[[sym]]).loc[sym]
        vol = an.annualized_volatility(returns[[sym]], window=window).get(sym)
        m = st.columns(5)
        m[0].metric("Last price", f"${series.iloc[-1]:,.2f}")
        for i, d in enumerate(an.RETURN_PERIODS, start=1):
            v = pr[f"{d}d"]
            m[i].metric(f"{d}-day return", "n/a" if pd.isna(v) else f"{v:+.2f}%")
        m[4].metric(f"Volatility ({window}d, annualised)", "n/a" if vol is None else f"{vol:.1f}%")
        st.caption("Moving averages smooth out day-to-day noise. When the price crosses above a longer "
                   "average it is often read as an upward trend, and below as a downward one. This is "
                   "descriptive, not a trading signal.")

# ============================= Risk & return =============================
with tab_risk:
    st.subheader(f"Risk and return · last {window} trading days")
    vol = an.annualized_volatility(returns, window=window)
    ret = an.window_return(returns, window)
    if vol.empty:
        st.info("Not enough history yet to measure volatility. Run the backfill DAG to load a year of prices.")
    else:
        risk = pd.DataFrame({"volatility": vol, "return": ret}).dropna()
        risk["type"] = risk.index.map(type_of)
        risk = risk.reset_index(names="symbol")

        left, right = st.columns(2)
        with left:
            st.markdown("**Volatility ranking** (annualised, higher = riskier)")
            bar = px.bar(
                risk.sort_values("volatility"), x="volatility", y="symbol", orientation="h",
                color="type", color_discrete_map=TYPE_COLORS,
            )
            bar.update_traces(hovertemplate="%{y}: %{x:.1f}%<extra></extra>")
            bar.update_layout(
                xaxis_title="Annualised volatility (%)", yaxis_title=None, legend_title=None,
                height=max(380, 22 * len(risk)), margin=dict(l=0, r=0, t=10, b=0),
                legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0),
            )
            st.plotly_chart(bar, width="stretch")
        with right:
            st.markdown("**Risk versus reward** (hover for any asset)")
            # Label every crypto, but only the standout stocks, so the stock cluster stays readable.
            stk = risk[risk["type"] == "stock"]
            standout = set(stk.nlargest(3, "return")["symbol"]) | set(stk.nsmallest(3, "return")["symbol"]) \
                | set(stk.nlargest(2, "volatility")["symbol"])
            risk["label"] = [s if (t == "crypto" or s in standout) else "" for s, t in zip(risk["symbol"], risk["type"])]
            risk["name"] = risk["symbol"]
            sc = px.scatter(
                risk, x="volatility", y="return", color="type", text="label", hover_name="name",
                hover_data={"label": False, "name": False, "volatility": ":.1f", "return": ":+.1f", "type": False},
                color_discrete_map=TYPE_COLORS,
            )
            sc.update_traces(textposition="top center", textfont=dict(size=10), marker=dict(size=9))
            sc.add_hline(y=0, line_dash="dot", line_color="gray", opacity=0.6)
            sc.update_layout(
                xaxis_title="Annualised volatility (%)", yaxis_title=f"Return over {window} trading days (%)",
                legend_title=None, height=max(380, 22 * len(risk)), margin=dict(l=0, r=0, t=10, b=0),
                legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0),
            )
            st.plotly_chart(sc, width="stretch")

    st.markdown("**Performance by period**")
    perf = an.period_returns(prices)
    perf.insert(0, "type", perf.index.map(type_of))
    perf["volatility"] = vol.reindex(perf.index)
    perf = perf.reset_index(names="Symbol").rename(columns={
        "type": "Class", "7d": "7 days", "30d": "30 days", "90d": "90 days", "volatility": f"Volatility ({window}d)",
    })
    st.dataframe(
        perf.sort_values("30 days", ascending=False, na_position="last"),
        hide_index=True, width="stretch",
        column_config={
            "7 days": st.column_config.NumberColumn(format="%+.2f%%"),
            "30 days": st.column_config.NumberColumn(format="%+.2f%%"),
            "90 days": st.column_config.NumberColumn(format="%+.2f%%"),
            f"Volatility ({window}d)": st.column_config.NumberColumn(format="%.1f%%"),
        },
    )
    st.caption("Volatility is the standard deviation of returns, annualised (×√252). Returns are measured between "
               "stock trading days so crypto and stocks are compared over the same spans. "
               "n/a means the asset has too little history.")

# ============================== Correlation ==============================
with tab_corr:
    st.subheader(f"Correlation of daily returns · last {window} trading days")
    recent = returns.tail(window)
    if len(recent) < an.MIN_OBS:
        st.info(f"Need at least {an.MIN_OBS} days of history; there are {len(recent)}. "
                "Run the backfill DAG to load a year of prices.")
    else:
        corr = an.correlation_matrix(recent)
        order = [s for s in crypto_syms + stock_syms if s in corr.index]
        corr = corr.loc[order, order]

        a, b, c = st.columns(3)
        cc = an.average_correlation(corr, crypto_syms, crypto_syms)
        ss = an.average_correlation(corr, stock_syms, stock_syms)
        cs = an.average_correlation(corr, crypto_syms, stock_syms)
        fmt = lambda v: "n/a" if pd.isna(v) else f"{v:+.2f}"  # noqa: E731
        a.metric("Crypto vs stocks (average)", fmt(cs))
        b.metric("Among cryptos (average)", fmt(cc))
        c.metric("Among stocks (average)", fmt(ss))

        heat = go.Figure(go.Heatmap(
            z=corr.values, x=corr.columns, y=corr.index, zmin=-1, zmax=1, zmid=0,
            colorscale="RdBu", colorbar=dict(title="Correlation"),
            text=corr.round(2).values, texttemplate="%{text}", textfont=dict(size=9),
            hovertemplate="%{y} vs %{x}: %{z:.2f}<extra></extra>",
        ))
        heat.update_yaxes(autorange="reversed", title=None)
        heat.update_xaxes(title=None, side="top", tickangle=-45)
        heat.update_layout(height=max(520, 24 * len(corr)), margin=dict(l=0, r=0, t=60, b=0))
        st.plotly_chart(heat, width="stretch")
        n_crypto = sum(s in crypto_syms for s in order)
        st.caption(f"Cryptos come first ({n_crypto}), then stocks. Values near +1 move together, near 0 are "
                   "unrelated, and near −1 move in opposite directions. Assets with too little history are left out.")

        st.markdown("**Do cryptos move with stocks? Rolling 30-day correlation of two equal-weight baskets**")
        roll = an.rolling_basket_correlation(returns, crypto_syms, stock_syms, window=30)
        if roll.empty:
            st.info("Not enough overlapping history to draw the rolling correlation yet.")
        else:
            line = go.Figure(go.Scatter(
                x=roll.index, y=roll, mode="lines", line=dict(width=2.4, color="#9b59b6"),
                hovertemplate="%{x|%b %d, %Y}: %{y:+.2f}<extra></extra>",
            ))
            line.add_hline(y=0, line_dash="dot", line_color="gray", opacity=0.6)
            line.update_yaxes(range=[-1, 1], title="Correlation", showgrid=True, gridcolor="rgba(128,128,128,0.2)")
            line.update_xaxes(title=None, showspikes=True, spikemode="across", spikethickness=1)
            line.update_layout(height=360, hovermode="x unified", margin=dict(l=0, r=0, t=10, b=0))
            st.plotly_chart(line, width="stretch")
            st.caption("Each basket is the average daily return of its assets. Correlation changes over time, "
                       "and tends to rise in market stress.")
