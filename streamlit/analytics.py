"""Derived analytics for the market tracker: pure pandas, no Streamlit or database imports.

Conventions
-----------
* `prices` is a DataFrame indexed by date with one column per symbol (see `price_matrix`).
* Stocks trade on weekdays only, crypto every day. To compare them fairly, returns are computed
  on the *stock trading dates* for every asset, so a Monday return covers the same span for both.
* Volatility is annualised with 252 periods because returns are on trading dates.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

TRADING_DAYS_PER_YEAR = 252
MA_WINDOWS = (7, 30, 90)
RETURN_PERIODS = (7, 30, 90)   # calendar days
MIN_OBS = 20                   # minimum observations before a statistic is reported


def price_matrix(df: pd.DataFrame) -> pd.DataFrame:
    """Long table (snapshot_date, symbol, price_usd) -> date x symbol matrix of prices."""
    out = df.pivot_table(index="snapshot_date", columns="symbol", values="price_usd", aggfunc="last")
    out.index = pd.to_datetime(out.index)
    return out.sort_index()


def split_symbols(df: pd.DataFrame) -> tuple[list[str], list[str]]:
    """Return (crypto_symbols, stock_symbols), each sorted."""
    types = df.drop_duplicates("symbol").set_index("symbol")["asset_type"]
    return sorted(types[types == "crypto"].index), sorted(types[types == "stock"].index)


def trading_returns(prices: pd.DataFrame, stock_symbols: list[str]) -> pd.DataFrame:
    """Simple returns for every asset, measured between consecutive stock trading dates."""
    cols = [s for s in stock_symbols if s in prices.columns]
    dates = prices[cols].dropna(how="all").index if cols else prices.index
    aligned = prices.loc[prices.index.intersection(dates)]
    return aligned.pct_change(fill_method=None).iloc[1:]


def moving_averages(series: pd.Series, windows=MA_WINDOWS) -> pd.DataFrame:
    """Simple moving averages (in observations) of a price series."""
    s = series.dropna()
    return pd.DataFrame({f"SMA {w}": s.rolling(w, min_periods=w).mean() for w in windows})


def annualized_volatility(returns: pd.DataFrame, window: int | None = None, min_obs: int = 10) -> pd.Series:
    """Annualised standard deviation of returns, in percent, over the last `window` observations."""
    r = returns.tail(window) if window else returns
    vol = r.std() * np.sqrt(TRADING_DAYS_PER_YEAR) * 100
    return vol.where(r.count() >= min_obs).dropna()


def window_return(returns: pd.DataFrame, window: int, min_obs: int = 10) -> pd.Series:
    """Compounded return, in percent, over the last `window` observations."""
    r = returns.tail(window)
    total = (1 + r).prod(min_count=1) - 1
    return (total * 100).where(r.count() >= min_obs).dropna()


def period_returns(prices: pd.DataFrame, periods=RETURN_PERIODS) -> pd.DataFrame:
    """Return over the last N calendar days per symbol, in percent. NaN if history is too short."""
    out = {}
    for sym in prices.columns:
        s = prices[sym].dropna()
        row = {}
        for d in periods:
            val = np.nan
            if len(s):
                base_date = s.index[-1] - pd.Timedelta(days=d)
                if s.index[0] <= base_date:
                    base = s.loc[:base_date].iloc[-1]
                    if base > 0:
                        val = (s.iloc[-1] / base - 1) * 100
            row[f"{d}d"] = val
        out[sym] = row
    return pd.DataFrame(out).T


def correlation_matrix(returns: pd.DataFrame, min_obs: int = MIN_OBS) -> pd.DataFrame:
    """Pairwise correlation of returns; pairs with fewer than `min_obs` shared observations are NaN."""
    return returns.corr(min_periods=min_obs).dropna(how="all").dropna(axis=1, how="all")


def basket_returns(returns: pd.DataFrame, symbols: list[str]) -> pd.Series:
    """Equal-weight average return of a group of symbols (missing values ignored per day)."""
    cols = [s for s in symbols if s in returns.columns]
    if not cols:
        return pd.Series(dtype=float)
    return returns[cols].mean(axis=1, skipna=True).dropna()


def rolling_basket_correlation(
    returns: pd.DataFrame, crypto: list[str], stocks: list[str], window: int = 30, min_obs: int = MIN_OBS
) -> pd.Series:
    """Rolling correlation between the equal-weight crypto basket and the equal-weight stock basket."""
    c, s = basket_returns(returns, crypto), basket_returns(returns, stocks)
    if c.empty or s.empty:
        return pd.Series(dtype=float)
    both = pd.concat([c, s], axis=1, keys=["c", "s"]).dropna()
    return both["c"].rolling(window, min_periods=min(min_obs, window)).corr(both["s"]).dropna()


def average_correlation(corr: pd.DataFrame, group_a: list[str], group_b: list[str]) -> float:
    """Mean pairwise correlation between two groups (a self-pair, correlation 1, is excluded)."""
    a = [x for x in group_a if x in corr.index]
    b = [x for x in group_b if x in corr.columns]
    if not a or not b:
        return float("nan")
    block = corr.loc[a, b]
    values = [
        block.loc[i, j] for i in a for j in b if i != j and not pd.isna(block.loc[i, j])
    ]
    return float(np.mean(values)) if values else float("nan")
