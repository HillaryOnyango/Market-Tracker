import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "streamlit"))

import analytics as an  # noqa: E402


def long_frame(series_by_symbol, types):
    rows = []
    for sym, s in series_by_symbol.items():
        for d, p in s.items():
            rows.append({"asset_type": types[sym], "symbol": sym, "snapshot_date": d, "price_usd": p})
    return pd.DataFrame(rows)


@pytest.fixture
def market():
    """60 calendar days. Stock S trades on weekdays only; crypto C every day."""
    cal = pd.date_range("2026-01-01", periods=60, freq="D")
    biz = cal[cal.dayofweek < 5]
    c = pd.Series(np.linspace(100, 160, len(cal)), index=cal)
    s = pd.Series(np.linspace(50, 80, len(biz)), index=biz)
    df = long_frame({"C": c, "S": s}, {"C": "crypto", "S": "stock"})
    return df, c, s


def test_price_matrix_shape_and_order(market):
    df, c, s = market
    pm = an.price_matrix(df.sample(frac=1, random_state=1))
    assert list(pm.columns) == ["C", "S"]
    assert pm.index.is_monotonic_increasing
    assert pm["S"].dropna().shape[0] == len(s)


def test_split_symbols(market):
    df, *_ = market
    assert an.split_symbols(df) == (["C"], ["S"])


def test_returns_use_stock_trading_dates(market):
    df, c, s = market
    pm = an.price_matrix(df)
    r = an.trading_returns(pm, ["S"])
    assert set(r.index) <= set(s.index)            # no weekend rows
    monday = s.index[s.index.dayofweek == 0][1]
    friday = monday - pd.Timedelta(days=3)
    expected = c[monday] / c[friday] - 1           # crypto return spans the whole weekend
    assert r.loc[monday, "C"] == pytest.approx(expected)


def test_moving_average_values_and_warmup():
    s = pd.Series(range(1, 11), index=pd.date_range("2026-01-01", periods=10))
    ma = an.moving_averages(s, windows=(3, 5))
    assert pd.isna(ma["SMA 3"].iloc[1])
    assert ma["SMA 3"].iloc[2] == pytest.approx(2.0)
    assert ma["SMA 5"].iloc[-1] == pytest.approx(8.0)


def test_constant_growth_has_zero_volatility():
    idx = pd.date_range("2026-01-01", periods=40, freq="B")
    prices = pd.DataFrame({"X": 100 * 1.01 ** np.arange(40)}, index=idx)
    r = an.trading_returns(prices, ["X"])
    assert an.annualized_volatility(r, window=30)["X"] == pytest.approx(0.0, abs=1e-9)


def test_volatility_matches_definition():
    rng = np.random.default_rng(0)
    r = pd.DataFrame({"X": rng.normal(0, 0.02, 100)}, index=pd.date_range("2026-01-01", periods=100, freq="B"))
    expected = r["X"].tail(60).std() * np.sqrt(252) * 100
    assert an.annualized_volatility(r, window=60)["X"] == pytest.approx(expected)


def test_volatility_needs_enough_observations():
    r = pd.DataFrame({"X": [0.01, -0.01, 0.02]}, index=pd.date_range("2026-01-01", periods=3))
    assert an.annualized_volatility(r).empty


def test_window_return_compounds():
    r = pd.DataFrame({"X": [0.10] * 12}, index=pd.date_range("2026-01-01", periods=12, freq="B"))
    assert an.window_return(r, 12)["X"] == pytest.approx((1.1 ** 12 - 1) * 100)


def test_period_returns_exact_and_short_history():
    idx = pd.date_range("2026-01-01", periods=40, freq="D")
    prices = pd.DataFrame({"X": np.arange(100.0, 140.0), "NEW": [np.nan] * 35 + [10, 11, 12, 13, 14]}, index=idx)
    pr = an.period_returns(prices)
    assert pr.loc["X", "7d"] == pytest.approx((139 / 132 - 1) * 100)
    assert pr.loc["X", "30d"] == pytest.approx((139 / 109 - 1) * 100)
    assert pd.isna(pr.loc["X", "90d"])             # only 40 days of history
    assert pd.isna(pr.loc["NEW", "7d"])            # new asset: not enough history


def test_correlation_identical_opposite_and_min_obs():
    rng = np.random.default_rng(1)
    base = rng.normal(0, 0.01, 60)
    idx = pd.date_range("2026-01-01", periods=60, freq="B")
    r = pd.DataFrame({"A": base, "B": base, "C": -base, "D": np.where(np.arange(60) < 55, np.nan, base)}, index=idx)
    corr = an.correlation_matrix(r, min_obs=20)
    assert corr.loc["A", "B"] == pytest.approx(1.0)
    assert corr.loc["A", "C"] == pytest.approx(-1.0)
    assert "D" not in corr.columns                  # only 5 observations: dropped, not shown as empty


def test_correlation_keeps_asset_but_blanks_thin_pair():
    rng = np.random.default_rng(3)
    base = rng.normal(0, 0.01, 60)
    idx = pd.date_range("2026-01-01", periods=60, freq="B")
    e = pd.Series(base, index=idx)
    e.iloc[:30] = np.nan                            # E overlaps A for 30 days
    f = pd.Series(base, index=idx)
    f.iloc[:55] = np.nan                            # F overlaps A for only 5 days
    r = pd.DataFrame({"A": base, "E": e, "F": f}, index=idx)
    corr = an.correlation_matrix(r, min_obs=20)
    assert corr.loc["A", "E"] == pytest.approx(1.0)
    assert "F" not in corr.columns


def test_average_correlation_excludes_self_pairs():
    corr = pd.DataFrame(
        [[1, 0.5, 0.2], [0.5, 1, 0.4], [0.2, 0.4, 1]], index=list("abc"), columns=list("abc")
    )
    assert an.average_correlation(corr, ["a", "b"], ["a", "b"]) == pytest.approx(0.5)
    assert an.average_correlation(corr, ["a", "b"], ["c"]) == pytest.approx(0.3)
    assert np.isnan(an.average_correlation(corr, ["a"], ["a"]))
    assert np.isnan(an.average_correlation(corr, [], ["c"]))


def test_rolling_basket_correlation_detects_co_movement():
    rng = np.random.default_rng(2)
    f = rng.normal(0, 0.01, 120)
    idx = pd.date_range("2026-01-01", periods=120, freq="B")
    r = pd.DataFrame({"C1": f, "C2": f, "S1": f * 0.5, "S2": f * 0.8}, index=idx)
    roll = an.rolling_basket_correlation(r, ["C1", "C2"], ["S1", "S2"], window=30)
    assert len(roll) > 50
    assert roll.min() > 0.99
    assert an.rolling_basket_correlation(r, [], ["S1"]).empty
