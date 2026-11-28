import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))

from market_checks import validate_rows  # noqa: E402

TODAY = date(2026, 11, 27)  # a Friday


def crypto_rows(n=10):
    return [
        {"asset_type": "crypto", "symbol": f"C{i}", "snapshot_date": "2026-11-27",
         "price_usd": 100.0 + i, "change_24h_pct": 1.5, "volume_24h": 1e6}
        for i in range(n)
    ]


def stock_rows(n=20, day="2026-11-27"):
    return [
        {"asset_type": "stock", "symbol": f"S{i}", "snapshot_date": day,
         "price_usd": 50.0 + i, "change_24h_pct": -0.5, "volume_24h": 1e6}
        for i in range(n)
    ]


def test_clean_data_passes():
    assert validate_rows(crypto_rows(), stock_rows(), TODAY) == []


def test_weekend_stock_data_is_not_stale():
    assert validate_rows(crypto_rows(), stock_rows(day="2026-11-23"), TODAY) == []


def test_too_few_cryptos():
    problems = validate_rows(crypto_rows(9), stock_rows(), TODAY)
    assert any("expected 10" in p for p in problems)


def test_too_few_stocks():
    problems = validate_rows(crypto_rows(), stock_rows(15), TODAY)
    assert any("at least 18" in p for p in problems)


def test_two_missing_stocks_are_tolerated():
    assert validate_rows(crypto_rows(), stock_rows(18), TODAY) == []


def test_non_positive_and_nan_prices():
    c = crypto_rows()
    c[0]["price_usd"] = 0
    c[1]["price_usd"] = float("nan")
    problems = validate_rows(c, stock_rows(), TODAY)
    assert sum("invalid price" in p for p in problems) == 2


def test_missing_price_field():
    s = stock_rows()
    s[0]["price_usd"] = None
    assert any("missing price_usd" in p for p in validate_rows(crypto_rows(), s, TODAY))


def test_extreme_move_flagged():
    c = crypto_rows()
    c[3]["change_24h_pct"] = -72.0
    assert any("suspicious" in p for p in validate_rows(c, stock_rows(), TODAY))


def test_duplicate_symbol():
    s = stock_rows()
    s[1]["symbol"] = s[0]["symbol"]
    assert any("duplicate" in p for p in validate_rows(crypto_rows(), s, TODAY))


def test_stale_stock_data():
    problems = validate_rows(crypto_rows(), stock_rows(day="2026-11-10"), TODAY)
    assert any("stale" in p for p in problems)


def test_future_date():
    problems = validate_rows(crypto_rows(), stock_rows(day="2026-12-30"), TODAY)
    assert any("in the future" in p for p in problems)


def test_negative_volume():
    s = stock_rows()
    s[0]["volume_24h"] = -5
    assert any("negative volume" in p for p in validate_rows(crypto_rows(), s, TODAY))
