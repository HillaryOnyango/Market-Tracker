"""Data quality checks for market price rows (pure Python, no Airflow imports, easy to test)."""
from __future__ import annotations

import math
from datetime import date, datetime
from typing import Iterable

EXPECTED_CRYPTO = 10          # top-10 cryptos: must all be present
MIN_STOCKS = 18               # of 20 tracked; tolerate a couple of missing tickers
MAX_ABS_CHANGE_PCT = 50.0     # a >50% one-day move is far more likely a bad feed than a real move
MAX_STOCK_AGE_DAYS = 5        # covers weekends and long holidays
REQUIRED_FIELDS = ("asset_type", "symbol", "snapshot_date", "price_usd")


def _num(value):
    """Return value as float, or None if missing / NaN / not numeric."""
    if value is None:
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) else f


def _as_date(value) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def validate_rows(crypto: list[dict], stocks: list[dict], today: date | None = None) -> list[str]:
    """Return a list of human-readable problems. An empty list means the data is clean."""
    today = today or date.today()
    problems: list[str] = []

    if len(crypto) != EXPECTED_CRYPTO:
        problems.append(f"crypto: expected {EXPECTED_CRYPTO} rows, got {len(crypto)}")
    if len(stocks) < MIN_STOCKS:
        problems.append(f"stock: expected at least {MIN_STOCKS} rows, got {len(stocks)}")

    for label, rows in (("crypto", crypto), ("stock", stocks)):
        problems += _check_group(label, rows, today)
    return problems


def _check_group(label: str, rows: Iterable[dict], today: date) -> list[str]:
    problems: list[str] = []
    seen: set[str] = set()

    for r in rows:
        sym = r.get("symbol") or "?"
        tag = f"{label} {sym}"

        missing = [f for f in REQUIRED_FIELDS if r.get(f) in (None, "")]
        if missing:
            problems.append(f"{tag}: missing {', '.join(missing)}")
            continue

        if r["asset_type"] != label:
            problems.append(f"{tag}: asset_type is '{r['asset_type']}', expected '{label}'")
        if sym in seen:
            problems.append(f"{tag}: duplicate symbol")
        seen.add(sym)

        price = _num(r["price_usd"])
        if price is None or price <= 0:
            problems.append(f"{tag}: invalid price {r['price_usd']!r}")

        change = _num(r.get("change_24h_pct"))
        if change is not None and abs(change) > MAX_ABS_CHANGE_PCT:
            problems.append(f"{tag}: suspicious 24h change {change:+.2f}% (limit ±{MAX_ABS_CHANGE_PCT:.0f}%)")

        volume = _num(r.get("volume_24h"))
        if volume is not None and volume < 0:
            problems.append(f"{tag}: negative volume {volume}")

        d = _as_date(r["snapshot_date"])
        if d is None:
            problems.append(f"{tag}: unreadable date {r['snapshot_date']!r}")
        elif d > today:
            problems.append(f"{tag}: snapshot date {d} is in the future")
        elif label == "stock" and (today - d).days > MAX_STOCK_AGE_DAYS:
            problems.append(f"{tag}: stale data, latest date {d} is {(today - d).days} days old")

    return problems
