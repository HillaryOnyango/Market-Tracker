"""Daily market snapshot: top 10 cryptos (CoinGecko) + 20 major stocks (yfinance) -> Postgres."""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

import requests
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from market_checks import validate_rows
from alerts import notify_failure
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

CONN_ID = "market_db"

# 20 major US stocks (large-cap, high-liquidity). Edit freely.
STOCKS = [
    "AAPL", "MSFT", "GOOGL", "AMZN", "NVDA", "META", "TSLA", "BRK-B", "JPM", "V",
    "JNJ", "WMT", "XOM", "UNH", "PG", "MA", "HD", "AVGO", "LLY", "COST",
]

COINGECKO_URL = "https://api.coingecko.com/api/v3/coins/markets"

DDL = """
CREATE TABLE IF NOT EXISTS prices (
    asset_type    TEXT        NOT NULL,           -- 'crypto' | 'stock'
    symbol        TEXT        NOT NULL,
    name          TEXT,
    snapshot_date DATE        NOT NULL,
    price_usd     NUMERIC(20, 6) NOT NULL,
    change_24h_pct NUMERIC(10, 4),
    market_cap    NUMERIC(24, 2),
    volume_24h    NUMERIC(24, 2),
    captured_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_type, symbol, snapshot_date)
);
CREATE INDEX IF NOT EXISTS idx_prices_symbol_date ON prices (symbol, snapshot_date);
"""

UPSERT = """
INSERT INTO prices
    (asset_type, symbol, name, snapshot_date, price_usd, change_24h_pct, market_cap, volume_24h)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (asset_type, symbol, snapshot_date) DO UPDATE SET
    name = EXCLUDED.name,
    price_usd = EXCLUDED.price_usd,
    change_24h_pct = EXCLUDED.change_24h_pct,
    market_cap = EXCLUDED.market_cap,
    volume_24h = EXCLUDED.volume_24h,
    captured_at = now();
"""


@dag(
    dag_id="market_prices_daily",
    description="Daily snapshot of top 10 cryptos and 20 major stocks",
    schedule="0 6 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5), "on_failure_callback": notify_failure},
    tags=["crypto", "stocks", "market"],
)
def market_prices_daily():
    @task
    def create_tables() -> None:
        PostgresHook(postgres_conn_id=CONN_ID).run(DDL)

    @task
    def fetch_crypto() -> list[dict]:
        resp = requests.get(
            COINGECKO_URL,
            params={
                "vs_currency": "usd",
                "order": "market_cap_desc",
                "per_page": 10,
                "page": 1,
                "sparkline": "false",
            },
            timeout=30,
        )
        resp.raise_for_status()
        today = datetime.now(timezone.utc).date().isoformat()
        rows = [
            {
                "asset_type": "crypto",
                "symbol": c["symbol"].upper(),
                "name": c["name"],
                "snapshot_date": today,
                "price_usd": c["current_price"],
                "change_24h_pct": c.get("price_change_percentage_24h"),
                "market_cap": c.get("market_cap"),
                "volume_24h": c.get("total_volume"),
            }
            for c in resp.json()
        ]
        if len(rows) < 10:
            raise ValueError(f"Expected 10 cryptos, got {len(rows)}")
        return rows

    @task
    def fetch_stocks() -> list[dict]:
        import yfinance as yf

        # 5 days of history so we always get the last two trading days (weekends/holidays).
        hist = yf.download(
            STOCKS, period="5d", interval="1d", group_by="ticker",
            auto_adjust=True, progress=False, threads=True,
        )
        rows: list[dict] = []
        for sym in STOCKS:
            try:
                df = hist[sym].dropna(subset=["Close"])
                if df.empty:
                    raise ValueError("no data")
                last = df.iloc[-1]
                change = None
                if len(df) >= 2:
                    prev = float(df.iloc[-2]["Close"])
                    change = (float(last["Close"]) / prev - 1) * 100
                rows.append({
                    "asset_type": "stock",
                    "symbol": sym,
                    "name": sym,
                    "snapshot_date": df.index[-1].date().isoformat(),
                    "price_usd": float(last["Close"]),
                    "change_24h_pct": change,
                    "market_cap": None,
                    "volume_24h": float(last["Volume"]),
                })
            except Exception as exc:  # keep going; one bad ticker shouldn't fail the run
                log.warning("Skipping %s: %s", sym, exc)
        if len(rows) < len(STOCKS) * 0.8:
            raise ValueError(f"Too few stock quotes: {len(rows)}/{len(STOCKS)}")
        return rows

    @task
    def load(crypto: list[dict], stocks: list[dict]) -> int:
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        records = [
            (
                r["asset_type"], r["symbol"], r["name"], r["snapshot_date"],
                r["price_usd"], r["change_24h_pct"], r["market_cap"], r["volume_24h"],
            )
            for r in crypto + stocks
        ]
        conn = hook.get_conn()
        try:
            with conn, conn.cursor() as cur:
                cur.executemany(UPSERT, records)
        finally:
            conn.close()
        log.info("Upserted %d rows", len(records))
        return len(records)

    @task
    def validate(crypto: list[dict], stocks: list[dict]) -> None:
        """Fail the run (and keep bad data out of Postgres) if any quality check trips."""
        problems = validate_rows(crypto, stocks)
        if problems:
            for p in problems:
                log.error("Data quality: %s", p)
            raise AirflowFailException(
                f"{len(problems)} data quality problem(s); nothing was loaded. First: {problems[0]}"
            )
        log.info("Data quality checks passed (%d crypto, %d stock rows)", len(crypto), len(stocks))

    tables = create_tables()
    c, s = fetch_crypto(), fetch_stocks()
    tables >> [c, s]
    validate(c, s) >> load(c, s)


market_prices_daily()


# --------------------------------------------------------------------------------------
# One-off backfill: trigger manually from the Airflow UI to load price history.
# Uses Yahoo Finance for both stocks and cryptos (e.g. BTC-USD). Existing rows are never
# overwritten (ON CONFLICT DO NOTHING), so it is safe to run more than once.
# --------------------------------------------------------------------------------------
BACKFILL_INSERT = """
INSERT INTO prices
    (asset_type, symbol, name, snapshot_date, price_usd, change_24h_pct, market_cap, volume_24h)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (asset_type, symbol, snapshot_date) DO NOTHING;
"""

DEFAULT_CRYPTO = ["BTC", "ETH", "USDT", "XRP", "BNB", "SOL", "USDC", "DOGE", "TRX", "ADA"]


@dag(
    dag_id="market_prices_backfill",
    description="Manual one-off: load historical daily prices for the tracked assets",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    params={"period": "1y"},  # any yfinance period: 1mo, 3mo, 6mo, 1y, 2y ...
    default_args={"on_failure_callback": notify_failure},
    tags=["crypto", "stocks", "market", "backfill"],
)
def market_prices_backfill():
    @task
    def create_tables() -> None:
        PostgresHook(postgres_conn_id=CONN_ID).run(DDL)

    @task
    def backfill(**context) -> int:
        import yfinance as yf

        period = context["params"]["period"]
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        crypto = [
            r[0] for r in hook.get_records(
                "SELECT DISTINCT symbol FROM prices WHERE asset_type = 'crypto'"
            )
        ] or DEFAULT_CRYPTO

        assets = [("stock", s, s) for s in STOCKS] + [("crypto", c, f"{c}-USD") for c in crypto]
        tickers = [a[2] for a in assets]
        hist = yf.download(
            tickers, period=period, interval="1d", group_by="ticker",
            auto_adjust=True, progress=False, threads=True,
        )

        records = []
        for asset_type, symbol, ticker in assets:
            try:
                df = hist[ticker].dropna(subset=["Close"])
            except KeyError:
                log.warning("No data for %s", ticker)
                continue
            if df.empty:
                log.warning("No Yahoo history for %s, skipping", ticker)
                continue
            change = df["Close"].pct_change() * 100
            for ts, row in df.iterrows():
                pct = change.loc[ts]
                records.append((
                    asset_type, symbol, symbol, ts.date().isoformat(),
                    float(row["Close"]), None if pd_isna(pct) else float(pct),
                    None, float(row["Volume"]),
                ))

        if not records:
            raise ValueError("Backfill produced no rows")
        conn = hook.get_conn()
        try:
            with conn, conn.cursor() as cur:
                cur.executemany(BACKFILL_INSERT, records)
        finally:
            conn.close()
        log.info("Backfilled %d rows (existing days left untouched)", len(records))
        return len(records)

    create_tables() >> backfill()


def pd_isna(value) -> bool:
    return value != value  # NaN check without importing pandas at DAG-parse time


market_prices_backfill()
