# Market Tracker

A containerized data pipeline that tracks the **top 10 cryptocurrencies** and **20 major US stocks** once a day. Apache Airflow collects the prices, PostgreSQL stores them, and Streamlit displays them.

```
CoinGecko ─┐
           ├─> Airflow DAG (@daily) ─> PostgreSQL ("market".prices) ─> Streamlit
yfinance  ─┘
```

## Stack

- **Apache Airflow**: schedules the daily ingestion and a one-off history backfill
- **PostgreSQL**: stores Airflow metadata and the market data
- **Streamlit**: interactive dashboard (latest prices, 24h movers, price history)
- **Docker Compose**: runs everything with one command

## Project structure

```
docker-compose.yml
.env.example                       template for credentials (copy to .env)
postgres/init.sql                  creates the "market" database
airflow/Dockerfile                 Airflow image with yfinance
airflow/dags/market_prices_dag.py  daily DAG + manual backfill DAG
streamlit/app.py                   dashboard
```

## Getting started

1. Create your own credentials file. It is git-ignored, so secrets are never committed:

   ```bash
   cp .env.example .env
   # edit .env and set strong values for POSTGRES_PASSWORD and AIRFLOW_ADMIN_PASSWORD
   ```

2. Build and start the stack:

   ```bash
   docker compose up --build -d
   ```

3. Open the services:

   | Service   | URL                   | Login                                                       |
   |-----------|-----------------------|-------------------------------------------------------------|
   | Airflow   | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env` |
   | Streamlit | http://localhost:8501 | none                                                        |

4. In Airflow, unpause and trigger `market_prices_backfill` once to load up to a year of history, then unpause `market_prices_daily`. It then runs every 24 hours.

## Connecting a SQL client (e.g. DBeaver)

| Field    | Value                           |
|----------|---------------------------------|
| Host     | `localhost`                     |
| Port     | `5433`                          |
| Database | `market`                        |
| User     | `POSTGRES_USER` from `.env`     |
| Password | `POSTGRES_PASSWORD` from `.env` |

Example query: `SELECT * FROM prices ORDER BY snapshot_date DESC, asset_type, symbol;`

## Useful commands

```bash
docker compose ps                        # service status
docker compose logs -f airflow-scheduler # follow logs
docker compose down                      # stop, keep data
docker compose down -v                   # stop and delete all data
```

## Notes

- Rows are upserted on `(asset_type, symbol, snapshot_date)`, so re-runs never duplicate data.
- Stock prices change only on trading days; weekend runs repeat the last close.
- Edit the `STOCKS` list in the DAG to track different tickers.
- Data comes from free public sources and is for information only, not financial advice.


**Snippets**


<img width="1851" height="864" alt="image" src="https://github.com/user-attachments/assets/46933a79-0fab-42ec-9ecd-91f343928f05" />




<img width="1851" height="864" alt="image" src="https://github.com/user-attachments/assets/6b90ae7d-1102-48e6-92d7-dc591150b6d5" />




<img width="1851" height="864" alt="image" src="https://github.com/user-attachments/assets/2eb024e8-c821-4c06-bfd8-45a25d0a0fd7" />



**With historical Data, after 3 days of data being collected**

<img width="1585" height="841" alt="image" src="https://github.com/user-attachments/assets/0ec9df7f-a443-4682-ad88-fb2afb679b09" />


With More Price History Include, here is the outlook: 
<img width="1827" height="920" alt="image" src="https://github.com/user-attachments/assets/2cd92bda-8a43-4671-876b-f20c7aa48f56" />


Analytics 
<img width="1827" height="920" alt="image" src="https://github.com/user-attachments/assets/682fef12-7a24-4427-9f8e-9502abbe1de1" />


<img width="1827" height="920" alt="image" src="https://github.com/user-attachments/assets/8ec6265f-cfca-4178-b140-7526a5465639" />

<img width="1827" height="920" alt="image" src="https://github.com/user-attachments/assets/aab1e8bc-5766-4acb-b85f-e63b7fad8cbf" />


<img width="1827" height="920" alt="image" src="https://github.com/user-attachments/assets/bf92a397-1529-4e70-8068-4fb8471e8809" />



