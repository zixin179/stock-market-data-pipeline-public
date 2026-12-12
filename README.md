# 📈 Stock Market Data Pipeline

## 🎯 Overview

An **end-to-end data engineering** project that collects stock quotes from **Finnhub**, processes them through a **streaming and batch pipeline**, and prepares analytical datasets for **Tableau**.

The project tracks **AAPL, AMZN, GOOGL, MSFT, and TSLA**, supporting latest-price monitoring, daily candlestick visualization, and analysis of sampled price dispersion.

🛠️ **Skills demonstrated:** **Python · SQL · REST API Integration · Kafka Streaming · S3-Compatible Storage · ETL/ELT · Airflow Orchestration · Snowflake · dbt Data Modeling · Docker Compose · Tableau Visualization**

## 📊 Tableau Dashboard

![Market Pulse Tableau dashboard showing latest quotes, daily price changes, capture timestamps, and relative price paths for five stocks](docs/images/market-pulse.png)

**Market / Pulse** displays the latest captured quotes, changes versus the previous close, latest capture timestamps, and price paths indexed to the previous close (= 100). This is a static screenshot of sampled data; flat paths can occur when quotes remain unchanged.

[Open the Tableau workbook](tableau/stock_market_dashboard.twb). Configure your own Snowflake connection to explore the dashboard.

## 🏗️ Architecture

```mermaid
flowchart LR
    API["Finnhub API"] --> P["Python Producer"]
    P --> K["Kafka"]
    K --> C["Python Consumer"]
    C --> M["MinIO · Raw JSON"]
    M --> A["Airflow · Scheduled Loading"]
    A --> S["Snowflake"]
    S --> D["dbt · Bronze → Silver → Gold"]
    D --> T["Tableau"]
```

| Layer | Tools | Purpose |
| --- | --- | --- |
| Collection | **Python**, **Finnhub REST API** | Fetch stock quotes and publish messages |
| Streaming | **Apache Kafka** | Buffer messages between producer and consumer |
| Raw storage | **MinIO**, **boto3** | Store quote snapshots as JSON |
| Orchestration | **Apache Airflow** | Load raw files into Snowflake every minute |
| Transformation | **Snowflake**, **SQL**, **dbt** | Structure, clean, and aggregate quote data |
| Visualization | **Tableau** | Display latest quotes, sampled candlesticks, and price statistics |

Airflow currently schedules loading; dbt runs separately. Candlestick open/close values are the first and last sampled prices, and the current volatility metric is price standard deviation.

## 🚀 Preparation

### 1. Install prerequisites

- **Python** and **Docker** with **Docker Compose**.
- A **Finnhub** account and API key.
- A **Snowflake** account with access to a warehouse, database, and schema.
- **Tableau Desktop** with the Snowflake connector and a compatible Snowflake ODBC driver.

Install Python dependencies from the project root:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

### 2. Configure services and credentials

Configure the connection settings in the producer, consumer, Airflow DAG, and Docker Compose configuration. Keep real credentials out of Git; the current scripts do not automatically load a `.env` file.

Prepare the following resources:

| Resource | Project setting |
| --- | --- |
| Kafka topic | `stock-quotes` |
| MinIO bucket | `bronze-transaction` |
| Snowflake warehouse | `COMPUTE_WH`, or your own warehouse |
| Snowflake database / schema | `STOCKS_MDS.COMMON` |
| Snowflake raw table | `BRONZE_STOCK_QUOTES_RAW`, with a `V VARIANT` column |
| dbt profile | `dbt_stocks`, configured locally in `~/.dbt/profiles.yml` |

### 3. Start the pipeline

Start local infrastructure:

```bash
docker compose -f infra/docker-compose.yml up -d
```

Before enabling Airflow, initialize its metadata database and user, install `boto3` and `snowflake-connector-python` in its runtime, and provide shared storage for `/tmp/minio_downloads` when tasks run in separate containers. These setup steps are not automated by the current Compose file.

With the virtual environment activated, run the producer and consumer in separate terminals:

```bash
python infra/producer/producer.py
```

```bash
python infra/Consumer/Consumer.py
```

Open Airflow at `http://localhost:8080` and enable the `minio_to_snowflake` DAG after creating the required bucket, topic, and Snowflake resources.

### 4. Build models and connect Tableau

Run dbt from its project directory:

```bash
cd dbt_stocks/dbt_stocks
dbt debug
dbt run --select +gold_kpi +gold_candlestick +gold_treechart
```

Connect Tableau to Snowflake and select the schema containing the Gold models:

- `gold_kpi`: latest collected quotes and daily changes.
- `gold_candlestick`: up to 12 observed daily candles per stock.
- `gold_treechart`: latest-date average prices and sampled price dispersion.

Use a Live connection to query Snowflake as needed. Refresh Tableau to request updated data; Live does not continuously refresh an idle dashboard.
