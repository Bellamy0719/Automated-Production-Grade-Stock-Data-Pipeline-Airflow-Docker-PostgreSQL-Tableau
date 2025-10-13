# Automated Production-Grade Stock Data Pipeline — Airflow + Docker + PostgreSQL + Tableau
### Automated stock data pipeline orchestrated with Apache Airflow, containerized via Docker, and integrated with PostgreSQL and Tableau.
### Fetches daily stock market data, computes technical indicators (SMA, RSI, MACD, Bollinger Bands), validates data quality, and performs incremental updates for production-ready analytics.

###  Project Overview

This project demonstrates a production-style batch ETL pipeline for daily stock data using Airflow as the orchestrator.
Data is extracted from the yfinance API, processed with Pandas feature engineering, validated through data-quality checks, and loaded into PostgreSQL for persistent storage and dashboard visualization in Tableau.

It emphasizes automation, incremental updates, and observability, serving as a practical foundation for real-world data engineering workflows

###  Architecture

```
     yfinance API
          │
          ▼
 ┌────────────────┐
 │   Extract (E)  │  ← Fetch daily OHLCV data
 │   via Pandas   │
 └────────────────┘
          │
          ▼
 ┌───────────────────────┐
 │   Transform (T)       │  ← Compute indicators (SMA, RSI, MACD, Boll, Volatility)
 │   Feature Engineering │
 └───────────────────────┘
          │
          ▼
 ┌───────────────────┐
 │    Validate       │  ← Nulls, Duplicates, Price sanity
 │  (GreatExp proto) │
 └───────────────────┘
          │
          ▼
 ┌────────────────────┐
 │     Load (L)       │  ← PostgreSQL via SQLAlchemy
 └────────────────────┘
          │
          ▼
 ┌──────────────────────┐
 │   Visualization      │  ← Tableau dashboards
 │   (Tableau Desktop)  │
 └──────────────────────┘

     Orchestration Layer:
 ┌───────────────────────────────┐
 │   Apache Airflow (Dockerized) │  ← Daily DAGs trigger ETL automation
 └───────────────────────────────┘
```

### Tech Stack
| Category             | Tools / Services                             |
| -------------------- | -------------------------------------------- |
| **Orchestration**    | Apache Airflow (Dockerized)                  |
| **Data Source**      | yfinance API                                 |
| **Database**         | PostgreSQL (via SQLAlchemy)                  |
| **ETL**              | Python (Pandas + custom feature engineering) |
| **Validation**       | Great Expectations (prototype)               |
| **Visualization**    | Tableau                                      |
| **CI/CD & Testing**  | GitHub Actions + pytest                      |
| **Containerization** | Docker / docker-compose                      |

### Pipeline Steps
### Step 1. Data Extraction (Extract)

Purpose
Automate the daily extraction of stock OHLCV data from the yfinance API for multiple tickers (AAPL, MSFT, AMZN, GOOGL, TSLA).
Located in: [notebooks/databricks_streaming_producer.ipynb](notebooks/databricks_streaming_producer.ipynb)

```
# Example: extract task
import yfinance as yf
data = yf.download(["AAPL", "MSFT", "AMZN"], period="1y", interval="1d")
data.to_csv("/opt/airflow/data/raw/stocks.csv")
```

Summary
Airflow orchestrates recurring extractions, ensuring the pipeline runs consistently and captures up-to-date data.

### Step 2. Data Transformation (Transform)

Purpose
Clean and enrich stock data with technical indicators for trading insights.
Located in: [notebooks/databricks_streaming_producer.ipynb](notebooks/databricks_streaming_producer.ipynb)

```
df["SMA_20"] = df["Close"].rolling(20).mean()
df["RSI_14"] = compute_rsi(df["Close"], 14)
df["MACD"], df["Signal"] = compute_macd(df["Close"])
```

Summary
Pandas performs feature engineering with time-based calculations (SMA, RSI, MACD, Bollinger Bands), transforming raw data into analytical signals.

### Step 3. Data Validation

Purpose
Perform data-quality checks to maintain trust and consistency.
Located in: [notebooks/databricks_streaming_producer.ipynb](notebooks/databricks_streaming_producer.ipynb)

```
assert df["Close"].notnull().all(), "Missing closing prices detected!"
assert df["Date"].is_unique, "Duplicate dates found!"
```

Summary
Ensures data integrity and prevents invalid or duplicate records from entering the database.

### Step 4. Load to PostgreSQL

Purpose
Load validated and enriched data into PostgreSQL for durable storage and downstream access.
Located in: [notebooks/databricks_streaming_producer.ipynb](notebooks/databricks_streaming_producer.ipynb)

```
engine = create_engine("postgresql+psycopg2://user:pwd@db:5432/stocks")
df.to_sql("stock_features", engine, if_exists="append", index=False)
```

Summary
PostgreSQL serves as the central analytical store, supporting Tableau visualization and SQL-based analysis.

### Step 5. Orchestration — Airflow + Docker

Purpose
Automate and schedule daily ETL using Airflow DAGs, containerized via Docker for portability.

Airflow task dependency order
![Tableau database screenshot](images/airflow_task_dependency_order.png)

Airflow logging
![Tableau database screenshot](images/airflow_logging.png)

```
with DAG("daily_stock_pipeline", schedule_interval="@daily", ...) as dag:
    extract_task >> transform_task >> validate_task >> load_task
```

Summary
Airflow enables production-grade scheduling, dependency management, and monitoring of ETL workflows.

### Step 6. Visualization — Tableau

Purpose
Connect Tableau to PostgreSQL and visualize daily performance metrics and trading indicators.

![Tableau database screenshot](images/tableau_database.png)
![Tableau database screenshot](images/tableau_k_chart.png)
![Tableau database screenshot](images/tableau_macd.png)
![Tableau database screenshot](images/tableau_bolling_upper_lower.png)
![Tableau database screenshot](images/tableau_buy_sell_signal.png)
![Tableau database screenshot](images/tableau_rsi.png)

Summary
Interactive dashboards display stock trends, SMA crossovers, RSI levels, and buy/sell signals for intuitive insights.




 Project Structure
```bash
airflow-stock-pipeline/
├── dags/                  # Airflow DAGs
├── docker/                # Docker configs
├── config/                # Variables and env templates
├── tests/                 # Unit tests (pytest)
├── notebooks/             # Exploratory notebooks / Tableau demo
├── .github/workflows/     # CI/CD workflows
```

flowchart TD
    A[Fetch stock data] 
    A --> B[Transform & add indicators]
    B --> C[Validate data quality]
    C --> D[Load into PostgreSQL]
    D --> E[Visualize in Tableau]

# Airflow ETL Pipeline with Docker, PostgreSQL, and Tableau

## 📌 Overview
Portfolio project demonstrating an **ETL pipeline** orchestrated with **Apache Airflow (Dockerized)**.  
Data is extracted via Python (Pandas), transformed with feature engineering, and loaded into **PostgreSQL**.  
Finally, data is visualized in **Tableau** dashboards.  

This project showcases **production-oriented ETL design**, data quality checks, and orchestration using Airflow.

---

## 🏗️ Architecture

```
      yfinance API
           │
           ▼
   ┌──────────────┐
   │   Extract    │
   │   (Pandas)   │
   └──────────────┘
           │
           ▼
  ┌──────────────────┐
  │    Transform     │
  │   - SMA, RSI     │
  │   - MACD, Boll   │
  │   - Flags        │
  └──────────────────┘
           │
           ▼
   ┌───────────────┐
   │     Load      │
   │ PostgreSQL DB │
   └───────────────┘
           │
           ▼
   ┌───────────────┐
   │ Visualization │
   │   Tableau BI  │
   └───────────────┘

   Orchestrated by:
   ┌───────────────┐
   │   Airflow     │  ———— Daily Dags(python script)
   │ (Dockerized)  │
   └───────────────┘
```

Visualization Example


(Insert Tableau screenshot here — e.g., SMA + Buy/Sell signals on AAPL)

Future Improvements

- Parameterization: Move tickers & configs to Airflow Variables / .env
- Monitoring & Alerts: Prometheus + Grafana, Slack/email alerts
- More indicators: Sharpe Ratio, ATR, Beta, Volume MAs
- Trading signals: More advanced buy/sell logic
- Prediction models: ARIMA, Random Forest, simple ML models
- Data governance: Great Expectations reports, schema versioning
- Engineering practices: CI/CD with Docker builds, unit tests, black/flake8 auto-formatting

Features
- Automated daily stock ETL (AAPL, MSFT, AMZN, GOOGL, TSLA)
- Incremental updates (no duplicate inserts)
- Technical indicators: SMA, RSI, MACD, Bollinger Bands, Volatility
- Buy/Sell signals (Golden Cross, Death Cross)
- Logging with Airflow-friendly format
- Data quality checks (nulls, duplicates, invalid prices)

How to Run
1. Copy the repo
   git clone https://github.com/Bellamy0719/airflow-stock-pipeline.git
   cd airflow-stock-pipeline
2. Start Services
   docker-compose up -d
3. Open Airflow UI at https://localhost:8080
