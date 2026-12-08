# Automated Stock Market Analytics Pipeline

An end-to-end automated data engineering and analytics project that collects historical and incremental market data for 63 financial assets, processes it through a cloud-based data pipeline, transforms it using dbt, and presents market insights through an interactive Power BI dashboard.

The project covers five asset categories: **NSE Stocks, Market Indices, Cryptocurrencies, Commodities, and Forex**.

## Project Architecture

```mermaid
flowchart TD
    A[Yahoo Finance API] --> B[Python Data Extraction]
    B --> C[Apache Airflow DAG]
    C --> D[Google Cloud Storage]
    D --> E[BigQuery - Raw Layer]
    E --> F[dbt Transformations]
    F --> G[BigQuery - Mart Layer]
    G --> H[Power BI Dashboard]
```

## Technology Stack

| Component | Technology |
|---|---|
| Data Source | Yahoo Finance |
| Data Extraction | Python, yfinance, Pandas |
| Workflow Orchestration | Apache Airflow |
| Deployment Environment | Oracle Cloud VM, Docker |
| Cloud Storage | Google Cloud Storage |
| Data Warehouse | Google BigQuery |
| Data Transformation | dbt Core, SQL |
| Data Visualization | Power BI |
| Version Control | Git, GitHub |

## Pipeline Workflow

The pipeline is orchestrated using an Apache Airflow DAG named `stock_market_pipeline`.

It consists of four main tasks:

1. **fetch_market_data** – Extracts market data for the configured assets using Python and yfinance. The extraction process supports historical data collection and scheduled incremental updates.
2. **upload_to_gcs** – Uploads the extracted data files to Google Cloud Storage.
3. **load_to_bigquery** – Loads the uploaded data into the BigQuery raw table.
4. **dbt_transform** – Executes dbt transformations to generate analytical models in BigQuery.

Airflow manages task dependencies, execution order, retries, and scheduling. XCom is used to pass relevant task information, such as file paths and GCS URIs, between tasks.

The regular incremental pipeline is scheduled for weekdays. Saturday and Sunday are excluded from normal market-data extraction.

## Data Storage and Transformation

### Google Cloud Storage

GCS acts as the raw file storage layer for extracted market data.

- Stores extracted market data files.
- Maintains incremental data files under the `raw/incremental/` prefix.
- Provides the input files for BigQuery ingestion.

### BigQuery

The project uses two main data layers:

| Layer | Table | Purpose |
|---|---|---|
| Raw | `stock_market_raw.stock_market_data` | Stores ingested market data |
| Mart | `dbt_stock_market.fct_stock_prices` | Stores transformed analytical data |

### dbt Data Models

The dbt project contains staging and mart models.

| Model | Purpose |
|---|---|
| `stg_stock_prices` | Cleans and prepares raw stock market data |
| `dim_assets` | Stores asset-related descriptive information |
| `dim_calendar` | Provides calendar and date attributes |
| `fct_stock_prices` | Contains transformed market data and calculated analytical metrics |

The fact model includes:

- Daily returns
- 20-period moving average
- 50-period moving average
- 20-period rolling volatility
- Cumulative return since the first available record
- Daily asset ranking

The fact table is materialized in BigQuery with date partitioning and asset-based clustering.

### Data Quality

dbt tests are used to validate important aspects of the data, including:

- Not-null constraints
- Unique asset and date combinations
- Accepted asset categories
- Referential integrity between fact and dimension models
- Fact table grain validation

## Historical Data Backfill

A separate historical backfill process was implemented to recover missing historical market data without modifying the regular production Airflow DAG.

The backfill was executed and verified independently.

**Verified backfill results:**

| Metric | Result |
|---|---:|
| Requested assets | 63 |
| Raw records loaded | 1,641 |
| Distinct trading dates | 39 |
| Date range | 24 October – 1 December 2026 |
| Failed tickers | 0 |
| Records in dbt mart | 1,616 |
| Assets present in mart | 62 |

The subsequent dbt build completed with:

- 49 PASS
- 0 WARN
- 0 ERROR
- 0 SKIP

These figures represent the historical backfill validation snapshot, not the total historical records in the entire project.

## Power BI Dashboard

The interactive Power BI dashboard provides three analytical pages.

### 1. Market Overview

Provides a high-level overview of the collected market data.

- Total assets
- Number of asset categories
- Total records
- Latest trading date
- Asset category distribution
- Latest returns by asset category
- Ticker filtering
  
![Market Overview](docs/images/market_overview.png)

### 2. Asset Performance

Focuses on individual asset performance and historical trends.

- Closing price trends
- 20-period and 50-period moving averages
- Daily returns
- Cumulative returns
- Trading volume
- Return and volatility KPIs
- Asset category, ticker, and date filters
  
![Asset Performance](docs/images/asset_performance.png)

### 3. Ranking & Risk

Provides comparative analysis of asset performance, rankings, and risk-related metrics.

![Ranking and Risk](docs/images/ranking_risks.png)
## Repository Structure

```text
automated-stock-market-analytics-pipeline/
│
├── airflow/
│   └── dags/
│       └── stock_market_pipeline.py
│
├── notebook/
│   ├── daily_fetch.ipynb
│   ├── stock_market_analysis.ipynb
│   └── asset_metadata.csv
│
├── stock_market_dbt/
│   ├── models/
│   │   ├── staging/
│   │   │   └── stg_stock_prices.sql
│   │   └── marts/
│   │       ├── dim_assets.sql
│   │       ├── dim_calendar.sql
│   │       └── fct_stock_prices.sql
│   ├── seeds/
│   ├── tests/
│   ├── dbt_project.yml
│   └── README.md
│
├── Power BI/
│   └── Stock_Market_Analytics_Dashboard.pbix
│
├── .gitignore
└── README.md
```

## Project Highlights

- Collected market data across 63 configured financial assets.
- Implemented historical and incremental data extraction.
- Orchestrated the pipeline using Apache Airflow on an Oracle Cloud VM with Docker.
- Integrated Google Cloud Storage and BigQuery for cloud-based data storage and warehousing.
- Developed analytical data models using dbt and SQL.
- Implemented data quality tests and historical backfill validation.
- Built an interactive Power BI dashboard for market analysis.

## Future Enhancements

- Improve pipeline monitoring and failure notifications.
- Implement automated data freshness checks.
- Extend analytical metrics and dashboard capabilities.
- Improve deployment and pipeline automation.

## Security

Cloud credentials, API keys, environment files, and other sensitive configuration files are excluded from version control. Environment-specific configuration must be supplied separately when deploying the project.

## Author

**Pratiksha Tidke**

GitHub: [PratikshaTidke](https://github.com/PratikshaTidke)

