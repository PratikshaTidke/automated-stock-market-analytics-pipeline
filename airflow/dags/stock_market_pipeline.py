from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

from datetime import datetime, timedelta
import os

import pendulum
import pandas as pd
import yfinance as yf

from google.cloud import storage, bigquery


# ============================================================
# ENVIRONMENT CONFIGURATION
# ============================================================

GCP_KEY_PATH = os.getenv("GCP_KEY_PATH")
GCS_BUCKET_NAME = os.getenv("GCS_BUCKET_NAME")

BQ_PROJECT_ID = os.getenv("BQ_PROJECT_ID")
BQ_DATASET_ID = os.getenv("BQ_DATASET_ID")
BQ_TABLE_ID = os.getenv("BQ_TABLE_ID")


# Use the mounted service-account key for Google Cloud clients
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = GCP_KEY_PATH


# ============================================================
# TASK 1: FETCH MARKET DATA
# ============================================================

def fetch_market_data(**context):

    END_DATE = datetime.today().date()
    START_DATE = END_DATE - timedelta(days=5)

    print(
        f"Fetching market data from "
        f"{START_DATE} to {END_DATE}"
    )

    # --------------------------------------------------------
    # NIFTY 50
    # --------------------------------------------------------

    nifty50_list = pd.read_csv(
        "https://archives.nseindia.com/content/indices/ind_nifty50list.csv"
    )

    stock_tickers = (
        nifty50_list["Symbol"]
        .dropna()
        .str.strip()
        .add(".NS")
        .tolist()
    )

    # --------------------------------------------------------
    # OTHER ASSETS
    # --------------------------------------------------------

    index_tickers = [
        "^NSEI",
        "^BSESN"
    ]

    crypto_tickers = [
        "BTC-USD",
        "ETH-USD",
        "SOL-USD",
        "BNB-USD"
    ]

    commodity_tickers = [
        "GC=F",
        "CL=F",
        "SI=F",
        "NG=F"
    ]

    fx_tickers = [
        "USDINR=X",
        "EURUSD=X",
        "GBPUSD=X"
    ]

    all_tickers = (
        stock_tickers
        + index_tickers
        + crypto_tickers
        + commodity_tickers
        + fx_tickers
    )

    print(
        f"Total tickers: {len(all_tickers)}"
    )

    # --------------------------------------------------------
    # ASSET TYPE
    # --------------------------------------------------------

    def get_asset_type(ticker):

        if ticker in stock_tickers:
            return "Stock"

        elif ticker in index_tickers:
            return "Index"

        elif ticker in crypto_tickers:
            return "Crypto"

        elif ticker in commodity_tickers:
            return "Commodity"

        elif ticker in fx_tickers:
            return "Currency"

        return "Unknown"

    # --------------------------------------------------------
    # FETCH DATA
    # --------------------------------------------------------

    all_data = []
    failed_tickers = []

    for i, ticker in enumerate(all_tickers, 1):

        print(
            f"[{i}/{len(all_tickers)}] "
            f"Fetching: {ticker}"
        )

        try:

            df = yf.download(
                ticker,
                start=str(START_DATE),
                end=str(
                    END_DATE + timedelta(days=1)
                ),
                auto_adjust=False,
                repair=True,
                progress=False
            )

            if df.empty:
                print(
                    f"  No data for {ticker}"
                )
                failed_tickers.append(ticker)
                continue

            df = df.reset_index()

            # Handle yfinance MultiIndex
            if isinstance(
                df.columns,
                pd.MultiIndex
            ):
                df.columns = (
                    df.columns
                    .get_level_values(0)
                )

            df = df[
                [
                    "Date",
                    "Open",
                    "High",
                    "Low",
                    "Close",
                    "Adj Close",
                    "Volume"
                ]
            ]

            # Remove invalid price rows
            df = df.dropna(
                subset=[
                    "Open",
                    "High",
                    "Low",
                    "Close",
                    "Adj Close"
                ]
            )

            df["ticker"] = ticker

            df["asset_type"] = (
                get_asset_type(ticker)
            )

            df["ingestion_timestamp"] = (
                datetime.now()
            )

            all_data.append(df)

            print(
                f"  Got {len(df)} rows"
            )

        except Exception as e:

            print(
                f"  Error fetching "
                f"{ticker}: {e}"
            )

            failed_tickers.append(ticker)

    # --------------------------------------------------------
    # SAFETY CHECK
    # --------------------------------------------------------

    if not all_data:
        raise ValueError(
            "No market data was fetched."
        )

    # --------------------------------------------------------
    # COMBINE DATA
    # --------------------------------------------------------

    incremental_df = pd.concat(
        all_data,
        ignore_index=True
    )

    print(
        f"Total rows fetched: "
        f"{len(incremental_df)}"
    )

    print(
        f"Failed tickers: "
        f"{len(failed_tickers)}"
    )

    if failed_tickers:
        print(failed_tickers)

    # --------------------------------------------------------
    # SAVE TEMPORARY CSV
    # --------------------------------------------------------

    today_str = (
        datetime.today()
        .strftime("%Y-%m-%d")
    )

    local_file = (
        f"/tmp/"
        f"stock_market_daily_{today_str}.csv"
    )

    incremental_df.to_csv(
        local_file,
        index=False
    )

    print(
        f"Saved temporary file: "
        f"{local_file}"
    )

    # --------------------------------------------------------
    # PASS VALUES TO NEXT TASK
    # --------------------------------------------------------

    context["ti"].xcom_push(
        key="local_file_path",
        value=local_file
    )

    context["ti"].xcom_push(
        key="today_str",
        value=today_str
    )


# ============================================================
# TASK 2: UPLOAD TO GCS
# ============================================================

def upload_to_gcs(**context):

    local_file = context["ti"].xcom_pull(
        key="local_file_path",
        task_ids="fetch_market_data"
    )

    today_str = context["ti"].xcom_pull(
        key="today_str",
        task_ids="fetch_market_data"
    )

    destination_blob_name = (
        f"raw/incremental/"
        f"stock_market_daily_{today_str}.csv"
    )

    storage_client = storage.Client()

    bucket = storage_client.bucket(
        GCS_BUCKET_NAME
    )

    blob = bucket.blob(
        destination_blob_name
    )

    blob.upload_from_filename(
        local_file,
        content_type="text/csv"
    )

    gcs_uri = (
        f"gs://{GCS_BUCKET_NAME}/"
        f"{destination_blob_name}"
    )

    print(
        f"Uploaded to GCS: {gcs_uri}"
    )

    context["ti"].xcom_push(
        key="gcs_uri",
        value=gcs_uri
    )


# ============================================================
# TASK 3: LOAD TO BIGQUERY
# ============================================================

def load_to_bigquery(**context):

    gcs_uri = context["ti"].xcom_pull(
        key="gcs_uri",
        task_ids="upload_to_gcs"
    )

    table_ref = (
        f"{BQ_PROJECT_ID}."
        f"{BQ_DATASET_ID}."
        f"{BQ_TABLE_ID}"
    )

    bq_client = bigquery.Client()

    job_config = bigquery.LoadJobConfig(
        source_format=(
            bigquery.SourceFormat.CSV
        ),
        skip_leading_rows=1,
        autodetect=True,
        write_disposition="WRITE_APPEND",
        column_name_character_map="V2"
    )

    load_job = (
        bq_client.load_table_from_uri(
            gcs_uri,
            table_ref,
            job_config=job_config
        )
    )

    load_job.result()

    print(
        f"Loaded data into BigQuery: "
        f"{table_ref}"
    )


# ============================================================
# DAG CONFIGURATION
# ============================================================

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}


with DAG(
    dag_id="stock_market_pipeline",

    default_args=default_args,

    schedule="0 20 * * 1-5",

    start_date=pendulum.datetime(
        2026,
        1,
        1,
        tz="Asia/Kolkata"
    ),

    catchup=False,

    tags=[
        "stock_market",
        "pipeline"
    ],

) as dag:

    # --------------------------------------------------------
    # TASK 1
    # --------------------------------------------------------

    fetch_market_data_task = PythonOperator(
        task_id="fetch_market_data",
        python_callable=fetch_market_data
    )

    # --------------------------------------------------------
    # TASK 2
    # --------------------------------------------------------

    upload_to_gcs_task = PythonOperator(
        task_id="upload_to_gcs",
        python_callable=upload_to_gcs
    )

    # --------------------------------------------------------
    # TASK 3
    # --------------------------------------------------------

    load_to_bigquery_task = PythonOperator(
        task_id="load_to_bigquery",
        python_callable=load_to_bigquery
    )

    # --------------------------------------------------------
    # TASK 4
    # --------------------------------------------------------

    dbt_transform_task = BashOperator(
        task_id="dbt_transform",

        bash_command=(
            "dbt build "
            "--project-dir "
            "/opt/airflow/dbt/stock_market_dbt "
            "--profiles-dir "
            "/opt/airflow/dbt"
        )
    )

    # --------------------------------------------------------
    # PIPELINE DEPENDENCY
    # --------------------------------------------------------

    (
        fetch_market_data_task
        >> upload_to_gcs_task
        >> load_to_bigquery_task
        >> dbt_transform_task
    )
