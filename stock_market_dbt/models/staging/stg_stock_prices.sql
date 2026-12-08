{{ config(materialized='view') }}

SELECT
    Date AS trade_date,
    ticker,
    asset_type,
    Open AS open_price,
    High AS high_price,
    Low AS low_price,
    Close AS close_price,
    `Adj Close` AS adj_close_price,
    Volume AS volume,
    ingestion_timestamp

FROM {{ source('raw_data', 'stock_market_data') }}

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ticker, trade_date
    ORDER BY ingestion_timestamp DESC
) = 1