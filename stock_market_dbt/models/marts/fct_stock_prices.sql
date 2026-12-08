{{ config(
    materialized='table',
    partition_by={'field': 'trade_date', 'data_type': 'date'},
    cluster_by=['asset_id']
) }}

WITH base AS (

    SELECT
        s.trade_date,
        a.asset_id,
        s.open_price,
        s.high_price,
        s.low_price,
        s.close_price,
        s.adj_close_price,
        s.volume,

        (s.close_price - LAG(s.close_price) OVER (PARTITION BY a.asset_id ORDER BY s.trade_date))
            / LAG(s.close_price) OVER (PARTITION BY a.asset_id ORDER BY s.trade_date) AS daily_return

    FROM {{ ref('stg_stock_prices') }} s
    JOIN {{ ref('dim_assets') }} a ON s.ticker = a.ticker

)

SELECT
    trade_date,
    asset_id,
    open_price,
    high_price,
    low_price,
    close_price,
    adj_close_price,
    volume,
    daily_return,

    AVG(close_price) OVER (
        PARTITION BY asset_id ORDER BY trade_date
        ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
    ) AS moving_avg_20d,

    AVG(close_price) OVER (
        PARTITION BY asset_id ORDER BY trade_date
        ROWS BETWEEN 49 PRECEDING AND CURRENT ROW
    ) AS moving_avg_50d,

    STDDEV(daily_return) OVER (
        PARTITION BY asset_id ORDER BY trade_date
        ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
    ) AS volatility_20d,

    (close_price - FIRST_VALUE(close_price) OVER (
        PARTITION BY asset_id ORDER BY trade_date
    )) / FIRST_VALUE(close_price) OVER (
        PARTITION BY asset_id ORDER BY trade_date
    ) AS cumulative_return_since_start,

    RANK() OVER (
        PARTITION BY trade_date
        ORDER BY daily_return DESC
    ) AS daily_rank

FROM base