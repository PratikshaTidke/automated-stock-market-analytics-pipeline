
{{ config(materialized='table') }}

SELECT DISTINCT
    trade_date,
    EXTRACT(YEAR FROM trade_date) AS year,
    EXTRACT(MONTH FROM trade_date) AS month,
    EXTRACT(QUARTER FROM trade_date) AS quarter,
    EXTRACT(DAYOFWEEK FROM trade_date) AS day_of_week,
    FORMAT_DATE('%A', trade_date) AS day_name,
    CASE 
        WHEN EXTRACT(DAYOFWEEK FROM trade_date) IN (1, 7) THEN TRUE 
        ELSE FALSE 
    END AS is_weekend
FROM {{ ref('stg_stock_prices') }}