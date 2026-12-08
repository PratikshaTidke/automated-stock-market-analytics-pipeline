SELECT
    asset_id,
    trade_date,
    COUNT(*) AS row_count
FROM {{ ref('fct_stock_prices') }}
GROUP BY
    asset_id,
    trade_date
HAVING COUNT(*) > 1