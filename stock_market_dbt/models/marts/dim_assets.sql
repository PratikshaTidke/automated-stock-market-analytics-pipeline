{{ config(materialized='table') }}

SELECT
    asset_id,
    ticker,
    asset_name,
    asset_type,
    sector
FROM {{ ref('asset_metadata') }}