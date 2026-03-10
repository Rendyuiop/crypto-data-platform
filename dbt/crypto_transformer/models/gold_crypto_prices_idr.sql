{{ config(materialized='table') }}

SELECT
    p.ticker,
    p.price_usd,
    r.to_currency,
    r.rate AS exchange_rate,
    (p.price_usd * r.rate) AS converted_price,
    p.waktu_wib
FROM {{ ref('stg_crypto_prices') }} p  -- Pakai nama baru
JOIN {{ ref('stg_exchange_rates') }} r -- Pakai nama baru
    ON DATE_TRUNC('hour', p.waktu_wib) = DATE_TRUNC('hour', r.waktu_wib)