--- select the symbol | latest avg_price of the day | volatility | relative_volatility
--- latest avg_proice of the day


WITH SOURCE AS(
    SELECT 
    symbol,
    TRY_CAST(current_price AS DOUBLE) AS current_price_dbl,
    market_timestamp
    FROM {{ ref('silver_clean_stock_quotes') }}
    WHERE current_price IS NOT NULL
),

latest_day AS(
    SELECT 
    CAST(TO_TIMESTAMP_LTZ(MAX(market_timestamp)) AS DATE) AS market_date,
    FROM SOURCE
),

latest_price AS(
    SELECT
    symbol,
    AVG(current_price_dbl) AS avg_price,
    FROM SOURCE,LATEST_DAY
    WHERE CAST(TO_TIMESTAMP_LTZ(market_timestamp) AS DATE) = LATEST_DAY.market_date
    GROUP BY symbol
),

all_time_volatility AS(
    SELECT
    symbol,
    STDDEV_POP(current_price_dbl) AS volatility,
    CASE 
        WHEN STDDEV_POP(current_price_dbl) = 0 THEN NULL
        ELSE STDDEV_POP(current_price_dbl)/NULLIF(AVG(current_price_dbl),0)
    END AS relative_volatility
    FROM SOURCE
    GROUP BY symbol
)

SELECT
    latest_price.symbol,
    latest_price.avg_price,
    all_time_volatility.volatility,
    all_time_volatility.relative_volatility
FROM latest_price
JOIN all_time_volatility
ON latest_price.symbol = all_time_volatility.symbol
ORDER BY symbol