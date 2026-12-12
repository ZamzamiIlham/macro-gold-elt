
  create view "macro_dw"."analytics"."mart_gold_macro_analytics__dbt_tmp"
    
    
  as (
    WITH jisdor_trading_days AS (
    SELECT 
        date_id,
        close_value AS jisdor_usd_idr
    FROM "macro_dw"."analytics"."fact_market_daily"
    WHERE asset_id = 'JISDOR_IDR'
),
dxy_prices AS (
    SELECT
        date_id,
        close_value AS dxy_index_close
    FROM "macro_dw"."analytics"."fact_market_daily"
    WHERE asset_id = 'DXY_INDEX'
),
gold_prices AS (
    SELECT
        date_id,
        close_value AS gold_global_usd_oz,
        ma_180_value AS gold_ma_180
    FROM "macro_dw"."analytics"."fact_market_daily"
    WHERE asset_id = 'GOLD_USD'
),
analisis_market AS (
    SELECT 
        j.date_id,
        j.jisdor_usd_idr,
        g_latest.gold_global_usd_oz,
        g_latest.gold_ma_180,
        dxy_latest.dxy_index_close
    FROM jisdor_trading_days j 
    LEFT JOIN LATERAL (
        SELECT 
            gold_global_usd_oz,
            gold_ma_180
        FROM gold_prices g
        WHERE g.date_id < j.date_id
        ORDER BY g.date_id DESC
        LIMIT 1
    ) g_latest ON TRUE
    LEFT JOIN LATERAL (
        SELECT 
            dxy_index_close
        FROM dxy_prices d
        WHERE d.date_id < j.date_id
        ORDER BY d.date_id DESC 
        LIMIT 1
    ) dxy_latest ON TRUE
),
pct_changes AS (
    SELECT
        date_id,
        ROUND(gold_global_usd_oz, 2) AS gold_global_usd_oz,
        ROUND(dxy_index_close, 2) AS dxy_index_close,
        jisdor_usd_idr,
        ROUND((gold_global_usd_oz * jisdor_usd_idr) / 31.1034768, 2) AS gold_local_idr_gram,
        
        --melakukan forward fill 
        ROUND(((jisdor_usd_idr - LAG(jisdor_usd_idr) OVER (ORDER BY date_id)) / NULLIF(LAG(jisdor_usd_idr) OVER (ORDER BY date_id), 0)) * 100, 4) AS jisdor_pct_change,
        ROUND(((gold_global_usd_oz - LAG(gold_global_usd_oz) OVER (ORDER BY date_id)) / NULLIF(LAG(gold_global_usd_oz) OVER (ORDER BY date_id), 0)) * 100, 4) AS gold_usd_pct_change,
        ROUND(((dxy_index_close - LAG(dxy_index_close) OVER (ORDER BY date_id)) / NULLIF(LAG(dxy_index_close) OVER (ORDER BY date_id), 0)) * 100, 4) AS dxy_pct_change,
        ROUND(((gold_global_usd_oz - gold_ma_180) / NULLIF(gold_ma_180, 0)) * 100, 4) AS pct_above_ma180
    FROM analisis_market
    WHERE gold_global_usd_oz IS NOT NULL 
      AND dxy_index_close IS NOT NULL
),
base_metrics AS (
    SELECT
        *,
        ROUND(
            CORR(gold_usd_pct_change, jisdor_pct_change) OVER (
                ORDER BY date_id
                ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
            )::NUMERIC,
            4
        ) AS rolling_30d_corr_gold_idr,
        ROUND(
            CORR(dxy_pct_change, jisdor_pct_change) OVER (
                ORDER BY date_id
                ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
            )::NUMERIC,
            4
        ) AS rolling_30d_corr_dxy_idr,
        -- Rolling 30d Z-Score
        (jisdor_pct_change - AVG(jisdor_pct_change) OVER (ORDER BY date_id ROWS BETWEEN 29 PRECEDING AND CURRENT ROW))
        / NULLIF(STDDEV_SAMP(jisdor_pct_change) OVER (ORDER BY date_id ROWS BETWEEN 29 PRECEDING AND CURRENT ROW), 0) AS jisdor_z_score,
        (dxy_pct_change - AVG(dxy_pct_change) OVER (ORDER BY date_id ROWS BETWEEN 29 PRECEDING AND CURRENT ROW))
        / NULLIF(STDDEV_SAMP(dxy_pct_change) OVER (ORDER BY date_id ROWS BETWEEN 29 PRECEDING AND CURRENT ROW), 0) AS dxy_z_score
    FROM pct_changes
    WHERE jisdor_pct_change IS NOT NULL
)
SELECT
    date_id,
    CASE 
        WHEN pct_above_ma180 > 0 AND jisdor_z_score > 1.0 AND dxy_z_score <= 1.0 THEN 'SAFE_HAVEN_RALLY'
        WHEN pct_above_ma180 > 0 AND ABS(jisdor_z_score) <= 1.0 THEN 'GLOBAL_BULL_STABLE_FX'
        WHEN pct_above_ma180 <= 0 AND jisdor_z_score > 1.0 THEN 'FX_DRIVEN_INFLATION'
        WHEN pct_above_ma180 < 0 AND dxy_z_score > 1.0 AND ABS(jisdor_z_score) <= 1.0 THEN 'DXY_PRESSURE_BEARISH'
        ELSE 'NEUTRAL_CONSOLIDATION'
    END AS regime_id,
    gold_global_usd_oz::DECIMAL(10, 2),
    dxy_index_close::DECIMAL(6, 2),
    jisdor_usd_idr::DECIMAL(10, 2),
    gold_local_idr_gram::DECIMAL(12, 2),
    jisdor_pct_change::DECIMAL(8, 4),
    gold_usd_pct_change::DECIMAL(8, 4),
    dxy_pct_change::DECIMAL(8, 4),
    jisdor_z_score::DECIMAL(8, 4),
    dxy_z_score::DECIMAL(8, 4),
    pct_above_ma180::DECIMAL(8, 4),
    rolling_30d_corr_gold_idr::DECIMAL(6, 4),
    rolling_30d_corr_dxy_idr::DECIMAL(6, 4)
FROM base_metrics 
ORDER BY date_id DESC
LIMIT 1
  );