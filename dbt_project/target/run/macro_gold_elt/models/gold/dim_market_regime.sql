
  create view "macro_dw"."analytics"."dim_market_regime__dbt_tmp"
    
    
  as (
    SELECT 
    regime_id,
    regime_label,
    rupiah_impact
FROM "macro_dw"."analytics_gold"."mapping_regime"
  );