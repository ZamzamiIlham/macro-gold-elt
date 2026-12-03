SELECT 
    regime_id,
    regime_label,
    rupiah_impact
FROM {{ ref('mapping_regime') }}