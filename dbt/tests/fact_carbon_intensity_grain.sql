SELECT
  region_id,
  period_from
FROM {{ ref('fact_carbon_intensity') }}
GROUP BY region_id, period_from
HAVING COUNT(*) > 1
