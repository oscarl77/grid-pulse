SELECT
  fuel_type,
  period_from
FROM {{ ref("fact_generation") }}
GROUP BY fuel_type, period_from
HAVING COUNT(*) > 1
