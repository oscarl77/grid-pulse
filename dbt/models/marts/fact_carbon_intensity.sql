SELECT
  18 AS region_id,
  settlement_date,
  settlement_period,
  period_from,
  forecast,
  actual,
  intensity_index
FROM {{ source("silver", "carbon_national") }}

UNION ALL

SELECT
  region_id,
  settlement_date,
  settlement_period,
  period_from,
  forecast,
  null AS actual,
  intensity_index
FROM {{ source("silver", "carbon_regional") }}
WHERE region_id != 18
