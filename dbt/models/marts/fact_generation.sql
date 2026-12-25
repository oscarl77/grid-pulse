SELECT
  fuel_type,
  generation_mw,
  period_from,
  settlement_date,
  settlement_period,
  publish_time
FROM {{ source("silver", "fuelhh") }}
