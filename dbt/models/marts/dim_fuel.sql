SELECT
  fuel_type,
  fuel_name,
  fuel_category
FROM {{ ref("fuel_types") }}
