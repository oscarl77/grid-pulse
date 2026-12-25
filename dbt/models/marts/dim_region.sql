SELECT DISTINCT
  region_id,
  region_name,
  CASE
    WHEN region_id BETWEEN 1 AND 14 THEN 'dno'
    WHEN region_id  BETWEEN 15 AND 17 THEN 'country'
    ELSE 'national'
  END AS region_type
FROM {{ source("silver", "carbon_regional") }}
