-- Point-in-time check (decision 0015, section 3): a month's normal temperature
-- must come from earlier years only, so the first year of each calendar month
-- has no normal. Any row returned is a leak.

WITH first_years AS (
    SELECT month_of_year, min(month_start) AS first_month
    FROM {{ ref('ml_monthly_features') }}
    GROUP BY month_of_year
)

SELECT f.month_start, f.normal_temp_c
FROM {{ ref('ml_monthly_features') }} AS f
INNER JOIN first_years AS y ON y.month_of_year = f.month_of_year
WHERE f.month_start = y.first_month
  AND f.normal_temp_c IS NOT NULL