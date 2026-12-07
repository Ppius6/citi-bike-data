{{
    config(
        materialized='table',
        schema='ml',
        engine='MergeTree()',
        order_by='month_start'
    )
}}

WITH monthly_rides AS (
    SELECT
        toStartOfMonth(started_at) AS month_start,
        count() AS rides
    FROM {{ ref('fact_trips') }}
    GROUP BY month_start
),

complete_months AS (
    SELECT month_start, rides
    FROM monthly_rides
    WHERE month_start > (SELECT min(month_start) FROM monthly_rides)
),

calendar AS (
    SELECT
        toStartOfMonth(full_date) AS month_start,
        count() AS days_in_month,
        countIf(is_weekend = 1) AS weekend_days,
        countIf(is_holiday = 1 AND is_weekend = 0) AS weekday_holidays,
        countIf(is_holiday = 0 AND is_weekend = 0) AS working_days
    FROM {{ ref('dim_date') }}
    GROUP BY month_start
),

weather_daily AS (
    SELECT
        toDate(observation_time) AS day,
        avg(temperature_c) AS daily_temp_c,
        sum(precipitation_mm) AS daily_precipitation_mm,
        max(weather_code BETWEEN 71 AND 77 OR weather_code IN (85, 86)) AS snowed
    FROM {{ source('silver', 'silver_weather') }}
    GROUP BY day
),

weather_monthly AS (
    SELECT
        toStartOfMonth(day) AS month_start,
        round(avg(daily_temp_c), 2) AS avg_temp_c,
        round(sum(daily_precipitation_mm), 1) AS precipitation_mm,
        countIf(daily_precipitation_mm >= 1) AS wet_days,
        countIf(snowed = 1) AS snow_days
    FROM weather_daily
    GROUP BY month_start
),

joined AS (
    SELECT
        m.month_start AS month_start,
        toMonth(m.month_start) AS month_of_year,
        m.rides AS rides,
        c.days_in_month AS days_in_month,
        c.weekend_days AS weekend_days,
        c.weekday_holidays AS weekday_holidays,
        c.working_days AS working_days,
        w.avg_temp_c AS avg_temp_c,
        w.precipitation_mm AS precipitation_mm,
        w.wet_days AS wet_days,
        w.snow_days AS snow_days
    FROM complete_months AS m
    INNER JOIN calendar AS c ON c.month_start = m.month_start
    INNER JOIN weather_monthly AS w ON w.month_start = m.month_start
),

with_history AS (
    SELECT
        *,
        round(avgOrNull(avg_temp_c) OVER (
            PARTITION BY month_of_year ORDER BY month_start
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ), 2) AS normal_temp_c,
        lagInFrame(toNullable(rides), 1) OVER (
            PARTITION BY month_of_year ORDER BY month_start
            ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
        ) AS previous_rides,
        lagInFrame(toNullable(month_start), 1) OVER (
            PARTITION BY month_of_year ORDER BY month_start
            ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
        ) AS previous_month_start
    FROM joined
)

SELECT
    month_start,
    month_of_year,
    rides,
    days_in_month,
    weekend_days,
    weekday_holidays,
    working_days,
    avg_temp_c,
    precipitation_mm,
    wet_days,
    snow_days,
    normal_temp_c,
    round(avg_temp_c - normal_temp_c, 2) AS temp_anomaly_c,
    if(dateDiff('month', previous_month_start, month_start) = 12, previous_rides, NULL)
        AS rides_same_month_last_year
FROM with_history
