{{
    config(
        materialized='table',
        schema='gold',
        engine='MergeTree()',
        order_by='weather_code'
    )
}}

-- WMO weather interpretation codes, as returned by Open-Meteo's `weathercode`
-- field (https://open-meteo.com/en/docs#weathervariables). The codes,
-- descriptions and groups are governed reference data in the seed
-- dbt/seeds/reference/weather_codes.csv (decision 0009); this model only sets
-- the column types. fact_trips.weather_code joins to weather_code directly.
SELECT
    toUInt8(weather_code)   AS weather_code,
    weather_description,
    weather_group
FROM {{ ref('weather_codes') }}
