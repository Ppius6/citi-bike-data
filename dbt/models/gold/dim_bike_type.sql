{{
    config(
        materialized='table',
        schema='gold',
        engine='MergeTree()',
        order_by='bike_type_key'
    )
}}

-- Codes and labels are governed reference data in the seed
-- dbt/seeds/reference/bike_types.csv (decision 0009). The key is a hash of the
-- code, so it matches the key fact_trips computes from the ride itself.
SELECT
    {{ dbt_utils.generate_surrogate_key(['bike_type']) }} AS bike_type_key,
    bike_type,
    bike_type_desc
FROM {{ ref('bike_types') }}
