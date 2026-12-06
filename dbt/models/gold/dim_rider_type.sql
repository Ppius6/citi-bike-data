{{
    config(
        materialized='table',
        schema='gold',
        engine='MergeTree()',
        order_by='rider_type_key'
    )
}}

-- Codes and labels are governed reference data in the seed
-- dbt/seeds/reference/rider_types.csv (decision 0009). The key is a hash of the
-- code, so it matches the key fact_trips computes from the ride itself.
SELECT
    {{ dbt_utils.generate_surrogate_key(['rider_type']) }} AS rider_type_key,
    rider_type,
    rider_type_desc
FROM {{ ref('rider_types') }}
