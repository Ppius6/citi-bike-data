{{ config(severity='warn') }}

-- Measures the station-matching rule (docs/governance/decisions/0008):
-- a blank station ID is only backfilled when its station name maps to exactly
-- one known ID. Names listed here map to several IDs, so rides with that name
-- and a blank ID stay unresolved. A warning, not a failure: the rule is
-- working as designed, but the list should be reviewed when it grows.

WITH pairs AS (
    SELECT start_station_name AS station_name, start_station_id AS station_id
    FROM {{ ref('silver_trips') }}
    WHERE start_station_id IS NOT NULL AND start_station_name IS NOT NULL

    UNION

    SELECT end_station_name, end_station_id
    FROM {{ ref('silver_trips') }}
    WHERE end_station_id IS NOT NULL AND end_station_name IS NOT NULL
)

SELECT
    station_name,
    COUNT(DISTINCT station_id) AS id_count,
    STRING_AGG(DISTINCT station_id, ', ') AS station_ids
FROM pairs
GROUP BY station_name
HAVING COUNT(DISTINCT station_id) > 1
