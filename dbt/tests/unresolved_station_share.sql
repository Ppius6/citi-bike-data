{{ config(severity='warn') }}

-- Rides with no resolvable start or end station are left out of fact_trips
-- (see fact_trips_reconciles_with_silver_trips), so they are missing from
-- every report. Warn if they exceed 1% of silver rides, which would mean the
-- station-matching rule (docs/governance/decisions/0008) is losing more data
-- than expected.

WITH counts AS (
    SELECT
        COUNT(*) AS total_rides,
        SUM(CASE WHEN start_station_id IS NULL OR end_station_id IS NULL THEN 1 ELSE 0 END) AS unresolved_rides
    FROM {{ ref('silver_trips') }}
)

SELECT
    total_rides,
    unresolved_rides,
    ROUND(100.0 * unresolved_rides / NULLIF(total_rides, 0), 2) AS unresolved_pct
FROM counts
WHERE unresolved_rides > 0.01 * total_rides
