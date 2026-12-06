# 0008: Station identity: one golden record, backfill IDs only when unambiguous

- Status: Accepted
- Date: in place since the station snapshot and silver backfill were built; recorded 2026-12-01
- Decided by: Pius (data owner)
- Review: if the publisher changes its station ID format, or unresolved station IDs grow noticeably

## Context

Stations are the master entity in this project. Every ride references a start and an end station, and the Power BI report, the marts and the chat agent all group by station. The source files identify stations inconsistently:

- A station ID is sometimes blank in one month's file while the same station, by name, has an ID in other months.
- A station's name can change over time while its ID stays the same.
- One ID can appear with more than one name in the same load.

Without one rule for identity, different consumers would count the same physical station differently.

## Decision

1. **Physical identity is `station_id`.** A station's name is an attribute that can change; it is not its identity.
2. **Backfill missing IDs only when the name is unambiguous.** In `int_trips_cleaned`, a ride with a blank station ID gets the ID of a station with the same name, but only if that name has exactly one known ID across all loaded rides. Names with zero or several candidate IDs stay blank rather than risk a wrong match.
3. **One golden record with history.** `gold.dim_station` is built from the `station_snapshot` SCD2 snapshot. A name change creates a new version: `station_key` identifies the version, `station_id` the physical station, and `is_current = 1` the latest version. Facts join on `station_key`, never on `station_id` alone, which would duplicate rides.
4. **When one ID has several names in a load,** the snapshot keeps the alphabetically first name. This is an arbitrary but deterministic tie-break.
5. **City comes from the ID format, not coordinates.** `JC` prefixes are Jersey City, `HB` prefixes are Hoboken, numeric IDs such as `5297.02` are New York City, anything else is Unknown. Coordinates can't separate Jersey City from Hoboken at the border, and coordinates for NYC stations in this data come from ride endpoints and are unreliable.

## Alternatives considered

- **Identity by name:** breaks whenever a station is renamed, and merges different stations that share a name.
- **Backfill using the most frequent ID for a name:** fills more blanks, but turns a guess into data that looks authoritative.
- **City from coordinates:** fails at the Jersey City and Hoboken border.

## Consequences

- Rides whose start or end station stays unresolved are left out of `fact_trips`, so they are missing from every report and from the chat agent. The test `fact_trips_reconciles_with_silver_trips` checks that this is the only difference between silver and gold. On 2026-12-01 this was 14,763 of 5,420,758 silver rides (0.27%).
- The alphabetical name tie-break can show a less familiar name for a station. It is deterministic, so results don't change between runs.
- A change in the publisher's ID prefixes would send stations to the Unknown city. The prefixes are reference data in the `station_city_prefixes` seed ([0009](0009-reference-data-as-dbt-seeds.md)), so a new prefix is a one-line change.
- The rule is measured by two dbt tests that warn rather than fail: `station_names_with_multiple_ids` (17 names on 2026-12-01) and `unresolved_station_share` (warns above 1%).
