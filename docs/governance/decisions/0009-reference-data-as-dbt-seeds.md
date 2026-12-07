# 0009: Hold reference data as tested dbt seeds

- Status: Accepted, implemented 2026-12-01
- Date: 2026-12-01
- Decided by: Pius (data owner)
- Review: when a new code set is added, or an external standard (such as the WMO weather codes) changes

## Context

Several small lookup sets classify the trip data. Today each is written inside SQL:

| Reference set | Where it lives now |
|---|---|
| WMO weather codes, descriptions and weather groups | A `VALUES` list and a `multiIf` in `dim_weather_code.sql` |
| Rider type labels (`member` → Member) | A `multiIf` in `dim_rider_type.sql` |
| Bike type labels (`electric_bike` → Electric Bike) | A `multiIf` in `dim_bike_type.sql` |
| City from station ID prefix | A `multiIf` in `dim_station.sql` |

Problems with this:

- A change to a code or label is a code change buried in a model, with no clear history of the reference set itself.
- An unexpected new value is silently labelled "Unknown" instead of being caught. For example, a new bike type from the publisher would not fail any test.
- The Power BI report keeps its own reference tables (`Temp Band`, `Ride Path`), which can drift from anything defined in dbt.

## Decision

1. Move each reference set into a CSV seed under `dbt/seeds/`, such as `weather_codes.csv`, `rider_types.csv`, `bike_types.csv` and `station_city_prefixes.csv`, and build the dimensions from the seeds.
2. Document every seed in a `schema.yml` like any model, with an owner.
3. Test them: codes are unique and not null, and every code used in the facts exists in its seed (a `relationships` test). A new value from the source then fails the pipeline and is reviewed, instead of becoming "Unknown".
4. A change to a seed goes through the normal commit process, so git holds its history.

The Power BI reference tables are out of scope for now and will be reviewed separately.

## Alternatives considered

- **Keep the lists in SQL:** works, but changes are hard to review and new values pass unnoticed.
- **A separate reference data tool:** far more than a handful of short lists needs.

## Consequences

- Reference data gets a history, tests and documentation in the same place as the models.
- Before this change, rider types were listed in four places and bike types in three. Each list now exists once.

## Implementation

| Reference set | Seed | Read by |
|---|---|---|
| Rider types | `dbt/seeds/reference/rider_types.csv` | `dim_rider_type`, the silver `relationships` test, the Soda gate on bronze |
| Bike types | `dbt/seeds/reference/bike_types.csv` | `dim_bike_type`, the silver `relationships` test, the Soda gate on bronze |
| WMO weather codes and groups | `dbt/seeds/reference/weather_codes.csv` | `dim_weather_code` |
| City ID prefixes | `dbt/seeds/reference/station_city_prefixes.csv` | `dim_station` |

- Seeds load into a `reference` schema in both Postgres and ClickHouse, through the pipeline's `dbt_seed` task. Only the engineering account can read it; consumers read the dimensions.
- The Soda gate runs before dbt, so it reads the CSV files directly (`reference_value_checks` in `scripts/quality/validator.py`).
- The rebuilt dimensions were compared row by row with the previous ones and were identical, including keys and column types.
- Tested: with one bike type removed from the allowed list, the Soda gate failed on 142,574 bronze rows, so a value missing from a seed stops the pipeline before any transformation.
- Still duplicated: the accepted values for `dim_station.city` list the two seeded cities alongside the rule-based New York City and Unknown.
- A new code from the publisher stops the pipeline until it is added to its seed. That is intended, but it means a small manual step when the publisher adds values.
- Fixed 2026-12-06: the ClickHouse grant lacked `TRUNCATE`, which dbt needs to reload an existing seed. It surfaced on the first reload, before any pipeline run depended on it.