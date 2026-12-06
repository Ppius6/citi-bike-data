# 0004: Keep trip data indefinitely while it stays public and free of personal data

- Status: Accepted
- Date: in the data register since 2026-06; recorded as a decision 2026-12-01
- Decided by: Pius (data owner)
- Review: immediately, if any trigger in the [data register](../data_register.md) applies

## Context

Retention rules exist mainly to limit risk from personal or sensitive data. The Citi Bike trip files are published openly and contain no rider identity, payment or demographic data. `ride_id` identifies a ride, not a person.

## Decision

Keep `bronze.trips`, `silver.silver_trips` and `gold.fact_trips` indefinitely. The [data register](../data_register.md) lists the datasets and the triggers that would force a review.

## Alternatives considered

- **Time-limited retention (for example, five years):** reduces storage, but removes long-run history that the year-over-year and demand-baseline analyses depend on, with no matching risk reduction.

## Consequences

- Storage grows by one month of data each month. That is small at current volume.
- Adding any personal data (rider identity, payment, demographics, or locations linked to people) ends this decision. Retention limits and TTLs must then be enforced before that data is loaded.
