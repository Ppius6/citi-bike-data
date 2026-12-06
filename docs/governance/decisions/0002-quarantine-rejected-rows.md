# 0002: Quarantine rejected rows instead of deleting them

- Status: Accepted
- Date: in place since the silver layer was built; recorded 2026-12-01
- Decided by: Pius (data owner)
- Review: when a validation rule is added, removed or changed

## Context

Some source rides cannot be used for analysis: zero or negative duration, durations of 24 hours or more, or missing start coordinates. Dropping them silently would hide how much data is lost and make the loss impossible to audit or reverse.

## Decision

`int_trips_cleaned` tags every ride with a `rejection_reason`. Rides with no reason go to `silver.silver_trips`. Rides with a reason go to `silver.silver_trips_rejected`, with the reason kept. Current reasons:

| Reason | Rule |
|---|---|
| `non_positive_duration` | `ride_duration_minutes <= 0` |
| `duration_exceeds_24h` | `ride_duration_minutes >= 1440` |
| `missing_start_lat` | `start_lat` is null |
| `missing_start_lng` | `start_lng` is null |

## Alternatives considered

- **Delete invalid rows:** simpler, but the loss becomes invisible and a wrong rule can't be undone without reloading.
- **Keep them and let reports filter:** every consumer would need to repeat the same rules, and they would drift apart.

## Consequences

- Rejected volume can be reported and monitored. On 2026-12-01, 5,645 of the 5,426,403 distinct rides in bronze (0.10%) were rejected: 5,406 for `duration_exceeds_24h`, 234 for `non_positive_duration` and 5 for `missing_start_lat`.
- Changing a rule is a decision: a looser rule moves rows back into analysis and changes historical figures, so it needs a new record.
