# 0003: Net flow is departures minus arrivals; positive means a station loses bikes

- Status: Accepted
- Date: in use since the marts were added (2026-09-30); recorded 2026-12-01
- Decided by: Pius (data owner)
- Review: if a consumer needs the opposite sign; change it everywhere at once or not at all

## Context

Net flow appears in three places: the dbt marts (`mart_station_flow.net_flow`, `mart_demand_patterns.avg_net_flow`), the Power BI measures and colours, and the chat agent's answers. Either sign convention is reasonable, which is exactly why it has to be fixed in one place. A mismatch would make a station that is running empty look like it is filling up.

## Decision

**Net flow = departures − arrivals.**

- Positive: more bikes left than arrived, so the station **lost** bikes.
- Negative: the station **gained** bikes.
- In Power BI, orange means losing and blue means gaining.

## Alternatives considered

- **Arrivals − departures** (positive = gaining): reads naturally as "stock change", but the marts and measures were already built the other way, and changing them would silently invert historical reports.

## Consequences

- The dbt column descriptions, the Power BI catalog conventions and the agent's system prompt all state this sign. A change to any of them must change all three.
- New measures or models that use net flow must follow this convention or state clearly that they don't.
