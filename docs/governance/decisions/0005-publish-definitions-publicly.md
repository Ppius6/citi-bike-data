# 0005: Publish definitions and measure formulas publicly, without infrastructure details

- Status: Accepted
- Date: 2026-11-05
- Decided by: Pius (data owner)
- Review: if the repository becomes private, or the data gains any non-public content

## Context

Power BI report viewers need definitions they can open from the report. The column definitions and the Power BI model catalog are published on GitHub Pages, which is public because the repository is public. The draft catalog contained a ClickHouse address on the home network and references to local notes files that are not in the repository.

## Decision

- Publish the column definitions (`/columns/`) and the Power BI model catalog (`/model/`) publicly, including DAX formulas.
- Remove infrastructure details before publishing: internal addresses, hostnames and credentials, and references to files readers cannot open.
- Document only the measures that calculate values. Display helpers (colours, label positions, titles, SVGs) are left out because they don't define any figure.

## Alternatives considered

- **Keep the documentation private:** protects the formulas, but report viewers couldn't check how a number is calculated, which defeats the purpose.

## Consequences

- Anyone can read how every published figure is calculated. That is intended.
- Each change to `docs/powerbi/model-catalog.md` needs a check for infrastructure details before it is pushed.
