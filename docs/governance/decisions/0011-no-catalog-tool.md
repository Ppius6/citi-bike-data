# 0011: No catalog tool; generate documentation pages instead

- Status: Accepted
- Date: 2026-12-01
- Decided by: Pius (data owner)
- Review: if a second data source, a second team or dedicated data stewards are added

## Context

Data catalogs (OpenMetadata, DataHub, Atlan, Alation, Microsoft Purview) give one searchable place for definitions, lineage, ownership, glossary terms and certification. They are built for organisations with many sources, teams and stewards who maintain business metadata through the catalog's interface.

This project has one data source and one person. OpenMetadata, the best fit for this stack, runs a database, a search engine, its server and an ingestion service, which needs several GB of memory on the same machine as the pipeline. Its Power BI connector needs the Power BI Service, not Desktop. A catalog edited by hand would also go out of date the same way a wiki does.

## Decision

Don't run a catalog tool. Keep metadata next to the code and generate readable pages from it:

- definitions, owners and classifications in dbt `schema.yml` files
- lineage from dbt docs, extended with exposures for the consumers
- column definitions and other pages generated from dbt's `manifest.json` and `catalog.json`
- quality results from Elementary
- decisions and policies in this folder

Catalog features without a natural home in code, such as a business glossary and search, can be added to the generated pages when needed.

## Alternatives considered

- **OpenMetadata:** the right features, but the cost of running it outweighs the benefit at this scale.
- **DataHub:** similar capability and even heavier to run.
- **Microsoft Purview, Atlan, Alation:** need cloud services or are aimed at large teams.

## Consequences

- No extra services to run or keep updated.
- Documentation can't drift from the code, because it is generated from it.
- No certification workflow or access-request process. With one person, these are not needed.
- Because metadata is already structured in dbt, adopting a catalog later would mainly be a matter of connecting it.
