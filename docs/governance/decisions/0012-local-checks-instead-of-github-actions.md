# 0012: Run checks and build docs locally instead of on GitHub Actions

- Status: Accepted, implemented 2026-12-06
- Date: 2026-12-01
- Decided by: Pius (data owner)
- Review: when the GitHub billing issue is resolved

## Context

The project used GitHub Actions to run tests, build the dbt docs, the Elementary report and the column definitions page, and deploy them to GitHub Pages. A billing issue on the GitHub account means Actions can't be relied on, and Pages deploys through Actions too. Without a replacement, documentation could go stale and undocumented changes could be committed unchecked.

## Decision

1. **Pre-commit hooks** run on every `git commit`, on the developer's machine:
   - block the commit if a gold or marts model or column has no description (checked against `manifest.json`, built with `dbt parse`, which needs no database connection)
   - run ruff on Python code
   - check that links in `docs/` resolve
2. **The pipeline builds the documentation.** After each run that processes new data, Prefect regenerates dbt docs, the Elementary report and the column definitions page.
3. **A local `docs` service** (nginx in Docker Compose) serves the generated pages. They can be shared through a Cloudflare tunnel if needed.
4. `.github/workflows/ci.yml` stays in the repository, unused, so CI can return once billing is resolved.

## Alternatives considered

- **Keep relying on GitHub Actions:** not possible while billing is blocked.
- **Another hosted CI service:** adds an account and configuration for a one-person project, and could hit the same billing problem.

## Consequences

- Checks run only on machines where the hooks are installed (`pre-commit install`), and `git commit --no-verify` skips them. With one developer this is acceptable.
- Documentation is up to date whenever the pipeline runs, but reachable only on the local network unless shared through a tunnel.
- The GitHub Pages copy stays at its last deployed version until CI returns. The README points to the local docs site instead.
- The integration tests that CI ran against a disposable ClickHouse no longer run automatically; they have to be run by hand when the agent or marts change.

## Implementation

| Part | Where |
|---|---|
| Hook configuration | `.pre-commit-config.yaml`, installed with `uv run pre-commit install` |
| Documentation check | `scripts/docs/check_docs.py`: runs `dbt parse` into a temporary folder and fails on any gold, marts or reference table or column without a description. Columns that exist in the database but not in `schema.yml` are warnings, because the catalog may be older than the commit |
| Link check | `scripts/docs/check_links.py`: relative links in `README.md` and `docs/` |
| Docs build | `scripts/docs/build_site.py`: dbt docs for both targets with the catalogs merged, then the column definitions and Power BI model pages. Run by the pipeline's `build_docs_site` task, or by hand |
| Docs service | `docs` in `docker-compose.yml`: nginx serving `dbt/target` read-only at <http://localhost:8081> |

Tested: with one column description blanked, the documentation check failed and named the column. The docs site serves all four pages, and with the merged catalog every gold and marts column shows its real type.
