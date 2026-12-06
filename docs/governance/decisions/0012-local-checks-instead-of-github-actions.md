# 0012: Run checks and build docs locally instead of on GitHub Actions

- Status: Accepted, not yet implemented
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
- The GitHub Pages copy stays at its last deployed version until CI returns. The README should point to the local docs.
- The integration tests that CI ran against a disposable ClickHouse no longer run automatically; they have to be run by hand when the agent or marts change.
