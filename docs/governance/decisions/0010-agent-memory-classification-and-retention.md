# 0010: Classify agent memory as confidential and limit its retention

- Status: Accepted, implemented 2026-12-06
- Date: 2026-12-01
- Decided by: Pius (data owner)
- Review: if memory starts storing answers or results, or the agent is opened to the public

## Context

The chat agent's long-term memory, `agent.memory` in ClickHouse, stores approved examples: the question a user typed, the SQL that answered it, an embedding of the question and the schema version ([0006](0006-chat-agent-access-and-memory-approval.md)).

The trip data is public and free of personal data, so it is kept indefinitely ([0004](0004-indefinite-retention-for-public-data.md)). Memory is different: a question is free text, and a user could type something personal into it. It had no classification and fell under no retention rule.

## Decision

1. Classify `agent.memory` as **confidential** in the [data register](../data_register.md).
2. Delete approved examples **12 months** after they were saved.
3. Delete examples whose `schema_version` no longer matches the current schema. The agent already ignores them, so keeping them only adds risk.
4. Keep the existing rule that unapproved feedback candidates live only in the API's memory and are discarded after 15 minutes.
5. Access stays limited to the separate `ai_memory` account.

## Alternatives considered

- **Keep memory indefinitely, like the trip data:** the reason for indefinite retention (public data, no personal data) doesn't apply to free text typed by users.
- **Don't store questions at all, only SQL:** removes the risk, but retrieval matches new questions against stored ones, so memory would stop working.

## Consequences

- Useful examples older than 12 months are lost and must be approved again if still relevant.

## Implementation

| Rule | How it is enforced |
|---|---|
| Delete after 12 months | A ClickHouse TTL on `agent.memory` (`TTL created_at + INTERVAL 12 MONTH`). The database deletes expired rows itself during background merges, so no scheduled job is needed. Retrieval also skips rows older than 12 months, because a merge can lag behind the limit |
| Delete outdated schema versions | When a new schema version has been seen on two consecutive schema refreshes (at least five minutes apart), the agent deletes examples saved under any other version (`purge_stale_memory` in `agent/backend/database.py`). A version seen only once, such as one taken while dbt is rebuilding a table, deletes nothing, and dbt's temporary `__dbt_` build tables are left out of the schema version. Failures are logged and never block chat |
| Least privilege | `ai_memory` gained `ALTER DELETE` on `agent.memory` only |
| Tell users | The chat page asks users not to include personal information and says approved questions are kept for up to 12 months |

The TTL and grant are applied by `infra/clickhouse/agent-access.sh` on existing installations and by `infra/clickhouse/init.sh` on new ones.

When the purge first ran on 2026-12-06, the table held 55 rows: 54 legacy rows saved automatically before approval existed (decision 0006), with no schema version, and one approved example. The purge removed all 55. The approved example went because the schema version had changed: the governance work of 2026-12-01 edited column descriptions on gold tables.

A schema change includes a change to a column's description, because descriptions are part of the schema the agent reads. Editing a dbt description on a gold or marts table therefore clears approved examples.
