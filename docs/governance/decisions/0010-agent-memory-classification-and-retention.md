# 0010: Classify agent memory as confidential and limit its retention

- Status: Accepted, cleanup not yet implemented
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

- Needs a scheduled cleanup task, for example a monthly Prefect task that deletes expired rows. Until it exists, the rule is documented but not enforced.
- Useful examples older than 12 months are lost and must be approved again if still relevant.
- The chat UI should tell users not to type personal information. That is a small follow-up.
