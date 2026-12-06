# 0006: Chat agent reads only gold and marts; memory needs human approval

- Status: Accepted
- Date: 2026-10-31
- Decided by: Pius (data owner)
- Review: when the agent gains a new tool, data source or write capability

## Context

The chat agent turns user questions into SQL and answers with the results. Users effectively steer which queries run, and an AI-written answer can sound confident while being wrong. Before this decision, every successful answer was saved to long-term memory automatically, so a wrong query could become a reused example.

## Decision

1. **Access:** the `ai_agent` ClickHouse account can only read the `gold` and `marts` schemas, with server-enforced read-only mode and limits on query time, memory, rows read and result size.
2. **SQL validation:** queries are parsed before they run. Only a single `SELECT` over `gold` or `marts` tables, using approved functions, is allowed.
3. **Grounding:** the agent may not state numbers unless a query in the same request succeeded.
4. **Memory:** an example is saved only when a user clicks **Yes** on a standalone, single-query answer. Memory uses a separate `ai_memory` account that can only read and insert `agent.memory`.

## Alternatives considered

- **Automatic memory of every successful answer:** faster learning, but no check on correctness.
- **Share one database account for queries and memory:** simpler setup, but a query bug could then read or change memory.

## Consequences

- Approval is a user's judgement, not proof of correctness. Approved examples guide future SQL, but fresh queries always run.
- Each request is logged with its counts of AI calls, queries and errors, plus timing, which gives an audit trail.
- Adding a data source or write access to the agent requires a new decision.
