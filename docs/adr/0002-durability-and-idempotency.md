# ADR 0002: Durable runs with an event log, step records and idempotency keys

Status: accepted (2026-12)

## Context

A run can take many minutes and call several agents. The process can crash, the host can restart, or a
human can take hours to approve a step. A run must continue from where it stopped, and it must not repeat
finished work or side effects.

## Decision

- Store every run in SQLite (WAL mode): `runs`, `steps`, `events`, `approvals`, `cache`.
- Write each stage result before the next stage reads it: route, then plan, then each step result.
- `Orchestrator.execute(run_id)` is safe to call at any time. It skips finished steps, sets interrupted
  (`running`) steps back to `pending`, and continues the DAG.
- Every step has an idempotency key `sha256(run_id:step_id)`. The key stays the same over retries and
  resumes. A2A workers get it in `message.metadata.idempotencyKey`, so a worker can drop a duplicate.
- The `events` table is append-only and hash-chained per run. It is the progress stream, the audit log
  and the source for `fork` (time travel).
- Waiting for a human does not block a thread: the run stops with status `waiting_approval`, and a
  decision starts it again.

## Consequences

- `tests/test_durability.py` kills a real process with SIGKILL while a step runs, then resumes. The
  finished step does not run again.
- A step that was running at the crash runs again. Side-effecting workers must use the idempotency key.
- SQLite is right for one host. A Postgres store is on the roadmap for several orchestrator replicas.
