# ADR 0003: Enforce the Agents Rule of Two in code

Status: accepted (2026-12)

## Context

Prompt injection has no reliable model-level defense. Simon Willison's "lethal trifecta" and Meta's
"Agents Rule of Two" (Oct 2025) give a practical rule: in one session, an agent may hold at most two of

- A: it processes untrusted input,
- B: it can read private data or sensitive systems,
- C: it can change state or communicate externally.

If a task needs all three, a human approves it, or the work is split into separate sessions.

In a multi-agent run the risk moves between agents: a worker that reads a web page passes a summary on,
and the next worker reads that summary.

## Decision

- Each worker declares its capabilities in the config: `untrusted_input`, `private_data`,
  `external_action`.
- The policy engine computes taint through the plan DAG: a step holds A when its worker reads untrusted
  input or when any upstream step that feeds it did.
- A step that holds A, B and C stops with `awaiting_approval`. The event shows the reasons and the
  upstream steps that caused the taint. Steps on workers with `external_action` also need approval by
  default (`policy.approve_external_actions`).
- Untrusted results go into the next brief inside delimiters, labelled as data and not as instructions.
- The plan is fixed before any worker reads untrusted data (plan-then-execute), so injected text cannot
  add tasks or change workers. A worker's output changes the plan only through the verifier.

## Consequences

- The demo shows the gate: the `fix` step gets untrusted web findings, can read private data and can
  change the repository, so it waits for a human.
- Plan-then-execute stops control-flow hijacking but not argument tampering. Approval gates on
  irreversible actions stay on whatever the policy engine decides.
