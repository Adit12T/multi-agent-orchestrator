# ADR 0001: Write the orchestrator core without an agent framework

Status: accepted (2026-12)

## Context

LangGraph, the OpenAI Agents SDK, Google ADK, Microsoft Agent Framework and Pydantic AI all supply
orchestration patterns. Each one adds a large dependency tree. The owner's rule for this repository is:
no untrusted third-party code, and only mainstream, maintained libraries.

A 2026 source-code study of eleven production coding-agent harnesses found that none of them uses an
agent framework in its runtime. Teams write the loop themselves and keep the control flow visible.

## Decision

- Write the core (router, planner, scheduler, verifier, synthesizer, policy, store) in plain Python
  with asyncio and Pydantic.
- Speak protocols, not SDKs: the OpenAI chat-completions API over HTTP (to llm-gateway-otel), A2A v1.0
  JSON-RPC (to worker agents), and HTTP to local-rag.
- Runtime dependencies: fastapi, uvicorn, httpx, pydantic, pyyaml. OpenTelemetry is optional.

## Consequences

- The full control flow is in about 2,000 lines that a reviewer can read.
- Durability, approvals and time travel are our own code, so tests must prove them
  (see `tests/test_durability.py`).
- We take ideas from the frameworks: checkpoint per step (LangGraph), agents-as-tools with one owner of
  the final answer (OpenAI Agents SDK), unique output keys for parallel workers (ADK).
- A framework adapter can come later as a worker type, without a change to the core.
