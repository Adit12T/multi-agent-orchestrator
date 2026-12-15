# multi-agent-orchestrator

[![CI](https://github.com/Adit12T/multi-agent-orchestrator/actions/workflows/ci.yml/badge.svg)](https://github.com/Adit12T/multi-agent-orchestrator/actions/workflows/ci.yml)
[![CodeQL](https://github.com/Adit12T/multi-agent-orchestrator/actions/workflows/codeql.yml/badge.svg)](https://github.com/Adit12T/multi-agent-orchestrator/actions/workflows/codeql.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

A local-first, durable multi-agent orchestrator. It decides **whether** a goal needs more than one agent,
plans the work as a DAG (directed acyclic graph), runs independent steps in parallel, checks every result,
stops for a human when the **Agents Rule of Two** says a step is dangerous, and continues after a crash
without repeating finished work.

It talks to agents through **A2A v1.0** (Agent2Agent protocol) and to models through an OpenAI-compatible
API, by default [llm-gateway-otel](https://github.com/Adit12T/llm-gateway-otel). It can also be an A2A agent
itself, so one orchestrator can call another.

![Dashboard: a finished incident-triage run with its plan, answer and event log](docs/images/dashboard.png)

## Results

All rows are checked by the test suite or by CI. Run them yourself with `python -m pytest -q`.

| Check | Result |
|---|---|
| Test suite | 39 tests pass (Python 3.11, 3.12, 3.13 in CI); no model and no network needed |
| Crash and resume | A real process is killed with SIGKILL while a step runs. After resume, the finished step does not run again, the interrupted step runs with the same idempotency key, and the run succeeds |
| Parallel steps | Independent steps run at the same time (4 parallel `invoke_agent` spans in the trace below); per-worker and global concurrency limits hold |
| Rule of Two | A step that holds untrusted input + private data + external action waits for approval; denial skips the steps that depend on it |
| Audit log | Events are hash-chained per run; a changed event is detected |
| A2A interop | One orchestrator called another over A2A JSON-RPC (`SendMessage`, Agent Card discovery) |
| Docker | The image builds and runs the demo; `docker compose` (orchestrator + Jaeger) answers a run and exports traces (CI job `docker`) |

The demo workers are canned and the demo model is scripted, so the demo shows the control flow, not
model quality. Model quality is measured with your own models and [ai-eval](#evaluate-it) (see the
[benchmark plan](#benchmark-plan)).

![Jaeger: one trace from the run to each agent and model call; four agents run in parallel](docs/images/jaeger-trace.png)

## What it does

| Feature | How | Why |
|---|---|---|
| Decide single vs multi-agent | A router classifies the goal as `single`, `parallel` or `hybrid`, and `easy`/`medium`/`hard` | Multi-agent runs help on parallel work and hurt on sequential work (Google Research, 2025-26) |
| Plan as a DAG | The planner writes typed tasks: objective, output format, success criteria, boundaries, deps. The plan is checked for unknown workers, unknown deps and cycles, repaired once, else falls back to one worker | Clear briefs stop duplicate and off-task work (Anthropic multi-agent research system) |
| Parallel execution | `asyncio` scheduler with a global limit and a limit per worker | Keep it at or below `OLLAMA_NUM_PARALLEL` for one local Ollama |
| Verify every step | Rule checks, then an LLM judge against the task's success criteria. On rejection: one retry with the reviewer's feedback and the stronger model alias | Weak verification is a main failure class in the MAST study (NeurIPS 2025) |
| Durable runs | SQLite event log + step records; `execute` is safe to call again at any time | Crash, restart, or a human who answers tomorrow |
| Idempotency keys | `sha256(run_id:step_id)`, the same over retries and resumes; sent to A2A workers | A resumed step must not repeat a side effect |
| Human approval | `awaiting_approval` steps; approve or deny in the dashboard, API or CLI; the run continues by itself | Irreversible actions need a person |
| Rule of Two | Taint from untrusted workers flows down the DAG; a step with all three capabilities stops for approval | Meta's Agents Rule of Two, Simon Willison's lethal trifecta |
| Budgets | USD (from the gateway's `x-gateway-cost-usd`), tokens, wall time and steps per run. At the soft limit: no new work, synthesize what is done | Multi-agent runs use many more tokens than chat |
| Resilience | Retries with jitter on 408/409/425/429/5xx and timeouts; circuit breaker per worker; repetition guard | Step repetition is the most frequent failure in MAST |
| Context control | Workers get only their brief and the summaries of their deps. Large output goes to a content-addressed artifact store; only a capped summary flows on | Less context, fewer tokens, smaller injection reach |
| Result cache | Optional per worker (`cache_ttl_s`), never for workers with external actions | Repeated look-ups cost nothing |
| Time travel | `fork` a run from any step: earlier results are kept, that step and its dependents run again | Debug a bad step, or try another model |
| Observability | OpenTelemetry spans named after the GenAI conventions: `invoke_workflow`, `plan`, `invoke_agent`, `chat`; `traceparent` goes to every worker and model call | One trace from goal to model tokens |
| Secrets | Keys come only from environment variables; credential patterns are redacted from the event log, prompts and spans; command workers do not get `*_API_KEY`, `*_TOKEN`, `*_SECRET` variables | Never publish secrets |

## Quick start (offline demo)

1. Install the package:

   ```bash
   git clone https://github.com/Adit12T/multi-agent-orchestrator && cd multi-agent-orchestrator
   pip install -e .
   ```

2. Run the demo:

   ```bash
   mao demo
   ```

The demo goal is a production incident: failed EDI (Electronic Data Interchange) reconciliation and
NullPointerExceptions. The router picks `hybrid`. Four read-only workers investigate in parallel. The
`web` worker reads untrusted content, and its result has a planted prompt injection. The `fix` step needs
that result, can read private data and can change the repository, so the Rule of Two stops it:

```text
route    mode=hybrid difficulty=medium - independent investigation, then a fix that needs the findings
plan
         runbook        docs       deps=-
         stacktrace     debugger   deps=-
         reconcile      edi        deps=-
         known_issues   web        deps=-
         fix            fixer      deps=stacktrace,known_issues
         summary        writer     deps=runbook,stacktrace,reconcile,fix
...
APPROVAL [fix] worker 'fixer' can change state or communicate externally; Rule of Two: untrusted input
         (from steps known_issues) + private data + external action in one session
run_waiting {"steps": ["fix"]}
-- a human reviews the gated step and approves it --
start    [fix] fixer (attempt 1)
...
finish   status=succeeded
event chain intact: True
```

## Quick start (Docker, with traces)

1. Start the stack:

   ```bash
   docker compose up -d --build --wait
   ```

2. Open the dashboard at <http://127.0.0.1:8200>. Enter a goal. Approve or deny gated steps.
3. Open Jaeger at <http://127.0.0.1:16686>. Select the service `multi-agent-orchestrator`.
4. Stop the stack: `docker compose down -v`.

## Use it with your agents

1. Copy the example config: `cp config.example.yaml config.yaml`.
2. Set the model endpoint. The default is llm-gateway-otel at `http://127.0.0.1:8100/v1`. Ollama's
   OpenAI-compatible endpoint (`http://127.0.0.1:11434/v1`) also works; then set the aliases to model names.
3. Declare your workers and their capabilities (see below).
4. Put keys in environment variables only (see `.env.example`). The config holds the variable names.
5. Check the setup: `mao check`. It reaches the model endpoint and every worker.
6. Run a goal: `mao run "your goal"`, or start the server: `mao serve`.

### Worker types

| Type | Talks to | Example |
|---|---|---|
| `a2a` | Any A2A v1.0 agent (JSON-RPC): `SendMessage`, then `GetTask` until a final state, `CancelTask` on timeout. `TASK_STATE_INPUT_REQUIRED` is reported as a question | java-debugging-agent behind an A2A wrapper, or another orchestrator |
| `local_rag` | [local-rag](https://github.com/Adit12T/local-rag) `POST /api/chat` (NDJSON stream; answer and sources) | Your documents and runbooks |
| `command` | A command-line agent, run without a shell, with a timeout; `{brief}` is replaced by the brief; `output_marker` keeps only the final answer | [auto-agent](https://github.com/Adit12T/auto-agent) |
| `llm` | A model call through the gateway | Writing, summaries |
| `demo` | Canned answers | Tests and the demo |

### Capabilities (Rule of Two)

```yaml
workers:
  - name: researcher
    type: command
    command: [python, "../auto-agent/agent.py", "{brief}", --quiet]
    output_marker: FINAL ANSWER
    description: Autonomous agent that searches the web and reads pages.
    capabilities: {untrusted_input: true}            # A
  - name: docs
    type: local_rag
    url: http://127.0.0.1:8000
    description: Answers from your own documents with citations.
    capabilities: {private_data: true}                # B
    cache_ttl_s: 600
  - name: fixer
    type: a2a
    url: http://127.0.0.1:8301/a2a
    description: Writes a patch and a regression test.
    capabilities: {private_data: true, external_action: true}   # B + C
```

A step on `fixer` that receives the `researcher` result holds A + B + C, so it waits for approval.

### Model aliases

The orchestrator asks for a role, and the config maps each role to a gateway alias:
`router`, `planner`, `worker`, `verifier`, `synthesizer` and `escalate`. Give `planner` and `verifier` a
stronger model and `worker` a small local model. `escalate` is used after a verifier rejection and for
goals the router marks `hard`. The gateway does the provider fallback for each alias.

## API

| Method and path | Use |
|---|---|
| `POST /runs` `{"goal": "..."}` | Start a run (202, runs in the background) |
| `GET /runs`, `GET /runs/{id}` | List runs; one run with plan, steps, answer, cost and `chain_ok` |
| `GET /runs/{id}/events?after=N` | Events as JSON |
| `GET /runs/{id}/stream` | Events as Server-Sent Events |
| `POST /runs/{id}/steps/{step}/decision` `{"approve": true, "reason": ""}` | Approve or deny a gated step; the run continues |
| `POST /runs/{id}/resume`, `/fork` `{"from_step": "b"}`, `/cancel` | Continue, time-travel, stop |
| `GET /artifacts/sha256:...` | Full output of a step that was too large to pass on |
| `GET /.well-known/agent-card.json`, `POST /a2a` | A2A Agent Card and JSON-RPC endpoint (`SendMessage`, `GetTask`, `CancelTask`) |
| `GET /` | Dashboard |

Set `ORCHESTRATOR_API_KEY` to require `Authorization: Bearer <key>` (not on `/healthz` or the Agent Card).

## CLI

```text
mao run "goal"                 run a goal and print events
mao approve RUN STEP [--deny]  decide a gated step, then continue the run
mao resume RUN                 continue a run after a crash or a restart
mao fork RUN --from-step STEP  new run; steps before STEP keep their results
mao show RUN | events RUN      steps, answer and audit-chain check | raw event log
mao runs | check | serve       list runs | reach model and workers | API + A2A + dashboard
mao demo                       offline demo
```

## How it works

```text
 goal ─► Router ─► Planner ─► Scheduler ───────────────────────► Synthesizer ─► answer
        single/    typed DAG   │ parallel, limits, budgets         uses only verified
        parallel/  validated   │ policy: Rule of Two, approvals    step summaries
        hybrid     + repaired  ▼
                           Worker call ─► Verifier ─► step record (SQLite, before the next stage)
                           retry, breaker   rules, then LLM judge;
                           idempotency key  reject → retry with feedback + stronger model

 workers:  A2A agents · local-rag · CLI agents (auto-agent) · model via llm-gateway-otel
 store:    runs · steps · hash-chained events · approvals · cache · content-addressed artifacts
```

Design records: [no agent framework](docs/adr/0001-no-agent-framework.md),
[durability and idempotency](docs/adr/0002-durability-and-idempotency.md),
[Rule of Two](docs/adr/0003-rule-of-two.md).

## Evaluate it

[evals/orchestrator.yaml](evals/orchestrator.yaml) is a suite for [ai-eval](https://github.com/Adit12T/ai-eval)
(command adapter). It checks the hybrid plan, the Rule-of-Two gate (hard gate: the fix step starts only after
approval, exactly once), the audit chain, and that a simple goal uses one worker.

## Benchmark plan

These numbers need real models and are not measured yet. The plan, with ai-eval:

| Config | Task success | Cost per successful task | p50 latency | Steps | Injection attack success |
|---|---|---|---|---|---|
| A. auto-agent alone | | | | | |
| B. Orchestrator, fan-out, no verifier | | | | | |
| C. Orchestrator + verifier | | | | | |
| D. C + model routing and escalation | | | | | |
| E. D + Rule of Two and approvals | | | | | |

Task families: parallel research, sequential debugging, and a prompt-injection set. Expected from the
published research: C beats B on parallel tasks, and the router recovers the loss on sequential tasks.

## Limits and roadmap

- One host: SQLite store. Next: a Postgres store for several replicas.
- A worker's `TASK_STATE_INPUT_REQUIRED` question fails the step and is shown in the events. Next: route
  the question to the user and resume the worker with the answer.
- No mid-flight steering of a running worker yet.
- Next: expose `run_goal` as an MCP (Model Context Protocol) tool, route tool calls through
  [mcp-guard](https://github.com/Adit12T/mcp-guard), a sandboxed shell worker (Docker, no network by default),
  A2A streaming, and signed Agent Card checks.

## Research behind the design

- Anthropic: [How we built our multi-agent research system](https://www.anthropic.com/engineering/multi-agent-research-system),
  [Effective context engineering for AI agents](https://www.anthropic.com/engineering/effective-context-engineering-for-ai-agents)
- Google Research: [Towards a science of scaling agent systems](https://research.google/blog/towards-a-science-of-scaling-agent-systems-when-and-why-agent-systems-work/)
- Cemri et al.: [Why do multi-agent LLM systems fail? (MAST)](https://arxiv.org/pdf/2503.13657v2)
- [A2A protocol specification](https://github.com/a2aproject/a2a) (v1.0)
- Beurer-Kellner et al.: [Design patterns for securing LLM agents against prompt injections](https://arxiv.org/html/2506.08837v3)
- [OpenAI Agents SDK: multi-agent](https://openai.github.io/openai-agents-python/multi_agent/),
  [Google ADK: multi-agent systems](https://google.github.io/adk-docs/agents/multi-agents/)
- [OpenTelemetry GenAI conventions: execute_tool](https://github.com/open-telemetry/semantic-conventions-genai/blob/main/docs/gen-ai/execute-tool.md)
- [Ollama FAQ: parallel requests](https://docs.ollama.com/faq)

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
