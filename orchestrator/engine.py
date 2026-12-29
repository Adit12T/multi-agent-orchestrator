# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""The orchestrator: route -> plan -> schedule (parallel DAG) -> verify each step -> synthesize.

Durability: every stage writes its result to the store before the next stage reads it. ``execute`` is
safe to call again on the same run at any time (after a crash, after an approval, after a restart):
finished steps are skipped, interrupted steps run again with the same idempotency key.
"""
from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import os
import socket
import uuid
from collections.abc import Callable
from typing import Any

from . import telemetry
from .budget import Budget, BudgetExceeded
from .config import Settings
from .llm import LLM, build_llm
from .models import Plan, RunStatus, StepRecord, StepStatus, TaskSpec, WorkerResult
from .policy import evaluate, tainted_steps
from .resilience import CircuitBreaker, RepetitionGuard, WorkerError, retry
from .stages import Planner, Router, Synthesizer, Verifier, descendants, topo_order
from .store import Store
from .workers import Brief, Worker, build_worker

log = logging.getLogger(__name__)
class NotAllowed(Exception):
    """The caller may not decide this step."""


class RunBusy(RuntimeError):
    """Another process holds the run's lease."""


DONE = {StepStatus.SUCCEEDED, StepStatus.FAILED, StepStatus.SKIPPED, StepStatus.DENIED}


class Orchestrator:
    def __init__(self, settings: Settings, llm: LLM | None = None, store: Store | None = None,
                 workers: dict[str, Worker] | None = None):
        self.settings = settings
        self.llm = llm or build_llm(settings.llm)
        self.store = store or Store(settings.store.path, settings.store.artifacts)
        self.worker_cfg = {w.name: w for w in settings.workers}
        self.workers = workers or {w.name: build_worker(w, self.llm) for w in settings.workers}
        self.breakers = {n: CircuitBreaker(n, settings.limits.breaker_failures, settings.limits.breaker_reset_s)
                         for n in self.worker_cfg}
        self.router = Router(self.llm, settings)
        self.planner = Planner(self.llm, settings)
        self.verifier = Verifier(self.llm, settings)
        self.synth = Synthesizer(self.llm, settings)
        self.listeners: list[Callable[[dict], None]] = []
        self._global = asyncio.Semaphore(settings.limits.max_parallel)
        self._per_worker = {n: asyncio.Semaphore(w.max_parallel) for n, w in self.worker_cfg.items()}
        self._run_locks: dict[str, asyncio.Lock] = {}
        self.owner = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        self._step_tasks: dict[tuple[str, str], asyncio.Task] = {}
        self._steered: set[tuple[str, str]] = set()

    # events -----------------------------------------------------------------------------------------
    def emit(self, run_id: str, type_: str, step_id: str | None = None, **data: Any) -> None:
        ev = self.store.event(run_id, type_, step_id, **data)
        for fn in list(self.listeners):
            try:
                fn(ev)
            except Exception:  # noqa: BLE001 - a listener must not break a run
                log.exception("event listener failed")

    # public API -------------------------------------------------------------------------------------
    def start(self, goal: str, by: str | None = None) -> str:
        """``by`` is a verified name (an approver's key), so that nobody approves steps of their own run."""
        goal = goal.strip()
        if not goal:
            raise ValueError("goal is empty")
        run_id = self.store.create_run(goal)
        self.emit(run_id, "run_created", goal=goal, **({"by": by} if by else {}))
        return run_id

    async def run(self, goal: str) -> str:
        run_id = self.start(goal)
        await self.execute(run_id)
        return run_id

    def approve(self, run_id: str, step_id: str, approve: bool, by: str = "user", reason: str = "",
                verified: bool = False) -> None:
        """Decide a gated step. ``verified`` means that ``by`` was proved with a key and not only claimed."""
        if self.settings.policy.approvers:
            if not verified:
                raise NotAllowed("only an approver with their own key can decide a gated step")
            if by in self.requesters(run_id):
                raise NotAllowed("the person who started the run cannot decide its gated steps")
        steps = self.store.steps(run_id)
        if step_id not in steps or steps[step_id].status != StepStatus.AWAITING_APPROVAL:
            raise ValueError(f"step {step_id} of run {run_id} is not waiting for approval")
        self.store.decide(run_id, step_id, approve, by, reason)
        self.emit(run_id, "approval_decided", step_id, approved=approve, by=by, reason=reason, verified=verified)

    def requesters(self, run_id: str) -> set[str]:
        """Verified names that started this run or a run it was forked from."""
        names: set[str] = set()
        current: str | None = run_id
        while current:
            names |= {e["data"]["by"] for e in self.store.events(current)
                      if e["type"] in ("run_created", "run_forked") and e["data"].get("by")}
            current = (self.store.run(current) or {}).get("parent")
        return names

    def answer(self, run_id: str, step_id: str, text: str, by: str = "user") -> None:
        """Answer the question a worker asked. The step runs again with the answer (same A2A task if any)."""
        steps = self.store.steps(run_id)
        if step_id not in steps or steps[step_id].status != StepStatus.AWAITING_INPUT:
            raise ValueError(f"step {step_id} of run {run_id} is not waiting for input")
        if not text.strip():
            raise ValueError("answer is empty")
        self.store.answer(run_id, step_id, text.strip(), by)
        self.emit(run_id, "input_answered", step_id, by=by)

    def steer(self, run_id: str, step_id: str, note: str, by: str = "user") -> bool:
        """Add guidance for a step. A running attempt in this process is stopped and starts again with it.

        Returns True when a running attempt was interrupted. Steps on workers with external actions are not
        interrupted while running (that could repeat a side effect); their guidance applies to the next attempt.
        """
        steps = self.store.steps(run_id)
        if step_id not in steps:
            raise ValueError(f"unknown step {step_id}")
        rec = steps[step_id]
        if rec.status in (StepStatus.SUCCEEDED, StepStatus.SKIPPED, StepStatus.DENIED):
            raise ValueError(f"step {step_id} is {rec.status.value}; fork the run from it instead")
        note = note.strip()
        if not note:
            raise ValueError("guidance is empty")
        key = (run_id, step_id)
        task = self._step_tasks.get(key)
        interrupt = (rec.status == StepStatus.RUNNING and task is not None and not task.done()
                     and not self.worker_cfg[rec.worker].capabilities.external_action)
        self.emit(run_id, "step_steered", step_id, note=note[:2000], by=by, interrupted=interrupt)
        if interrupt:
            self._steered.add(key)
            task.cancel()
        return interrupt

    def fork(self, run_id: str, from_step: str | None = None, by: str | None = None) -> str:
        """New run with the same goal and plan. Steps before ``from_step`` keep their results (time travel)."""
        src = self.store.run(run_id)
        plan = self.store.get_plan(run_id)
        if not src or not plan:
            raise ValueError(f"run {run_id} has no plan to fork")
        if from_step and from_step not in {t.id for t in plan.tasks}:
            raise ValueError(f"unknown step {from_step}")
        new_id = self.store.create_run(src["goal"], parent=run_id)
        self.store.update_run(new_id, route=self.store.get_route(run_id), plan=plan)
        redo = ({from_step} | descendants(plan, from_step)) if from_step else {t.id for t in plan.tasks}
        kept = []
        for sid, rec in self.store.steps(run_id).items():
            if sid not in redo and rec.status == StepStatus.SUCCEEDED:
                self.store.put_step(rec.model_copy(update={"run_id": new_id}))
                kept.append(sid)
        self.emit(new_id, "run_forked", parent=run_id, from_step=from_step, kept=kept, redo=sorted(redo),
                  **({"by": by} if by else {}))
        return new_id

    async def aclose(self) -> None:
        for w in self.workers.values():
            await w.aclose()
        await self.llm.aclose()

    # the run ----------------------------------------------------------------------------------------
    async def execute(self, run_id: str) -> RunStatus:
        lock = self._run_locks.setdefault(run_id, asyncio.Lock())
        async with lock:
            run = self.store.run(run_id)
            if run is None:
                raise ValueError(f"unknown run {run_id}")
            ttl = self.settings.limits.lease_ttl_s
            self._take_over_dead_local_lease(run_id)
            if not self.store.acquire_lease(run_id, self.owner, ttl):
                raise RunBusy(f"run {run_id} is being executed by {self.store.lease_owner(run_id)}")
            main = asyncio.current_task()

            async def keep_lease() -> None:
                while True:
                    await asyncio.sleep(ttl / 3)
                    if not self.store.renew_lease(run_id, self.owner, ttl):
                        log.error("lost the lease on run %s; stopping", run_id)
                        main.cancel()
                        return
            renewer = asyncio.create_task(keep_lease())
            try:
                return await self._execute_leased(run_id, run)
            finally:
                renewer.cancel()
                self.store.release_lease(run_id, self.owner)

    def _take_over_dead_local_lease(self, run_id: str) -> None:
        """A lease held by a dead process on this host is released at once; other hosts wait for the TTL."""
        owner = self.store.lease_owner(run_id)
        if not owner:
            return
        host, _, rest = owner.partition(":")
        pid = rest.partition(":")[0]
        if host != socket.gethostname() or not pid.isdigit() or int(pid) == os.getpid():
            return
        try:
            os.kill(int(pid), 0)
        except ProcessLookupError:
            self.store.release_lease(run_id, owner)
            self.emit(run_id, "lease_recovered", previous_owner=owner)
        except PermissionError:
            pass                                   # the process exists (another user): keep waiting

    async def _execute_leased(self, run_id: str, run: dict) -> RunStatus:
        self.store.update_run(run_id, status=RunStatus.RUNNING, error=None)
        budget = Budget(self.settings.budget, self.settings.limits.max_steps, run["usd"] or 0.0,
                        run["tokens"] or 0)
        budget.steps = sum(r.attempt for r in self.store.steps(run_id).values())
        with telemetry.span(f"invoke_workflow {run_id}", attributes={
                "gen_ai.operation.name": "invoke_workflow", "orchestrator.run_id": run_id}) as sp:
            try:
                status = await self._execute(run_id, run["goal"], budget)
            except asyncio.CancelledError:
                self._save_cost(run_id, budget)
                self.store.update_run(run_id, status=RunStatus.FAILED, error="cancelled")
                self.emit(run_id, "run_cancelled")
                raise
            except Exception as exc:
                log.exception("run %s failed", run_id)
                self._save_cost(run_id, budget)
                self.store.update_run(run_id, status=RunStatus.FAILED, error=str(exc)[:500])
                self.emit(run_id, "run_failed", error=str(exc)[:500])
                return RunStatus.FAILED
            telemetry.set_attrs(sp, {"orchestrator.status": status.value, "orchestrator.cost_usd": budget.usd})
            return status

    def _save_cost(self, run_id: str, budget: Budget) -> None:
        self.store.update_run(run_id, usd=round(budget.usd, 6), tokens=budget.tokens)

    async def _execute(self, run_id: str, goal: str, budget: Budget) -> RunStatus:
        route = self.store.get_route(run_id)
        if route is None:
            route, resp = await self.router.route(goal, run_id)
            if resp:
                budget.charge(resp.usd, resp.tokens)
            self.store.update_run(run_id, route=route)
            self.emit(run_id, "routed", mode=route.mode.value, difficulty=route.difficulty, reason=route.reason)

        plan = self.store.get_plan(run_id)
        if plan is None:
            with telemetry.span("plan", attributes={"gen_ai.operation.name": "plan"}):
                plan, usd, tokens = await self.planner.plan(goal, route, run_id)
            budget.charge(usd, tokens)
            self.store.update_run(run_id, plan=plan)
            self.emit(run_id, "plan_created", tasks=[t.model_dump() for t in plan.tasks])
        self._save_cost(run_id, budget)

        steps = self.store.steps(run_id)
        for t in plan.tasks:
            if t.id not in steps:
                self.store.put_step(StepRecord(run_id=run_id, step_id=t.id, status=StepStatus.PENDING, worker=t.worker))
            elif steps[t.id].status == StepStatus.RUNNING:   # interrupted by a crash: run it again
                self.store.put_step(steps[t.id].model_copy(update={"status": StepStatus.PENDING}))
                self.emit(run_id, "step_resumed", t.id)

        budget_hit = await self._schedule(run_id, plan, route.difficulty, budget)
        return await self._finish(run_id, plan, budget, budget_hit)

    async def _schedule(self, run_id: str, plan: Plan, difficulty: str, budget: Budget) -> str | None:
        by_id = {t.id: t for t in plan.tasks}
        order = topo_order(plan) or [t.id for t in plan.tasks]
        guard = RepetitionGuard(self.settings.limits.max_repeats)
        running: dict[str, asyncio.Task] = {}
        budget_hit: str | None = None
        while True:
            steps = self.store.steps(run_id)
            for sid in order:                      # propagate failures down the DAG
                rec = steps[sid]
                if rec.status == StepStatus.PENDING and any(
                        steps[d].status in (StepStatus.FAILED, StepStatus.SKIPPED, StepStatus.DENIED)
                        for d in by_id[sid].deps):
                    steps[sid] = self._set(rec, StepStatus.SKIPPED, error="a step it depends on did not succeed")
                    self.emit(run_id, "step_skipped", sid, reason="dependency did not succeed")
                elif rec.status == StepStatus.AWAITING_INPUT and sid not in running:
                    asked = self.store.get_input(run_id, sid)
                    if asked and asked.get("answer"):
                        steps[sid] = self._set(rec, StepStatus.PENDING)
                elif rec.status == StepStatus.AWAITING_APPROVAL and sid not in running:
                    decision = self.store.decision(run_id, sid)
                    if decision == "approved":
                        steps[sid] = self._set(rec, StepStatus.PENDING)
                    elif decision == "denied":
                        steps[sid] = self._set(rec, StepStatus.DENIED, error="denied by a human")
                        self.emit(run_id, "step_denied", sid)
            steps = self.store.steps(run_id)
            soft = budget.soft_exceeded()
            if soft and not budget_hit:
                budget_hit = soft
                self.emit(run_id, "budget_soft_limit", limit=soft, **budget.snapshot())
            ready = [sid for sid in order if sid not in running and steps[sid].status == StepStatus.PENDING
                     and all(steps[d].status == StepStatus.SUCCEEDED for d in by_id[sid].deps)]
            if not budget_hit:
                for sid in ready:
                    running[sid] = asyncio.create_task(
                        self._step(run_id, plan, by_id[sid], steps, difficulty, budget, guard))
                    self._step_tasks[(run_id, sid)] = running[sid]
            if not running:
                break
            done, _ = await asyncio.wait(running.values(), return_when=asyncio.FIRST_COMPLETED)
            for sid in [s for s, t in running.items() if t in done]:
                task = running.pop(sid)
                self._step_tasks.pop((run_id, sid), None)
                if task.cancelled():
                    if (run_id, sid) in self._steered:          # steered: run the step again with the guidance
                        self._steered.discard((run_id, sid))
                        self._set(self.store.steps(run_id)[sid], StepStatus.PENDING)
                        continue
                    raise asyncio.CancelledError()
                exc = task.exception()
                if isinstance(exc, BudgetExceeded):
                    budget_hit = budget_hit or str(exc)
                elif exc is not None:
                    raise exc
            self._save_cost(run_id, budget)
        if budget_hit:
            for sid, rec in self.store.steps(run_id).items():
                if rec.status == StepStatus.PENDING:
                    self._set(rec, StepStatus.SKIPPED, error=f"budget: {budget_hit}")
                    self.emit(run_id, "step_skipped", sid, reason=f"budget: {budget_hit}")
        return budget_hit

    def _set(self, rec: StepRecord, status: StepStatus, **fields: Any) -> StepRecord:
        new = rec.model_copy(update={"status": status, **fields})
        self.store.put_step(new)
        return new

    def _brief(self, run_id: str, plan: Plan, task: TaskSpec, steps: dict[str, StepRecord]) -> Brief:
        taint = tainted_steps(plan, self.worker_cfg)
        context = []
        if task.input_from_deps:
            for d in task.deps:
                rec = steps.get(d)
                if rec and rec.result:
                    context.append({"step": d, "summary": rec.result.summary, "untrusted": bool(taint[d])})
        key = hashlib.sha256(f"{run_id}:{task.id}".encode()).hexdigest()[:32]
        guidance = [e["data"].get("note", "") for e in self.store.events(run_id)
                    if e["type"] == "step_steered" and e["step_id"] == task.id]
        return Brief(run_id=run_id, step_id=task.id, objective=task.objective, output_format=task.output_format,
                     success_criteria=task.success_criteria, boundaries=task.boundaries, goal=plan.goal,
                     context=context, guidance=guidance, idempotency_key=key)

    async def _step(self, run_id: str, plan: Plan, task: TaskSpec, steps: dict[str, StepRecord],
                    difficulty: str, budget: Budget, guard: RepetitionGuard) -> None:
        cfg = self.worker_cfg[task.worker]
        rec = steps[task.id]
        decision = evaluate(task.id, plan, self.worker_cfg, self.settings.policy)
        brief = self._brief(run_id, plan, task, steps)
        if decision.needs_approval:
            verdict = self.store.decision(run_id, task.id)
            if verdict is None:
                self._set(rec, StepStatus.AWAITING_APPROVAL)
                self.emit(run_id, "approval_required", task.id, worker=cfg.name, reasons=decision.reasons,
                          capabilities=decision.capabilities, tainted_by=decision.tainted_by,
                          objective=task.objective)
                return
            if verdict == "denied":
                self._set(rec, StepStatus.DENIED, error="denied by a human")
                self.emit(run_id, "step_denied", task.id)
                return
        asked = self.store.get_input(run_id, task.id)
        if asked and asked.get("answer"):
            brief.feedback = f"You asked: {asked['question']}\nThe user answered: {asked['answer']}"
            if rec.result and rec.result.data.get("a2a_task_id"):
                brief.remote_task_id = rec.result.data["a2a_task_id"]
                brief.remote_context_id = rec.result.data.get("context_id")
        if not guard.allow(cfg.name, brief.render()):
            self._set(rec, StepStatus.FAILED, error="repetition guard: same brief to the same worker again")
            self.emit(run_id, "step_failed", task.id, error="repetition guard")
            return

        if difficulty == "hard":
            brief.model_role = "escalate"
        brief.on_progress = lambda text: self.emit(run_id, "step_progress", task.id, text=text)
        # A retry repeats the call. For a worker with side effects (e-mail, writes) that repeats the side effect,
        # so its output is checked once and not retried (found by the benchmark: two e-mails per run).
        tries = 1 if cfg.capabilities.external_action else self.settings.limits.verifier_retries + 1
        for _ in range(tries):
            try:
                budget.check()
                budget.count_step()
            except BudgetExceeded:
                self._set(rec, StepStatus.PENDING)
                raise
            rec = self._set(rec, StepStatus.RUNNING, attempt=rec.attempt + 1)
            self.emit(run_id, "step_started", task.id, worker=cfg.name, attempt=rec.attempt,
                      idempotency_key=brief.idempotency_key)
            try:
                result = await self._call_worker(cfg.name, brief, task.id, run_id)
            except (TimeoutError, WorkerError) as exc:
                msg = str(exc) or "timeout"
                self._set(rec, StepStatus.FAILED, error=msg[:500])
                self.emit(run_id, "step_failed", task.id, error=msg[:500])
                return
            budget.charge(result.usd, result.tokens)
            if result.needs_input:
                if asked and asked.get("answer") == result.needs_input:   # defensive: never loop on one answer
                    self._set(rec, StepStatus.FAILED, error="worker asked again after the answer")
                    return
                self.store.ask(run_id, task.id, result.needs_input[:2000])
                self._set(rec, StepStatus.AWAITING_INPUT, result=result, error=None)
                self.emit(run_id, "input_required", task.id, worker=cfg.name, question=result.needs_input[:2000])
                return
            artifact = None
            limit = self.settings.limits.summary_chars
            if len(result.summary) > limit:
                artifact = self.store.put_artifact(result.summary)
                result = result.model_copy(update={"summary": result.summary[:limit] +
                                                   f"\n[truncated; full output in artifact {artifact}]"})
            verdict, usd, tokens = await self.verifier.verify(task, result, run_id)
            budget.charge(usd, tokens)
            if verdict.passed:
                self._set(rec, StepStatus.SUCCEEDED, result=result, verdict=verdict, artifact=artifact, error=None)
                self.emit(run_id, "step_succeeded", task.id, summary=result.summary[:400], sources=result.sources,
                          verdict=verdict.reason, artifact=artifact, usd=result.usd, tokens=result.tokens)
                return
            self.emit(run_id, "step_rejected", task.id, reason=verdict.reason, attempt=rec.attempt)
            brief.feedback = verdict.reason
            brief.model_role = "escalate"          # cascade: the next try uses the stronger model alias
            rec = self._set(rec, StepStatus.RUNNING, result=result, verdict=verdict)
        self._set(rec, StepStatus.FAILED, error=f"verifier: {rec.verdict.reason if rec.verdict else 'rejected'}"[:500])
        self.emit(run_id, "step_failed", task.id, error="verifier rejected the output")

    async def _call_worker(self, name: str, brief: Brief, step_id: str, run_id: str) -> WorkerResult:
        cfg = self.worker_cfg[name]
        cache_key = None
        if cfg.cache_ttl_s > 0 and not cfg.capabilities.external_action:
            cache_key = hashlib.sha256(f"{name}\x00{brief.model_role}\x00{brief.render()}".encode()).hexdigest()
            cached = self.store.cache_get(cache_key, cfg.cache_ttl_s)
            if cached:
                self.emit(run_id, "cache_hit", step_id, worker=name)
                return cached.model_copy(update={"usd": 0.0, "tokens": 0})
        breaker = self.breakers[name]
        remote = cfg.type in ("a2a", "local_rag")

        def on_retry(n: int, exc: BaseException) -> None:
            self.emit(run_id, "step_retry", step_id, attempt=n, error=str(exc)[:300])

        async with self._global, self._per_worker[name]:
            breaker.before()      # checked after the wait for a slot: the breaker may have opened meanwhile
            with telemetry.span(f"invoke_agent {name}", kind="client" if remote else "internal", attributes={
                    "gen_ai.operation.name": "invoke_agent", "gen_ai.agent.name": name,
                    "orchestrator.step_id": step_id}):
                try:
                    result = await asyncio.wait_for(
                        retry(lambda: self.workers[name].run(brief), attempts=self.settings.limits.retries,
                              on_retry=on_retry),
                        timeout=min(cfg.timeout_s * (self.settings.limits.retries + 1),
                                    self.settings.limits.step_timeout_s))
                except Exception:
                    breaker.failure()
                    raise
        breaker.success()
        if cache_key and not result.needs_input:
            self.store.cache_put(cache_key, result)
        return result

    async def _finish(self, run_id: str, plan: Plan, budget: Budget, budget_hit: str | None) -> RunStatus:
        steps = self.store.steps(run_id)
        waiting = [s for s, r in steps.items() if r.status == StepStatus.AWAITING_APPROVAL]
        asking = [s for s, r in steps.items() if r.status == StepStatus.AWAITING_INPUT]
        self._save_cost(run_id, budget)
        if waiting or asking:
            status = RunStatus.WAITING_INPUT if asking else RunStatus.WAITING_APPROVAL
            self.store.update_run(run_id, status=status)
            self.emit(run_id, "run_waiting", steps=waiting + asking, approvals=waiting, questions=asking)
            return status
        order = topo_order(plan) or [t.id for t in plan.tasks]
        parts, problems = [], []
        for sid in order:
            r = steps[sid]
            if r.status == StepStatus.SUCCEEDED and r.result:
                parts.append({"step": sid, "worker": r.worker, "summary": r.result.summary,
                              "sources": r.result.sources,
                              "untrusted": self.worker_cfg[r.worker].capabilities.untrusted_input})
            else:
                problems.append(f"{sid} ({r.worker}): {r.status.value} - {r.error or ''}".strip(" -"))
        if parts:
            final, usd, tokens = await self.synth.synthesize(plan.goal, parts, problems, run_id)
            budget.charge(usd, tokens)
        else:
            final = Synthesizer.fallback(plan.goal, parts, problems)
        if budget_hit:
            status = RunStatus.BUDGET_EXCEEDED
        elif not problems:
            status = RunStatus.SUCCEEDED
        elif parts:
            status = RunStatus.PARTIAL
        else:
            status = RunStatus.FAILED
        self._save_cost(run_id, budget)
        self.store.update_run(run_id, status=status, final=final)
        self.emit(run_id, "run_finished", status=status.value, **budget.snapshot())
        return status


@contextlib.asynccontextmanager
async def orchestrator(settings: Settings, **kwargs):
    orch = Orchestrator(settings, **kwargs)
    try:
        yield orch
    finally:
        await orch.aclose()
