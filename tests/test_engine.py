# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
import asyncio
import time

import pytest

from conftest import brain, make, task, w
from orchestrator.config import WorkerConfig
from orchestrator.models import Plan, RunStatus, StepStatus, WorkerResult
from orchestrator.resilience import WorkerError
from orchestrator.stages import descendants, topo_order, validate_plan

WORKERS3 = [w("w1"), w("w2"), w("w3")]


def _plan(*tasks):
    return Plan.model_validate({"goal": "g", "tasks": list(tasks)})


def test_plan_validation_finds_cycles_and_unknowns():
    workers = {n: WorkerConfig(name=n, type="demo", description="d") for n in ("w1", "w2")}
    assert validate_plan(_plan(task("a", "w1"), task("b", "w2", ["a"])), workers) == []
    assert "the deps have a cycle" in validate_plan(_plan(task("a", "w1", ["b"]), task("b", "w2", ["a"])), workers)
    assert any("unknown worker" in p for p in validate_plan(_plan(task("a", "nope")), workers))
    assert any("unknown dep" in p for p in validate_plan(_plan(task("a", "w1", ["zz"])), workers))
    assert any("itself" in p for p in validate_plan(_plan(task("a", "w1", ["a"])), workers))


def test_topo_order_and_descendants():
    p = _plan(task("c", "w", ["a", "b"]), task("a", "w"), task("b", "w", ["a"]), task("d", "w", ["c"]))
    order = topo_order(p)
    assert order.index("a") < order.index("b") < order.index("c") < order.index("d")
    assert descendants(p, "b") == {"c", "d"}


async def test_independent_steps_run_in_parallel(tmp_path, plan3):
    orch, fakes = make(tmp_path, WORKERS3, plan3, delay=0.3)
    t0 = time.monotonic()
    run_id = await orch.run("g")
    elapsed = time.monotonic() - t0
    run = orch.store.run(run_id)
    assert run["status"] == RunStatus.SUCCEEDED.value
    assert elapsed < 0.85, elapsed            # a and b together (0.3), then c (0.3); serial would be 0.9+
    assert "w1 result for a" in run["final"] and "w3 result for c" in run["final"]
    # c receives the results of a and b, not the raw goal of other tasks
    ctx = fakes["w3"].calls[0].context
    assert [c["step"] for c in ctx] == ["a", "b"]


async def test_concurrency_limit_is_respected(tmp_path):
    plan = {"goal": "g", "tasks": [task(f"t{i}", "w1") for i in range(6)]}
    orch, fakes = make(tmp_path, [{**w("w1"), "max_parallel": 2}], plan, delay=0.05)
    await orch.run("g")
    assert fakes["w1"].max_active == 2


async def test_failed_step_skips_its_dependents(tmp_path, plan3):
    def boom(brief, n):
        raise WorkerError("worker crashed")
    orch, _ = make(tmp_path, WORKERS3, plan3, fns={"w2": boom})
    run_id = await orch.run("g")
    steps = orch.store.steps(run_id)
    assert steps["a"].status == StepStatus.SUCCEEDED
    assert steps["b"].status == StepStatus.FAILED
    assert steps["c"].status == StepStatus.SKIPPED
    run = orch.store.run(run_id)
    assert run["status"] == RunStatus.PARTIAL.value
    assert "w1 result for a" in run["final"]


async def test_transient_errors_are_retried(tmp_path):
    def flaky(brief, n):
        if n < 2:
            raise WorkerError("503 from worker", retryable=True)
        return WorkerResult(summary="worked on the second try")
    orch, fakes = make(tmp_path, [w("w1")], {"goal": "g", "tasks": [task("a", "w1")]}, fns={"w1": flaky})
    run_id = await orch.run("g")
    assert orch.store.run(run_id)["status"] == "succeeded"
    assert len(fakes["w1"].calls) == 2
    assert any(e["type"] == "step_retry" for e in orch.store.events(run_id))


async def test_circuit_breaker_opens_after_repeated_failures(tmp_path):
    plan = {"goal": "g", "tasks": [task(f"t{i}", "w1") for i in range(5)]}

    def boom(brief, n):
        raise WorkerError("down")
    orch, fakes = make(tmp_path, [{**w("w1"), "max_parallel": 1}], plan, fns={"w1": boom},
                       limits={"max_parallel": 1, "retries": 0, "breaker_failures": 2})
    run_id = await orch.run("g")
    assert len(fakes["w1"].calls) == 2            # the breaker stops calls 3, 4 and 5
    errors = [r.error for r in orch.store.steps(run_id).values()]
    assert sum("circuit open" in (e or "") for e in errors) == 3
    assert orch.store.run(run_id)["status"] == RunStatus.FAILED.value


async def test_verifier_rejection_retries_with_feedback_and_stronger_model(tmp_path):
    def answers(brief, n):
        return WorkerResult(summary="TODO" if n == 1 else "A specific, complete answer with numbers 42.")
    handler = brain({"goal": "g", "tasks": [task("a", "w1")]}, verdict=lambda out: "TODO" not in out)
    orch, fakes = make(tmp_path, [w("w1")], None, fns={"w1": answers}, handler=handler)
    run_id = await orch.run("g")
    assert orch.store.run(run_id)["status"] == "succeeded"
    second = fakes["w1"].calls[1]
    assert second.feedback == "needs more detail"
    assert second.model_role == "escalate"
    types = [e["type"] for e in orch.store.events(run_id)]
    assert types.count("step_rejected") == 1


async def test_verifier_gives_up_after_retries(tmp_path):
    handler = brain({"goal": "g", "tasks": [task("a", "w1")]}, verdict=lambda out: False)
    orch, fakes = make(tmp_path, [w("w1")], None, handler=handler, limits={"verifier_retries": 1})
    run_id = await orch.run("g")
    assert orch.store.steps(run_id)["a"].status == StepStatus.FAILED
    assert len(fakes["w1"].calls) == 2


async def test_budget_stops_new_work_and_synthesizes_partial_result(tmp_path):
    plan = {"goal": "g", "tasks": [task("a", "w1"), task("b", "w1", ["a"]), task("c", "w1", ["b"])]}
    orch, fakes = make(tmp_path, [w("w1")], plan, usd_per_call=0.10, budget={"usd": 0.35, "soft_ratio": 0.8})
    run_id = await orch.run("g")
    run = orch.store.run(run_id)
    assert run["status"] == RunStatus.BUDGET_EXCEEDED.value
    assert len(fakes["w1"].calls) < 3
    assert any(e["type"] == "budget_soft_limit" for e in orch.store.events(run_id))
    skipped = [s for s, r in orch.store.steps(run_id).items() if r.status == StepStatus.SKIPPED]
    assert skipped and run["final"]


async def test_single_mode_collapses_the_plan_to_one_worker(tmp_path):
    handler = brain({"goal": "g", "tasks": [task("a", "w1"), task("b", "w2")]},
                    route={"mode": "single", "difficulty": "easy", "reason": "sequential"})
    orch, fakes = make(tmp_path, [w("w1"), w("w2")], None, handler=handler)
    run_id = await orch.run("refactor one function")
    plan = orch.store.get_plan(run_id)
    assert len(plan.tasks) == 1 and plan.tasks[0].objective == "refactor one function"
    assert not fakes["w2"].calls


async def test_invalid_plan_is_repaired_then_falls_back(tmp_path):
    calls = {"n": 0}

    def handler(role, messages, schema):
        if role == "router":
            return {"mode": "parallel", "difficulty": "medium"}
        if role == "planner":
            calls["n"] += 1
            return {"goal": "g", "tasks": [task("a", "ghost")]}       # never valid
        return {"passed": True, "reason": "ok"} if role == "verifier" else "x"
    orch, fakes = make(tmp_path, [w("w1")], None, handler=handler)
    run_id = await orch.run("g")
    plan = orch.store.get_plan(run_id)
    assert calls["n"] == 2                                            # one repair attempt
    assert plan.tasks[0].worker == "w1" and "fallback" in plan.tasks[0].boundaries.lower()


async def test_large_output_goes_to_the_artifact_store(tmp_path):
    big = "x" * 9000
    orch, _ = make(tmp_path, [w("w1")], {"goal": "g", "tasks": [task("a", "w1")]},
                   fns={"w1": lambda b, n: WorkerResult(summary=big)}, limits={"summary_chars": 1000})
    run_id = await orch.run("g")
    rec = orch.store.steps(run_id)["a"]
    assert rec.artifact and orch.store.get_artifact(rec.artifact) == big
    assert len(rec.result.summary) < 1200


async def test_result_cache_reuses_read_only_results(tmp_path):
    plan = {"goal": "g", "tasks": [task("a", "w1", objective="look up the runbook")]}
    workers = [{**w("w1"), "cache_ttl_s": 60}]
    orch, fakes = make(tmp_path, workers, plan)
    await orch.run("g")
    run2 = await orch.run("g")
    assert len(fakes["w1"].calls) == 1
    assert any(e["type"] == "cache_hit" for e in orch.store.events(run2))


async def test_cancel_marks_the_run_failed(tmp_path):
    orch, _ = make(tmp_path, [w("w1")], {"goal": "g", "tasks": [task("a", "w1")]}, delay=5)
    run_id = orch.start("g")
    t = asyncio.create_task(orch.execute(run_id))
    await asyncio.sleep(0.2)
    t.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t
    assert orch.store.run(run_id)["error"] == "cancelled"


async def test_side_effecting_worker_is_not_retried_after_rejection(tmp_path):
    handler = brain({"goal": "g", "tasks": [task("a", "mailer")]}, verdict=lambda out: False)
    orch, fakes = make(tmp_path, [w("mailer", external_action=True)], None, handler=handler,
                       policy={"approve_external_actions": False})
    run_id = await orch.run("g")
    assert len(fakes["mailer"].calls) == 1          # one e-mail, not two
    assert orch.store.steps(run_id)["a"].status == StepStatus.FAILED
