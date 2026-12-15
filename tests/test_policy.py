# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
from conftest import make, task, w
from orchestrator.config import PolicyConfig, WorkerConfig
from orchestrator.models import Plan, RunStatus, StepStatus
from orchestrator.policy import evaluate, redact, tainted_steps
from orchestrator.resilience import RepetitionGuard

WORKERS = [w("web", untrusted_input=True), w("db", private_data=True),
           w("fixer", private_data=True, external_action=True), w("writer")]
PLAN = {"goal": "g", "tasks": [task("search", "web"), task("lookup", "db"),
                               task("fix", "fixer", ["search", "lookup"]), task("report", "writer", ["fix"])]}


def _cfgs():
    return {d["name"]: WorkerConfig.model_validate(d) for d in WORKERS}


def test_taint_flows_down_the_dag():
    plan = Plan.model_validate(PLAN)
    taint = tainted_steps(plan, _cfgs())
    assert taint["search"] == ["search"] and taint["lookup"] == []
    assert taint["fix"] == ["search"] and taint["report"] == ["search"]


def test_rule_of_two_flags_three_capabilities():
    plan = Plan.model_validate(PLAN)
    d = evaluate("fix", plan, _cfgs(), PolicyConfig(approve_external_actions=False))
    assert d.needs_approval and "Rule of Two" in d.reasons[0]
    assert d.capabilities == {"untrusted_input": True, "private_data": True, "external_action": True}
    assert not evaluate("lookup", plan, _cfgs(), PolicyConfig()).needs_approval
    # without the tainted input the fixer holds only two of three
    clean = Plan.model_validate({"goal": "g", "tasks": [task("lookup", "db"), task("fix", "fixer", ["lookup"])]})
    assert not evaluate("fix", clean, _cfgs(), PolicyConfig(approve_external_actions=False)).needs_approval


async def test_gated_step_waits_then_runs_after_approval(tmp_path):
    orch, fakes = make(tmp_path, WORKERS, PLAN)
    run_id = await orch.run("g")
    assert orch.store.run(run_id)["status"] == RunStatus.WAITING_APPROVAL.value
    assert orch.store.steps(run_id)["fix"].status == StepStatus.AWAITING_APPROVAL
    assert not fakes["fixer"].calls
    ev = next(e for e in orch.store.events(run_id) if e["type"] == "approval_required")
    assert ev["data"]["tainted_by"] == ["search"]

    orch.approve(run_id, "fix", True, by="tester")
    status = await orch.execute(run_id)
    assert status == RunStatus.SUCCEEDED
    assert len(fakes["fixer"].calls) == 1 and len(fakes["web"].calls) == 1   # no step ran twice
    # the untrusted result reaches the fixer labelled as untrusted data
    ctx = {c["step"]: c for c in fakes["fixer"].calls[0].context}
    assert ctx["search"]["untrusted"] and not ctx["lookup"]["untrusted"]
    assert "UNTRUSTED DATA" in fakes["fixer"].calls[0].render()


async def test_denied_step_skips_dependents(tmp_path):
    orch, fakes = make(tmp_path, WORKERS, PLAN)
    run_id = await orch.run("g")
    orch.approve(run_id, "fix", False, reason="too risky")
    status = await orch.execute(run_id)
    steps = orch.store.steps(run_id)
    assert steps["fix"].status == StepStatus.DENIED
    assert steps["report"].status == StepStatus.SKIPPED
    assert status == RunStatus.PARTIAL and not fakes["fixer"].calls


async def test_approve_only_waiting_steps(tmp_path):
    orch, _ = make(tmp_path, WORKERS, PLAN)
    run_id = await orch.run("g")
    try:
        orch.approve(run_id, "search", True)
    except ValueError as exc:
        assert "not waiting" in str(exc)
    else:
        raise AssertionError("approving a finished step must fail")


def test_redaction_patterns():
    text = redact({"a": ["password: hunter2hunter2", "ghp_" + "a" * 30, "AKIA" + "B" * 16, "normal text"]})
    assert text["a"][:3] == ["[REDACTED]"] * 3 and text["a"][3] == "normal text"


def test_repetition_guard():
    g = RepetitionGuard(max_repeats=2)
    assert g.allow("w", "Do  X") and g.allow("w", "do x") and not g.allow("w", "DO X")
    assert g.allow("other", "do x")
