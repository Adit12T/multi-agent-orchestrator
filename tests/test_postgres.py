# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""The same durability guarantees on PostgreSQL. Set MAO_TEST_PG_URL to run (CI starts a Postgres service)."""
import asyncio
import os

import pytest

from conftest import make, task, w
from orchestrator.models import RunStatus, StepStatus
from orchestrator.store import Store

PG = os.environ.get("MAO_TEST_PG_URL")
pytestmark = pytest.mark.skipif(not PG, reason="MAO_TEST_PG_URL not set")
PLAN = {"goal": "g", "tasks": [task("a", "w1"), task("b", "w2", ["a"]), task("c", "w1", ["b"])]}


def pg_store(tmp_path):
    return Store(PG, tmp_path / "artifacts")


async def test_pg_run_resume_and_chain(tmp_path):
    orch, fakes = make(tmp_path, [w("w1"), w("w2")], PLAN, store=pg_store(tmp_path))
    gate = asyncio.Event()
    original = fakes["w2"].run

    async def hang(brief):
        await gate.wait()
        return await original(brief)
    fakes["w2"].run = hang
    run_id = orch.start("g")
    t = asyncio.create_task(orch.execute(run_id))
    await asyncio.sleep(0.3)
    t.cancel()
    await asyncio.gather(t, return_exceptions=True)

    orch2, fakes2 = make(tmp_path, [w("w1"), w("w2")], PLAN, store=pg_store(tmp_path))
    assert await orch2.execute(run_id) == RunStatus.SUCCEEDED
    assert [c.step_id for c in fakes2["w1"].calls] == ["c"]
    assert orch2.store.verify_chain(run_id)
    orch2.store._x("UPDATE events SET data='{}' WHERE run_id=? AND type='step_started'", (run_id,))
    assert not orch2.store.verify_chain(run_id)


async def test_pg_parallel_events_keep_one_chain(tmp_path):
    plan = {"goal": "g", "tasks": [task(f"t{i}", "w1") for i in range(8)]}
    orch, _ = make(tmp_path, [{**w("w1"), "max_parallel": 8}], plan, store=pg_store(tmp_path),
                   limits={"max_parallel": 8})
    run_id = await orch.run("g")
    assert orch.store.run(run_id)["status"] == "succeeded"
    assert orch.store.verify_chain(run_id)


async def test_pg_approval_flow(tmp_path):
    workers = [w("web", untrusted_input=True), w("fixer", private_data=True, external_action=True)]
    plan = {"goal": "g", "tasks": [task("search", "web"), task("fix", "fixer", ["search"])]}
    orch, fakes = make(tmp_path, workers, plan, store=pg_store(tmp_path))
    run_id = await orch.run("g")
    assert orch.store.steps(run_id)["fix"].status == StepStatus.AWAITING_APPROVAL
    orch.approve(run_id, "fix", True)
    assert await orch.execute(run_id) == RunStatus.SUCCEEDED
