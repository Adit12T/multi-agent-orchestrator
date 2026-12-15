# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Crash, resume, fork, audit chain. The SIGKILL test kills a real process in the middle of a run."""
import asyncio
import os
import signal
import sqlite3
import subprocess
import sys
import textwrap
import time
from pathlib import Path

from conftest import make, task, w
from orchestrator.models import RunStatus, StepStatus
from orchestrator.store import Store

PLAN = {"goal": "g", "tasks": [task("a", "w1"), task("b", "w2", ["a"]), task("c", "w1", ["b"])]}


async def test_resume_after_interruption_skips_finished_steps(tmp_path):
    orch, fakes = make(tmp_path, [w("w1"), w("w2")], PLAN)
    gate = asyncio.Event()
    original = fakes["w2"].run

    async def hang(brief):
        await gate.wait()            # never set: simulates the process dying while b runs
        return await original(brief)
    fakes["w2"].run = hang
    run_id = orch.start("g")
    t = asyncio.create_task(orch.execute(run_id))
    await asyncio.sleep(0.3)
    t.cancel()
    await asyncio.gather(t, return_exceptions=True)
    assert orch.store.steps(run_id)["a"].status == StepStatus.SUCCEEDED
    assert orch.store.steps(run_id)["b"].status == StepStatus.RUNNING

    # a new process: same database, fresh workers
    orch2, fakes2 = make(tmp_path, [w("w1"), w("w2")], PLAN, store=Store(tmp_path / "o.db", tmp_path / "a"))
    status = await orch2.execute(run_id)
    assert status == RunStatus.SUCCEEDED
    assert [c.step_id for c in fakes2["w1"].calls] == ["c"]          # a was not run again
    assert [c.step_id for c in fakes2["w2"].calls] == ["b"]
    b_keys = {c.idempotency_key for c in fakes["w2"].calls + fakes2["w2"].calls}
    assert len(b_keys) == 1                                          # same key: the worker can dedupe
    assert any(e["type"] == "step_resumed" for e in orch2.store.events(run_id))


CHILD = textwrap.dedent('''
    import asyncio, sys, json
    sys.path.insert(0, {tests!r}); sys.path.insert(0, {root!r})
    from conftest import make, task, w
    from orchestrator.models import WorkerResult
    plan = {plan!r}
    log = {log!r}
    def slow(name):
        def fn(brief, n):
            with open(log, "a") as f:
                f.write(f"{{name}}:{{brief.step_id}}\\n")
            return WorkerResult(summary=f"{{name}} did {{brief.step_id}}")
        return fn
    class P: pass
    import pathlib
    orch, fakes = make(pathlib.Path({tmp!r}), [w("w1"), w("w2")], plan, fns={{"w1": slow("w1"), "w2": slow("w2")}},
                       delay={delay})
    run_id = orch.start("g")
    print(run_id, flush=True)
    asyncio.run(orch.execute(run_id))
''')


def test_sigkill_mid_run_then_resume(tmp_path):
    log = tmp_path / "calls.log"
    root = str(Path(__file__).resolve().parents[1])
    script = tmp_path / "child.py"
    script.write_text(CHILD.format(tests=str(Path(__file__).parent), root=root, plan=PLAN, log=str(log),
                                   tmp=str(tmp_path), delay=0.6))
    proc = subprocess.Popen([sys.executable, str(script)], stdout=subprocess.PIPE, text=True)
    run_id = proc.stdout.readline().strip()
    deadline = time.time() + 10
    while time.time() < deadline:            # wait until step a is finished, then kill during step b
        db = sqlite3.connect(tmp_path / "o.db")
        rows = dict(db.execute("SELECT step_id, status FROM steps WHERE run_id=?", (run_id,)).fetchall())
        db.close()
        if rows.get("a") == "succeeded" and rows.get("b") == "running":
            break
        time.sleep(0.05)
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait()

    orch, fakes = make(tmp_path, [w("w1"), w("w2")], PLAN)
    status = asyncio.run(orch.execute(run_id))
    assert status == RunStatus.SUCCEEDED
    assert [c.step_id for c in fakes["w1"].calls] == ["c"]
    assert log.read_text().splitlines().count("w1:a") == 1           # zero duplicate runs of finished step a
    assert orch.store.verify_chain(run_id)


async def test_fork_keeps_results_before_the_chosen_step(tmp_path):
    orch, fakes = make(tmp_path, [w("w1"), w("w2")], PLAN)
    run_id = await orch.run("g")
    assert len(fakes["w1"].calls) == 2
    new_id = orch.fork(run_id, from_step="b")
    await orch.execute(new_id)
    assert [c.step_id for c in fakes["w1"].calls] == ["a", "c", "c"]   # a reused, b and c run again
    assert [c.step_id for c in fakes["w2"].calls] == ["b", "b"]
    assert orch.store.run(new_id)["parent"] == run_id


async def test_event_chain_detects_tampering(tmp_path):
    orch, _ = make(tmp_path, [w("w1")], {"goal": "g", "tasks": [task("a", "w1")]})
    run_id = await orch.run("g")
    assert orch.store.verify_chain(run_id)
    db = sqlite3.connect(tmp_path / "o.db")
    db.execute("UPDATE events SET data='{\"approved\": true}' WHERE run_id=? AND type='step_started'", (run_id,))
    db.commit()
    db.close()
    assert not orch.store.verify_chain(run_id)


async def test_secrets_are_redacted_from_the_event_log(tmp_path):
    from orchestrator.models import WorkerResult
    leak = WorkerResult(summary="config: api_key=sk-abcdefghijklmnopqrstuvwx and Bearer abcdefghijklmnopqrstu")
    orch, _ = make(tmp_path, [w("w1")], {"goal": "g", "tasks": [task("a", "w1")]}, fns={"w1": lambda b, n: leak})
    run_id = await orch.run("g")
    text = str(orch.store.events(run_id))
    assert "sk-abcdefghijklmnop" not in text and "abcdefghijklmnopqrstu" not in text
    assert "[REDACTED]" in text
