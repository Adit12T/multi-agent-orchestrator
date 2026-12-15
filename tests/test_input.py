# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""A worker asks a question (A2A TASK_STATE_INPUT_REQUIRED); the user answers; the same remote task continues."""
import json

import httpx
import respx
from fastapi.testclient import TestClient

from conftest import brain, make, settings, task, w
from orchestrator.api import create_app
from orchestrator.engine import Orchestrator
from orchestrator.llm import MockLLM
from orchestrator.models import RunStatus, StepStatus, WorkerResult

URL = "http://agent.test/a2a"


async def test_question_pauses_the_run_and_the_answer_continues_it(tmp_path):
    def ask_first(brief, n):
        if n == 1:
            return WorkerResult(summary="?", needs_input="Which environment: QA or PROD?")
        return WorkerResult(summary=f"Compared files in the environment the user named. {brief.feedback}")
    plan = {"goal": "g", "tasks": [task("a", "w1"), task("b", "w2", ["a"])]}
    orch, fakes = make(tmp_path, [w("w1"), w("w2")], plan, fns={"w1": ask_first})
    run_id = await orch.run("g")
    assert orch.store.run(run_id)["status"] == RunStatus.WAITING_INPUT.value
    assert orch.store.steps(run_id)["a"].status == StepStatus.AWAITING_INPUT
    assert orch.store.get_input(run_id, "a")["question"] == "Which environment: QA or PROD?"
    assert not fakes["w2"].calls

    orch.answer(run_id, "a", "QA")
    assert await orch.execute(run_id) == RunStatus.SUCCEEDED
    assert "The user answered: QA" in fakes["w1"].calls[1].feedback
    assert len(fakes["w2"].calls) == 1


@respx.mock
async def test_a2a_answer_continues_the_same_remote_task(tmp_path):
    sent = []

    def agent(request):
        body = json.loads(request.content)
        msg = body["params"]["message"]
        sent.append(msg)
        if "taskId" not in msg:
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"task": {
                "id": "remote-7", "contextId": "ctx-7", "status": {
                    "state": "TASK_STATE_INPUT_REQUIRED",
                    "message": {"parts": [{"text": "Which partner ID?"}]}}}}})
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"task": {
            "id": "remote-7", "status": {"state": "TASK_STATE_COMPLETED"},
            "artifacts": [{"parts": [{"text": f"Reconciled partner {msg['parts'][0]['text'][-4:]}"}]}]}}})
    respx.post(URL).mock(side_effect=agent)
    s = settings(tmp_path, [{"name": "edi", "type": "a2a", "url": URL, "description": "EDI agent"}])
    plan = {"goal": "g", "tasks": [task("rec", "edi")]}
    orch = Orchestrator(s, llm=MockLLM(s.llm, brain(plan)))
    run_id = await orch.run("reconcile")
    assert orch.store.run(run_id)["status"] == "waiting_input"
    orch.answer(run_id, "rec", "ACME")
    assert await orch.execute(run_id) == RunStatus.SUCCEEDED
    assert sent[1]["taskId"] == "remote-7" and sent[1]["contextId"] == "ctx-7"
    assert "The user answered: ACME" in sent[1]["parts"][0]["text"]
    assert "Reconciled partner ACME" in orch.store.run(run_id)["final"]


def test_answer_over_http(tmp_path):
    def ask_first(brief, n):
        return WorkerResult(summary="?", needs_input="Date?") if n == 1 else WorkerResult(summary="done for date")
    orch, _ = make(tmp_path, [w("w1")], {"goal": "g", "tasks": [task("a", "w1")]}, fns={"w1": ask_first})
    with TestClient(create_app(orch.settings, orch=orch)) as c:
        run_id = c.post("/runs", json={"goal": "do it"}).json()["run_id"]
        import time
        for _ in range(100):
            run = c.get(f"/runs/{run_id}").json()
            if run["status"] == "waiting_input":
                break
            time.sleep(0.05)
        assert run["steps"][0]["question"] == "Date?"
        assert c.post(f"/runs/{run_id}/steps/a/decision", json={"approve": True}).status_code == 409
        assert c.post(f"/runs/{run_id}/steps/a/input", json={"answer": "2026-12-13"}).status_code == 200
        for _ in range(100):
            if c.get(f"/runs/{run_id}").json()["status"] == "succeeded":
                break
            time.sleep(0.05)
        assert c.get(f"/runs/{run_id}").json()["status"] == "succeeded"
