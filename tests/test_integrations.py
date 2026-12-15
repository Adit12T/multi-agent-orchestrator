# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Workers and the gateway client against mocked HTTP servers (respx): A2A v1.0, local-rag, llm-gateway-otel."""
import json
import sys

import httpx
import pytest
import respx

from orchestrator.config import LLMConfig, WorkerConfig
from orchestrator.llm import GatewayLLM, LLMError
from orchestrator.models import Route
from orchestrator.resilience import WorkerError
from orchestrator.workers import A2AWorker, Brief, CommandWorker, LocalRagWorker

BRIEF = Brief(run_id="r1", step_id="s1", objective="find the bug", output_format="text", success_criteria="facts",
              boundaries="only this", idempotency_key="k1")
A2A_URL = "http://agent.test/a2a"


def a2a_cfg(**kw):
    return WorkerConfig(name="dbg", type="a2a", url=A2A_URL, description="d", timeout_s=5, **kw)


@respx.mock
async def test_a2a_send_message_then_poll_until_completed():
    seen = []

    def handler(request):
        body = json.loads(request.content)
        seen.append(body)
        assert request.headers["A2A-Version"] == "1.0"
        if body["method"] == "SendMessage":
            msg = body["params"]["message"]
            assert msg["role"] == "ROLE_USER" and msg["parts"][0]["text"].startswith("Your task: find the bug")
            assert msg["metadata"]["idempotencyKey"] == "k1"
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": {"task": {
                "id": "t-9", "contextId": "c", "status": {"state": "TASK_STATE_WORKING"}}}})
        assert body["method"] == "GetTask" and body["params"]["id"] == "t-9"
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": {"task": {
            "id": "t-9", "status": {"state": "TASK_STATE_COMPLETED"},
            "artifacts": [{"artifactId": "a", "parts": [{"text": "NPE at Foo.java:12"}, {"data": {"line": 12}}],
                           "metadata": {"sources": ["Foo.java"]}}]}}})
    respx.post(A2A_URL).mock(side_effect=handler)
    res = await A2AWorker(a2a_cfg(), poll_s=0.01).run(BRIEF)
    assert res.summary == 'NPE at Foo.java:12\n{"line": 12}'
    assert res.sources == ["Foo.java"] and res.data["a2a_task_id"] == "t-9"
    assert [b["method"] for b in seen] == ["SendMessage", "GetTask"]


@respx.mock
async def test_a2a_direct_message_input_required_and_errors():
    w = A2AWorker(a2a_cfg(), poll_s=0.01)
    respx.post(A2A_URL).mock(return_value=httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {
        "message": {"role": "ROLE_AGENT", "parts": [{"text": "quick answer"}]}}}))
    assert (await w.run(BRIEF)).summary == "quick answer"

    respx.post(A2A_URL).mock(return_value=httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"task": {
        "id": "t", "status": {"state": "TASK_STATE_INPUT_REQUIRED",
                              "message": {"parts": [{"text": "Which environment?"}]}}}}}))
    assert (await w.run(BRIEF)).needs_input == "Which environment?"

    respx.post(A2A_URL).mock(return_value=httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "error": {
        "code": -32001, "message": "task not found"}}))
    with pytest.raises(WorkerError) as e:
        await w.run(BRIEF)
    assert not e.value.retryable

    respx.post(A2A_URL).mock(return_value=httpx.Response(503, text="busy"))
    with pytest.raises(WorkerError) as e:
        await w.run(BRIEF)
    assert e.value.retryable


@respx.mock
async def test_a2a_timeout_cancels_the_remote_task():
    methods = []

    def handler(request):
        body = json.loads(request.content)
        methods.append(body["method"])
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"task": {
            "id": "t", "status": {"state": "TASK_STATE_WORKING"}}}})
    respx.post(A2A_URL).mock(side_effect=handler)
    cfg = WorkerConfig(name="dbg", type="a2a", url=A2A_URL, description="d", timeout_s=0.05)
    with pytest.raises(WorkerError, match="did not finish"):
        await A2AWorker(cfg, poll_s=0.02).run(BRIEF)
    assert methods[-1] == "CancelTask"


@respx.mock
async def test_local_rag_stream_is_assembled():
    lines = [{"type": "conversation", "id": "c1"}, {"type": "step", "stage": "route"},
             {"type": "sources", "abstain": False, "sources": [{"path": "/docs/runbook.md"}, {"path": "/docs/x.md"}]},
             {"type": "token", "text": "Re-run "}, {"type": "token", "text": "the import."},
             {"type": "revision", "text": "Re-run the 850 import after the mapping fix."}, {"type": "done"}]
    route = respx.post("http://rag.test/api/chat").mock(return_value=httpx.Response(
        200, text="\n".join(json.dumps(x) for x in lines) + "\n"))
    cfg = WorkerConfig(name="docs", type="local_rag", url="http://rag.test", description="d")
    res = await LocalRagWorker(cfg).run(BRIEF)
    assert res.summary == "Re-run the 850 import after the mapping fix."
    assert res.sources == ["/docs/runbook.md", "/docs/x.md"]
    sent = json.loads(route.calls[0].request.content)
    assert len(sent["question"]) <= 4000


async def test_command_worker_runs_without_a_shell_and_hides_keys(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-secret-value-123456")
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:pw@db/x")
    from orchestrator.workers import command_env
    env = command_env(["EXTRA_OK"])
    assert "DATABASE_URL" not in env and "OPENAI_API_KEY" not in env and "PATH" in env
    code = "import os,sys; print('got:', sys.argv[1][:20], '|key' if os.environ.get('OPENAI_API_KEY') else '|nokey')"
    cfg = WorkerConfig(name="cli", type="command", command=[sys.executable, "-c", code, "{brief}"],
                       description="d", timeout_s=10)
    res = await CommandWorker(cfg).run(BRIEF)
    assert res.summary.startswith("got: Your task: find the") and res.summary.endswith("|nokey")
    banner = "print('thinking...'); print('=' * 10 + '\\nFINAL ANSWER\\n' + '=' * 10 + '\\nThe answer is 42.')"
    marked = WorkerConfig(name="cli", type="command", command=[sys.executable, "-c", banner], description="d",
                          output_marker="FINAL ANSWER")
    assert (await CommandWorker(marked).run(BRIEF)).summary == "The answer is 42."
    bad = WorkerConfig(name="cli", type="command", command=[sys.executable, "-c", "import sys; sys.exit(3)"],
                       description="d")
    with pytest.raises(WorkerError, match="exit 3"):
        await CommandWorker(bad).run(BRIEF)


@respx.mock
async def test_gateway_client_sends_schema_reads_cost_and_repairs_json(monkeypatch):
    monkeypatch.setenv("GATEWAY_API_KEY", "client-key")
    bodies = []

    def handler(request):
        body = json.loads(request.content)
        bodies.append((body, dict(request.headers)))
        content = "not json" if len(bodies) == 1 else '```json\n{"mode": "parallel", "difficulty": "hard"}\n```'
        return httpx.Response(200, headers={"x-gateway-cost-usd": "0.002500"}, json={
            "model": "qwen3:8b", "choices": [{"message": {"content": content}}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 20}})
    respx.post("http://gw.test/v1/chat/completions").mock(side_effect=handler)
    llm = GatewayLLM(LLMConfig(base_url="http://gw.test/v1", aliases={"router": "fast-local"}))
    route, resp = await llm.json("router", "sys", "goal", Route, run_id="r7")
    assert route.mode.value == "parallel" and route.difficulty == "hard"
    assert resp.usd == pytest.approx(0.005) and resp.tokens == 240
    body, headers = bodies[0]
    assert body["model"] == "fast-local" and body["response_format"]["type"] == "json_schema"
    assert headers["authorization"] == "Bearer client-key" and headers["x-run-id"] == "r7"
    assert "not valid JSON" in bodies[1][0]["messages"][-1]["content"]


@respx.mock
async def test_gateway_client_gives_up_on_unrepairable_output():
    respx.post("http://gw.test/v1/chat/completions").mock(return_value=httpx.Response(200, json={
        "choices": [{"message": {"content": "still not json"}}]}))
    llm = GatewayLLM(LLMConfig(base_url="http://gw.test/v1"))
    with pytest.raises(LLMError):
        await llm.json("router", "s", "u", Route)
