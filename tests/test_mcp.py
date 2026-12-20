# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""MCP both ways: the orchestrator as an MCP server (in memory and over HTTP), and MCP tools as workers."""
import json
import os
import socket
import subprocess
import sys
import time
from importlib import resources
from pathlib import Path

import pytest

from conftest import brain, settings, task
from orchestrator.llm import MockLLM
from orchestrator.models import RunStatus
from orchestrator.resilience import WorkerError
from orchestrator.workers import Brief

mcp = pytest.importorskip("mcp")
from mcp import Client  # noqa: E402
from mcp.server.mcpserver import MCPServer  # noqa: E402

from orchestrator.mcp_bridge import MCPToolWorker, build_mcp_server  # noqa: E402

BRIEF = Brief(run_id="r", step_id="s", objective="find the runbook for ACME", output_format="text",
              success_criteria="facts", boundaries="only this")


def tool_server():
    srv = MCPServer("docs")

    @srv.tool()
    def search_runbooks(query: str, limit: int = 3) -> str:
        """Search the runbooks."""
        return f"RB-ACME-07 matches '{query[:20]}' (limit {limit})"

    @srv.tool()
    def broken(query: str) -> str:
        """Always fails."""
        raise ValueError("index offline")
    return srv


def wcfg(**kw):
    from orchestrator.config import WorkerConfig
    return WorkerConfig(name="docs", type="mcp", url="http://unused", description="d", **kw)


async def test_mcp_tool_worker_with_fixed_argument():
    srv = tool_server()
    s = settings(Path("/tmp"), [{"name": "x", "type": "demo", "description": "d"}])
    w = MCPToolWorker(wcfg(tool="search_runbooks", argument="query", fixed_args={"limit": 1}),
                      MockLLM(s.llm, brain(None)), client_factory=lambda: srv)
    res = await w.run(BRIEF)
    assert res.summary == "RB-ACME-07 matches 'Your task: find the ' (limit 1)"   # the brief went into `query`


async def test_mcp_tool_worker_lets_the_model_fill_arguments():
    srv = tool_server()
    s = settings(Path("/tmp"), [{"name": "x", "type": "demo", "description": "d"}])
    seen = {}

    def handler(role, messages, schema):
        seen["schema"] = schema
        return {"query": "ACME reconciliation", "limit": 2}
    w = MCPToolWorker(wcfg(tool="search_runbooks"), MockLLM(s.llm, handler), client_factory=lambda: srv)
    res = await w.run(BRIEF)
    assert "matches 'ACME reconciliation'" in res.summary and "(limit 2)" in res.summary
    assert seen["schema"]["required"] == ["query"]


async def test_mcp_tool_errors_and_unknown_tools():
    srv = tool_server()
    s = settings(Path("/tmp"), [{"name": "x", "type": "demo", "description": "d"}])
    llm = MockLLM(s.llm, brain(None))
    with pytest.raises(WorkerError, match="tool error: Error executing tool broken"):
        await MCPToolWorker(wcfg(tool="broken", argument="query"), llm, client_factory=lambda: srv).run(BRIEF)
    with pytest.raises(WorkerError, match="not offered"):
        await MCPToolWorker(wcfg(tool="nope", argument="query"), llm, client_factory=lambda: srv).run(BRIEF)


async def test_orchestrator_as_mcp_server_in_memory(tmp_path):
    from conftest import make, w
    orch, _ = make(tmp_path, [w("w1")], {"goal": "g", "tasks": [task("a", "w1")]})
    server = build_mcp_server(lambda: orch)
    async with Client(server) as c:
        names = sorted(t.name for t in (await c.list_tools()).tools)
        assert names == ["get_run", "run_goal"]          # no approval tool: a model must not approve itself
        r = await c.call_tool("run_goal", {"goal": "do the thing", "wait_seconds": 10})
        assert not r.is_error
        text = r.content[0].text
        result = json.loads(text)      # parse, not match: mcp 2.4 serializes without spaces
        assert result["status"] == "succeeded" and "w1 result for a" in result["answer"]
        run_id = orch.store.runs()[0]["id"]
        assert orch.store.run(run_id)["status"] == RunStatus.SUCCEEDED.value


def _free_port() -> int:
    with socket.socket() as sk:
        sk.bind(("127.0.0.1", 0))
        return sk.getsockname()[1]


@pytest.fixture
def server(tmp_path):
    cfg = tmp_path / "demo.yaml"
    text = resources.files("orchestrator").joinpath("demo.yaml").read_text().replace("data/demo", str(tmp_path / "d"))
    cfg.write_text(text)
    port = _free_port()
    env = {**os.environ, "ORCHESTRATOR_API_KEY": "k-123456"}
    proc = subprocess.Popen([sys.executable, "-m", "orchestrator", "--config", str(cfg), "serve", "--port", str(port)],
                            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            cwd=str(Path(__file__).resolve().parents[1]))
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", port), 0.2).close()
            break
        except OSError:
            time.sleep(0.1)
    yield f"http://127.0.0.1:{port}"
    proc.terminate()
    proc.wait(10)


async def test_mcp_over_http_with_api_key(server):
    import httpx2
    from mcp.client.streamable_http import streamable_http_client
    async with httpx2.AsyncClient(headers={"Authorization": "Bearer k-123456"},
                                  timeout=httpx2.Timeout(30, read=60)) as http:
        async with Client(streamable_http_client(f"{server}/mcp/", http_client=http)) as c:
            r = await c.call_tool("run_goal", {"goal": "Write a two-line status note.", "wait_seconds": 20})
            assert json.loads(r.content[0].text)["status"] == "succeeded"
    async with httpx2.AsyncClient() as http:
        resp = await http.post(f"{server}/mcp/", json={})
        assert resp.status_code == 401
