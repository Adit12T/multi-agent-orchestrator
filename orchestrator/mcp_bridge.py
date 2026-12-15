# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""MCP (Model Context Protocol), both directions. Needs the official SDK: ``pip install .[mcp]`` (mcp 2.x).

1. ``MCPToolWorker``: a worker that is one tool on an MCP server. Point ``url`` at mcp-guard, and the
   guard checks every call (per-agent tool allowlist, tool-definition drift) before the real server sees it.
2. ``build_mcp_server``: the orchestrator as an MCP server with the tools ``run_goal`` and ``get_run``,
   so Claude Desktop, an IDE (Integrated Development Environment) or adi-gpt can hand it a goal.
   Approvals and answers are NOT MCP tools: a model must not approve its own gated steps.
"""
from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Callable
from typing import Any

from .config import WorkerConfig
from .llm import LLM, extract_json
from .models import WorkerResult
from .resilience import WorkerError
from .workers import Brief, Worker, _headers

ARGS_SYSTEM = """You call the tool '{tool}' for a task. Its description: {description}
Fill in the arguments from the task. Answer with only the JSON object of arguments for this JSON schema:
{schema}"""


def _blocks_text(content: list[Any]) -> list[str]:
    out = []
    for block in content or []:
        text = getattr(block, "text", None)
        if text:
            out.append(text)
        elif getattr(block, "uri", None):
            out.append(f"[resource] {block.uri}")
    return out


def _find_worker_error(exc: BaseException) -> WorkerError | None:
    if isinstance(exc, WorkerError):
        return exc
    for sub in getattr(exc, "exceptions", ()) or ():
        found = _find_worker_error(sub)
        if found:
            return found
    return None


class MCPToolWorker(Worker):
    def __init__(self, cfg: WorkerConfig, llm: LLM, client_factory: Callable[[], Any] | None = None):
        super().__init__(cfg)
        self.llm = llm
        self.client_factory = client_factory    # tests pass an in-memory server
        self._tool: Any = None

    def _client(self):
        from mcp import Client
        if self.client_factory:
            return Client(self.client_factory()), None
        import httpx2
        from mcp.client.streamable_http import streamable_http_client
        http = httpx2.AsyncClient(headers=_headers(self.cfg), timeout=httpx2.Timeout(30, read=self.cfg.timeout_s))
        return Client(streamable_http_client(self.cfg.url, http_client=http)), http

    async def _arguments(self, brief: Brief) -> dict:
        args = dict(self.cfg.fixed_args)
        if self.cfg.argument:
            args[self.cfg.argument] = brief.render()
            return args
        schema = getattr(self._tool, "input_schema", None) or {"type": "object"}
        system = ARGS_SYSTEM.format(tool=self.cfg.tool, description=getattr(self._tool, "description", "") or "",
                                    schema=json.dumps(schema)[:4000])
        resp = await self.llm.chat("worker", [{"role": "system", "content": system},
                                              {"role": "user", "content": brief.render()}], schema=schema,
                                   run_id=brief.run_id, model=self.llm.cfg.model_for(brief.model_role))
        filled = extract_json(resp.text)
        if not isinstance(filled, dict):
            raise WorkerError(f"{self.cfg.name}: model gave no argument object")
        missing = [k for k in schema.get("required", []) if k not in filled and k not in args]
        if missing:
            raise WorkerError(f"{self.cfg.name}: model left out required arguments {missing}")
        return {**filled, **args}

    async def run(self, brief: Brief) -> WorkerResult:
        try:
            client, http = self._client()
        except ImportError as exc:
            raise WorkerError("MCP workers need the SDK: pip install .[mcp]") from exc
        try:
            async with client:
                if self._tool is None:
                    tools = await client.list_tools()
                    self._tool = next((t for t in tools.tools if t.name == self.cfg.tool), None)
                    if self._tool is None:
                        raise WorkerError(f"{self.cfg.name}: tool '{self.cfg.tool}' not offered by {self.cfg.url}")
                args = await self._arguments(brief)
                result = await client.call_tool(self.cfg.tool, args)
        except WorkerError:
            raise
        except Exception as exc:  # noqa: BLE001 - transport errors from the SDK
            inner = _find_worker_error(exc)
            if inner is not None:          # the SDK's task group wraps errors raised inside the session
                raise inner from None
            raise WorkerError(f"{self.cfg.name}: MCP call failed: {exc}", retryable=True) from exc
        finally:
            if http is not None:
                await http.aclose()
        texts = _blocks_text(result.content)
        if result.is_error:
            raise WorkerError(f"{self.cfg.name}: tool error: {' '.join(texts)[:400]}")
        if result.structured_content is not None and not texts:
            texts.append(json.dumps(result.structured_content, ensure_ascii=False))
        return WorkerResult(summary="\n".join(texts).strip() or "(empty tool result)",
                            data={"tool": self.cfg.tool, "arguments": list(args)})


def build_mcp_server(get_orchestrator: Callable[[], Any], launch: Callable[[str], asyncio.Task] | None = None):
    """The orchestrator's own MCP server. ``launch`` starts a run in the host app; without it, runs inline."""
    from mcp.server.mcpserver import MCPServer

    server = MCPServer(
        "multi-agent-orchestrator",
        instructions="Give run_goal a goal. It plans the work, runs worker agents with verification and budgets, "
                     "and returns the answer. Steps that need a human wait; a person approves them in the "
                     "orchestrator dashboard or CLI, then call get_run again.")

    def view(run_id: str) -> dict:
        orch = get_orchestrator()
        run = orch.store.run(run_id) or {}
        steps = orch.store.steps(run_id)
        waiting = {sid: r.status.value for sid, r in steps.items()
                   if r.status.value in ("awaiting_approval", "awaiting_input")}
        questions = {sid: (orch.store.get_input(run_id, sid) or {}).get("question")
                     for sid, st in waiting.items() if st == "awaiting_input"}
        return {"run_id": run_id, "status": run.get("status"), "answer": run.get("final"),
                "usd": run.get("usd"), "waiting_for_human": waiting, "questions": questions}

    @server.tool()
    async def run_goal(goal: str, wait_seconds: int = 600) -> dict:
        """Run a goal with the orchestrator's worker agents and return the answer (or the run status)."""
        orch = get_orchestrator()
        run_id = orch.start(goal)
        task = launch(run_id) if launch else asyncio.create_task(orch.execute(run_id))
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=max(1, min(wait_seconds, 3600)))
        except TimeoutError:
            pass
        return view(run_id)

    @server.tool()
    async def get_run(run_id: str) -> dict:
        """Status, answer and pending human decisions of a run."""
        if not get_orchestrator().store.run(run_id):
            raise ValueError(f"unknown run {run_id}")
        return view(run_id)

    return server


def transport_security():
    """Allowed Host headers for the HTTP endpoint: localhost by default, more in ORCHESTRATOR_MCP_ALLOWED_HOSTS."""
    from mcp.server.transport_security import TransportSecuritySettings
    hosts = ["127.0.0.1:*", "localhost:*", "[::1]:*"]
    extra = [h.strip() for h in os.environ.get("ORCHESTRATOR_MCP_ALLOWED_HOSTS", "").split(",") if h.strip()]
    return TransportSecuritySettings(enable_dns_rebinding_protection=True, allowed_hosts=hosts + extra,
                                     allowed_origins=[f"http://{h}" for h in hosts + extra])
