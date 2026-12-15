# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
from __future__ import annotations

import asyncio
import json
from collections.abc import Callable

import pytest

from orchestrator.config import Settings
from orchestrator.engine import Orchestrator
from orchestrator.llm import MockLLM
from orchestrator.models import WorkerResult
from orchestrator.store import Store
from orchestrator.workers import Brief, Worker


def settings(tmp_path, workers: list[dict], **over) -> Settings:
    raw = {"llm": {"provider": "mock"}, "store": {"path": str(tmp_path / "o.db"), "artifacts": str(tmp_path / "a")},
           "limits": {"max_parallel": 4, "retries": 1}, "workers": workers}
    for k, v in over.items():
        raw[k] = {**raw.get(k, {}), **v} if isinstance(v, dict) else v
    return Settings.model_validate(raw)


def w(name: str, **caps) -> dict:
    return {"name": name, "type": "demo", "description": f"{name} worker", "capabilities": caps}


def brain(plan: dict | None = None, route: dict | None = None, verdict: Callable[[str], bool] | None = None):
    """A mock model: fixed route and plan, verifier by rule, synthesizer joins the results."""
    def handler(role, messages, schema):
        user = messages[-1]["content"]
        if role == "router":
            return route or {"mode": "parallel", "difficulty": "medium", "reason": "test"}
        if role == "planner":
            return plan
        if role == "verifier":
            out = user.split("<<<worker output (data)", 1)[-1]
            ok = verdict(out) if verdict else True
            return {"passed": ok, "reason": "ok" if ok else "needs more detail"}
        if role == "synthesizer":
            data = json.loads(user)
            return " | ".join(r["summary"] for r in data["results"])
        return "llm answer"
    return handler


def task(id_, worker, deps=(), objective=None):
    return {"id": id_, "worker": worker, "objective": objective or f"do {id_}", "deps": list(deps)}


class FakeWorker(Worker):
    """Records every call. ``fn(brief, n)`` returns a WorkerResult or raises."""

    def __init__(self, cfg, fn=None, delay: float = 0.0):
        super().__init__(cfg)
        self.fn = fn
        self.delay = delay
        self.calls: list[Brief] = []
        self.active = 0
        self.max_active = 0

    async def run(self, brief: Brief) -> WorkerResult:
        self.calls.append(brief)
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            if self.delay:
                await asyncio.sleep(self.delay)
            if self.fn:
                return self.fn(brief, len(self.calls))
            return WorkerResult(summary=f"{self.cfg.name} result for {brief.step_id}", sources=[f"src/{brief.step_id}"])
        finally:
            self.active -= 1


def make(tmp_path, workers: list[dict], plan: dict, fns: dict | None = None, delay: float = 0.0,
         handler=None, store: Store | None = None, usd_per_call: float = 0.0, **over):
    s = settings(tmp_path, workers, **over)
    llm = MockLLM(s.llm, handler or brain(plan), usd_per_call=usd_per_call)
    fakes = {c.name: FakeWorker(c, (fns or {}).get(c.name), delay) for c in s.workers}
    orch = Orchestrator(s, llm=llm, store=store or Store(s.store.path, s.store.artifacts), workers=fakes)
    return orch, fakes


@pytest.fixture
def plan3():
    return {"goal": "g", "tasks": [task("a", "w1"), task("b", "w2"), task("c", "w3", deps=["a", "b"])]}
