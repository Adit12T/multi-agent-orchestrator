"""HTTP API, A2A endpoint and dashboard.

REST    POST /runs, GET /runs/{id}, GET /runs/{id}/events, GET /runs/{id}/stream (SSE), approvals, resume,
        fork, cancel, artifacts
A2A     GET /.well-known/agent-card.json, POST /a2a (JSON-RPC: SendMessage, GetTask, CancelTask), so the
        orchestrator can itself be a worker of a bigger system
UI      GET /  (runs, plan DAG status, live events, approve / deny buttons, cost)

Set ORCHESTRATOR_API_KEY to require ``Authorization: Bearer <key>`` on every route except /healthz,
the agent card and the dashboard page itself.
"""
from __future__ import annotations

import asyncio
import hmac
import json
import os
import uuid
from contextlib import asynccontextmanager
from importlib import resources
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel, Field

from . import __version__, telemetry
from .config import Settings
from .engine import Orchestrator
from .models import RunStatus

FINAL = {s.value for s in (RunStatus.SUCCEEDED, RunStatus.PARTIAL, RunStatus.FAILED, RunStatus.BUDGET_EXCEEDED,
                           RunStatus.WAITING_APPROVAL)}
A2A_STATE = {"running": "TASK_STATE_WORKING", "waiting_approval": "TASK_STATE_INPUT_REQUIRED",
             "succeeded": "TASK_STATE_COMPLETED", "partial": "TASK_STATE_COMPLETED",
             "failed": "TASK_STATE_FAILED", "budget_exceeded": "TASK_STATE_FAILED"}


class GoalIn(BaseModel):
    goal: str = Field(min_length=3, max_length=8000)


class DecisionIn(BaseModel):
    approve: bool
    reason: str = Field("", max_length=2000)
    by: str = Field("api", max_length=100)


class ForkIn(BaseModel):
    from_step: str | None = None


def create_app(settings: Settings, orch: Orchestrator | None = None) -> FastAPI:
    tasks: dict[str, asyncio.Task] = {}
    holder: dict[str, Orchestrator] = {}

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        telemetry.setup(settings.telemetry.enabled, settings.telemetry.service_name)
        holder["o"] = orch or Orchestrator(settings)
        yield
        for t in tasks.values():
            t.cancel()
        await asyncio.gather(*tasks.values(), return_exceptions=True)
        if orch is None:
            await holder["o"].aclose()

    app = FastAPI(title="multi-agent-orchestrator", version=__version__, lifespan=lifespan)

    def o() -> Orchestrator:
        return holder["o"]

    def auth(request: Request) -> None:
        key = os.environ.get("ORCHESTRATOR_API_KEY", "")
        if not key:
            return
        got = request.headers.get("authorization", "").removeprefix("Bearer ").strip()
        if not hmac.compare_digest(got.encode(), key.encode()):
            raise HTTPException(401, "missing or wrong API key")

    def launch(run_id: str) -> None:
        old = tasks.get(run_id)
        if old and not old.done():
            return
        tasks[run_id] = asyncio.create_task(o().execute(run_id))

    def run_or_404(run_id: str) -> dict[str, Any]:
        run = o().store.run(run_id)
        if not run:
            raise HTTPException(404, "unknown run")
        return run

    def run_view(run_id: str) -> dict[str, Any]:
        run = run_or_404(run_id)
        steps = o().store.steps(run_id)
        run["steps"] = [s.model_dump(mode="json") for s in steps.values()]
        run["chain_ok"] = o().store.verify_chain(run_id)
        return run

    @app.get("/healthz")
    def healthz():
        return {"ok": True, "version": __version__, "workers": [w.name for w in settings.workers]}

    @app.get("/", response_class=HTMLResponse)
    def dashboard():
        return resources.files("orchestrator").joinpath("dashboard.html").read_text(encoding="utf-8")

    @app.post("/runs", status_code=202, dependencies=[Depends(auth)])
    async def create_run(body: GoalIn):
        run_id = o().start(body.goal)
        launch(run_id)
        return {"run_id": run_id, "status": "running"}

    @app.get("/runs", dependencies=[Depends(auth)])
    def list_runs(limit: int = 50):
        return o().store.runs(min(max(limit, 1), 500))

    @app.get("/runs/{run_id}", dependencies=[Depends(auth)])
    def get_run(run_id: str):
        return run_view(run_id)

    @app.get("/runs/{run_id}/events", dependencies=[Depends(auth)])
    def get_events(run_id: str, after: int = 0):
        run_or_404(run_id)
        return o().store.events(run_id, after)

    @app.get("/runs/{run_id}/stream", dependencies=[Depends(auth)])
    async def stream(run_id: str, request: Request, after: int = 0):
        run_or_404(run_id)

        async def gen():
            last = after
            idle = 0
            while not await request.is_disconnected():
                evs = o().store.events(run_id, last)
                for ev in evs:
                    last = ev["seq"]
                    yield f"id: {ev['seq']}\nevent: {ev['type']}\ndata: {json.dumps(ev)}\n\n"
                run = o().store.run(run_id) or {}
                busy = run_id in tasks and not tasks[run_id].done()
                if not evs and run.get("status") in FINAL and not busy:
                    idle += 1
                    if idle > 2:
                        yield "event: end\ndata: {}\n\n"
                        return
                await asyncio.sleep(0.5)

        return StreamingResponse(gen(), media_type="text/event-stream",
                                 headers={"cache-control": "no-cache", "x-accel-buffering": "no"})

    @app.post("/runs/{run_id}/steps/{step_id}/decision", dependencies=[Depends(auth)])
    async def decide(run_id: str, step_id: str, body: DecisionIn):
        run_or_404(run_id)
        try:
            o().approve(run_id, step_id, body.approve, by=body.by, reason=body.reason)
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc
        launch(run_id)    # continue the run at once
        return {"run_id": run_id, "step_id": step_id, "approved": body.approve}

    @app.post("/runs/{run_id}/resume", status_code=202, dependencies=[Depends(auth)])
    async def resume(run_id: str):
        run_or_404(run_id)
        launch(run_id)
        return {"run_id": run_id, "status": "running"}

    @app.post("/runs/{run_id}/fork", status_code=202, dependencies=[Depends(auth)])
    async def fork(run_id: str, body: ForkIn):
        run_or_404(run_id)
        try:
            new_id = o().fork(run_id, body.from_step)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
        launch(new_id)
        return {"run_id": new_id, "parent": run_id}

    @app.post("/runs/{run_id}/cancel", dependencies=[Depends(auth)])
    async def cancel(run_id: str):
        run_or_404(run_id)
        t = tasks.get(run_id)
        if not t or t.done():
            raise HTTPException(409, "run is not running in this process")
        t.cancel()
        return {"run_id": run_id, "cancelled": True}

    @app.get("/artifacts/{ref}", response_class=PlainTextResponse, dependencies=[Depends(auth)])
    def artifact(ref: str):
        content = o().store.get_artifact(ref)
        if content is None:
            raise HTTPException(404, "unknown artifact")
        return content

    # A2A ------------------------------------------------------------------------------------------------
    @app.get("/.well-known/agent-card.json")
    def agent_card(request: Request):
        base = str(request.base_url).rstrip("/")
        card: dict[str, Any] = {
            "name": "multi-agent-orchestrator",
            "description": "Plans a goal, runs worker agents in parallel with verification, budgets and "
                           "human approval gates, and returns one answer.",
            "version": __version__,
            "supportedInterfaces": [{"url": f"{base}/a2a", "protocolBinding": "JSONRPC", "protocolVersion": "1.0"}],
            "capabilities": {"streaming": False, "pushNotifications": False},
            "defaultInputModes": ["text/plain"], "defaultOutputModes": ["text/markdown"],
            "skills": [{"id": "run_goal", "name": "Run a goal",
                        "description": "Orchestrate the configured workers to complete a goal.",
                        "tags": ["orchestration", "multi-agent"]}],
        }
        if os.environ.get("ORCHESTRATOR_API_KEY"):
            card["securitySchemes"] = {"bearer": {"httpAuthSecurityScheme": {"scheme": "bearer"}}}
            card["securityRequirements"] = [{"schemes": {"bearer": {"list": []}}}]
        return card

    def task_view(run_id: str) -> dict:
        run = run_view(run_id)
        state = A2A_STATE.get(run["status"], "TASK_STATE_WORKING")
        task: dict[str, Any] = {"id": run_id, "contextId": run_id, "status": {"state": state}}
        if state == "TASK_STATE_INPUT_REQUIRED":
            waiting = [s["step_id"] for s in run["steps"] if s["status"] == "awaiting_approval"]
            task["status"]["message"] = {"messageId": uuid.uuid4().hex, "role": "ROLE_AGENT", "parts": [
                {"text": f"Human approval needed for steps {', '.join(waiting)}. Use the orchestrator API."}]}
        if run.get("final"):
            task["artifacts"] = [{"artifactId": f"{run_id}-final", "name": "answer",
                                  "parts": [{"text": run["final"], "mediaType": "text/markdown"}]}]
        return task

    @app.post("/a2a", dependencies=[Depends(auth)])
    async def a2a(request: Request):
        try:
            body = await request.json()
        except ValueError:
            return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "parse error"}})
        rid, method, params = body.get("id"), body.get("method"), body.get("params") or {}

        def err(code: int, msg: str):
            return {"jsonrpc": "2.0", "id": rid, "error": {"code": code, "message": msg}}

        if method == "SendMessage":
            parts = ((params.get("message") or {}).get("parts")) or []
            goal = "\n".join(p.get("text", "") for p in parts if p.get("text")).strip()
            if len(goal) < 3:
                return err(-32602, "message needs a text part with the goal")
            run_id = o().start(goal)
            launch(run_id)
            try:
                await asyncio.wait_for(asyncio.shield(tasks[run_id]), timeout=float(
                    os.environ.get("ORCHESTRATOR_A2A_WAIT_S", "600")))
            except TimeoutError:
                pass
            return {"jsonrpc": "2.0", "id": rid, "result": {"task": task_view(run_id)}}
        if method == "GetTask":
            run_id = str(params.get("id", ""))
            if not o().store.run(run_id):
                return err(-32001, "task not found")
            return {"jsonrpc": "2.0", "id": rid, "result": {"task": task_view(run_id)}}
        if method == "CancelTask":
            run_id = str(params.get("id", ""))
            t = tasks.get(run_id)
            if not t or t.done():
                return err(-32002, "task cannot be canceled")
            t.cancel()
            return {"jsonrpc": "2.0", "id": rid, "result": {"task": {"id": run_id, "status": {
                "state": "TASK_STATE_CANCELED"}}}}
        return err(-32601, f"method not found: {method}")

    app.state.tasks = tasks
    return app
