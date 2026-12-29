# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""HTTP API, A2A endpoint and dashboard.

REST    POST /runs, GET /runs/{id}, GET /runs/{id}/events, GET /runs/{id}/stream (SSE), approvals, resume,
        fork, cancel, artifacts
A2A     GET /.well-known/agent-card.json, POST /a2a (JSON-RPC: SendMessage, GetTask, CancelTask), so the
        orchestrator can itself be a worker of a bigger system
MCP     /mcp  (Streamable HTTP): tools run_goal and get_run, with the optional ``mcp`` package
UI      GET /  (runs, plan DAG status, live events, approve / deny buttons, cost)

With ``policy.approvers`` in the config, only an approver's own key can decide a gated step, and the name in
the audit log comes from that key.

Set ORCHESTRATOR_API_KEY to require ``Authorization: Bearer <key>`` on every route except /healthz,
the agent card and the dashboard page itself.
"""
from __future__ import annotations

import asyncio
import contextlib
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
from starlette.middleware.trustedhost import TrustedHostMiddleware

from . import __version__, telemetry
from .config import Settings
from .engine import NotAllowed, Orchestrator
from .models import RunStatus

FINAL = {s.value for s in (RunStatus.SUCCEEDED, RunStatus.PARTIAL, RunStatus.FAILED, RunStatus.BUDGET_EXCEEDED,
                           RunStatus.WAITING_APPROVAL, RunStatus.WAITING_INPUT)}
A2A_STATE = {"running": "TASK_STATE_WORKING", "waiting_approval": "TASK_STATE_INPUT_REQUIRED",
             "waiting_input": "TASK_STATE_INPUT_REQUIRED",
             "succeeded": "TASK_STATE_COMPLETED", "partial": "TASK_STATE_COMPLETED",
             "failed": "TASK_STATE_FAILED", "budget_exceeded": "TASK_STATE_FAILED"}


MAX_BODY = 1_000_000      # bytes; goals are short, artifacts are never uploaded

STREAMED = {"routed", "plan_created", "step_started", "step_succeeded", "step_failed", "step_rejected",
            "approval_required", "input_required", "run_finished"}


class GoalIn(BaseModel):
    goal: str = Field(min_length=3, max_length=8000)


class DecisionIn(BaseModel):
    approve: bool
    reason: str = Field("", max_length=2000)
    by: str = Field("api", max_length=100)


class AnswerIn(BaseModel):
    answer: str = Field(min_length=1, max_length=8000)
    by: str = Field("api", max_length=100)


class SteerIn(BaseModel):
    note: str = Field(min_length=1, max_length=2000)
    by: str = Field("api", max_length=100)


class ForkIn(BaseModel):
    from_step: str | None = None


class ChunkedBodyLimit:
    """A body sent without Content-Length (Transfer-Encoding: chunked) is read here, up to MAX_BODY, and then
    passed on with a Content-Length header. Without this, such a body skipped the size limit (and was read
    whole into memory) and the content-type check below."""

    def __init__(self, app, limit: int = MAX_BODY):
        self.app, self.limit = app, limit

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or any(k == b"content-length" for k, _ in scope["headers"]) \
                or scope["method"] in ("GET", "HEAD", "OPTIONS", "DELETE"):
            return await self.app(scope, receive, send)
        chunks, total = [], 0
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            total += len(message.get("body", b""))
            if total > self.limit:
                response = JSONResponse({"detail": "request body too large"}, status_code=413)
                return await response(scope, receive, send)
            chunks.append(message.get("body", b""))
            if not message.get("more_body"):
                break
        body, replayed = b"".join(chunks), False

        async def replay():
            nonlocal replayed
            if not replayed:
                replayed = True
                return {"type": "http.request", "body": body, "more_body": False}
            return await receive()

        headers = [(k, v) for k, v in scope["headers"] if k != b"transfer-encoding"]
        headers.append((b"content-length", str(len(body)).encode()))
        await self.app({**scope, "headers": headers}, replay, send)


def create_app(settings: Settings, orch: Orchestrator | None = None) -> FastAPI:
    tasks: dict[str, asyncio.Task] = {}
    holder: dict[str, Orchestrator] = {}

    mcp_server = None
    try:
        from .mcp_bridge import build_mcp_server, transport_security
        mcp_server = build_mcp_server(lambda: holder["o"], lambda run_id: launch(run_id))
        mcp_app = mcp_server.streamable_http_app(streamable_http_path="/", transport_security=transport_security())
    except ImportError:          # the MCP endpoint is optional: pip install .[mcp]
        mcp_app = None

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        telemetry.setup(settings.telemetry.enabled, settings.telemetry.service_name)
        holder["o"] = orch or Orchestrator(settings)
        async with contextlib.AsyncExitStack() as stack:
            if mcp_app is not None:
                await stack.enter_async_context(mcp_server.session_manager.run())
            yield
        for t in tasks.values():
            t.cancel()
        await asyncio.gather(*tasks.values(), return_exceptions=True)
        if orch is None:
            await holder["o"].aclose()

    app = FastAPI(title="multi-agent-orchestrator", version=__version__, lifespan=lifespan,
                  docs_url=None, redoc_url=None, openapi_url=None)

    # Host allowlist: stops DNS-rebinding pages from talking to a local orchestrator.
    hosts = ["127.0.0.1", "localhost", "[::1]", "testserver"] + [
        h.strip() for h in os.environ.get("ORCHESTRATOR_ALLOWED_HOSTS", "").split(",") if h.strip()]

    @app.middleware("http")
    async def limits_and_headers(request: Request, call_next):
        size = request.headers.get("content-length")
        if size and size.isdigit() and int(size) > MAX_BODY:
            return JSONResponse({"detail": "request body too large"}, status_code=413)
        if request.method == "POST" and request.url.path.startswith(("/runs", "/a2a")):
            ctype = request.headers.get("content-type", "")
            if request.headers.get("content-length", "0") != "0" and not ctype.startswith("application/json"):
                # a cross-site form can send text/plain without a CORS preflight; JSON cannot
                return JSONResponse({"detail": "content-type must be application/json"}, status_code=415)
        response = await call_next(request)
        response.headers.setdefault("x-content-type-options", "nosniff")
        response.headers.setdefault("x-frame-options", "DENY")
        response.headers.setdefault("referrer-policy", "no-referrer")
        if request.url.path == "/":
            response.headers.setdefault("content-security-policy",
                                        "default-src 'self'; script-src 'unsafe-inline' 'self'; "
                                        "style-src 'unsafe-inline' 'self'; img-src 'self' data:; "
                                        "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")
        return response

    # Starlette runs the middleware added last first: host check, then chunked bodies, then the checks above.
    app.add_middleware(ChunkedBodyLimit, limit=MAX_BODY)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=hosts)

    def o() -> Orchestrator:
        return holder["o"]

    def auth(request: Request) -> None:
        """An approver's own key opens the same routes as the shared key and also says who the caller is."""
        got = request.headers.get("authorization", "").removeprefix("Bearer ").strip()
        request.state.approver = settings.policy.approver_for_key(got) if got else None
        key = os.environ.get("ORCHESTRATOR_API_KEY", "")
        if not key or request.state.approver:
            return
        if not hmac.compare_digest(got.encode(), key.encode()):
            raise HTTPException(401, "missing or wrong API key")

    def launch(run_id: str) -> asyncio.Task:
        old = tasks.get(run_id)
        if old and not old.done():
            return old
        if sum(not t.done() for t in tasks.values()) >= settings.limits.max_active_runs:
            raise HTTPException(429, f"too many active runs (limit {settings.limits.max_active_runs})")
        tasks[run_id] = asyncio.create_task(o().execute(run_id))
        return tasks[run_id]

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
        for s in run["steps"]:
            if s["status"] == "awaiting_input":
                s["question"] = (o().store.get_input(run_id, s["step_id"]) or {}).get("question")
        return run

    @app.get("/healthz")
    def healthz():
        return {"ok": True, "version": __version__, "workers": [w.name for w in settings.workers]}

    @app.get("/", response_class=HTMLResponse)
    def dashboard():
        return resources.files("orchestrator").joinpath("dashboard.html").read_text(encoding="utf-8")

    @app.post("/runs", status_code=202, dependencies=[Depends(auth)])
    async def create_run(body: GoalIn, request: Request):
        if sum(not t.done() for t in tasks.values()) >= settings.limits.max_active_runs:
            raise HTTPException(429, f"too many active runs (limit {settings.limits.max_active_runs})")
        run_id = o().start(body.goal, by=request.state.approver)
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
    async def decide(run_id: str, step_id: str, body: DecisionIn, request: Request):
        run_or_404(run_id)
        try:
            o().approve(run_id, step_id, body.approve, by=request.state.approver or body.by, reason=body.reason,
                        verified=request.state.approver is not None)
        except NotAllowed as exc:
            raise HTTPException(403, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc
        launch(run_id)    # continue the run at once
        return {"run_id": run_id, "step_id": step_id, "approved": body.approve}

    @app.post("/runs/{run_id}/steps/{step_id}/input", dependencies=[Depends(auth)])
    async def give_input(run_id: str, step_id: str, body: AnswerIn, request: Request):
        run_or_404(run_id)
        try:
            o().answer(run_id, step_id, body.answer, by=request.state.approver or body.by)
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc
        launch(run_id)
        return {"run_id": run_id, "step_id": step_id, "answered": True}

    @app.post("/runs/{run_id}/steps/{step_id}/steer", dependencies=[Depends(auth)])
    async def steer(run_id: str, step_id: str, body: SteerIn, request: Request):
        run_or_404(run_id)
        try:
            interrupted = o().steer(run_id, step_id, body.note, by=request.state.approver or body.by)
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc
        return {"run_id": run_id, "step_id": step_id, "interrupted": interrupted}

    @app.post("/runs/{run_id}/resume", status_code=202, dependencies=[Depends(auth)])
    async def resume(run_id: str):
        run_or_404(run_id)
        launch(run_id)
        return {"run_id": run_id, "status": "running"}

    @app.post("/runs/{run_id}/fork", status_code=202, dependencies=[Depends(auth)])
    async def fork(run_id: str, body: ForkIn, request: Request):
        run_or_404(run_id)
        try:
            new_id = o().fork(run_id, body.from_step, by=request.state.approver)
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
            "capabilities": {"streaming": True, "pushNotifications": False},
            "defaultInputModes": ["text/plain"], "defaultOutputModes": ["text/markdown"],
            "skills": [{"id": "run_goal", "name": "Run a goal",
                        "description": "Orchestrate the configured workers to complete a goal.",
                        "tags": ["orchestration", "multi-agent"]}],
        }
        if os.environ.get("ORCHESTRATOR_API_KEY"):
            card["securitySchemes"] = {"bearer": {"httpAuthSecurityScheme": {"scheme": "bearer"}}}
            card["securityRequirements"] = [{"schemes": {"bearer": {"list": []}}}]
        key_file = os.environ.get("ORCHESTRATOR_CARD_KEY_FILE")
        if key_file:                         # sign the card so callers can pin our public key
            from .cards import sign_card
            with open(key_file, "rb") as f:
                card = sign_card(card, f.read(), kid=os.environ.get("ORCHESTRATOR_CARD_KEY_ID", "card-key-1"))
        return card

    @app.get("/.well-known/jwks.json")
    def jwks():
        """Public keys for our signed Agent Card. ORCHESTRATOR_CARD_PUBLIC_KEYS="kid=path.pub,..." adds older
        keys during a rotation: publish old and new, sign with the new one, then drop the old one."""
        from .cards import public_jwk
        keys = []
        key_file = os.environ.get("ORCHESTRATOR_CARD_KEY_FILE")
        if key_file:
            with open(key_file, "rb") as f:
                keys.append(public_jwk(f.read(), os.environ.get("ORCHESTRATOR_CARD_KEY_ID", "card-key-1")))
        for item in filter(None, os.environ.get("ORCHESTRATOR_CARD_PUBLIC_KEYS", "").split(",")):
            kid, _, path = item.partition("=")
            with open(path.strip(), "rb") as f:
                keys.append(public_jwk(f.read(), kid.strip()))
        if not keys:
            raise HTTPException(404, "this orchestrator does not sign its card")
        return {"keys": keys}

    def task_view(run_id: str) -> dict:
        run = run_view(run_id)
        state = A2A_STATE.get(run["status"], "TASK_STATE_WORKING")
        task: dict[str, Any] = {"id": run_id, "contextId": run_id, "status": {"state": state}}
        if state == "TASK_STATE_INPUT_REQUIRED":
            waiting = [s["step_id"] for s in run["steps"] if s["status"] == "awaiting_approval"]
            asks = [f"{s['step_id']}: {(o().store.get_input(run_id, s['step_id']) or {}).get('question')}"
                    for s in run["steps"] if s["status"] == "awaiting_input"]
            text = (f"Human approval needed for steps {', '.join(waiting)}. " if waiting else "") + \
                   (f"Questions: {' | '.join(asks)}. " if asks else "") + "Use the orchestrator API."
            task["status"]["message"] = {"messageId": uuid.uuid4().hex, "role": "ROLE_AGENT",
                                         "parts": [{"text": text}]}
        if run.get("final"):
            task["artifacts"] = [{"artifactId": f"{run_id}-final", "name": "answer",
                                  "parts": [{"text": run["final"], "mediaType": "text/markdown"}]}]
        return task

    @app.post("/a2a", dependencies=[Depends(auth)])
    async def a2a(request: Request):
        try:
            raw = await request.body()
            if len(raw) > MAX_BODY:
                raise ValueError("too large")
            body = json.loads(raw)
            if not isinstance(body, dict):
                raise ValueError("not an object")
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
            run_id = o().start(goal, by=request.state.approver)
            launch(run_id)
            try:
                await asyncio.wait_for(asyncio.shield(tasks[run_id]), timeout=float(
                    os.environ.get("ORCHESTRATOR_A2A_WAIT_S", "600")))
            except TimeoutError:
                pass
            return {"jsonrpc": "2.0", "id": rid, "result": {"task": task_view(run_id)}}
        if method == "SendStreamingMessage":
            parts = ((params.get("message") or {}).get("parts")) or []
            goal = "\n".join(p.get("text", "") for p in parts if p.get("text")).strip()
            if len(goal) < 3:
                return err(-32602, "message needs a text part with the goal")
            run_id = o().start(goal, by=request.state.approver)
            task = launch(run_id)

            def frame(result: dict) -> str:
                return f"data: {json.dumps({'jsonrpc': '2.0', 'id': rid, 'result': result})}\n\n"

            async def gen():
                yield frame({"task": {"id": run_id, "contextId": run_id, "status": {"state": "TASK_STATE_WORKING"}}})
                last = 0
                while True:
                    for ev in o().store.events(run_id, last):
                        last = ev["seq"]
                        if ev["type"] in STREAMED:
                            text = f"{ev['type']} {ev['step_id'] or ''}".strip()
                            yield frame({"statusUpdate": {"taskId": run_id, "contextId": run_id, "status": {
                                "state": "TASK_STATE_WORKING", "message": {
                                    "messageId": uuid.uuid4().hex, "role": "ROLE_AGENT", "parts": [{"text": text}]}}}})
                    if task.done():
                        break
                    await asyncio.sleep(0.2)
                final = task_view(run_id)
                for a in final.get("artifacts", []):
                    yield frame({"artifactUpdate": {"taskId": run_id, "contextId": run_id, "artifact": a}})
                yield frame({"statusUpdate": {"taskId": run_id, "contextId": run_id, "status": final["status"]}})

            return StreamingResponse(gen(), media_type="text/event-stream")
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

    if mcp_app is not None:
        app.mount("/mcp", _require_key(mcp_app))

    app.state.tasks = tasks
    return app


def _require_key(inner):
    """ASGI wrapper: the same bearer key as the REST routes, for the mounted MCP endpoint."""
    async def app(scope, receive, send):
        key = os.environ.get("ORCHESTRATOR_API_KEY", "")
        if key and scope["type"] == "http":
            raw = dict(scope.get("headers") or []).get(b"authorization", b"").decode(errors="replace")
            if not hmac.compare_digest(raw.removeprefix("Bearer ").strip().encode(), key.encode()):
                await send({"type": "http.response.start", "status": 401,
                            "headers": [(b"content-type", b"application/json")]})
                await send({"type": "http.response.body", "body": b'{"detail":"missing or wrong API key"}'})
                return
        await inner(scope, receive, send)
    return app
