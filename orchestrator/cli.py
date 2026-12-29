# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Command line: mao run | resume | approve | show | events | fork | runs | serve | check | approver-key | demo"""
from __future__ import annotations

import argparse
import asyncio
import getpass
import hashlib
import json
import os
import secrets
import shutil
import sys
from importlib import resources
from pathlib import Path

import httpx

from . import __version__, telemetry
from .config import Settings, load_settings
from .engine import NotAllowed, Orchestrator
from .models import RunStatus

DEFAULT_CONFIG = os.environ.get("ORCHESTRATOR_CONFIG", "config.yaml")


def _line(ev: dict) -> str:
    d, sid = ev["data"], ev.get("step_id")
    t = ev["type"]
    who = f"[{sid}] " if sid else ""
    if t == "run_created":
        return f"run      {ev['run_id']}"
    if t == "routed":
        return f"route    mode={d['mode']} difficulty={d['difficulty']} - {d.get('reason', '')}"
    if t == "plan_created":
        rows = [f"         {x['id']:<14} {x['worker']:<10} deps={','.join(x['deps']) or '-'}" for x in d["tasks"]]
        return "plan\n" + "\n".join(rows)
    if t == "step_started":
        return f"start    {who}{d['worker']} (attempt {d['attempt']})"
    if t == "step_succeeded":
        return f"done     {who}{d['summary'][:110]}"
    if t == "approval_required":
        return f"APPROVAL {who}{'; '.join(d['reasons'])}"
    if t in ("step_failed", "step_rejected", "step_skipped", "step_retry", "input_required"):
        return f"{t.split('_')[-1]:<8} {who}{d.get('error') or d.get('reason') or d.get('question') or ''}"[:160]
    if t == "run_finished":
        return f"finish   status={d['status']} usd={d['usd']} tokens={d['tokens']} steps={d['steps']}"
    return f"{t:<8} {who}{json.dumps(d)[:120]}"


def _settings(path: str) -> Settings:
    if not Path(path).exists():
        sys.exit(f"config file not found: {path} (copy config.example.yaml to config.yaml, or use --config)")
    return load_settings(path)


async def _with(settings: Settings, fn, quiet: bool = False):
    telemetry.setup(settings.telemetry.enabled, settings.telemetry.service_name)
    orch = Orchestrator(settings)
    if not quiet:
        orch.listeners.append(lambda ev: print(_line(ev), flush=True))
    try:
        return await fn(orch)
    finally:
        await orch.aclose()


def _report(orch: Orchestrator, run_id: str) -> int:
    run = orch.store.run(run_id)
    print(f"\nrun {run_id}: {run['status']}  (usd {run['usd']:.4f}, tokens {run['tokens']})")
    if run["status"] in (RunStatus.WAITING_APPROVAL.value, RunStatus.WAITING_INPUT.value):
        for sid, rec in orch.store.steps(run_id).items():
            if rec.status.value == "awaiting_approval":
                print(f"  waiting: {sid}  ->  mao approve {run_id} {sid}   |   mao approve {run_id} {sid} --deny")
            elif rec.status.value == "awaiting_input":
                q = (orch.store.get_input(run_id, sid) or {}).get("question")
                print(f"  question from {sid}: {q}\n    ->  mao answer {run_id} {sid} \"your answer\"")
        return 3
    if run["final"]:
        print("\n" + run["final"])
    return 0 if run["status"] == RunStatus.SUCCEEDED.value else 1


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="mao", description="multi-agent-orchestrator")
    ap.add_argument("--config", default=DEFAULT_CONFIG)
    ap.add_argument("--version", action="version", version=__version__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("run", help="run a goal")
    p.add_argument("goal")
    p.add_argument("--quiet", action="store_true")
    p = sub.add_parser("resume", help="continue a run (after a crash or an approval)")
    p.add_argument("run_id")
    p = sub.add_parser("approve", help="approve or deny a gated step, then continue the run")
    p.add_argument("run_id")
    p.add_argument("step_id")
    p.add_argument("--deny", action="store_true")
    p.add_argument("--reason", default="")
    p.add_argument("--no-resume", action="store_true")
    p = sub.add_parser("answer", help="answer a question a worker asked, then continue the run")
    p.add_argument("run_id")
    p.add_argument("step_id")
    p.add_argument("text")
    p.add_argument("--no-resume", action="store_true")
    p = sub.add_parser("steer", help="add guidance for a step (applies to its next attempt)")
    p.add_argument("run_id")
    p.add_argument("step_id")
    p.add_argument("note")
    p = sub.add_parser("show", help="status, steps and answer of a run")
    p.add_argument("run_id")
    p = sub.add_parser("events", help="the event log of a run (JSON lines)")
    p.add_argument("run_id")
    p = sub.add_parser("fork", help="new run from an old one; steps before --from-step keep their results")
    p.add_argument("run_id")
    p.add_argument("--from-step")
    sub.add_parser("runs", help="list recent runs")
    p = sub.add_parser("serve", help="start the API, A2A endpoint and dashboard")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8200)
    p.add_argument("--insecure-no-auth", action="store_true", help="allow a non-loopback host without an API key")
    sub.add_parser("check", help="validate the config and reach every worker")
    sub.add_parser("mcp", help="serve run_goal / get_run as an MCP server over stdio (Claude Desktop, IDEs)")
    p = sub.add_parser("approver-key", help="make a random key for an approver and print the line for the config")
    p.add_argument("name")
    sub.add_parser("demo", help="offline demo: incident triage with a Rule-of-Two approval")
    a = ap.parse_args(argv)

    if a.cmd == "approver-key":
        # Made here and not typed in: a plain SHA-256 is only safe for a key that nobody can guess.
        key = secrets.token_hex(32)
        print(f"key for {a.name} (shown once, give it only to them): {key}")
        print("config line under policy.approvers:")
        print("  - " + json.dumps({"name": a.name, "key_sha256": hashlib.sha256(key.encode()).hexdigest()}))
        return
    if a.cmd == "demo":
        cfg_text = resources.files("orchestrator").joinpath("demo.yaml").read_text(encoding="utf-8")
        demo_path = Path("data/demo.yaml")
        demo_path.parent.mkdir(parents=True, exist_ok=True)
        demo_path.write_text(cfg_text, encoding="utf-8")
        sys.exit(asyncio.run(_demo(load_settings(demo_path))))

    if a.cmd == "serve":
        import uvicorn
        loopback = a.host in ("127.0.0.1", "localhost", "::1")
        if not loopback and not os.environ.get("ORCHESTRATOR_API_KEY") and not a.insecure_no_auth:
            sys.exit(f"refusing to listen on {a.host} without ORCHESTRATOR_API_KEY "
                     "(anyone on the network could start runs); set a key, or pass --insecure-no-auth")

        from .api import create_app
        uvicorn.run(create_app(_settings(a.config)), host=a.host, port=a.port)
        return

    settings = _settings(a.config)
    if a.cmd == "mcp":
        from .mcp_bridge import build_mcp_server
        holder: dict[str, Orchestrator] = {}

        def get() -> Orchestrator:
            if "o" not in holder:
                holder["o"] = Orchestrator(settings)
            return holder["o"]
        build_mcp_server(get).run("stdio")
        return
    if a.cmd == "check":
        sys.exit(asyncio.run(_check(settings)))

    async def go(orch: Orchestrator):
        if a.cmd == "run":
            run_id = orch.start(a.goal)
            await orch.execute(run_id)
            return _report(orch, run_id)
        if a.cmd == "resume":
            await orch.execute(a.run_id)
            return _report(orch, a.run_id)
        if a.cmd == "approve":
            name = _approver(settings)
            try:
                orch.approve(a.run_id, a.step_id, not a.deny, by=name or os.environ.get("USER", "cli"),
                             reason=a.reason, verified=name is not None)
            except NotAllowed as exc:
                sys.exit(str(exc))
            if a.no_resume:
                return 0
            await orch.execute(a.run_id)
            return _report(orch, a.run_id)
        if a.cmd == "answer":
            orch.answer(a.run_id, a.step_id, a.text, by=os.environ.get("USER", "cli"))
            if a.no_resume:
                return 0
            await orch.execute(a.run_id)
            return _report(orch, a.run_id)
        if a.cmd == "steer":
            orch.steer(a.run_id, a.step_id, a.note, by=os.environ.get("USER", "cli"))
            print("guidance saved; a running attempt is interrupted only by the server that runs it (API/dashboard)")
            return 0
        if a.cmd == "fork":
            new_id = orch.fork(a.run_id, a.from_step)
            print(f"run {new_id} (fork of {a.run_id})")
            await orch.execute(new_id)
            return _report(orch, new_id)
        if a.cmd == "show":
            run = orch.store.run(a.run_id)
            if not run:
                sys.exit(f"unknown run {a.run_id}")
            for sid, rec in orch.store.steps(a.run_id).items():
                print(f"{sid:<16} {rec.worker:<10} {rec.status.value:<18} {rec.error or ''}")
            print(f"event chain intact: {orch.store.verify_chain(a.run_id)}")
            return _report(orch, a.run_id)
        if a.cmd == "events":
            for ev in orch.store.events(a.run_id):
                print(json.dumps(ev))
            return 0
        if a.cmd == "runs":
            for r in orch.store.runs():
                print(f"{r['id']}  {r['status']:<17} usd={r['usd'] or 0:.4f}  {r['goal'][:70]}")
            return 0
        return 2

    sys.exit(asyncio.run(_with(settings, go, quiet=getattr(a, "quiet", False) or a.cmd in ("show", "events", "runs"))))


def _approver(settings: Settings) -> str | None:
    """Who decides, from the key in ORCHESTRATOR_APPROVER_KEY or typed in. None if no approvers are configured."""
    if not settings.policy.approvers:
        return None
    key = os.environ.get("ORCHESTRATOR_APPROVER_KEY") or getpass.getpass("Approver key (input hidden): ")
    return settings.policy.approver_for_key(key)


async def _demo(settings: Settings) -> int:
    from .demo import INCIDENT_GOAL

    async def go(orch: Orchestrator):
        print(f"goal: {INCIDENT_GOAL}\n")
        run_id = orch.start(INCIDENT_GOAL)
        status = await orch.execute(run_id)
        if status == RunStatus.WAITING_APPROVAL:
            print("\n-- a human reviews the gated step and approves it --\n")
            for sid, rec in orch.store.steps(run_id).items():
                if rec.status.value == "awaiting_approval":
                    orch.approve(run_id, sid, True, by="demo", reason="fix session gets only structured findings")
            await orch.execute(run_id)
        code = _report(orch, run_id)
        print(f"\nevent chain intact: {orch.store.verify_chain(run_id)}   database: {settings.store.path}")
        return code

    return await _with(settings, go)


async def _check(settings: Settings) -> int:
    from .workers import A2AWorker
    bad = 0
    async with httpx.AsyncClient(timeout=10) as client:
        if settings.llm.provider == "openai":
            try:
                key = os.environ.get(settings.llm.api_key_env, "")
                r = await client.get(settings.llm.base_url.rstrip("/") + "/models",
                                     headers={"authorization": f"Bearer {key}"} if key else {})
                print(f"llm      {settings.llm.base_url}: HTTP {r.status_code}")
                bad += r.status_code >= 400
            except httpx.HTTPError as exc:
                print(f"llm      {settings.llm.base_url}: {exc}")
                bad += 1
        for w in settings.workers:
            try:
                if w.type == "a2a":
                    card = await A2AWorker(w, client=client).card()
                    print(f"worker   {w.name}: A2A card '{card.get('name')}' skills="
                          f"{[s.get('id') for s in card.get('skills', [])]}")
                elif w.type == "local_rag":
                    r = await client.get(w.url.rstrip("/") + "/api/status")
                    r.raise_for_status()
                    print(f"worker   {w.name}: local-rag OK")
                elif w.type == "command":
                    exe = w.command[0]
                    ok = shutil.which(exe) is not None or Path(exe).exists()
                    print(f"worker   {w.name}: command {exe} {'found' if ok else 'NOT FOUND'}")
                    bad += not ok
                else:
                    print(f"worker   {w.name}: {w.type}")
            except Exception as exc:  # noqa: BLE001
                print(f"worker   {w.name}: FAILED {exc}")
                bad += 1
    return 1 if bad else 0
