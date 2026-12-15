# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Durable state in SQLite (default, one host) or PostgreSQL (``store.path: postgresql://...``, several hosts).

* ``runs``      one row per goal
* ``steps``     one row per plan task; a step result is written before the next stage reads it
* ``events``    append-only, hash-chained per run: the progress stream, the audit log and the replay source
* ``approvals`` human decisions for gated steps
* ``inputs``    questions that workers ask (A2A input-required) and the user's answers
* ``cache``     results of read-only steps, keyed by worker + brief

A crash loses only steps that were running. ``resume`` re-runs those and skips every finished step.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from .models import Plan, Route, RunStatus, StepRecord, StepStatus, Verdict, WorkerResult
from .policy import redact

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
  id TEXT PRIMARY KEY, goal TEXT NOT NULL, status TEXT NOT NULL, created REAL, updated REAL,
  route TEXT, plan TEXT, final TEXT, usd REAL DEFAULT 0, tokens INTEGER DEFAULT 0,
  parent TEXT, error TEXT);
CREATE TABLE IF NOT EXISTS steps (
  run_id TEXT NOT NULL, step_id TEXT NOT NULL, status TEXT NOT NULL, attempt INTEGER DEFAULT 0,
  worker TEXT, result TEXT, verdict TEXT, error TEXT, artifact TEXT, updated REAL,
  PRIMARY KEY (run_id, step_id));
CREATE TABLE IF NOT EXISTS events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, ts REAL NOT NULL, type TEXT NOT NULL,
  step_id TEXT, data TEXT, prev_hash TEXT, hash TEXT);
CREATE INDEX IF NOT EXISTS events_run ON events (run_id, seq);
CREATE TABLE IF NOT EXISTS approvals (
  run_id TEXT NOT NULL, step_id TEXT NOT NULL, decision TEXT NOT NULL, by TEXT, reason TEXT, ts REAL,
  PRIMARY KEY (run_id, step_id));
CREATE TABLE IF NOT EXISTS cache (key TEXT PRIMARY KEY, value TEXT NOT NULL, ts REAL NOT NULL);
CREATE TABLE IF NOT EXISTS inputs (
  run_id TEXT NOT NULL, step_id TEXT NOT NULL, question TEXT, answer TEXT, by TEXT, ts REAL,
  PRIMARY KEY (run_id, step_id));
CREATE TABLE IF NOT EXISTS leases (run_id TEXT PRIMARY KEY, owner TEXT NOT NULL, expires REAL NOT NULL);
"""

# The same tables for PostgreSQL. Times are DOUBLE PRECISION: the event hash covers ts to the microsecond.
PG_SCHEMA = [
    "CREATE TABLE IF NOT EXISTS runs (id TEXT PRIMARY KEY, goal TEXT NOT NULL, status TEXT NOT NULL, "
    "created DOUBLE PRECISION, updated DOUBLE PRECISION, route TEXT, plan TEXT, final TEXT, "
    "usd DOUBLE PRECISION DEFAULT 0, tokens BIGINT DEFAULT 0, parent TEXT, error TEXT)",
    "CREATE TABLE IF NOT EXISTS steps (run_id TEXT NOT NULL, step_id TEXT NOT NULL, status TEXT NOT NULL, "
    "attempt INTEGER DEFAULT 0, worker TEXT, result TEXT, verdict TEXT, error TEXT, artifact TEXT, "
    "updated DOUBLE PRECISION, PRIMARY KEY (run_id, step_id))",
    "CREATE TABLE IF NOT EXISTS events (seq BIGSERIAL PRIMARY KEY, run_id TEXT NOT NULL, "
    "ts DOUBLE PRECISION NOT NULL, type TEXT NOT NULL, step_id TEXT, data TEXT, prev_hash TEXT, hash TEXT)",
    "CREATE INDEX IF NOT EXISTS events_run ON events (run_id, seq)",
    "CREATE TABLE IF NOT EXISTS approvals (run_id TEXT NOT NULL, step_id TEXT NOT NULL, decision TEXT NOT NULL, "
    "by TEXT, reason TEXT, ts DOUBLE PRECISION, PRIMARY KEY (run_id, step_id))",
    "CREATE TABLE IF NOT EXISTS cache (key TEXT PRIMARY KEY, value TEXT NOT NULL, ts DOUBLE PRECISION NOT NULL)",
    "CREATE TABLE IF NOT EXISTS inputs (run_id TEXT NOT NULL, step_id TEXT NOT NULL, question TEXT, answer TEXT, "
    "by TEXT, ts DOUBLE PRECISION, PRIMARY KEY (run_id, step_id))",
    "CREATE TABLE IF NOT EXISTS leases (run_id TEXT PRIMARY KEY, owner TEXT NOT NULL, "
    "expires DOUBLE PRECISION NOT NULL)",
]


RUN_COLUMNS = {"goal", "status", "updated", "route", "plan", "final", "usd", "tokens", "parent", "error"}


def _dump(model) -> str | None:
    return None if model is None else model.model_dump_json()


class Store:
    def __init__(self, path: str | Path, artifacts: str | Path, audit_key: str | bytes | None = None):
        """``audit_key`` (default: env ORCHESTRATOR_AUDIT_KEY) turns the event chain into an HMAC chain, so a
        person with write access to the database but not the key cannot rewrite history and re-chain it."""
        self.path = str(path)
        key = audit_key if audit_key is not None else os.environ.get("ORCHESTRATOR_AUDIT_KEY", "")
        self._audit_key = key.encode() if isinstance(key, str) else key
        self.pg = self.path.startswith(("postgresql://", "postgres://"))
        self.artifacts = Path(artifacts)
        self.artifacts.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._lock = threading.Lock()
        if self.pg:
            try:
                import psycopg
                from psycopg.rows import dict_row
            except ImportError as exc:
                raise RuntimeError("PostgreSQL store needs psycopg: pip install .[postgres]") from exc
            self._db = psycopg.connect(self.path, autocommit=True, row_factory=dict_row)
            for stmt in PG_SCHEMA:
                self._db.execute(stmt)
        else:
            if self.path != ":memory:":
                Path(self.path).parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                Path(self.path).touch(mode=0o600, exist_ok=True)      # results and prompts are private data
            self._db = sqlite3.connect(self.path, check_same_thread=False, isolation_level=None)
            self._db.row_factory = sqlite3.Row
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("PRAGMA synchronous=NORMAL")
            self._db.executescript(SCHEMA)

    def close(self) -> None:
        with self._lock:
            self._db.close()

    def _x(self, sql: str, args: tuple = ()) -> list[Any]:
        """Run one statement. Placeholders are written as ``?``; PostgreSQL gets ``%s``."""
        with self._lock:
            if self.pg:
                with self._db.cursor() as cur:
                    cur.execute(sql.replace("?", "%s"), args)
                    return cur.fetchall() if cur.description else []
            return self._db.execute(sql, args).fetchall()

    # runs -------------------------------------------------------------------------------------------
    def create_run(self, goal: str, parent: str | None = None) -> str:
        run_id = uuid.uuid4().hex[:12]
        now = time.time()
        self._x("INSERT INTO runs (id, goal, status, created, updated, parent) VALUES (?,?,?,?,?,?)",
                (run_id, goal, RunStatus.RUNNING.value, now, now, parent))
        return run_id

    def run(self, run_id: str) -> dict[str, Any] | None:
        rows = self._x("SELECT * FROM runs WHERE id=?", (run_id,))
        if not rows:
            return None
        r = dict(rows[0])
        r["route"] = json.loads(r["route"]) if r["route"] else None
        r["plan"] = json.loads(r["plan"]) if r["plan"] else None
        return r

    def runs(self, limit: int = 50) -> list[dict[str, Any]]:
        rows = self._x("SELECT id, goal, status, created, updated, usd, tokens, parent FROM runs "
                       "ORDER BY created DESC LIMIT ?", (limit,))
        return [dict(r) for r in rows]

    def update_run(self, run_id: str, **fields: Any) -> None:
        if not fields:
            return
        conv = {}
        for k, v in fields.items():
            if k in ("route", "plan") and v is not None:
                v = v.model_dump_json() if hasattr(v, "model_dump_json") else json.dumps(v)
            if isinstance(v, RunStatus):
                v = v.value
            conv[k] = v
        conv["updated"] = time.time()
        unknown = set(conv) - RUN_COLUMNS
        if unknown:
            raise ValueError(f"unknown run fields: {sorted(unknown)}")
        cols = ", ".join(f"{k}=?" for k in conv)        # column names come from the fixed set above
        self._x(f"UPDATE runs SET {cols} WHERE id=?", (*conv.values(), run_id))  # noqa: S608

    def get_plan(self, run_id: str) -> Plan | None:
        r = self.run(run_id)
        return Plan.model_validate(r["plan"]) if r and r["plan"] else None

    def get_route(self, run_id: str) -> Route | None:
        r = self.run(run_id)
        return Route.model_validate(r["route"]) if r and r["route"] else None

    # steps ------------------------------------------------------------------------------------------
    def put_step(self, rec: StepRecord) -> None:
        self._x("INSERT INTO steps (run_id, step_id, status, attempt, worker, result, verdict, error, artifact, "
                "updated) VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(run_id, step_id) DO UPDATE SET "
                "status=excluded.status, attempt=excluded.attempt, worker=excluded.worker, result=excluded.result, "
                "verdict=excluded.verdict, "
                "error=excluded.error, artifact=excluded.artifact, updated=excluded.updated",
                (rec.run_id, rec.step_id, rec.status.value, rec.attempt, rec.worker, _dump(rec.result),
                 _dump(rec.verdict), rec.error, rec.artifact, time.time()))

    def steps(self, run_id: str) -> dict[str, StepRecord]:
        out = {}
        for r in self._x("SELECT * FROM steps WHERE run_id=?", (run_id,)):
            out[r["step_id"]] = StepRecord(
                run_id=run_id, step_id=r["step_id"], status=StepStatus(r["status"]), attempt=r["attempt"],
                worker=r["worker"] or "", error=r["error"], artifact=r["artifact"],
                result=WorkerResult.model_validate_json(r["result"]) if r["result"] else None,
                verdict=Verdict.model_validate_json(r["verdict"]) if r["verdict"] else None)
        return out

    # events (append-only, hash chain per run) ------------------------------------------------------
    def event(self, run_id: str, type_: str, step_id: str | None = None, **data: Any) -> dict[str, Any]:
        body = json.dumps(redact(data), default=str, sort_keys=True)
        ts = time.time()
        with self._lock:
            if self.pg:      # one transaction; an advisory lock per run keeps the chain linear across hosts
                with self._db.transaction(), self._db.cursor() as cur:
                    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (run_id,))
                    cur.execute("SELECT hash FROM events WHERE run_id=%s ORDER BY seq DESC LIMIT 1", (run_id,))
                    prev = cur.fetchone()
                    prev_hash = prev["hash"] if prev else "0" * 64
                    digest = self._digest(prev_hash, run_id, ts, type_, step_id, body)
                    cur.execute("INSERT INTO events (run_id, ts, type, step_id, data, prev_hash, hash) "
                                "VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING seq",
                                (run_id, ts, type_, step_id, body, prev_hash, digest))
                    seq = cur.fetchone()["seq"]
            else:
                prev = self._db.execute("SELECT hash FROM events WHERE run_id=? ORDER BY seq DESC LIMIT 1",
                                        (run_id,)).fetchone()
                prev_hash = prev["hash"] if prev else "0" * 64
                digest = self._digest(prev_hash, run_id, ts, type_, step_id, body)
                cur = self._db.execute("INSERT INTO events (run_id, ts, type, step_id, data, prev_hash, hash) "
                                       "VALUES (?,?,?,?,?,?,?)", (run_id, ts, type_, step_id, body, prev_hash, digest))
                seq = cur.lastrowid
        return {"seq": seq, "run_id": run_id, "ts": ts, "type": type_, "step_id": step_id, "data": json.loads(body)}

    def _digest(self, prev_hash: str, run_id: str, ts: float, type_: str, step_id: str | None, body: str) -> str:
        msg = f"{prev_hash}|{run_id}|{ts:.6f}|{type_}|{step_id}|{body}".encode()
        if self._audit_key:
            return hmac.new(self._audit_key, msg, hashlib.sha256).hexdigest()
        return hashlib.sha256(msg).hexdigest()

    def events(self, run_id: str, after: int = 0) -> list[dict[str, Any]]:
        rows = self._x("SELECT seq, ts, type, step_id, data FROM events WHERE run_id=? AND seq>? ORDER BY seq",
                       (run_id, after))
        return [{"seq": r["seq"], "run_id": run_id, "ts": r["ts"], "type": r["type"], "step_id": r["step_id"],
                 "data": json.loads(r["data"] or "{}")} for r in rows]

    def verify_chain(self, run_id: str) -> bool:
        """True when no event of the run was changed, removed or inserted after it was written."""
        prev = "0" * 64
        for r in self._x("SELECT * FROM events WHERE run_id=? ORDER BY seq", (run_id,)):
            digest = self._digest(prev, run_id, r["ts"], r["type"], r["step_id"], r["data"])
            if r["prev_hash"] != prev or r["hash"] != digest:
                return False
            prev = r["hash"]
        return True

    # approvals --------------------------------------------------------------------------------------
    def decide(self, run_id: str, step_id: str, approve: bool, by: str = "user", reason: str = "") -> None:
        self._x("INSERT INTO approvals (run_id, step_id, decision, by, reason, ts) VALUES (?,?,?,?,?,?) "
                "ON CONFLICT(run_id, step_id) DO UPDATE SET decision=excluded.decision, by=excluded.by, "
                "reason=excluded.reason, ts=excluded.ts",
                (run_id, step_id, "approved" if approve else "denied", by, reason, time.time()))

    def decision(self, run_id: str, step_id: str) -> str | None:
        rows = self._x("SELECT decision FROM approvals WHERE run_id=? AND step_id=?", (run_id, step_id))
        return rows[0]["decision"] if rows else None

    # leases: one process at a time executes a run, also across hosts ---------------------------------
    def acquire_lease(self, run_id: str, owner: str, ttl_s: float) -> bool:
        now = time.time()
        self._x("INSERT INTO leases (run_id, owner, expires) VALUES (?,?,?) ON CONFLICT(run_id) DO UPDATE SET "
                "owner=excluded.owner, expires=excluded.expires WHERE leases.expires < ? OR leases.owner = ?",
                (run_id, owner, now + ttl_s, now, owner))
        rows = self._x("SELECT owner FROM leases WHERE run_id=?", (run_id,))
        return bool(rows) and rows[0]["owner"] == owner

    def renew_lease(self, run_id: str, owner: str, ttl_s: float) -> bool:
        self._x("UPDATE leases SET expires=? WHERE run_id=? AND owner=?", (time.time() + ttl_s, run_id, owner))
        rows = self._x("SELECT owner FROM leases WHERE run_id=?", (run_id,))
        return bool(rows) and rows[0]["owner"] == owner

    def release_lease(self, run_id: str, owner: str) -> None:
        self._x("DELETE FROM leases WHERE run_id=? AND owner=?", (run_id, owner))

    def lease_owner(self, run_id: str) -> str | None:
        rows = self._x("SELECT owner, expires FROM leases WHERE run_id=?", (run_id,))
        return rows[0]["owner"] if rows and rows[0]["expires"] >= time.time() else None

    # inputs (a worker asked a question) -------------------------------------------------------------
    def ask(self, run_id: str, step_id: str, question: str) -> None:
        self._x("INSERT INTO inputs (run_id, step_id, question, ts) VALUES (?,?,?,?) ON CONFLICT(run_id, step_id) "
                "DO UPDATE SET question=excluded.question, answer=NULL, by=NULL, ts=excluded.ts",
                (run_id, step_id, question, time.time()))

    def answer(self, run_id: str, step_id: str, answer: str, by: str = "user") -> None:
        self._x("UPDATE inputs SET answer=?, by=?, ts=? WHERE run_id=? AND step_id=?",
                (answer, by, time.time(), run_id, step_id))

    def get_input(self, run_id: str, step_id: str) -> dict[str, Any] | None:
        rows = self._x("SELECT question, answer, by FROM inputs WHERE run_id=? AND step_id=?", (run_id, step_id))
        return dict(rows[0]) if rows else None

    # cache ------------------------------------------------------------------------------------------
    def cache_get(self, key: str, ttl_s: float) -> WorkerResult | None:
        rows = self._x("SELECT value, ts FROM cache WHERE key=?", (key,))
        if rows and time.time() - rows[0]["ts"] <= ttl_s:
            return WorkerResult.model_validate_json(rows[0]["value"])
        return None

    def cache_put(self, key: str, value: WorkerResult) -> None:
        self._x("INSERT INTO cache (key, value, ts) VALUES (?,?,?) ON CONFLICT(key) DO UPDATE SET "
                "value=excluded.value, ts=excluded.ts", (key, value.model_dump_json(), time.time()))

    # artifacts (content addressed) ------------------------------------------------------------------
    def put_artifact(self, content: str) -> str:
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        path = self.artifacts / digest[:2] / digest
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(content, encoding="utf-8")
            tmp.replace(path)
        return f"sha256:{digest}"

    def get_artifact(self, ref: str) -> str | None:
        digest = ref.removeprefix("sha256:")
        if len(digest) != 64 or not all(c in "0123456789abcdef" for c in digest):
            return None
        path = self.artifacts / digest[:2] / digest
        return path.read_text(encoding="utf-8") if path.exists() else None
