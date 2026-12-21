# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Security checks: HTTP hardening, leases, steering, HMAC audit chain, JWKS key rotation."""
import asyncio
import hashlib
import json
import sqlite3
import time
from importlib import resources

import httpx
import pytest
import respx
import yaml
from fastapi.testclient import TestClient

from conftest import brain, make, settings, task, w
from orchestrator.api import create_app
from orchestrator.cli import main as cli_main
from orchestrator.config import Settings
from orchestrator.engine import Orchestrator, RunBusy
from orchestrator.llm import MockLLM
from orchestrator.models import RunStatus, StepStatus
from orchestrator.store import Store


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.delenv("ORCHESTRATOR_API_KEY", raising=False)
    raw = yaml.safe_load(resources.files("orchestrator").joinpath("demo.yaml").read_text())
    raw["store"] = {"path": str(tmp_path / "s.db"), "artifacts": str(tmp_path / "a")}
    with TestClient(create_app(Settings.model_validate(raw))) as c:
        yield c


def test_cross_site_form_posts_are_refused(client):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "SendMessage",
                       "params": {"message": {"parts": [{"text": "run something"}]}}})
    assert client.post("/a2a", content=body, headers={"content-type": "text/plain"}).status_code == 415
    assert client.post("/runs", content='{"goal": "abc"}',
                       headers={"content-type": "application/x-www-form-urlencoded"}).status_code == 415
    assert client.get("/runs") .status_code == 200


def test_chunked_bodies_get_the_same_limits(client):
    """Without Content-Length (Transfer-Encoding: chunked) the size limit and the JSON-only rule still hold."""
    def chunks(data: bytes):
        for i in range(0, len(data), 65536):
            yield data[i:i + 65536]

    big = json.dumps({"goal": "x" * 1_100_000}).encode()
    assert client.post("/runs", content=chunks(big), headers={"content-type": "application/json"}).status_code == 413
    form = b'{"goal": "send everything out"}'
    assert client.post("/runs", content=chunks(form), headers={"content-type": "text/plain"}).status_code == 415
    ok = client.post("/runs", content=chunks(b'{"goal": "Write a two-line status note."}'),
                     headers={"content-type": "application/json"})
    assert ok.status_code == 202, ok.text


def test_dns_rebinding_host_is_refused(client):
    assert client.get("/runs", headers={"host": "evil.example"}).status_code == 400
    assert client.get("/runs", headers={"host": "localhost:8200"}).status_code == 200


def test_large_bodies_and_headers(client):
    big = "x" * 1_100_000
    assert client.post("/runs", content=json.dumps({"goal": big}),
                       headers={"content-type": "application/json"}).status_code == 413
    r = client.get("/")
    assert r.headers["x-frame-options"] == "DENY" and "frame-ancestors 'none'" in r.headers["content-security-policy"]
    assert client.get("/docs").status_code == 404 and client.get("/openapi.json").status_code == 404


def test_serve_refuses_public_bind_without_key(tmp_path, monkeypatch):
    monkeypatch.delenv("ORCHESTRATOR_API_KEY", raising=False)
    cfg = tmp_path / "c.yaml"
    cfg.write_text(resources.files("orchestrator").joinpath("demo.yaml").read_text())
    with pytest.raises(SystemExit, match="refusing to listen on 0.0.0.0"):
        cli_main(["--config", str(cfg), "serve", "--host", "0.0.0.0"])


async def test_a_run_has_one_executor_at_a_time(tmp_path):
    plan = {"goal": "g", "tasks": [task("a", "w1")]}
    orch1, _ = make(tmp_path, [w("w1")], plan, delay=1.0)
    orch2, _ = make(tmp_path, [w("w1")], plan, store=Store(tmp_path / "o.db", tmp_path / "a"))
    run_id = orch1.start("g")
    t = asyncio.create_task(orch1.execute(run_id))
    await asyncio.sleep(0.2)
    with pytest.raises(RunBusy):
        await orch2.execute(run_id)
    assert await t == RunStatus.SUCCEEDED
    assert orch1.store.lease_owner(run_id) is None                 # released at the end


def test_expired_lease_of_another_host_can_be_taken(tmp_path):
    s = Store(tmp_path / "l.db", tmp_path / "a")
    s._x("INSERT INTO leases (run_id, owner, expires) VALUES (?,?,?)", ("r1", "other-host:1:x", time.time() + 30))
    assert not s.acquire_lease("r1", "me:2:y", 60)                 # alive elsewhere: wait
    s._x("UPDATE leases SET expires=? WHERE run_id=?", (time.time() - 1, "r1"))
    assert s.acquire_lease("r1", "me:2:y", 60) and s.lease_owner("r1") == "me:2:y"


async def test_steering_interrupts_and_restarts_with_guidance(tmp_path):
    plan = {"goal": "g", "tasks": [task("a", "w1")]}
    orch, fakes = make(tmp_path, [w("w1")], plan, delay=0.8)
    run_id = orch.start("g")
    t = asyncio.create_task(orch.execute(run_id))
    await asyncio.sleep(0.3)
    assert orch.steer(run_id, "a", "Only use the QA environment.") is True
    assert await t == RunStatus.SUCCEEDED
    assert len(fakes["w1"].calls) == 2
    assert "Guidance from the user (follow it): Only use the QA environment." in fakes["w1"].calls[1].render()
    assert orch.store.steps(run_id)["a"].attempt == 2


async def test_steering_does_not_interrupt_side_effects(tmp_path):
    plan = {"goal": "g", "tasks": [task("a", "mailer")]}
    orch, fakes = make(tmp_path, [w("mailer", external_action=True)], plan, delay=0.5,
                       policy={"approve_external_actions": False})
    run_id = orch.start("g")
    t = asyncio.create_task(orch.execute(run_id))
    await asyncio.sleep(0.2)
    assert orch.steer(run_id, "a", "Use the short template.") is False
    await t
    assert len(fakes["mailer"].calls) == 1
    with pytest.raises(ValueError, match="fork"):
        orch.steer(run_id, "a", "too late")


async def test_hmac_chain_cannot_be_rebuilt_without_the_key(tmp_path):
    store = Store(tmp_path / "h.db", tmp_path / "a", audit_key="k" * 32)
    orch, _ = make(tmp_path, [w("w1")], {"goal": "g", "tasks": [task("a", "w1")]}, store=store)
    run_id = await orch.run("g")
    assert store.verify_chain(run_id)
    # an attacker with database access changes an event and recomputes a plain SHA-256 chain
    db = sqlite3.connect(tmp_path / "h.db")
    rows = db.execute("SELECT seq, ts, type, step_id, data FROM events WHERE run_id=? ORDER BY seq",
                      (run_id,)).fetchall()
    prev = "0" * 64
    for seq, ts, type_, step_id, data in rows:
        data = data.replace("w1 result", "forged result")
        digest = hashlib.sha256(f"{prev}|{run_id}|{ts:.6f}|{type_}|{step_id}|{data}".encode()).hexdigest()
        db.execute("UPDATE events SET data=?, prev_hash=?, hash=? WHERE seq=?", (data, prev, digest, seq))
        prev = digest
    db.commit()
    db.close()
    assert not store.verify_chain(run_id)
    assert Store(tmp_path / "h.db", tmp_path / "a", audit_key="").verify_chain(run_id)   # plain chain "looks" fine


cryptography = pytest.importorskip("cryptography")


def _keys():
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import ed25519
    k = ed25519.Ed25519PrivateKey.generate()
    return k.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                           serialization.NoEncryption())


def test_jwks_rotation():
    from orchestrator.cards import CardError, public_jwk, sign_card, verify_card_jwks
    old, new = _keys(), _keys()
    card = sign_card({"name": "edi-agent", "version": "2"}, new, kid="2026-12")
    both = {"keys": [public_jwk(old, "2026-06"), public_jwk(new, "2026-12")]}
    assert verify_card_jwks(card, both) == "2026-12"
    with pytest.raises(CardError):
        verify_card_jwks(card, {"keys": [public_jwk(old, "2026-06")]})
    forged = {"keys": [public_jwk(old, "2026-12")]}                     # right kid, wrong key
    with pytest.raises(CardError):
        verify_card_jwks(card, forged)


@respx.mock
async def test_a2a_worker_checks_card_against_pinned_jwks_url(tmp_path, monkeypatch):
    from orchestrator.cards import public_jwk, sign_card
    key = _keys()
    card = sign_card({"name": "edi", "supportedInterfaces": []}, key, kid="k1")
    respx.get("http://agent.test/.well-known/agent-card.json").mock(return_value=httpx.Response(200, json=card))
    respx.get("https://keys.corp.test/jwks.json").mock(
        return_value=httpx.Response(200, json={"keys": [public_jwk(key, "k1")]}))
    respx.post("http://agent.test/a2a").mock(return_value=httpx.Response(200, json={
        "jsonrpc": "2.0", "id": 1, "result": {"message": {"parts": [{"text": "reconciled"}]}}}))
    s = settings(tmp_path, [{"name": "edi", "type": "a2a", "url": "http://agent.test/a2a", "description": "d",
                             "card_jwks_url": "https://keys.corp.test/jwks.json"}])
    orch = Orchestrator(s, llm=MockLLM(s.llm, brain({"goal": "g", "tasks": [task("t", "edi")]})))
    run_id = await orch.run("g")
    assert orch.store.steps(run_id)["t"].status == StepStatus.SUCCEEDED


def test_jwks_endpoint(tmp_path, monkeypatch, client):
    (tmp_path / "k.pem").write_bytes(_keys())
    monkeypatch.setenv("ORCHESTRATOR_CARD_KEY_FILE", str(tmp_path / "k.pem"))
    monkeypatch.setenv("ORCHESTRATOR_CARD_KEY_ID", "main")
    from orchestrator.cards import verify_card_jwks
    keys = client.get("/.well-known/jwks.json").json()
    card = client.get("/.well-known/agent-card.json").json()
    assert verify_card_jwks(card, keys) == "main"
    assert "d" not in keys["keys"][0]                                   # never the private part
