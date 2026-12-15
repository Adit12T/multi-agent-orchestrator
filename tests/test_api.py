# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
import time
from importlib import resources

import pytest
import yaml
from fastapi.testclient import TestClient

from orchestrator.api import create_app
from orchestrator.config import Settings
from orchestrator.demo import INCIDENT_GOAL


@pytest.fixture
def demo_settings(tmp_path):
    raw = yaml.safe_load(resources.files("orchestrator").joinpath("demo.yaml").read_text())
    raw["store"] = {"path": str(tmp_path / "api.db"), "artifacts": str(tmp_path / "art")}
    return Settings.model_validate(raw)


def wait_for(client, run_id, statuses, timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        run = client.get(f"/runs/{run_id}").json()
        if run["status"] in statuses:
            return run
        time.sleep(0.05)
    raise AssertionError(f"run stayed {run['status']}")


def test_run_approve_and_finish_over_http(demo_settings):
    with TestClient(create_app(demo_settings)) as c:
        assert c.get("/healthz").json()["ok"]
        run_id = c.post("/runs", json={"goal": INCIDENT_GOAL}).json()["run_id"]
        run = wait_for(c, run_id, {"waiting_approval"})
        waiting = [s for s in run["steps"] if s["status"] == "awaiting_approval"]
        assert [s["step_id"] for s in waiting] == ["fix"]
        assert c.post(f"/runs/{run_id}/steps/runbook/decision", json={"approve": True}).status_code == 409
        assert c.post(f"/runs/{run_id}/steps/fix/decision", json={"approve": True}).status_code == 200
        run = wait_for(c, run_id, {"succeeded", "partial", "failed"})
        assert run["status"] == "succeeded" and run["chain_ok"]
        assert "OrderMapper" in run["final"]
        types = [e["type"] for e in c.get(f"/runs/{run_id}/events").json()]
        assert types[0] == "run_created" and types[-1] == "run_finished" and "approval_decided" in types
        assert run_id in [r["id"] for r in c.get("/runs").json()]
        with c.stream("GET", f"/runs/{run_id}/stream") as s:
            body = "".join(s.iter_text())
        assert "event: run_finished" in body and "event: end" in body
        assert "<title>multi-agent-orchestrator</title>" in c.get("/").text


def test_a2a_endpoint_and_agent_card(demo_settings, monkeypatch):
    monkeypatch.setenv("ORCHESTRATOR_A2A_WAIT_S", "10")
    with TestClient(create_app(demo_settings)) as c:
        card = c.get("/.well-known/agent-card.json").json()
        assert card["supportedInterfaces"][0]["protocolBinding"] == "JSONRPC"
        assert card["skills"][0]["id"] == "run_goal"
        r = c.post("/a2a", json={"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": {
            "messageId": "m1", "role": "ROLE_USER", "parts": [{"text": "Write a two-line status note."}]}}}).json()
        task = r["result"]["task"]
        assert task["status"]["state"] == "TASK_STATE_COMPLETED"
        assert task["artifacts"][0]["parts"][0]["text"]
        again = c.post("/a2a", json={"jsonrpc": "2.0", "id": 2, "method": "GetTask", "params": {"id": task["id"]}})
        assert again.json()["result"]["task"]["id"] == task["id"]
        r = c.post("/a2a", json={"jsonrpc": "2.0", "id": 3, "method": "SendMessage", "params": {"message": {
            "messageId": "m2", "role": "ROLE_USER", "parts": [{"text": INCIDENT_GOAL}]}}}).json()
        assert r["result"]["task"]["status"]["state"] == "TASK_STATE_INPUT_REQUIRED"
        bad = c.post("/a2a", json={"jsonrpc": "2.0", "id": 4, "method": "Nope"}).json()
        assert bad["error"]["code"] == -32601


def test_api_key_is_required_when_set(demo_settings, monkeypatch):
    monkeypatch.setenv("ORCHESTRATOR_API_KEY", "s3cret-key")
    with TestClient(create_app(demo_settings)) as c:
        assert c.get("/runs").status_code == 401
        assert c.get("/runs", headers={"authorization": "Bearer wrong"}).status_code == 401
        assert c.get("/runs", headers={"authorization": "Bearer s3cret-key"}).status_code == 200
        assert c.get("/healthz").status_code == 200
        assert "securitySchemes" in c.get("/.well-known/agent-card.json").json()


def test_fork_over_http(demo_settings):
    with TestClient(create_app(demo_settings)) as c:
        run_id = c.post("/runs", json={"goal": "Write a two-line status note."}).json()["run_id"]
        wait_for(c, run_id, {"succeeded"})
        new = c.post(f"/runs/{run_id}/fork", json={"from_step": None}).json()
        run = wait_for(c, new["run_id"], {"succeeded"})
        assert run["parent"] == run_id
        assert c.post(f"/runs/{run_id}/fork", json={"from_step": "nope"}).status_code == 400
