# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Who may decide a gated step: verified approvers, and nobody for their own run."""
import hashlib
import re
from importlib import resources

import pytest
import yaml
from fastapi.testclient import TestClient
from pydantic import ValidationError
from test_api import wait_for

from orchestrator.api import create_app
from orchestrator.cli import main as cli_main
from orchestrator.config import Settings
from orchestrator.demo import INCIDENT_GOAL

SHARED, MARIA, OMAR = "shared-test-key", "maria-test-key", "omar-test-key"


def sha(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def as_(key: str) -> dict:
    return {"authorization": f"Bearer {key}"}


@pytest.fixture
def raw(tmp_path):
    cfg = yaml.safe_load(resources.files("orchestrator").joinpath("demo.yaml").read_text())
    cfg["store"] = {"path": str(tmp_path / "o.db"), "artifacts": str(tmp_path / "a")}
    cfg["policy"] = {**cfg.get("policy", {}), "approvers": [{"name": "maria", "key_sha256": sha(MARIA)},
                                                           {"name": "omar", "key_sha256": sha(OMAR)}]}
    return cfg


@pytest.fixture
def client(raw, monkeypatch):
    monkeypatch.setenv("ORCHESTRATOR_API_KEY", SHARED)
    with TestClient(create_app(Settings.model_validate(raw)), headers=as_(SHARED)) as c:
        yield c


def gated_run(c, key=SHARED) -> str:
    run_id = c.post("/runs", json={"goal": INCIDENT_GOAL}, headers=as_(key)).json()["run_id"]
    wait_for(c, run_id, {"waiting_approval"})
    return run_id


def decide(c, run_id, key, **body):
    return c.post(f"/runs/{run_id}/steps/fix/decision", json={"approve": True, **body}, headers=as_(key))


def test_the_shared_key_cannot_decide_whatever_name_it_sends(client):
    run_id = gated_run(client)
    assert decide(client, run_id, SHARED, by="maria").status_code == 403
    assert decide(client, run_id, "wrong").status_code == 401
    assert client.get(f"/runs/{run_id}").json()["status"] == "waiting_approval"


def test_the_name_in_the_audit_log_comes_from_the_key(client):
    run_id = gated_run(client)
    assert decide(client, run_id, MARIA, by="omar", reason="reviewed").status_code == 200
    assert wait_for(client, run_id, {"succeeded"})["chain_ok"]
    event = next(e for e in client.get(f"/runs/{run_id}/events").json() if e["type"] == "approval_decided")
    assert (event["data"]["by"], event["data"]["verified"]) == ("maria", True)


def test_nobody_decides_their_own_run_or_a_fork_of_it(client):
    run_id = gated_run(client, MARIA)
    assert decide(client, run_id, MARIA).status_code == 403
    fork = client.post(f"/runs/{run_id}/fork", json={}).json()["run_id"]      # forked with the shared key
    wait_for(client, fork, {"waiting_approval"})
    assert decide(client, fork, MARIA).status_code == 403
    assert decide(client, fork, OMAR).status_code == 200


def test_decisions_need_an_approver_even_without_a_shared_key(raw, monkeypatch):
    monkeypatch.delenv("ORCHESTRATOR_API_KEY", raising=False)
    with TestClient(create_app(Settings.model_validate(raw))) as c:
        run_id = c.post("/runs", json={"goal": INCIDENT_GOAL}).json()["run_id"]
        wait_for(c, run_id, {"waiting_approval"})
        assert c.post(f"/runs/{run_id}/steps/fix/decision", json={"approve": True}).status_code == 403
        assert decide(c, run_id, OMAR).status_code == 200


def test_an_approver_key_does_not_open_the_mcp_endpoint(client):
    assert client.post("/mcp/", json={}, headers=as_(OMAR)).status_code == 401


def test_cli_needs_the_key_too(raw, tmp_path, monkeypatch):
    path = tmp_path / "c.yaml"
    path.write_text(yaml.safe_dump(raw))
    with TestClient(create_app(Settings.model_validate(raw))) as c:
        monkeypatch.delenv("ORCHESTRATOR_API_KEY", raising=False)
        run_id = gated_run(c)
    args = ["--config", str(path), "approve", run_id, "fix", "--no-resume"]
    monkeypatch.setenv("ORCHESTRATOR_APPROVER_KEY", "wrong")
    with pytest.raises(SystemExit, match="only an approver"):
        cli_main(args)
    monkeypatch.setenv("ORCHESTRATOR_APPROVER_KEY", OMAR)
    with pytest.raises(SystemExit) as done:
        cli_main(args)
    assert done.value.code == 0


def test_approver_key_makes_a_key_that_works(raw, capsys):
    cli_main(["approver-key", "ana"])
    out = capsys.readouterr().out
    key = re.search(r"\b[0-9a-f]{64}\b", out)[0]
    raw["policy"]["approvers"] = yaml.safe_load(out.splitlines()[-1])
    policy = Settings.model_validate(raw).policy
    assert policy.approver_for_key(key) == "ana" and policy.approver_for_key(key[:-1]) is None


def test_ambiguous_approvers_are_refused(raw):
    for change in ({"name": "maria"}, {"key_sha256": sha(MARIA)}):
        cfg = {**raw, "policy": {**raw["policy"]}}
        cfg["policy"]["approvers"] = [raw["policy"]["approvers"][0], {**raw["policy"]["approvers"][1], **change}]
        with pytest.raises(ValidationError, match="two approvers"):
            Settings.model_validate(cfg)
