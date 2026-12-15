# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Orchestrator-to-orchestrator over A2A with SSE streaming and a signed, pinned Agent Card."""
import os
import socket
import subprocess
import sys
import time
from importlib import resources
from pathlib import Path

import pytest

cryptography = pytest.importorskip("cryptography")
from cryptography.hazmat.primitives import serialization  # noqa: E402
from cryptography.hazmat.primitives.asymmetric import ec, ed25519  # noqa: E402

from conftest import brain, settings, task  # noqa: E402
from orchestrator.cards import CardError, sign_card, verify_card  # noqa: E402
from orchestrator.engine import Orchestrator  # noqa: E402
from orchestrator.llm import MockLLM  # noqa: E402
from orchestrator.models import RunStatus  # noqa: E402


def keypair(kind: str):
    key = ed25519.Ed25519PrivateKey.generate() if kind == "ed" else ec.generate_private_key(ec.SECP256R1())
    priv = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                             serialization.NoEncryption())
    pub = key.public_key().public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
    return priv, pub


@pytest.mark.parametrize("kind", ["ed", "ec"])
def test_sign_and_verify_card(kind):
    priv, pub = keypair(kind)
    card = {"name": "agent", "version": "1", "skills": [{"id": "x", "tags": ["é"]}]}
    signed = sign_card(card, priv, kid="k1")
    assert verify_card(signed, pub) == "k1"
    with pytest.raises(CardError):
        verify_card({**signed, "name": "evil-agent"}, pub)            # any change breaks the signature
    with pytest.raises(CardError):
        verify_card(signed, keypair(kind)[1])                         # another key
    with pytest.raises(CardError, match="not signed"):
        verify_card(card, pub)


@pytest.fixture
def remote(tmp_path):
    priv, pub = keypair("ed")
    (tmp_path / "card.key").write_bytes(priv)
    (tmp_path / "card.pub").write_bytes(pub)
    cfg = tmp_path / "remote.yaml"
    cfg.write_text(resources.files("orchestrator").joinpath("demo.yaml").read_text()
                   .replace("data/demo", str(tmp_path / "remote")))
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    env = {**os.environ, "ORCHESTRATOR_CARD_KEY_FILE": str(tmp_path / "card.key")}
    env.pop("ORCHESTRATOR_API_KEY", None)
    proc = subprocess.Popen([sys.executable, "-m", "orchestrator", "--config", str(cfg), "serve", "--port", str(port)],
                            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            cwd=str(Path(__file__).resolve().parents[1]))
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", port), 0.2).close()
            break
        except OSError:
            time.sleep(0.1)
    yield f"http://127.0.0.1:{port}/a2a", tmp_path / "card.pub"
    proc.terminate()
    proc.wait(10)


async def test_streaming_worker_with_pinned_card(tmp_path, remote):
    url, pub = remote
    s = settings(tmp_path, [{"name": "remote", "type": "a2a", "url": url, "description": "another orchestrator",
                             "stream": True, "card_public_key_file": str(pub), "timeout_s": 30}])
    plan = {"goal": "g", "tasks": [task("t1", "remote", objective="Write a two-line status note for the team.")]}
    orch = Orchestrator(s, llm=MockLLM(s.llm, brain(plan)))
    run_id = await orch.run("status note")
    assert orch.store.run(run_id)["status"] == RunStatus.SUCCEEDED.value
    progress = [e["data"]["text"] for e in orch.store.events(run_id) if e["type"] == "step_progress"]
    assert any(t.startswith("step_started") for t in progress) and any(t.startswith("run_finished") for t in progress)
    await orch.aclose()


async def test_wrong_pinned_key_refuses_the_agent(tmp_path, remote):
    url, _ = remote
    other = tmp_path / "other.pub"
    other.write_bytes(keypair("ed")[1])
    s = settings(tmp_path, [{"name": "remote", "type": "a2a", "url": url, "description": "another orchestrator",
                             "card_public_key_file": str(other)}])
    plan = {"goal": "g", "tasks": [task("t1", "remote")]}
    orch = Orchestrator(s, llm=MockLLM(s.llm, brain(plan)))
    run_id = await orch.run("status note")
    rec = orch.store.steps(run_id)["t1"]
    assert rec.status.value == "failed" and "agent card not trusted" in rec.error
    await orch.aclose()
