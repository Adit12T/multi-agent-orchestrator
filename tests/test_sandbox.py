# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Sandboxed code execution. The Docker tests run where Docker is available (CI has it)."""
import shutil
import subprocess
from pathlib import Path

import pytest

from conftest import settings
from orchestrator.config import WorkerConfig
from orchestrator.llm import MockLLM
from orchestrator.resilience import WorkerError
from orchestrator.sandbox import SandboxWorker, docker_argv
from orchestrator.workers import Brief

BRIEF = Brief(run_id="r", step_id="s", objective="add the numbers", output_format="text",
              success_criteria="the sum", boundaries="only this")


def cfg(**kw):
    return WorkerConfig(name="sbx", type="sandbox", description="runs code", **kw)


def test_container_is_locked_down():
    argv = docker_argv(cfg(), "mao-sbx-x", "python")
    for flag in ("--read-only", "--cap-drop", "no-new-privileges", "--pids-limit", "65534:65534"):
        assert flag in argv
    assert argv[argv.index("--network") + 1] == "none"
    assert argv[-3:] == ["python:3.12-slim", "python", "-"]
    assert "-v" not in argv and "--volume" not in argv            # nothing from the host is mounted


def test_hardened_runtime_args():
    argv = docker_argv(cfg(runtime="podman", runtime_args=["--runtime=runsc"]), "n", "python")
    assert argv[:3] == ["podman", "run", "--runtime=runsc"]


def test_network_access_marks_the_worker_as_external_action():
    c = cfg(network=True)
    assert c.capabilities.external_action and "--network" not in docker_argv(c, "n", "sh")
    assert not cfg().capabilities.external_action


def _docker_ready() -> bool:
    if not shutil.which("docker"):
        return False
    return subprocess.run(["docker", "image", "inspect", "python:3.12-slim"], capture_output=True).returncode == 0 \
        or subprocess.run(["docker", "pull", "-q", "python:3.12-slim"], capture_output=True).returncode == 0


docker = pytest.mark.skipif(not _docker_ready(), reason="Docker or the python:3.12-slim image is not available")


def worker(code: str, **kw) -> SandboxWorker:
    s = settings(Path("/tmp"), [{"name": "x", "type": "demo", "description": "d"}])
    return SandboxWorker(cfg(**kw), MockLLM(s.llm, lambda role, m, schema: {"language": "python", "code": code}))


@docker
async def test_script_runs_and_returns_output():
    res = await worker("print(sum(range(101)))").run(BRIEF)
    assert res.data["exit_code"] == 0 and "5050" in res.summary


@docker
async def test_no_network_and_read_only_root():
    code = ("import socket\ntry:\n    socket.create_connection(('1.1.1.1', 53), 3); print('NET OPEN')\n"
            "except OSError as e: print('net blocked')\n"
            "try:\n    open('/etc/x', 'w'); print('ROOT WRITABLE')\nexcept OSError: print('root read-only')\n"
            "import os; print('uid', os.getuid())")
    res = await worker(code).run(BRIEF)
    assert "net blocked" in res.summary and "root read-only" in res.summary and "uid 65534" in res.summary


@docker
async def test_timeout_kills_the_container():
    with pytest.raises(WorkerError, match="container killed"):
        await worker("import time; time.sleep(30)", timeout_s=3).run(BRIEF)
    out = subprocess.run(["docker", "ps", "-q", "--filter", "name=mao-sbx-"], capture_output=True, text=True).stdout
    assert out.strip() == ""
