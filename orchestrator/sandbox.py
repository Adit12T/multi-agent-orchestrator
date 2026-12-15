# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Sandboxed code execution: a model writes a short script, Docker runs it in a locked-down container.

Container settings: no network (unless the worker sets ``network: true``, which also marks it as an
external action, so its steps need approval), read-only root file system, small tmpfs work dirs,
memory / CPU / process limits, all Linux capabilities dropped, no privilege escalation, user nobody.
The script goes in on stdin; nothing from the host is mounted.
"""
from __future__ import annotations

import asyncio
import contextlib
import shutil
import uuid

from pydantic import BaseModel, Field

from .config import WorkerConfig
from .llm import LLM
from .models import WorkerResult
from .resilience import WorkerError
from .workers import Brief, Worker

CODE_SYSTEM = """You write one short {language_hint} program that does the task and prints the result.
It runs in an empty container with no network and no files from the user. Standard library only.
Answer with JSON only: {{"language": "python" | "sh", "code": "..."}}"""

INTERPRETERS = {"python": ["python", "-"], "sh": ["sh", "-s"]}


class Script(BaseModel):
    language: str = Field(pattern="^(python|sh)$")
    code: str = Field(min_length=1, max_length=20000)


def docker_argv(cfg: WorkerConfig, name: str, language: str, runtime: str | None = None) -> list[str]:
    argv = [runtime or cfg.runtime, "run", *cfg.runtime_args, "--rm", "-i", "--name", name,
            "--read-only", "--tmpfs", "/work:rw,size=64m,exec",
            "--tmpfs", "/tmp:rw,size=64m",  # noqa: S108 - a tmpfs inside the container, not a host path
            "--memory", cfg.memory, "--memory-swap", cfg.memory, "--cpus", cfg.cpus, "--pids-limit", "128",
            "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--user", "65534:65534",
            "-w", "/work", "-e", "HOME=/work", "-e", "PYTHONDONTWRITEBYTECODE=1"]
    if not cfg.network:
        argv += ["--network", "none"]
    return argv + [cfg.image, *INTERPRETERS[language]]


class SandboxWorker(Worker):
    def __init__(self, cfg: WorkerConfig, llm: LLM, runtime: str | None = None):
        super().__init__(cfg)
        self.llm, self.runtime = llm, runtime or cfg.runtime

    async def run(self, brief: Brief) -> WorkerResult:
        if not shutil.which(self.runtime):
            raise WorkerError(f"{self.cfg.name}: '{self.runtime}' not found; the sandbox needs Docker")
        script, resp = await self.llm.json(
            "worker", CODE_SYSTEM.format(language_hint="Python or POSIX sh"), brief.render(), Script,
            run_id=brief.run_id, model=self.llm.cfg.model_for(brief.model_role))
        name = f"mao-sbx-{uuid.uuid4().hex[:12]}"
        proc = await asyncio.create_subprocess_exec(
            *docker_argv(self.cfg, name, script.language, self.runtime), stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        try:
            out, err = await asyncio.wait_for(proc.communicate(script.code.encode()), timeout=self.cfg.timeout_s)
        except TimeoutError:
            kill = await asyncio.create_subprocess_exec(self.runtime, "kill", name,
                                                        stdout=asyncio.subprocess.DEVNULL,
                                                        stderr=asyncio.subprocess.DEVNULL)
            await kill.wait()
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()
            raise WorkerError(f"{self.cfg.name}: script ran longer than {self.cfg.timeout_s}s; container killed")
        stdout = out.decode(errors="replace")[-8000:]
        stderr = err.decode(errors="replace")[-2000:]
        summary = f"exit code {proc.returncode}\n--- stdout ---\n{stdout.strip()}"
        if stderr.strip():
            summary += f"\n--- stderr ---\n{stderr.strip()}"
        return WorkerResult(summary=summary, usd=resp.usd, tokens=resp.tokens,
                            data={"exit_code": proc.returncode, "language": script.language, "code": script.code})
