# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Configuration: one YAML file, with ${VAR} and ${VAR:-default} taken from the environment.

Secrets (API keys) are never in the file. The file names the environment variable that holds them.
"""
from __future__ import annotations

import hashlib
import hmac
import os
import re
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field, model_validator

_ENV = re.compile(r"\$\{([A-Z0-9_]+)(?::-([^}]*))?\}")


def _expand(value: Any) -> Any:
    if isinstance(value, str):
        return _ENV.sub(lambda m: os.environ.get(m.group(1), m.group(2) or ""), value)
    if isinstance(value, list):
        return [_expand(v) for v in value]
    if isinstance(value, dict):
        return {k: _expand(v) for k, v in value.items()}
    return value


class Capabilities(BaseModel):
    """The three properties of the Agents Rule of Two. A session may hold at most two."""
    untrusted_input: bool = False   # A: reads web pages, e-mail, uploads or other content an attacker can write
    private_data: bool = False      # B: can read sensitive systems or private data
    external_action: bool = False   # C: can change state or communicate externally

    def count(self) -> int:
        return int(self.untrusted_input) + int(self.private_data) + int(self.external_action)


class WorkerConfig(BaseModel):
    name: str = Field(pattern=r"^[a-z0-9][a-z0-9_-]{0,40}$")
    type: str = Field(pattern="^(a2a|local_rag|command|llm|sandbox|mcp|demo)$")
    description: str
    url: str | None = None
    command: list[str] | None = None
    workdir: str | None = None
    output_marker: str | None = None   # command workers: keep only stdout after the last line with this text
    env_passthrough: list[str] = Field(default_factory=list)   # command workers: extra env vars they may see
    skill: str | None = None
    capabilities: Capabilities = Field(default_factory=Capabilities)
    timeout_s: float = 300
    max_parallel: int = Field(1, ge=1, le=32)
    require_approval: bool = False
    cache_ttl_s: float = Field(0, ge=0)     # > 0: reuse results of the same brief (read-only workers only)
    headers_env: dict[str, str] = Field(default_factory=dict)   # header name -> env var with its value
    # a2a workers
    stream: bool = False                      # use SendStreamingMessage (SSE) and report progress live
    card_public_key_file: str | None = None   # pin a key: the worker's Agent Card must carry a valid signature
    card_jwks_url: str | None = None          # or pin a key-set URL (supports key rotation by kid)
    # sandbox workers: a model writes a script; Docker runs it with no network, read-only root, limits
    image: str = "python:3.12-slim"
    network: bool = False
    memory: str = "512m"
    cpus: str = "1"
    runtime: str = Field("docker", pattern="^(docker|podman)$")
    runtime_args: list[str] = Field(default_factory=list)   # for example ["--runtime=runsc"] for gVisor
    # mcp workers: one tool on an MCP server (for example behind mcp-guard)
    tool: str | None = None
    argument: str | None = None          # put the brief in this argument; empty = a model fills all arguments
    fixed_args: dict = Field(default_factory=dict)

    @model_validator(mode="after")
    def _needs_target(self) -> WorkerConfig:
        if self.type in ("a2a", "local_rag") and not self.url:
            raise ValueError(f"worker {self.name}: type {self.type} needs url")
        if self.type == "command" and not self.command:
            raise ValueError(f"worker {self.name}: type command needs command")
        if self.type == "mcp" and not (self.url and self.tool):
            raise ValueError(f"worker {self.name}: type mcp needs url and tool")
        if self.type == "sandbox" and self.network:
            self.capabilities.external_action = True    # network access can send data out: gate it
        return self


class LLMConfig(BaseModel):
    provider: str = Field("openai", pattern="^(openai|mock)$")   # openai = any OpenAI-compatible server
    base_url: str = "http://127.0.0.1:8100/v1"                   # llm-gateway-otel by default
    api_key_env: str = "GATEWAY_API_KEY"
    timeout_s: float = 300
    structured_output: bool = True       # send response_format json_schema
    aliases: dict[str, str] = Field(default_factory=lambda: {
        "router": "fast", "planner": "strong", "worker": "fast", "verifier": "strong",
        "synthesizer": "strong", "escalate": "strong"})

    def model_for(self, role: str) -> str:
        return self.aliases.get(role) or self.aliases.get("worker") or "fast"


class Limits(BaseModel):
    max_parallel: int = Field(2, ge=1, le=64)
    step_timeout_s: float = 600
    retries: int = Field(2, ge=0, le=10)
    verifier_retries: int = Field(1, ge=0, le=5)
    max_steps: int = Field(40, ge=1)
    max_repeats: int = Field(2, ge=1)        # same worker + same brief more than this: stop it
    summary_chars: int = Field(6000, ge=500)  # what a worker may pass on; the rest goes to the artifact
    breaker_failures: int = Field(3, ge=1)
    breaker_reset_s: float = 60
    lease_ttl_s: float = Field(60, ge=1)    # a crashed host's runs can be resumed elsewhere after this
    max_active_runs: int = Field(8, ge=1)   # the API answers 429 above this


class BudgetConfig(BaseModel):
    usd: float = Field(1.0, ge=0)
    tokens: int = Field(300_000, ge=0)
    wall_s: float = Field(1800, ge=1)
    soft_ratio: float = Field(0.8, gt=0, le=1)   # past this share: stop new work, synthesize


class Approver(BaseModel):
    """A person who may decide gated steps.

    The key itself is never stored: ``mao approver-key`` makes a random key and prints its hash.
    """
    name: str = Field(min_length=1, max_length=100)
    key_sha256: str = Field(pattern="^[0-9a-f]{64}$")


class PolicyConfig(BaseModel):
    rule_of_two: bool = True
    approve_external_actions: bool = True   # any step on a worker with external_action needs approval
    approvers: list[Approver] = Field(default_factory=list)   # empty: any caller of the API can decide

    @model_validator(mode="after")
    def _distinct_approvers(self) -> PolicyConfig:
        for field in ("name", "key_sha256"):
            values = [getattr(a, field) for a in self.approvers]
            if len(set(values)) != len(values):
                raise ValueError(f"two approvers have the same {field}; a decision must point to one person")
        return self

    def approver_for_key(self, key: str) -> str | None:
        digest, found = hashlib.sha256(key.encode()).hexdigest(), None
        for a in self.approvers:                      # no early exit: the time must not depend on the position
            if hmac.compare_digest(a.key_sha256, digest):
                found = a.name
        return found
    verify_with_llm: bool = True


class StoreConfig(BaseModel):
    path: str = "data/orchestrator.db"
    artifacts: str = "data/artifacts"


class TelemetryConfig(BaseModel):
    enabled: bool = False
    service_name: str = "multi-agent-orchestrator"
    capture_content: bool = False


class Settings(BaseModel):
    llm: LLMConfig = LLMConfig()
    limits: Limits = Limits()
    budget: BudgetConfig = BudgetConfig()
    policy: PolicyConfig = PolicyConfig()
    store: StoreConfig = StoreConfig()
    telemetry: TelemetryConfig = TelemetryConfig()
    workers: list[WorkerConfig] = Field(min_length=1)

    @model_validator(mode="after")
    def _unique_workers(self) -> Settings:
        names = [w.name for w in self.workers]
        dup = {n for n in names if names.count(n) > 1}
        if dup:
            raise ValueError(f"duplicate worker names: {sorted(dup)}")
        return self

    def worker(self, name: str) -> WorkerConfig:
        for w in self.workers:
            if w.name == name:
                return w
        raise KeyError(name)


def load_settings(path: str | Path) -> Settings:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    return Settings.model_validate(_expand(raw))
