# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Security policy enforced in code, not in prompts.

Agents Rule of Two (Meta, Oct 2025): in one session, hold at most two of
  A  untrusted input        B  private data or sensitive systems        C  external action / state change.
A step's session holds its worker's capabilities, plus A when any upstream step read untrusted content
(the taint flows through the summaries the step receives). All three together means a human must
approve the step first.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

from .config import Capabilities, PolicyConfig, WorkerConfig
from .models import Plan

_SECRET_PATTERNS = [
    re.compile(r"(?i)\b(bearer)\s+[a-z0-9._\-]{16,}"),
    re.compile(r"\bsk-[A-Za-z0-9_\-]{16,}"),
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{10,}"),
    re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----"),
    re.compile(r"(?i)\b(api[_-]?key|password|secret|token)\s*[:=]\s*['\"]?[^\s'\"]{8,}"),
]


def redact(value: Any) -> Any:
    """Replace things that look like credentials before they reach the event log, a prompt or a span."""
    if isinstance(value, str):
        for p in _SECRET_PATTERNS:
            value = p.sub("[REDACTED]", value)
        return value
    if isinstance(value, dict):
        return {k: redact(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(v) for v in value]
    return value


@dataclass
class Decision:
    needs_approval: bool
    reasons: list[str] = field(default_factory=list)
    capabilities: dict[str, bool] = field(default_factory=dict)
    tainted_by: list[str] = field(default_factory=list)


def tainted_steps(plan: Plan, workers: dict[str, WorkerConfig]) -> dict[str, list[str]]:
    """For each step: the upstream steps (itself included) whose worker reads untrusted content."""
    by_id = {t.id: t for t in plan.tasks}
    memo: dict[str, list[str]] = {}

    def walk(tid: str) -> list[str]:
        if tid in memo:
            return memo[tid]
        task = by_id[tid]
        found: list[str] = []
        if workers[task.worker].capabilities.untrusted_input:
            found.append(tid)
        if task.input_from_deps:
            for d in task.deps:
                found.extend(x for x in walk(d) if x not in found)
        memo[tid] = found
        return found

    for t in plan.tasks:
        walk(t.id)
    return memo


def evaluate(step_id: str, plan: Plan, workers: dict[str, WorkerConfig], cfg: PolicyConfig) -> Decision:
    task = next(t for t in plan.tasks if t.id == step_id)
    worker = workers[task.worker]
    taint = [s for s in tainted_steps(plan, workers)[step_id] if s != step_id]
    caps = Capabilities(untrusted_input=worker.capabilities.untrusted_input or bool(taint),
                        private_data=worker.capabilities.private_data,
                        external_action=worker.capabilities.external_action)
    reasons = []
    if worker.require_approval:
        reasons.append(f"worker '{worker.name}' always needs approval")
    if cfg.approve_external_actions and caps.external_action:
        reasons.append(f"worker '{worker.name}' can change state or communicate externally")
    if cfg.rule_of_two and caps.count() == 3:
        why = "untrusted input" + (f" (from steps {', '.join(taint)})" if taint else "")
        reasons.append(f"Rule of Two: {why} + private data + external action in one session")
    return Decision(bool(reasons), reasons, caps.model_dump(), taint)
