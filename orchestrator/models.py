# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Typed records that move between the orchestrator stages."""
from __future__ import annotations

from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field, field_validator


class Mode(StrEnum):
    SINGLE = "single"        # one worker does the whole goal (sequential or tightly coupled work)
    PARALLEL = "parallel"    # independent subtasks, fan out
    HYBRID = "hybrid"        # parallel investigation, then dependent steps


class Route(BaseModel):
    mode: Mode = Mode.SINGLE
    difficulty: str = Field("medium", pattern="^(easy|medium|hard)$")
    reason: str = ""


class TaskSpec(BaseModel):
    """One node of the plan DAG: a brief for exactly one worker."""
    id: str = Field(pattern=r"^[a-z0-9][a-z0-9_-]{0,40}$")
    worker: str
    objective: str = Field(min_length=1, max_length=8000)
    deps: list[str] = Field(default_factory=list)
    output_format: str = "A short summary (at most 300 words) with the facts and their sources."
    success_criteria: str = "The output answers the objective with specific facts."
    boundaries: str = "Do only this task. Do not do the work of other tasks."
    input_from_deps: bool = True

    @field_validator("deps")
    @classmethod
    def _unique(cls, v: list[str]) -> list[str]:
        return list(dict.fromkeys(v))


class Plan(BaseModel):
    goal: str
    tasks: list[TaskSpec] = Field(min_length=1, max_length=12)
    success_criteria: str = "The final answer completes the goal."


class StepStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    AWAITING_APPROVAL = "awaiting_approval"
    AWAITING_INPUT = "awaiting_input"    # the worker asked a question (A2A TASK_STATE_INPUT_REQUIRED)
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"
    DENIED = "denied"


class RunStatus(StrEnum):
    RUNNING = "running"
    WAITING_APPROVAL = "waiting_approval"
    WAITING_INPUT = "waiting_input"
    SUCCEEDED = "succeeded"
    PARTIAL = "partial"          # finished, but some steps failed, were skipped or were denied
    FAILED = "failed"
    BUDGET_EXCEEDED = "budget_exceeded"


class WorkerResult(BaseModel):
    """What a worker hands back. Large content goes to the artifact store; only the summary flows on."""
    summary: str
    sources: list[str] = Field(default_factory=list)
    data: dict[str, Any] = Field(default_factory=dict)
    usd: float = 0.0
    tokens: int = 0
    needs_input: str | None = None   # A2A TASK_STATE_INPUT_REQUIRED: the question the worker asks


class Verdict(BaseModel):
    passed: bool
    reason: str = ""
    by: str = "rules"     # rules | llm


class StepRecord(BaseModel):
    run_id: str
    step_id: str
    status: StepStatus
    attempt: int = 0
    worker: str = ""
    result: WorkerResult | None = None
    verdict: Verdict | None = None
    error: str | None = None
    artifact: str | None = None
