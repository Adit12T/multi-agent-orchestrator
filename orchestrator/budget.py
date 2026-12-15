# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Per-run budget: US dollars, tokens, wall-clock time and step count."""
from __future__ import annotations

import threading
import time

from .config import BudgetConfig


class BudgetExceeded(Exception):
    pass


class Budget:
    def __init__(self, cfg: BudgetConfig, max_steps: int, spent_usd: float = 0.0, spent_tokens: int = 0,
                 started: float | None = None):
        self.cfg = cfg
        self.max_steps = max_steps
        self.usd = spent_usd
        self.tokens = spent_tokens
        self.steps = 0
        self.started = started or time.monotonic()
        self._lock = threading.Lock()

    def charge(self, usd: float = 0.0, tokens: int = 0) -> None:
        with self._lock:
            self.usd += max(usd, 0.0)
            self.tokens += max(tokens, 0)

    def count_step(self) -> None:
        with self._lock:
            self.steps += 1
            if self.steps > self.max_steps:
                raise BudgetExceeded(f"step limit {self.max_steps} reached")

    def _ratios(self) -> dict[str, float]:
        c = self.cfg
        return {"usd": self.usd / c.usd if c.usd else 0.0,
                "tokens": self.tokens / c.tokens if c.tokens else 0.0,
                "time": (time.monotonic() - self.started) / c.wall_s,
                "steps": self.steps / self.max_steps}

    def exceeded(self) -> str | None:
        """The name of the first hard limit that is reached, or None."""
        for name, r in self._ratios().items():
            if r >= 1.0:
                return name
        return None

    def soft_exceeded(self) -> str | None:
        """Past the soft ratio, start no new work: synthesize from what is done."""
        for name, r in self._ratios().items():
            if r >= self.cfg.soft_ratio:
                return name
        return None

    def check(self) -> None:
        name = self.exceeded()
        if name:
            raise BudgetExceeded(f"{name} budget used up")

    def snapshot(self) -> dict:
        return {"usd": round(self.usd, 6), "tokens": self.tokens, "steps": self.steps,
                "elapsed_s": round(time.monotonic() - self.started, 2),
                "limits": {"usd": self.cfg.usd, "tokens": self.cfg.tokens, "wall_s": self.cfg.wall_s,
                           "steps": self.max_steps}}
