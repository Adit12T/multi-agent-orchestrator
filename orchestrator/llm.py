# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Model calls. The orchestrator speaks the OpenAI chat-completions API over plain HTTP.

Point ``llm.base_url`` at llm-gateway-otel: the gateway then does provider fallback, daily budgets and
GenAI telemetry, and returns the call's cost in ``x-gateway-cost-usd``. Any OpenAI-compatible server
(Ollama's ``/v1``, vLLM, LM Studio) also works; then cost is 0 and only tokens are counted.
"""
from __future__ import annotations

import json
import os
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, TypeVar

import httpx
from pydantic import BaseModel, ValidationError

from . import telemetry
from .config import LLMConfig
from .policy import redact
from .resilience import retry

M = TypeVar("M", bound=BaseModel)


@dataclass
class LLMResponse:
    text: str
    model: str
    usd: float = 0.0
    tokens: int = 0


class LLMError(Exception):
    pass


def extract_json(text: str) -> Any:
    """Parse JSON from a model answer, also when the model wrapped it in a code fence or prose."""
    text = text.strip()
    fence = re.search(r"```(?:json)?\s*([\s\S]*?)```", text)
    if fence:
        text = fence.group(1).strip()
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        start = min((i for i in (text.find("{"), text.find("[")) if i >= 0), default=-1)
        if start < 0:
            raise
        end = max(text.rfind("}"), text.rfind("]"))
        return json.loads(text[start:end + 1])


class LLM:
    """Base class: subclasses implement ``_complete``. ``json`` adds schema output and one repair try."""

    def __init__(self, cfg: LLMConfig):
        self.cfg = cfg
        self.calls = 0

    async def _complete(self, model: str, messages: list[dict], schema: dict | None,
                        headers: dict[str, str]) -> LLMResponse:
        raise NotImplementedError

    async def chat(self, role: str, messages: list[dict], schema: dict | None = None,
                   run_id: str | None = None, model: str | None = None) -> LLMResponse:
        model = model or self.cfg.model_for(role)
        headers = {"x-orchestrator-role": role}
        if run_id:
            headers["x-run-id"] = run_id
        self.calls += 1
        with telemetry.span(f"chat {model}", kind="client", attributes={
                "gen_ai.operation.name": "chat", "gen_ai.request.model": model, "orchestrator.role": role}) as sp:
            telemetry.inject(headers)
            resp = await self._complete(model, [{**m, "content": redact(m["content"])} for m in messages],
                                        schema, headers)
            telemetry.set_attrs(sp, {"gen_ai.response.model": resp.model, "orchestrator.cost_usd": resp.usd,
                                     "orchestrator.tokens": resp.tokens})
        return resp

    async def json(self, role: str, system: str, user: str, model_cls: type[M], run_id: str | None = None,
                   model: str | None = None) -> tuple[M, LLMResponse]:
        schema = model_cls.model_json_schema()
        messages = [{"role": "system", "content": system}, {"role": "user", "content": user}]
        total_usd, total_tokens = 0.0, 0
        for attempt in range(2):
            resp = await self.chat(role, messages, schema=schema, run_id=run_id, model=model)
            total_usd += resp.usd
            total_tokens += resp.tokens
            try:
                parsed = model_cls.model_validate(extract_json(resp.text))
                return parsed, LLMResponse(resp.text, resp.model, total_usd, total_tokens)
            except (ValueError, ValidationError) as exc:
                if attempt == 1:
                    raise LLMError(f"{role}: no valid {model_cls.__name__} after repair: {exc}") from exc
                messages += [{"role": "assistant", "content": resp.text[:4000]},
                             {"role": "user", "content": f"That was not valid JSON for the schema: {str(exc)[:500]}. "
                                                         "Answer again with only the JSON object."}]
        raise AssertionError("unreachable")

    async def aclose(self) -> None:
        return None


class GatewayLLM(LLM):
    def __init__(self, cfg: LLMConfig, client: httpx.AsyncClient | None = None):
        super().__init__(cfg)
        self.client = client or httpx.AsyncClient(timeout=cfg.timeout_s)

    async def _complete(self, model, messages, schema, headers) -> LLMResponse:
        body: dict[str, Any] = {"model": model, "messages": messages, "temperature": 0}
        if schema is not None and self.cfg.structured_output:
            body["response_format"] = {"type": "json_schema",
                                       "json_schema": {"name": "output", "schema": schema}}
        key = os.environ.get(self.cfg.api_key_env, "")
        if key:
            headers = {**headers, "authorization": f"Bearer {key}"}
        url = self.cfg.base_url.rstrip("/") + "/chat/completions"

        async def call() -> httpx.Response:
            r = await self.client.post(url, json=body, headers=headers)
            r.raise_for_status()
            return r

        r = await retry(call, attempts=2)
        data = r.json()
        try:
            text = data["choices"][0]["message"].get("content") or ""
        except (KeyError, IndexError, TypeError) as exc:
            raise LLMError(f"unexpected response from {url}: {str(data)[:300]}") from exc
        usage = data.get("usage") or {}
        tokens = int(usage.get("total_tokens") or (usage.get("prompt_tokens", 0) + usage.get("completion_tokens", 0)))
        try:
            usd = float(r.headers.get("x-gateway-cost-usd", 0) or 0)
        except ValueError:
            usd = 0.0
        return LLMResponse(text, data.get("model", model), usd, tokens)

    async def aclose(self) -> None:
        await self.client.aclose()


Handler = Callable[[str, list[dict], dict | None], str | dict | BaseModel]


class MockLLM(LLM):
    """A scripted model for tests and the offline demo. ``handler(role, messages, schema)`` gives the answer."""

    def __init__(self, cfg: LLMConfig, handler: Handler, usd_per_call: float = 0.0, tokens_per_call: int = 100):
        super().__init__(cfg)
        self.handler = handler
        self.usd_per_call, self.tokens_per_call = usd_per_call, tokens_per_call
        self.log: list[tuple[str, list[dict]]] = []

    async def _complete(self, model, messages, schema, headers) -> LLMResponse:
        role = headers.get("x-orchestrator-role", "worker")
        self.log.append((role, messages))
        out = self.handler(role, messages, schema)
        if isinstance(out, BaseModel):
            out = out.model_dump_json()
        elif isinstance(out, dict):
            out = json.dumps(out)
        return LLMResponse(str(out), model, self.usd_per_call, self.tokens_per_call)


def build_llm(cfg: LLMConfig, handler: Handler | None = None) -> LLM:
    if cfg.provider == "mock":
        if handler is None:
            from .demo import demo_brain
            handler = demo_brain
        return MockLLM(cfg, handler)
    return GatewayLLM(cfg)
