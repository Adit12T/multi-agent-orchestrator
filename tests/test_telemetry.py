# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""Spans follow the GenAI conventions: invoke_workflow > plan / invoke_agent > chat, all in one trace."""
import pytest

from conftest import make, task, w

sdk = pytest.importorskip("opentelemetry.sdk.trace")
from opentelemetry import trace  # noqa: E402
from opentelemetry.sdk.trace.export import SimpleSpanProcessor  # noqa: E402
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter  # noqa: E402

EXPORTER = InMemorySpanExporter()
_provider = sdk.TracerProvider()
_provider.add_span_processor(SimpleSpanProcessor(EXPORTER))
trace.set_tracer_provider(_provider)


async def test_one_trace_from_goal_to_model_calls(tmp_path):
    EXPORTER.clear()
    plan = {"goal": "g", "tasks": [task("a", "w1"), task("b", "w1", ["a"])]}
    orch, _ = make(tmp_path, [w("w1")], plan)
    await orch.run("g")
    spans = EXPORTER.get_finished_spans()
    names = [s.name for s in spans]
    root = next(s for s in spans if s.name.startswith("invoke_workflow"))
    assert {s.context.trace_id for s in spans} == {root.context.trace_id}
    assert "plan" in names and names.count("invoke_agent w1") == 2
    assert any(n.startswith("chat ") for n in names)
    agent = next(s for s in spans if s.name == "invoke_agent w1")
    assert agent.attributes["gen_ai.operation.name"] == "invoke_agent"
    assert agent.attributes["gen_ai.agent.name"] == "w1"
    assert agent.parent.span_id == root.context.span_id
