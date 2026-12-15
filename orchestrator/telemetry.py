# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Aditya Tripathi
"""OpenTelemetry spans named after the GenAI semantic conventions (Development status).

invoke_workflow <run>  ->  plan  ->  invoke_agent <worker>  ->  chat <model>
W3C ``traceparent`` goes into every A2A and gateway call, so Jaeger shows one trace from goal to tokens.
All names live in this file; when the conventions change, only this file changes.
Without the opentelemetry packages, or with telemetry disabled, every function here does nothing.
"""
from __future__ import annotations

import contextlib
import logging
from collections.abc import Iterator
from typing import Any

log = logging.getLogger(__name__)

try:
    from opentelemetry import propagate, trace
    from opentelemetry.trace import SpanKind, Status, StatusCode
    _HAVE_OTEL = True
except ImportError:  # pragma: no cover - optional dependency
    _HAVE_OTEL = False

_KINDS = {"client": "CLIENT", "internal": "INTERNAL", "server": "SERVER"}


def setup(enabled: bool, service_name: str) -> bool:
    """Install the SDK and an OTLP exporter (endpoint from OTEL_EXPORTER_OTLP_ENDPOINT). True when active."""
    if not (enabled and _HAVE_OTEL):
        return False
    try:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
    except ImportError:
        log.warning("telemetry enabled but opentelemetry-sdk / exporter not installed: pip install .[otel]")
        return False
    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)
    return True


@contextlib.contextmanager
def span(name: str, kind: str = "internal", attributes: dict[str, Any] | None = None) -> Iterator[Any]:
    if not _HAVE_OTEL:
        yield None
        return
    tracer = trace.get_tracer("multi-agent-orchestrator")
    with tracer.start_as_current_span(name, kind=getattr(SpanKind, _KINDS.get(kind, "INTERNAL")),
                                      attributes={k: v for k, v in (attributes or {}).items() if v is not None},
                                      record_exception=True) as sp:
        try:
            yield sp
        except Exception as exc:
            sp.set_status(Status(StatusCode.ERROR, str(exc)[:200]))
            sp.set_attribute("error.type", type(exc).__name__)
            raise


def set_attrs(sp: Any, attributes: dict[str, Any]) -> None:
    if sp is not None:
        for k, v in attributes.items():
            if v is not None:
                sp.set_attribute(k, v)


def inject(headers: dict[str, str]) -> None:
    """Add traceparent (and tracestate) of the current span to outgoing HTTP headers."""
    if _HAVE_OTEL:
        propagate.inject(headers)
