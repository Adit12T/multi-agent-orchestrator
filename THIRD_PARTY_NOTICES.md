# Third-party software

multi-agent-orchestrator is licensed under Apache-2.0 (see [LICENSE](LICENSE)). It does not copy or vendor
third-party code. It depends on these packages, which pip installs from PyPI under their own licenses.

## Runtime (always installed)

| Package | License | Project |
|---|---|---|
| fastapi | MIT | https://github.com/fastapi/fastapi |
| starlette (via fastapi) | BSD-3-Clause | https://github.com/Kludex/starlette |
| uvicorn | BSD-3-Clause | https://github.com/encode/uvicorn |
| httpx | BSD-3-Clause | https://github.com/encode/httpx |
| pydantic | MIT | https://github.com/pydantic/pydantic |
| PyYAML | MIT | https://pyyaml.org |

## Optional extras

| Extra | Package | License | Project |
|---|---|---|---|
| `otel` | opentelemetry-api, -sdk, -exporter-otlp-proto-http | Apache-2.0 | https://github.com/open-telemetry/opentelemetry-python |
| `mcp` | mcp (official MCP Python SDK) | MIT | https://github.com/modelcontextprotocol/python-sdk |
| `cards` | cryptography | Apache-2.0 OR BSD-3-Clause | https://github.com/pyca/cryptography |
| `postgres` | psycopg | LGPL-3.0-only | https://psycopg.org |

**psycopg is LGPL-3.0.** This project only imports it as an unmodified, separately installed library, which
the LGPL allows for Apache-2.0 code. If you ship a product that bundles psycopg, keep it replaceable and
include its license and source offer. Install without `.[postgres]` to leave it out; SQLite is the default.

## Development and CI only (not shipped)

| Package | License |
|---|---|
| pytest | MIT |
| pytest-asyncio | Apache-2.0 |
| respx | BSD-3-Clause |
| ruff | MIT |
| pip-audit | Apache-2.0 |

## Container images used by the examples

| Image | Use | License |
|---|---|---|
| python:3.12-slim | base image, sandbox image | PSF License; Debian packages under their own licenses |
| jaegertracing/all-in-one | traces in the Docker demo | Apache-2.0 |
| postgres:17-alpine | CI database | PostgreSQL License |

All versions are those in `pyproject.toml`; Dependabot keeps them current. This list was checked against the
package metadata on 2026-12-14.
