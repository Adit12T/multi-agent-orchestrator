# ADR 0004: MCP in both directions, a Docker sandbox, and pinned Agent Card keys

Status: accepted (2026-12)

## Context

The orchestrator must reach tools (MCP servers), run generated code, and trust remote agents. Each of these
is a path for an attacker: a changed tool definition, a script that reads secrets or calls out, an agent
that pretends to be another agent.

## Decision

- **MCP tools as workers.** A worker of type `mcp` is one tool on one MCP server. Point its URL at
  mcp-guard, so per-agent allowlists and tool-definition drift checks apply to every call. The brief goes
  into one named argument, or the model fills the arguments from the tool's input schema.
- **The orchestrator as an MCP server.** `/mcp` (Streamable HTTP, same bearer key as the API) and
  `mao mcp` (stdio) offer `run_goal` and `get_run`. There is deliberately no approve or answer tool: a
  model that calls the orchestrator must not approve its own gated steps. People decide in the dashboard,
  the CLI or the REST API. The SDK's DNS-rebinding protection allows localhost; add hosts in
  `ORCHESTRATOR_MCP_ALLOWED_HOSTS`.
- **Sandbox.** A worker of type `sandbox` asks the model for a short script and runs it with
  `docker run --rm --network none --read-only --cap-drop ALL --security-opt no-new-privileges
  --user 65534:65534` plus memory, CPU and process limits and tmpfs work directories. The script goes in
  on stdin; nothing from the host is mounted. `network: true` is possible, and it marks the worker as an
  external action, so every step on it needs approval. On timeout the container is killed by name.
- **Signed Agent Cards.** With `card_public_key_file`, an A2A worker is used only after its Agent Card
  carries a valid JWS signature (ES256 or EdDSA) over the canonical card. The key is pinned in our config,
  never taken from a URL inside the card. Our own card is signed when `ORCHESTRATOR_CARD_KEY_FILE` is set.

## Consequences

- MCP, Postgres and card signing are optional extras (`.[mcp]`, `.[postgres]`, `.[cards]`); the core stays
  small.
- The canonical form is sorted keys without spaces. It equals RFC 8785 for cards without floating-point
  numbers, which Agent Cards do not use.
