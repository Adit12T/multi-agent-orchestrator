# Security

## Report a problem

Do not open a public issue for a security problem. Use GitHub's private
[security advisory](https://github.com/Adit12T/multi-agent-orchestrator/security/advisories/new) form.

## Threat model

The orchestrator holds model access, worker credentials and the results of private-data workers, and it can
start agents that change things. The main threats, and the control for each:

| Threat | Control | Checked by |
|---|---|---|
| Prompt injection moves from an untrusted worker to an agent with private data and external actions | Agents Rule of Two in code: taint flows down the plan DAG; a step with all three capabilities waits for a human. Untrusted results are wrapped and labelled as data. The plan is fixed before untrusted data is read | `tests/test_policy.py` |
| A model approves its own risky step | Approvals and answers exist only in the dashboard, CLI and REST API; there is no MCP or A2A tool for them | `tests/test_mcp.py` (tool list) |
| A retried or resumed step repeats a side effect | Idempotency key per step; workers with external actions are not retried after a verifier rejection and are not interrupted by steering | `tests/test_durability.py`, `tests/test_engine.py`, `tests/test_security.py` |
| Two hosts run the same run | Lease per run with TTL (time to live) and renewal; a dead process on the same host is detected at once | `tests/test_security.py`, `tests/test_durability.py` |
| Someone with database access rewrites history | Hash-chained events; with `ORCHESTRATOR_AUDIT_KEY` an HMAC chain that cannot be rebuilt without the key | `tests/test_security.py` |
| A fake agent pretends to be a worker | Signed Agent Cards (JWS, ES256 or EdDSA), checked against a pinned key or a pinned JWKS URL; key rotation by `kid` | `tests/test_a2a_stream_cards.py`, `tests/test_security.py` |
| Generated code reads secrets or calls out | Sandbox: Docker with no network, read-only root, user 65534, all capabilities dropped, no host mounts, limits; gVisor or Podman possible | `tests/test_sandbox.py` |
| A CLI agent reads our keys | Command workers get an environment allowlist, no shell, the brief can never start with `-` | `tests/test_integrations.py` |
| A web page drives a local orchestrator (CSRF, DNS rebinding) | Host allowlist, `application/json` required on POST, no CORS; MCP endpoint has DNS-rebinding protection | `tests/test_security.py` |
| Someone approves in another person's name, or approves their own run | `policy.approvers`: a decision needs a personal key (only its SHA-256 is stored), the audit name comes from the key, and the person who started the run or its parent is refused | `tests/test_approvers.py` |
| Unauthenticated network access | Optional bearer key (constant-time compare) on API, A2A and MCP; `mao serve` refuses a non-loopback address without a key | `tests/test_api.py`, `tests/test_security.py` |
| Resource exhaustion | Body limit 1 MB, goal limit 8,000 characters, at most 8 active runs (429), per-run budgets (USD, tokens, time, steps), plan size limit, concurrency limits, circuit breakers | `tests/test_engine.py`, `tests/test_security.py` |
| Secrets in logs, prompts, traces or the repository | Keys only from environment variables; credential patterns redacted from events, prompts and spans; prompt content is not put on spans; `.env` and `config.yaml` are git-ignored; GitHub secret scanning with push protection | `tests/test_durability.py` |
| Vulnerable or hijacked dependencies | Few, mainstream dependencies; `pip-audit` in CI; Dependabot; GitHub Actions pinned to commit SHAs; CodeQL (security-extended) | CI |
| Browser attacks on the dashboard | All text is set with `textContent`; Content-Security-Policy, `X-Frame-Options: DENY`, `nosniff`, no referrer | `tests/test_security.py` |

## Operator checklist

1. Set `ORCHESTRATOR_API_KEY` for anything that is not only on your own machine.
2. List the people who may approve in `policy.approvers`.
3. Set `ORCHESTRATOR_AUDIT_KEY` (32+ random bytes) and keep it outside the database host.
4. Declare honest capabilities for every worker (`untrusted_input`, `private_data`, `external_action`).
5. Put MCP servers behind mcp-guard and give each worker its own token (`headers_env`).
6. Pin keys for remote agents (`card_public_key_file` or `card_jwks_url`).
7. Run the sandbox with rootless Docker, Podman or gVisor (`runtime_args: ["--runtime=runsc"]`). Access to the
   Docker socket equals root on the host.
8. Keep `data/` private (the store creates it with mode 0700 and the SQLite file with 0600).

## Known limits

- Without `policy.approvers`, the `by` field of an approval is what the caller sends (`verified: false` in the event).
- A run that was started with the shared key has no known requester. An approver who starts a run with the shared key can
  still approve it with their own key. Give people their own keys and keep the shared key for services.
- Whoever can write to the database can change the state directly. `ORCHESTRATOR_AUDIT_KEY` makes that visible.
- No rate limit per client beyond the active-run limit; put a reverse proxy in front for public exposure.
- Rule of Two and plan-then-execute stop control-flow hijacking, not every form of argument tampering.
  Keep approvals on irreversible actions.
