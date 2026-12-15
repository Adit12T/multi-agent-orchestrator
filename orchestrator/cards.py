"""Signed A2A Agent Cards (A2A v1.0, section 8.4): JWS over the JCS-canonical card without ``signatures``.

* ``sign_card``    adds a signature with our private key (PEM in ORCHESTRATOR_CARD_KEY_FILE), alg ES256 or EdDSA
* ``verify_card``  checks a worker's card against a public key the operator pinned in the config

The key is pinned, not fetched from a ``jku`` URL in the card: a URL inside the card would let whoever
controls the card choose the key. Needs ``cryptography`` (pip install .[cards]).

Canonical form: keys sorted, no spaces, UTF-8 (RFC 8785 for cards with string, integer, boolean and null
values; cards do not use floating-point numbers).
"""
from __future__ import annotations

import base64
import json
from typing import Any


class CardError(Exception):
    pass


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def canonical(card: dict[str, Any]) -> bytes:
    body = {k: v for k, v in card.items() if k != "signatures"}
    return json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False).encode("utf-8")


def _load_private(pem: bytes):
    from cryptography.hazmat.primitives.serialization import load_pem_private_key
    return load_pem_private_key(pem, password=None)


def _load_public(pem: bytes):
    from cryptography.hazmat.primitives.serialization import load_pem_public_key
    return load_pem_public_key(pem)


def sign_card(card: dict[str, Any], private_pem: bytes, kid: str = "card-key-1") -> dict[str, Any]:
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import ec, ed25519
    from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature

    key = _load_private(private_pem)
    if isinstance(key, ed25519.Ed25519PrivateKey):
        alg = "EdDSA"
    elif isinstance(key, ec.EllipticCurvePrivateKey) and key.curve.name == "secp256r1":
        alg = "ES256"
    else:
        raise CardError("card key must be Ed25519 or EC P-256")
    protected = _b64(json.dumps({"alg": alg, "typ": "JOSE", "kid": kid}, separators=(",", ":")).encode())
    signing_input = f"{protected}.{_b64(canonical(card))}".encode()
    if alg == "EdDSA":
        sig = key.sign(signing_input)
    else:
        r, s = decode_dss_signature(key.sign(signing_input, ec.ECDSA(hashes.SHA256())))
        sig = r.to_bytes(32, "big") + s.to_bytes(32, "big")
    return {**card, "signatures": [{"protected": protected, "signature": _b64(sig)}]}


def verify_card(card: dict[str, Any], public_pem: bytes) -> str:
    """Return the key id of a valid signature; raise CardError when no signature verifies."""
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import ec, ed25519
    from cryptography.hazmat.primitives.asymmetric.utils import encode_dss_signature

    key = _load_public(public_pem)
    sigs = card.get("signatures") or []
    if not sigs:
        raise CardError("the agent card is not signed")
    payload = _b64(canonical(card))
    for entry in sigs:
        try:
            header = json.loads(_unb64(entry["protected"]))
            sig = _unb64(entry["signature"])
            signing_input = f"{entry['protected']}.{payload}".encode()
            if header.get("alg") == "EdDSA" and isinstance(key, ed25519.Ed25519PublicKey):
                key.verify(sig, signing_input)
            elif header.get("alg") == "ES256" and isinstance(key, ec.EllipticCurvePublicKey) and len(sig) == 64:
                der = encode_dss_signature(int.from_bytes(sig[:32], "big"), int.from_bytes(sig[32:], "big"))
                key.verify(der, signing_input, ec.ECDSA(hashes.SHA256()))
            else:
                continue
            return str(header.get("kid", ""))
        except (InvalidSignature, KeyError, ValueError, TypeError):
            continue
    raise CardError("no signature on the agent card matches the pinned key")
