from __future__ import annotations

from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from evcharging.db.store import Store
from evcharging.registry.api import create_app
from evcharging.security.audit import AuditLogger
from evcharging.security.crypto import KeyVault, decrypt_json, encrypt_json
from evcharging.security.lockout import LockoutTracker

ENROLL = {"X-API-Key": "alta"}
OP = {"X-API-Key": "operador"}


@pytest.fixture
def client(store: Store, vault: KeyVault, audit: AuditLogger) -> Iterator[TestClient]:
    app = create_app(
        store,
        vault,
        audit,
        ["alta"],
        ["operador"],
        LockoutTracker(max_failures=3, window_s=60, lockout_s=60),
    )
    with TestClient(app) as c:
        yield c


def _register(client: TestClient, cp_id: str = "CP_01") -> str:
    r = client.post(
        "/api/v1/charging-points", headers=ENROLL, json={"cp_id": cp_id, "location": "Alicante"}
    )
    assert r.status_code == 201, r.text
    return str(r.json()["token"])


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def test_register_requires_enrollment_key(client: TestClient) -> None:
    body = {"cp_id": "CP_01", "location": "Alicante"}
    assert client.post("/api/v1/charging-points", json=body).status_code == 401
    assert client.post("/api/v1/charging-points", json=body, headers=OP).status_code == 401
    _register(client)
    assert client.post("/api/v1/charging-points", json=body, headers=ENROLL).status_code == 409


def test_register_validates_input(client: TestClient) -> None:
    r = client.post(
        "/api/v1/charging-points", headers=ENROLL, json={"cp_id": "CP 01; DROP", "location": "x"}
    )
    assert r.status_code == 422


def test_token_stored_only_as_hash_and_key_sealed(client: TestClient, store: Store) -> None:
    token = _register(client)
    rec = store.get_cp("CP_01")
    assert rec is not None
    assert token not in rec.token_hash
    session = client.post("/api/v1/charging-points/CP_01/session", headers=bearer(token)).json()
    assert session["key_version"] == 1 and not session["renewed"]
    assert session["encryption_key"] not in (rec.sealed_key or "")
    cipher = encrypt_json({"a": 1}, session["encryption_key"])
    assert decrypt_json(cipher, session["encryption_key"]) == {"a": 1}


def test_authenticate_rejects_bad_token_and_locks_out(client: TestClient) -> None:
    _register(client)
    for _ in range(3):
        r = client.post("/api/v1/charging-points/CP_01/session", headers=bearer("mal"))
        assert r.status_code == 401
    r = client.post("/api/v1/charging-points/CP_01/session", headers=bearer("mal"))
    assert r.status_code == 429 and "Retry-After" in r.headers


def test_revoked_key_is_renewed_on_authenticate(client: TestClient, store: Store) -> None:
    token = _register(client)
    first = client.post("/api/v1/charging-points/CP_01/session", headers=bearer(token)).json()
    store.revoke_key("CP_01")
    assert store.get_cp("CP_01").registry_status == "revoked"  # type: ignore[union-attr]
    second = client.post("/api/v1/charging-points/CP_01/session", headers=bearer(token)).json()
    assert second["renewed"] and second["key_version"] == 2
    assert second["encryption_key"] != first["encryption_key"]


def test_location_rotation_and_unregister(client: TestClient, store: Store) -> None:
    token = _register(client)
    r = client.put(
        "/api/v1/charging-points/CP_01/location", headers=bearer(token), json={"location": "Elche"}
    )
    assert r.json()["location"] == "Elche"
    new = client.post("/api/v1/charging-points/CP_01/token", headers=bearer(token)).json()["token"]
    assert client.delete("/api/v1/charging-points/CP_01", headers=bearer(token)).status_code == 401
    assert client.delete("/api/v1/charging-points/CP_01", headers=bearer(new)).status_code == 204
    assert store.get_cp("CP_01") is None


def test_operator_endpoints(client: TestClient) -> None:
    _register(client)
    assert client.get("/api/v1/charging-points").status_code == 401
    cps = client.get("/api/v1/charging-points", headers=OP).json()
    assert cps[0]["cp_id"] == "CP_01" and cps[0]["has_key"]
    assert "token" not in cps[0] and "encryption_key" not in cps[0]
    assert client.get("/api/v1/charging-points/CP_01", headers=OP).status_code == 200
    assert client.get("/api/v1/charging-points/X", headers=OP).status_code == 404
    assert client.delete("/api/v1/admin/charging-points/CP_01", headers=OP).status_code == 204
    assert client.delete("/api/v1/admin/charging-points/CP_01", headers=OP).status_code == 404


def test_audit_trail(client: TestClient, store: Store) -> None:
    token = _register(client)
    client.post("/api/v1/charging-points/CP_01/session", headers=bearer("mal"))
    client.post("/api/v1/charging-points/CP_01/session", headers=bearer(token))
    events = [a["event"] for a in store.list_audit()]
    assert {"CP_REGISTERED", "AUTH_FAILED", "AUTH_SUCCESS"} <= set(events)
    assert all(token not in str(a) for a in store.list_audit())


def test_health(client: TestClient) -> None:
    assert client.get("/health").json()["status"] == "ok"
