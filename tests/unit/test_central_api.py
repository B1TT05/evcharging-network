from __future__ import annotations

from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from evcharging.central.api import create_app
from evcharging.central.core import Central
from evcharging.central.events import EventHub
from evcharging.common.bus import InMemoryBus
from evcharging.db.store import Store
from evcharging.security.audit import AuditLogger
from evcharging.security.crypto import KeyVault, generate_key, hash_token

OP = {"X-API-Key": "operador-secreto"}
WX = {"X-API-Key": "clima-secreto"}


@pytest.fixture
def hub() -> EventHub:
    return EventHub()


@pytest.fixture
def central(store: Store, vault: KeyVault, audit: AuditLogger, hub: EventHub) -> Central:
    store.create_cp("CP_01", "Alicante", hash_token("t"), vault.seal(generate_key()))
    c = Central(store, vault, InMemoryBus(), audit, events=hub.publish)
    c.load()
    return c


@pytest.fixture
def client(central: Central, hub: EventHub) -> Iterator[TestClient]:
    app = create_app(
        central,
        hub,
        ["operador-secreto"],
        "clima-secreto",
        health=lambda: {"database": True, "kafka": True},
    )
    with TestClient(app) as c:
        yield c


def test_health_and_security_headers(client: TestClient) -> None:
    r = client.get("/health")
    assert r.json()["status"] == "ok"
    assert r.headers["x-content-type-options"] == "nosniff"
    assert "default-src 'self'" in r.headers["content-security-policy"]


def test_public_read_endpoints(client: TestClient) -> None:
    overview = client.get("/api/v1/overview").json()
    assert overview["counts"]["DISCONNECTED"] == 1
    assert overview["kpis"] == {"sessions": 0, "energy_kwh": 0.0, "revenue_eur": 0.0}
    assert client.get("/api/v1/charging-points").json()[0]["cp_id"] == "CP_01"
    assert client.get("/api/v1/charging-points/CP_01").json()["location"] == "Alicante"
    assert client.get("/api/v1/charging-points/NOPE").status_code == 404
    assert client.get("/api/v1/sessions").json() == []
    assert client.get("/api/v1/drivers").json() == []


def test_panel_is_served(client: TestClient) -> None:
    r = client.get("/")
    assert r.status_code == 200 and "EVCharging" in r.text
    assert client.get("/app.js").status_code == 200


def test_operator_actions_require_key(client: TestClient, central: Central) -> None:
    assert client.post("/api/v1/charging-points/CP_01/stop").status_code == 401
    assert (
        client.post("/api/v1/charging-points/CP_01/stop", headers={"X-API-Key": "mala"}).status_code
        == 401
    )
    assert client.get("/api/v1/audit").status_code == 401
    assert client.post("/api/v1/charging-points/CP_01/stop", headers=OP).json()["ok"]
    assert central.cps["CP_01"].stop_reasons
    assert client.post("/api/v1/charging-points/CP_01/resume", headers=OP).json()["ok"]
    assert client.post("/api/v1/charging-points/stop-all", headers=OP).status_code == 200
    assert client.post("/api/v1/charging-points/resume-all", headers=OP).status_code == 200
    assert client.post("/api/v1/charging-points/CP_01/revoke-key", headers=OP).json()["ok"]
    assert client.post("/api/v1/charging-points/NOPE/stop", headers=OP).status_code == 404
    audit = client.get("/api/v1/audit", headers=OP).json()
    assert {"API_UNAUTHORIZED", "KEY_REVOKED", "CP_STOPPED"} <= {a["event"] for a in audit}


def test_repeated_bad_keys_are_throttled(client: TestClient) -> None:
    for _ in range(10):
        client.post("/api/v1/auth/check", headers={"X-API-Key": "x"})
    assert client.post("/api/v1/auth/check", headers=OP).status_code == 429


def test_weather_endpoints(client: TestClient, central: Central) -> None:
    assert client.get("/api/v1/weather/locations", headers=OP).status_code == 401
    assert client.get("/api/v1/weather/locations", headers=WX).json() == [
        {"cp_id": "CP_01", "location": "Alicante"}
    ]
    r = client.post(
        "/api/v1/weather/readings",
        headers=WX,
        json=[{"cp_id": "CP_01", "city": "Alicante", "temperature_c": -4, "alert": True}],
    )
    assert r.json()["message"] == "1 lecturas aplicadas"
    assert central.cps["CP_01"].weather_alert
    bad = client.post(
        "/api/v1/weather/readings",
        headers=WX,
        json=[{"cp_id": "CP 01;", "city": "x", "temperature_c": 500, "alert": True}],
    )
    assert bad.status_code == 422
    client.post("/api/v1/weather/status", headers=WX, json={"ok": False, "message": "caído"})
    assert central.weather["ok"] is False


def test_metrics(client: TestClient) -> None:
    body = client.get("/metrics").text
    assert 'evc_charging_points{status="DISCONNECTED"} 1.0' in body


def test_websocket_receives_events(client: TestClient, central: Central) -> None:
    with client.websocket_connect("/ws") as ws:
        assert ws.receive_json()["kind"] == "hello"
        client.post("/api/v1/charging-points/CP_01/stop", headers=OP)
        kinds = {ws.receive_json()["kind"] for _ in range(2)}
        assert {"cp", "log"} & kinds
