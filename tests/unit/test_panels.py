"""Paneles web del punto de recarga y del conductor."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from evcharging.common import topics
from evcharging.common.bus import InMemoryBus
from evcharging.common.protocol import Message
from evcharging.cp.engine import Engine, SessionJournal
from evcharging.cp.web import create_app as cp_app
from evcharging.driver.client import DriverClient
from evcharging.driver.web import create_app as driver_app
from evcharging.security.crypto import generate_key


def make_engine(tmp_path: Path) -> Engine:
    engine = Engine("CP_01", InMemoryBus(), SessionJournal(tmp_path, "CP_01"), 22.0, 60.0)
    engine.send_to_monitor = lambda _m: True
    return engine


# ------------------------------------------------------------------ CP
def test_cp_panel_serves_page_and_assets(tmp_path: Path) -> None:
    with TestClient(cp_app(make_engine(tmp_path))) as client:
        page = client.get("/")
        assert page.status_code == 200
        assert "Punto de recarga" in page.text
        assert client.get("/app.js").status_code == 200
        css = client.get("/assets/styles.css")
        assert css.status_code == 200
        assert "text/css" in css.headers["content-type"]
        assert "content-security-policy" in page.headers


def test_cp_panel_state_and_actions(tmp_path: Path) -> None:
    engine = make_engine(tmp_path)
    key = generate_key()
    with TestClient(cp_app(engine, monitor_info=lambda: {"connected": True})) as client:
        state = client.get("/api/state").json()
        assert state["status"] == "OK"
        assert state["monitor"] == {"connected": True}
        assert state["has_key"] is False

        engine.handle(Message.of("KEY", key, 2))
        engine.handle(Message.of("START", "D001", "s-1", 0.45))
        state = client.get("/api/state").json()
        assert state["status"] == "RESERVED"
        assert state["key_ok"] is True
        assert state["key_version"] == 2
        assert state["session"]["driver_id"] == "D001"

        r = client.post("/api/actions/plug").json()
        assert r["ok"] is True
        assert r["state"]["status"] == "CHARGING"

        r = client.post("/api/actions/corrupt-key").json()
        assert r["state"]["key_ok"] is False
        r = client.post("/api/actions/restore-key").json()
        assert r["state"]["key_ok"] is True

        r = client.post("/api/actions/unplug").json()
        assert r["state"]["status"] == "OK"  # ticket enviado y sesión cerrada

        r = client.post("/api/actions/fault").json()
        assert r["state"]["status"] == "KO"
        r = client.post("/api/actions/repair").json()
        assert r["state"]["faulted"] is False


def test_cp_panel_rejects_invalid_actions(tmp_path: Path) -> None:
    with TestClient(cp_app(make_engine(tmp_path))) as client:
        assert client.post("/api/actions/explode").status_code == 404
        r = client.post("/api/actions/plug").json()
        assert r["ok"] is False
        assert "reserva" in r["message"]


def test_cp_panel_pushes_state_and_notices(tmp_path: Path) -> None:
    engine = make_engine(tmp_path)
    with TestClient(cp_app(engine)) as client, client.websocket_connect("/ws") as ws:
        assert ws.receive_json()["kind"] == "hello"
        kinds: set[str] = set()
        client.post("/api/actions/fault")
        while not {"state", "notice"} <= kinds:
            kinds.add(ws.receive_json()["kind"])


# ------------------------------------------------------------------ conductor
NETWORK = {
    "type": "network",
    "cps": [
        {
            "cp_id": "CP_01",
            "location": "Alicante",
            "status": "AVAILABLE",
            "available": True,
            "price_per_kwh": 0.45,
            "temperature_c": 18.5,
            "weather_alert": False,
        },
        {
            "cp_id": "CP_02",
            "location": "Madrid",
            "status": "CHARGING",
            "available": False,
            "price_per_kwh": 0.5,
            "temperature_c": 9.0,
            "weather_alert": False,
        },
    ],
}


def make_driver() -> tuple[DriverClient, InMemoryBus]:
    bus = InMemoryBus()
    client = DriverClient("D001", bus, central_timeout_s=10.0)  # type: ignore[arg-type]
    client._on_status(topics.CP_STATUS, None, NETWORK)
    return client, bus


def central_replies(client: DriverClient, bus: InMemoryBus, events: list[dict[str, Any]]) -> None:
    """Responde a la primera petición publicada como lo haría la Central."""

    def handler(_t: str, _k: str | None, request: dict[str, Any]) -> None:
        for event in events:
            client._on_message("", None, {**event, "cp_id": request["cp_id"], "ts": time.time()})

    bus.subscribe(topics.DRIVER_REQUESTS, handler)


def test_driver_panel_state_and_page() -> None:
    client, _bus = make_driver()
    with TestClient(driver_app(client)) as http:
        assert "Mis tickets" in http.get("/").text
        assert http.get("/assets/favicon.svg").status_code == 200
        state = http.get("/api/state").json()
        assert state["driver_id"] == "D001"
        assert state["central_alive"] is True
        assert [cp["cp_id"] for cp in state["network"]] == ["CP_01", "CP_02"]
        assert state["active"] is None


def test_driver_panel_request_until_ticket() -> None:
    client, bus = make_driver()
    central_replies(
        client,
        bus,
        [
            {"type": "authorized", "session_id": "s-1", "price_per_kwh": 0.45},
            {
                "type": "ticket",
                "session_id": "s-1",
                "status": "COMPLETED",
                "energy_kwh": 3.2,
                "amount_eur": 1.44,
                "price_per_kwh": 0.45,
                "ended_at": "2026-12-17T10:00:00+00:00",
            },
        ],
    )
    with (
        TestClient(driver_app(client, response_timeout_s=5)) as http,
        http.websocket_connect("/ws") as ws,
    ):
        ws.receive_json()
        assert http.post("/api/requests", json={"cp_id": "CP_01"}).status_code == 202
        seen: list[str] = []
        while "ticket" not in seen:
            msg = ws.receive_json()
            if msg["kind"] == "event":
                seen.append(msg["data"]["type"])
        assert seen == ["authorized", "ticket"]
        deadline = time.monotonic() + 5
        while http.get("/api/state").json()["active"] is not None:
            assert time.monotonic() < deadline
            time.sleep(0.05)
        assert http.get("/api/state").json()["tickets"][0]["amount_eur"] == 1.44
    assert bus.values(topics.DRIVER_REQUESTS)[0]["cp_id"] == "CP_01"


def test_driver_panel_one_request_at_a_time_and_validation() -> None:
    client, _bus = make_driver()  # nadie responde: la petición queda activa
    with TestClient(driver_app(client, response_timeout_s=5)) as http:
        assert http.post("/api/requests", json={"cp_id": "CP 01; DROP"}).status_code == 422
        assert http.post("/api/requests", json={"cp_id": "CP_01"}).status_code == 202
        busy = http.post("/api/requests", json={"cp_id": "CP_01"})
        assert busy.status_code == 409
        assert "CP_01" in busy.json()["detail"]
    client.close()


def test_driver_panel_reports_timeout() -> None:
    client, _bus = make_driver()
    with (
        TestClient(driver_app(client, response_timeout_s=0.3)) as http,
        http.websocket_connect("/ws") as ws,
    ):
        ws.receive_json()
        http.post("/api/requests", json={"cp_id": "CP_01"})
        while True:
            msg = ws.receive_json()
            if msg["kind"] == "event" and msg["data"]["type"] == "timeout":
                assert "CENTRAL" in msg["data"]["reason"]
                break


def test_driver_panel_remembers_phase_of_active_request() -> None:
    client, _bus = make_driver()
    with TestClient(driver_app(client, response_timeout_s=5)) as http:
        http.post("/api/requests", json={"cp_id": "CP_01"})
        assert http.get("/api/state").json()["active"]["phase"] == "requesting"
        now = time.time()
        client._on_message(
            "",
            None,
            {
                "type": "authorized",
                "cp_id": "CP_01",
                "ts": now,
                "session_id": "s-9",
                "price_per_kwh": 0.45,
            },
        )
        client._on_message(
            "",
            None,
            {
                "type": "progress",
                "cp_id": "CP_01",
                "ts": now,
                "session_id": "s-9",
                "energy_kwh": 1.5,
                "amount_eur": 0.68,
            },
        )
        client._on_message(
            "",
            None,
            {
                "type": "progress",
                "cp_id": "CP_02",
                "ts": now,
                "session_id": "x",
                "energy_kwh": 9,
                "amount_eur": 9,
            },
        )
        active = http.get("/api/state").json()["active"]
        assert active["phase"] == "charging"
        assert active["price_per_kwh"] == 0.45
        assert active["energy_kwh"] == 1.5
    client.close()
