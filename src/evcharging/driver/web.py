"""Panel web del conductor: red disponible, petición de recargas, progreso y tickets."""

from __future__ import annotations

import asyncio
import contextlib
import threading
import time
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from evcharging import __version__
from evcharging.common.events import EventHub
from evcharging.common.web import add_security_headers, add_websocket, mount_static
from evcharging.driver.client import DriverClient

STATIC_DIR = Path(__file__).parent / "static"


class ChargeRequest(BaseModel):
    cp_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,32}$")


class DriverPanel:
    """Estado del panel: una petición activa como máximo y avisos en tiempo real."""

    def __init__(self, client: DriverClient, hub: EventHub, response_timeout_s: float) -> None:
        self.client = client
        self.hub = hub
        self.response_timeout_s = response_timeout_s
        self.active: dict[str, Any] | None = None
        self._lock = threading.Lock()
        previous = client.on_event

        def on_event(event: dict[str, Any]) -> None:
            previous(event)
            self._track(event)
            hub.publish("event", event)

        client.on_event = on_event

    def snapshot(self) -> dict[str, Any]:
        return {
            "driver_id": self.client.driver_id,
            "central_alive": self.client.central_alive,
            "network": sorted(self.client.network.values(), key=lambda c: c["cp_id"]),
            "active": self.active,
            "tickets": list(reversed(self.client.tickets[-50:])),
        }

    def _track(self, event: dict[str, Any]) -> None:
        """Guarda la fase de la petición activa para quien abra el panel a mitad."""
        with self._lock:
            active = self.active
            if active is None or event.get("cp_id") != active["cp_id"]:
                return
            if event.get("ts", active["since"]) < active["since"] - 2:
                return
            kind = event.get("type")
            if kind == "authorized":
                active.update(phase="authorized", price_per_kwh=event.get("price_per_kwh"))
            elif kind == "progress":
                active.update(
                    phase="charging",
                    energy_kwh=event.get("energy_kwh"),
                    amount_eur=event.get("amount_eur"),
                )

    def request(self, cp_id: str) -> None:
        with self._lock:
            if self.active is not None:
                raise HTTPException(409, f"Ya hay una petición en curso en {self.active['cp_id']}")
            self.active = {"cp_id": cp_id, "since": time.time(), "phase": "requesting"}
        threading.Thread(target=self._run, args=(cp_id,), daemon=True).start()

    def _run(self, cp_id: str) -> None:
        try:
            mark = self.client.event_count()
            requested_at = self.client.request(cp_id)
            outcome = self.client.wait_final(cp_id, self.response_timeout_s, mark, requested_at)
            if outcome is None:
                self.hub.publish(
                    "event",
                    {
                        "type": "timeout",
                        "cp_id": cp_id,
                        "ts": time.time(),
                        "reason": "Imposible conectar con la CENTRAL: sin respuesta a la petición",
                    },
                )
        finally:
            with self._lock:
                self.active = None
            self.hub.publish("state", self.snapshot())


def create_app(
    client: DriverClient, hub: EventHub | None = None, response_timeout_s: float = 15.0
) -> FastAPI:
    hub = hub or EventHub()
    panel = DriverPanel(client, hub, response_timeout_s)
    stop = threading.Event()

    def push_loop() -> None:
        while not stop.is_set():
            hub.publish("state", panel.snapshot())
            stop.wait(2.0)

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        hub.bind(asyncio.get_running_loop())
        threading.Thread(target=push_loop, daemon=True, name="driver-panel").start()
        yield
        stop.set()

    app = FastAPI(
        title=f"Conductor {client.driver_id}",
        version=__version__,
        lifespan=lifespan,
        docs_url="/api/docs",
        openapi_url="/api/openapi.json",
        redoc_url=None,
    )
    add_security_headers(app)
    app.state.panel = panel

    @app.get("/api/state", tags=["conductor"])
    def get_state() -> dict[str, Any]:
        return panel.snapshot()

    @app.post("/api/requests", status_code=202, tags=["conductor"])
    def request_charge(body: ChargeRequest) -> dict[str, Any]:
        panel.request(body.cp_id)
        return {"ok": True, "message": f"Petición enviada a {body.cp_id}"}

    add_websocket(app, hub, {"driver_id": client.driver_id, "version": __version__})
    mount_static(app, STATIC_DIR)
    return app
