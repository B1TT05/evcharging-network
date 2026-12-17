"""Panel web del punto de recarga: la consola local del cargador.

Muestra el estado del Engine, la sesión en curso y la clave, y permite las
mismas acciones que el teclado (enchufar, desenchufar, avería, clave errónea).
Es una consola de mantenimiento: por defecto solo escucha en ``127.0.0.1``.
"""

from __future__ import annotations

import asyncio
import contextlib
import threading
import time
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException

from evcharging import __version__
from evcharging.common.events import EventHub
from evcharging.common.web import add_security_headers, add_websocket, mount_static
from evcharging.cp.engine import Engine

STATIC_DIR = Path(__file__).parent / "static"


def create_app(
    engine: Engine,
    hub: EventHub | None = None,
    monitor_info: Callable[[], dict[str, Any]] | None = None,
) -> FastAPI:
    hub = hub or EventHub()
    stop = threading.Event()

    def snapshot() -> dict[str, Any]:
        state = engine.state()
        state["monitor"] = monitor_info() if monitor_info else None
        return state

    def push_loop() -> None:
        while not stop.is_set():
            hub.publish("state", snapshot())
            stop.wait(1.0)

    previous = engine.on_notice

    def on_notice(text: str) -> None:
        previous(text)
        hub.publish("notice", {"ts": time.time(), "text": text})

    engine.on_notice = on_notice

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        hub.bind(asyncio.get_running_loop())
        threading.Thread(target=push_loop, daemon=True, name="cp-panel").start()
        yield
        stop.set()

    app = FastAPI(
        title=f"Punto de recarga {engine.cp_id}",
        version=__version__,
        lifespan=lifespan,
        docs_url="/api/docs",
        openapi_url="/api/openapi.json",
        redoc_url=None,
    )
    add_security_headers(app)

    actions: dict[str, Callable[[], object]] = {
        "plug": engine.plug,
        "unplug": engine.unplug,
        "fault": lambda: engine.set_fault(True),
        "repair": lambda: engine.set_fault(False),
        "corrupt-key": engine.corrupt_key,
        "restore-key": engine.restore_key,
    }

    @app.get("/api/state", tags=["punto de recarga"])
    def get_state() -> dict[str, Any]:
        return snapshot()

    @app.post("/api/actions/{action}", tags=["punto de recarga"])
    def run_action(action: str) -> dict[str, Any]:
        handler = actions.get(action)
        if handler is None:
            raise HTTPException(404, f"Acción desconocida: {action}")
        result = handler()
        state = snapshot()
        hub.publish("state", state)
        message = engine.notices[-1] if engine.notices else "Hecho"
        return {"ok": result is not False, "message": message, "state": state}

    add_websocket(app, hub, {"cp_id": engine.cp_id, "version": __version__})
    mount_static(app, STATIC_DIR)
    return app
