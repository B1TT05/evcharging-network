"""API REST de la Central (``/api/v1``), WebSocket del panel y métricas."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import PlainTextResponse
from fastapi.staticfiles import StaticFiles
from prometheus_client import CollectorRegistry, generate_latest
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily
from pydantic import BaseModel, Field
from starlette.websockets import WebSocketDisconnect

from evcharging import __version__
from evcharging.central.core import Central
from evcharging.central.events import EventHub
from evcharging.central.model import CPStatus, valid_id
from evcharging.security.audit import AuditEvent
from evcharging.security.crypto import constant_time_in
from evcharging.security.lockout import LockoutTracker

STATIC_DIR = Path(__file__).parent / "static"


class WeatherReading(BaseModel):
    cp_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,32}$")
    city: str = Field(min_length=1, max_length=120)
    temperature_c: float = Field(ge=-90, le=70)
    alert: bool


class WeatherServiceStatus(BaseModel):
    ok: bool
    message: str = Field(max_length=300)


class ActionResult(BaseModel):
    ok: bool
    message: str


def _client_ip(request: Request) -> str:
    return request.client.host if request.client else "desconocida"


def create_app(
    central: Central,
    hub: EventHub,
    operator_keys: list[str],
    weather_key: str | None,
    health: Callable[[], dict[str, bool]],
    cors_origins: list[str] | None = None,
) -> FastAPI:
    failures = LockoutTracker(max_failures=10, window_s=60, lockout_s=300)

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        hub.bind(asyncio.get_running_loop())
        yield

    app = FastAPI(
        title="EVCharging Central API",
        version=__version__,
        description="Estado y control de la red de puntos de recarga.",
        lifespan=lifespan,
        docs_url="/api/docs",
        openapi_url="/api/openapi.json",
        redoc_url=None,
    )
    if cors_origins:
        app.add_middleware(
            CORSMiddleware, allow_origins=cors_origins, allow_methods=["*"], allow_headers=["*"]
        )

    @app.middleware("http")
    async def security_headers(request: Request, call_next: Any) -> Any:
        response = await call_next(request)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        response.headers.setdefault(
            "Content-Security-Policy",
            "default-src 'self'; connect-src 'self' ws: wss:; img-src 'self' data:; "
            "style-src 'self'; script-src 'self'",
        )
        return response

    def require(allowed: Callable[[], list[str]]) -> Callable[..., None]:
        def dependency(request: Request, x_api_key: Annotated[str | None, Header()] = None) -> None:
            ip = _client_ip(request)
            if failures.blocked_for(ip):
                raise HTTPException(429, "Demasiados intentos fallidos. Espere unos minutos.")
            if not constant_time_in(x_api_key, allowed()):
                failures.failure(ip)
                central.audit.record(AuditEvent.API_UNAUTHORIZED, ip=ip, path=request.url.path)
                raise HTTPException(
                    401, "API key ausente o inválida", headers={"WWW-Authenticate": "ApiKey"}
                )

        return dependency

    operator = Depends(require(lambda: operator_keys))
    weather = Depends(require(lambda: [weather_key] if weather_key else []))

    def _cp_or_404(cp_id: str) -> dict[str, Any]:
        info = central.get(cp_id) if valid_id(cp_id) else None
        if info is None:
            raise HTTPException(404, f"Punto de recarga {cp_id} no encontrado")
        return info

    # ------------------------------------------------------------- consulta
    @app.get("/health", tags=["sistema"])
    def get_health() -> dict[str, Any]:
        checks = health()
        return {
            "status": "ok" if all(checks.values()) else "degraded",
            "checks": checks,
            "version": __version__,
        }

    @app.get("/api/v1/overview", tags=["consulta"])
    def overview() -> dict[str, Any]:
        cps = central.snapshot()
        counts = {s.value: 0 for s in CPStatus}
        for cp in cps:
            counts[cp["status"]] += 1
        return {
            "charging_points": cps,
            "counts": counts,
            "kpis": central.store.kpis(),
            "drivers": sorted(central.drivers.values(), key=lambda d: d["driver_id"]),
            "logs": list(central.logs)[-100:],
            "weather": central.weather,
            "health": health(),
            "version": __version__,
        }

    @app.get("/api/v1/charging-points", tags=["consulta"])
    def list_cps() -> list[dict[str, Any]]:
        return central.snapshot()

    @app.get("/api/v1/charging-points/{cp_id}", tags=["consulta"])
    def get_cp(cp_id: str) -> dict[str, Any]:
        return _cp_or_404(cp_id)

    @app.get("/api/v1/drivers", tags=["consulta"])
    def list_drivers() -> list[dict[str, Any]]:
        return sorted(central.drivers.values(), key=lambda d: d["driver_id"])

    @app.get("/api/v1/sessions", tags=["consulta"])
    def list_sessions(
        limit: Annotated[int, Query(ge=1, le=500)] = 50,
        cp_id: str | None = None,
        driver_id: str | None = None,
    ) -> list[dict[str, Any]]:
        return [s.to_dict() for s in central.store.list_sessions(limit, cp_id, driver_id)]

    @app.get("/api/v1/audit", tags=["operación"], dependencies=[operator])
    def list_audit(
        limit: Annotated[int, Query(ge=1, le=1000)] = 100,
        event: str | None = None,
        cp_id: str | None = None,
    ) -> list[dict[str, Any]]:
        return central.store.list_audit(limit, event, cp_id)

    # ------------------------------------------------------------- operación
    @app.post("/api/v1/auth/check", tags=["operación"], dependencies=[operator])
    def check_key() -> ActionResult:
        return ActionResult(ok=True, message="API key válida")

    @app.post("/api/v1/charging-points/{cp_id}/stop", tags=["operación"], dependencies=[operator])
    def stop_cp(cp_id: str) -> ActionResult:
        _cp_or_404(cp_id)
        central.stop(cp_id)
        return ActionResult(ok=True, message=f"{cp_id} parado")

    @app.post("/api/v1/charging-points/{cp_id}/resume", tags=["operación"], dependencies=[operator])
    def resume_cp(cp_id: str) -> ActionResult:
        _cp_or_404(cp_id)
        ok = central.resume(cp_id)
        info = central.get(cp_id) or {}
        message = (
            f"{cp_id} reanudado"
            if ok
            else f"{cp_id} sigue parado por: {', '.join(info.get('stop_reasons', []))}"
        )
        return ActionResult(ok=ok, message=message)

    @app.post("/api/v1/charging-points/stop-all", tags=["operación"], dependencies=[operator])
    def stop_all() -> ActionResult:
        return ActionResult(ok=True, message=f"{central.stop_all()} puntos parados")

    @app.post("/api/v1/charging-points/resume-all", tags=["operación"], dependencies=[operator])
    def resume_all() -> ActionResult:
        return ActionResult(ok=True, message=f"{central.resume_all()} puntos reanudados")

    @app.post(
        "/api/v1/charging-points/{cp_id}/revoke-key", tags=["operación"], dependencies=[operator]
    )
    def revoke(cp_id: str, request: Request) -> ActionResult:
        _cp_or_404(cp_id)
        if not central.revoke_key(cp_id, _client_ip(request)):
            raise HTTPException(404, "El CP no está registrado")
        return ActionResult(ok=True, message=f"Clave de {cp_id} revocada")

    # ------------------------------------------------------------- clima
    @app.get("/api/v1/weather/locations", tags=["clima"], dependencies=[weather])
    def weather_locations() -> list[dict[str, str]]:
        return central.locations()

    @app.post("/api/v1/weather/readings", tags=["clima"], dependencies=[weather])
    def weather_readings(readings: list[WeatherReading]) -> ActionResult:
        applied = sum(
            central.weather_report(r.cp_id, r.city, r.temperature_c, r.alert) for r in readings
        )
        return ActionResult(ok=True, message=f"{applied} lecturas aplicadas")

    @app.post("/api/v1/weather/status", tags=["clima"], dependencies=[weather])
    def weather_status(status: WeatherServiceStatus) -> ActionResult:
        central.weather_service_status(status.ok, status.message)
        return ActionResult(ok=True, message="Estado registrado")

    # ------------------------------------------------------------- métricas y tiempo real
    registry = CollectorRegistry()

    class _Collector:
        def collect(self) -> Any:
            by_status = GaugeMetricFamily(
                "evc_charging_points", "Puntos de recarga por estado", labels=["status"]
            )
            counts = {s.value: 0 for s in CPStatus}
            for cp in central.snapshot():
                counts[cp["status"]] += 1
            for status, n in counts.items():
                by_status.add_metric([status], n)
            yield by_status
            kpis = central.store.kpis()
            sessions = CounterMetricFamily("evc_sessions_24h", "Sesiones cerradas en 24 h")
            sessions.add_metric([], kpis["sessions"])
            yield sessions
            energy = GaugeMetricFamily("evc_energy_kwh_24h", "Energía suministrada en 24 h")
            energy.add_metric([], kpis["energy_kwh"])
            yield energy

    registry.register(_Collector())  # type: ignore[arg-type]

    @app.get("/metrics", tags=["sistema"], response_class=PlainTextResponse)
    def metrics() -> str:
        return generate_latest(registry).decode()

    @app.websocket("/ws")
    async def websocket(ws: WebSocket) -> None:
        await ws.accept()
        queue = hub.subscribe()
        try:
            await ws.send_json({"kind": "hello", "data": {"version": __version__}})
            while True:
                await ws.send_text(await queue.get())
        except (WebSocketDisconnect, RuntimeError):
            pass
        finally:
            hub.unsubscribe(queue)

    if STATIC_DIR.exists():
        app.mount("/", StaticFiles(directory=STATIC_DIR, html=True), name="panel")
    return app
