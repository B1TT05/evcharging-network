"""EV Weather Control Office.

Cada ``poll_interval_s`` pide a la Central las ubicaciones de los CPs, consulta
la temperatura de cada ciudad (una vez por ciudad y ciclo) y envía las
lecturas. Por debajo del umbral (0 °C por defecto) la lectura lleva
``alert=true`` y la Central deja el CP fuera de servicio.
"""

from __future__ import annotations

import json
import logging
import ssl
import threading
from pathlib import Path
from typing import Protocol

import httpx

from evcharging.security.tls import client_context

log = logging.getLogger(__name__)


class ProviderError(Exception):
    pass


class WeatherProvider(Protocol):
    name: str

    def temperature(self, city: str) -> float: ...


class OpenWeatherProvider:
    name = "OpenWeather"

    def __init__(self, api_key: str, url: str, client: httpx.Client | None = None) -> None:
        self._api_key = api_key
        self._url = url
        self._http = client or httpx.Client(timeout=5)

    def temperature(self, city: str) -> float:
        try:
            r = self._http.get(
                self._url, params={"q": city, "units": "metric", "appid": self._api_key}
            )
        except httpx.HTTPError as exc:
            raise ProviderError(f"OpenWeather no responde: {exc.__class__.__name__}") from exc
        if r.status_code == 401:
            raise ProviderError("API key de OpenWeather no válida")
        if r.status_code == 404:
            raise ProviderError(f"Ciudad desconocida para OpenWeather: {city}")
        if r.status_code >= 400:
            raise ProviderError(f"OpenWeather respondió HTTP {r.status_code}")
        try:
            return float(r.json()["main"]["temp"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ProviderError("Respuesta de OpenWeather inesperada") from exc


class StaticProvider:
    """Temperaturas desde un JSON ``{"Ciudad": 12.5, "*": 18}`` releído en cada consulta.

    Pensado para demos y pruebas: editar el fichero simula una helada.
    """

    name = "fichero"

    def __init__(self, path: Path) -> None:
        self.path = path

    def temperature(self, city: str) -> float:
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise ProviderError(f"No se puede leer {self.path}: {exc}") from exc
        value = data.get(city, data.get("*"))
        if value is None:
            raise ProviderError(f"Sin temperatura para {city} en {self.path}")
        return float(value)


class CentralClient:
    def __init__(self, base_url: str, api_key: str, ca: Path | None = None) -> None:
        verify: bool | ssl.SSLContext = client_context(ca) if ca else True
        self._http = httpx.Client(
            base_url=base_url.rstrip("/"), timeout=5, verify=verify, headers={"X-API-Key": api_key}
        )

    def locations(self) -> list[dict[str, str]]:
        r = self._http.get("/api/v1/weather/locations")
        r.raise_for_status()
        return list(r.json())

    def send_readings(self, readings: list[dict[str, object]]) -> None:
        self._http.post("/api/v1/weather/readings", json=readings).raise_for_status()

    def send_status(self, ok: bool, message: str) -> None:
        self._http.post(
            "/api/v1/weather/status", json={"ok": ok, "message": message[:300]}
        ).raise_for_status()


class WeatherOffice:
    def __init__(
        self, central: CentralClient, provider: WeatherProvider, alert_below_c: float = 0.0
    ) -> None:
        self.central = central
        self.provider = provider
        self.alert_below_c = alert_below_c
        self.stop_event = threading.Event()
        self._last_status: tuple[bool, str] | None = None

    def cycle(self) -> list[dict[str, object]]:
        locations = self.central.locations()
        temps: dict[str, float] = {}
        errors: list[str] = []
        readings: list[dict[str, object]] = []
        for item in locations:
            city = item["location"]
            if city not in temps:
                try:
                    temps[city] = self.provider.temperature(city)
                except ProviderError as exc:
                    errors.append(str(exc))
                    continue
            t = temps[city]
            readings.append(
                {
                    "cp_id": item["cp_id"],
                    "city": city,
                    "temperature_c": t,
                    "alert": t < self.alert_below_c,
                }
            )
        if readings:
            self.central.send_readings(readings)
        ok = not errors
        message = (
            f"{self.provider.name}: {len(temps)} ciudades consultadas"
            if ok
            else f"{self.provider.name}: {errors[0]}"
        )
        if (ok, message) != self._last_status:
            self.central.send_status(ok, message)
            self._last_status = (ok, message)
        return readings

    def run(self, interval_s: float) -> None:
        log.info("Servicio de clima con proveedor %s cada %.0f s", self.provider.name, interval_s)
        while not self.stop_event.is_set():
            try:
                readings = self.cycle()
                alerts = [r["cp_id"] for r in readings if r["alert"]]
                log.info(
                    "%d lecturas enviadas%s",
                    len(readings),
                    f"; alerta en {', '.join(map(str, alerts))}" if alerts else "",
                )
            except httpx.HTTPError as exc:
                log.error("Imposible conectar con la Central: %s", exc)
            self.stop_event.wait(interval_s)
