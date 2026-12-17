from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest

from evcharging.db.store import AlreadyExistsError, Store, money
from evcharging.driver.client import read_services
from evcharging.weather.service import (
    OpenWeatherProvider,
    ProviderError,
    StaticProvider,
    WeatherOffice,
)


class FakeCentral:
    def __init__(self, locations: list[dict[str, str]]) -> None:
        self._locations = locations
        self.readings: list[list[dict[str, Any]]] = []
        self.statuses: list[tuple[bool, str]] = []

    def locations(self) -> list[dict[str, str]]:
        return self._locations

    def send_readings(self, readings: list[dict[str, Any]]) -> None:
        self.readings.append(readings)

    def send_status(self, ok: bool, message: str) -> None:
        self.statuses.append((ok, message))


def test_static_provider_and_alerts(tmp_path: Path) -> None:
    temps = tmp_path / "weather.json"
    temps.write_text(json.dumps({"Teruel": -3.5, "*": 15}))
    central = FakeCentral(
        [
            {"cp_id": "CP_01", "location": "Teruel"},
            {"cp_id": "CP_02", "location": "Alicante"},
            {"cp_id": "CP_03", "location": "Teruel"},
        ]
    )
    office = WeatherOffice(central, StaticProvider(temps))  # type: ignore[arg-type]
    readings = office.cycle()
    assert {r["cp_id"]: r["alert"] for r in readings} == {
        "CP_01": True,
        "CP_02": False,
        "CP_03": True,
    }
    assert central.statuses[-1][0] is True
    temps.write_text("{")
    office.cycle()
    assert central.statuses[-1][0] is False


def test_static_provider_missing_city(tmp_path: Path) -> None:
    temps = tmp_path / "w.json"
    temps.write_text("{}")
    with pytest.raises(ProviderError):
        StaticProvider(temps).temperature("Madrid")


def _openweather(handler: Any) -> OpenWeatherProvider:
    client = httpx.Client(transport=httpx.MockTransport(handler))
    return OpenWeatherProvider("clave", "https://api.example/weather", client)


def test_openweather_provider() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params["units"] == "metric"
        assert request.url.params["appid"] == "clave"
        if request.url.params["q"] == "Nowhere":
            return httpx.Response(404)
        return httpx.Response(200, json={"main": {"temp": -1.25}})

    provider = _openweather(handler)
    assert provider.temperature("Teruel") == -1.25
    with pytest.raises(ProviderError, match="Ciudad desconocida"):
        provider.temperature("Nowhere")
    with pytest.raises(ProviderError, match="no válida"):
        _openweather(lambda r: httpx.Response(401)).temperature("x")
    with pytest.raises(ProviderError, match="inesperada"):
        _openweather(lambda r: httpx.Response(200, json={})).temperature("x")


def test_read_services_ignores_comments(tmp_path: Path) -> None:
    f = tmp_path / "s.txt"
    f.write_text("CP_01\n# comentario\n\nCP_02  # fin\n")
    assert read_services(f) == ["CP_01", "CP_02"]


def test_money_rounding() -> None:
    assert money(Decimal("10.005"), Decimal("0.35")) == Decimal("3.50")
    assert money(Decimal("1.234"), Decimal("0.4")) == Decimal("0.49")


def test_store_duplicates_and_sessions(store: Store) -> None:
    store.create_cp("CP_01", "Alicante", "h", "k")
    with pytest.raises(AlreadyExistsError):
        store.create_cp("CP_01", "Alicante", "h", "k")
    store.open_session("s1", "CP_01", "D1", Decimal("0.35"))
    assert [s.id for s in store.open_sessions()] == ["s1"]
    assert store.close_session("s1", None, "CANCELLED", "x" * 500).end_reason == "x" * 200  # type: ignore[union-attr]
    assert store.progress_session("s1", Decimal("5")) is None
    assert store.kpis()["sessions"] == 0  # las canceladas no cuentan
    assert store.list_sessions(cp_id="CP_01", driver_id="D1")[0].status == "CANCELLED"
    assert store.delete_cp("CP_01") and store.list_sessions() == []  # cascada
