"""Estado en memoria de cada punto de recarga visto desde la Central."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,32}$")


def valid_id(value: object) -> bool:
    return isinstance(value, str) and bool(ID_PATTERN.fullmatch(value))


class CPStatus(StrEnum):
    DISCONNECTED = "DISCONNECTED"
    AVAILABLE = "AVAILABLE"
    RESERVED = "RESERVED"
    CHARGING = "CHARGING"
    STOPPED = "STOPPED"
    FAULTED = "FAULTED"


class StopReason(StrEnum):
    MANUAL = "manual"
    WEATHER = "weather"
    KEY_REVOKED = "key_revoked"


ENGINE_STATUS = {
    "OK": CPStatus.AVAILABLE,
    "KO": CPStatus.FAULTED,
    "STOPPED": CPStatus.STOPPED,
    "RESERVED": CPStatus.RESERVED,
    "CHARGING": CPStatus.CHARGING,
}


@dataclass
class CPRuntime:
    cp_id: str
    location: str
    price_per_kwh: float
    status: CPStatus = CPStatus.DISCONNECTED
    stop_reasons: set[StopReason] = field(default_factory=set)
    authenticated: bool = False
    ip: str | None = None
    last_seen: float = 0.0
    session_id: str | None = None
    driver_id: str | None = None
    reserved_at: float | None = None
    energy_kwh: float = 0.0
    amount_eur: float = 0.0
    temperature_c: float | None = None
    weather_city: str | None = None
    weather_alert: bool = False
    pending_weather_stop: bool = False
    crypto_error: bool = False

    @property
    def busy(self) -> bool:
        return self.session_id is not None

    @property
    def available(self) -> bool:
        return (
            self.authenticated
            and self.status == CPStatus.AVAILABLE
            and not self.stop_reasons
            and not self.crypto_error
            and not self.busy
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "cp_id": self.cp_id,
            "location": self.location,
            "status": self.status.value,
            "available": self.available,
            "authenticated": self.authenticated,
            "ip": self.ip,
            "stop_reasons": sorted(r.value for r in self.stop_reasons),
            "session_id": self.session_id,
            "driver_id": self.driver_id,
            "energy_kwh": round(self.energy_kwh, 3),
            "amount_eur": round(self.amount_eur, 2),
            "price_per_kwh": self.price_per_kwh,
            "temperature_c": self.temperature_c,
            "weather_city": self.weather_city,
            "weather_alert": self.weather_alert,
            "pending_weather_stop": self.pending_weather_stop,
            "crypto_error": self.crypto_error,
        }

    def public_dict(self) -> dict[str, Any]:
        """Lo que pueden ver los conductores (sin IPs ni IDs de otros conductores)."""
        return {
            "cp_id": self.cp_id,
            "location": self.location,
            "status": self.status.value,
            "available": self.available,
            "price_per_kwh": self.price_per_kwh,
            "temperature_c": self.temperature_c,
            "weather_alert": self.weather_alert,
        }
