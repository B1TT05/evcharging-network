"""Configuración por variables de entorno (prefijo ``EVC_``) o fichero ``.env``.

Cada componente tiene su propia clase. Los secretos admiten la variante
``*_FILE`` (p. ej. ``EVC_MASTER_KEY_FILE``) para usar Docker/Kubernetes secrets.
"""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


def _read_secret_files(values: dict[str, Any], fields: tuple[str, ...]) -> dict[str, Any]:
    for name in fields:
        file_key = f"{name}_file"
        path = values.get(file_key)
        if path and not values.get(name):
            values[name] = Path(path).read_text(encoding="utf-8").strip()
    return values


class _Base(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="EVC_", env_file=".env", extra="ignore", env_nested_delimiter="__"
    )
    log_level: str = "INFO"
    log_json: bool = False


class TLSSettings(BaseSettings):
    """Rutas de certificados. Sin ``cert``/``key`` el servicio arranca en claro."""

    model_config = SettingsConfigDict(env_prefix="EVC_TLS_", env_file=".env", extra="ignore")
    ca: Path | None = None
    cert: Path | None = None
    key: Path | None = None
    require_client_cert: bool = False

    @property
    def server_enabled(self) -> bool:
        return self.cert is not None and self.key is not None


class KafkaSettings(BaseSettings):
    """Conexión a Kafka. ``extra`` permite pasar SASL/SSL sin tocar código."""

    model_config = SettingsConfigDict(env_prefix="EVC_KAFKA_", env_file=".env", extra="ignore")
    bootstrap: str = "localhost:9092"
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: SecretStr | None = None
    ssl_ca: Path | None = None

    def client_config(self) -> dict[str, Any]:
        cfg: dict[str, Any] = {
            "bootstrap.servers": self.bootstrap,
            "security.protocol": self.security_protocol,
        }
        if self.sasl_mechanism:
            cfg["sasl.mechanism"] = self.sasl_mechanism
            cfg["sasl.username"] = self.sasl_username or ""
            cfg["sasl.password"] = (
                self.sasl_password.get_secret_value() if self.sasl_password else ""
            )
        if self.ssl_ca:
            cfg["ssl.ca.location"] = str(self.ssl_ca)
        return cfg


class CentralSettings(_Base):
    database_url: str = "sqlite:///evcharging.db"
    master_key: SecretStr | None = None
    master_key_file: Path | None = None
    tcp_host: str = "0.0.0.0"
    tcp_port: int = 7070
    http_host: str = "0.0.0.0"
    http_port: int = 8080
    http_tls: bool = True
    operator_keys: Annotated[list[SecretStr], NoDecode] = Field(default_factory=list)
    operator_keys_file: Path | None = None
    weather_key: SecretStr | None = None
    weather_key_file: Path | None = None
    price_per_kwh: float = 0.35
    heartbeat_timeout_s: float = 10.0
    status_publish_interval_s: float = 2.0
    auth_max_failures: int = 5
    auth_lockout_s: float = 300.0
    audit_log_path: Path | None = Path("logs/central-audit.jsonl")
    cors_origins: Annotated[list[str], NoDecode] = Field(default_factory=list)

    @model_validator(mode="before")
    @classmethod
    def _secrets(cls, values: dict[str, Any]) -> dict[str, Any]:
        values = _read_secret_files(values, ("master_key", "weather_key"))
        path = values.get("operator_keys_file")
        if path and not values.get("operator_keys"):
            lines = Path(path).read_text(encoding="utf-8").splitlines()
            values["operator_keys"] = [ln.strip() for ln in lines if ln.strip()]
        return values

    @field_validator("operator_keys", "cors_origins", mode="before")
    @classmethod
    def _split_csv(cls, value: Any) -> Any:
        if isinstance(value, str):
            return [v.strip() for v in value.split(",") if v.strip()]
        return value


class RegistrySettings(_Base):
    database_url: str = "sqlite:///evcharging.db"
    master_key: SecretStr | None = None
    master_key_file: Path | None = None
    host: str = "0.0.0.0"
    port: int = 8443
    enrollment_key: SecretStr | None = None
    enrollment_key_file: Path | None = None
    operator_keys: Annotated[list[SecretStr], NoDecode] = Field(default_factory=list)
    operator_keys_file: Path | None = None
    auth_max_failures: int = 5
    auth_lockout_s: float = 300.0
    audit_log_path: Path | None = Path("logs/registry-audit.jsonl")

    @model_validator(mode="before")
    @classmethod
    def _secrets(cls, values: dict[str, Any]) -> dict[str, Any]:
        values = _read_secret_files(values, ("master_key", "enrollment_key"))
        path = values.get("operator_keys_file")
        if path and not values.get("operator_keys"):
            lines = Path(path).read_text(encoding="utf-8").splitlines()
            values["operator_keys"] = [ln.strip() for ln in lines if ln.strip()]
        return values

    @field_validator("operator_keys", mode="before")
    @classmethod
    def _split_csv(cls, value: Any) -> Any:
        if isinstance(value, str):
            return [v.strip() for v in value.split(",") if v.strip()]
        return value


class MonitorSettings(_Base):
    cp_id: str
    location: str = "Sin ubicación"
    engine_host: str = "127.0.0.1"
    engine_port: int = 6001
    central_host: str = "localhost"
    central_port: int = 7070
    registry_url: str = "https://localhost:8443"
    enrollment_key: SecretStr | None = None
    enrollment_key_file: Path | None = None
    state_dir: Path = Path("state")
    heartbeat_interval_s: float = 2.0
    auto_register: bool = True

    @model_validator(mode="before")
    @classmethod
    def _secrets(cls, values: dict[str, Any]) -> dict[str, Any]:
        return _read_secret_files(values, ("enrollment_key",))


class EngineSettings(_Base):
    cp_id: str
    listen_host: str = "127.0.0.1"
    listen_port: int = 6001
    power_kw: float = 22.0
    time_acceleration: float = 60.0
    state_dir: Path = Path("state")
    auto: bool = False
    auto_plug_delay_s: float = 2.0
    auto_charge_min_s: float = 8.0
    auto_charge_max_s: float = 16.0
    web_host: str = "127.0.0.1"
    web_port: int | None = None


class DriverSettings(_Base):
    driver_id: str
    central_timeout_s: float = 10.0
    response_timeout_s: float = 15.0
    pause_between_services_s: float = 4.0
    web_host: str = "127.0.0.1"
    web_port: int | None = None


class WeatherSettings(_Base):
    central_url: str = "https://localhost:8080"
    weather_key: SecretStr | None = None
    weather_key_file: Path | None = None
    provider: str = "static"
    openweather_api_key: SecretStr | None = None
    openweather_api_key_file: Path | None = None
    openweather_url: str = "https://api.openweathermap.org/data/2.5/weather"
    static_file: Path = Path("weather.json")
    poll_interval_s: float = 4.0
    alert_below_c: float = 0.0

    @model_validator(mode="before")
    @classmethod
    def _secrets(cls, values: dict[str, Any]) -> dict[str, Any]:
        return _read_secret_files(values, ("weather_key", "openweather_api_key"))
