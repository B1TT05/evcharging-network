"""Cliente HTTPS del Registry y almacenamiento local de credenciales del CP."""

from __future__ import annotations

import os
import ssl
from dataclasses import dataclass
from pathlib import Path

import httpx

from evcharging.security.tls import client_context


class RegistryError(Exception):
    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class SessionKey:
    key: str
    version: int
    renewed: bool


class CredentialStore:
    """Token del CP en disco con permisos 0600 (solo el usuario del servicio)."""

    def __init__(self, state_dir: Path, cp_id: str) -> None:
        self.path = state_dir / f"{cp_id}.token"

    def load(self) -> str | None:
        try:
            return self.path.read_text(encoding="utf-8").strip() or None
        except FileNotFoundError:
            return None

    def save(self, token: str) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(token)
        tmp.replace(self.path)

    def delete(self) -> None:
        self.path.unlink(missing_ok=True)


class RegistryClient:
    def __init__(
        self,
        base_url: str,
        ca: Path | None = None,
        timeout: float = 10.0,
        client_cert: tuple[str, str] | None = None,
    ) -> None:
        verify: bool | ssl.SSLContext = True
        if ca is not None or client_cert is not None:
            cert, key = (
                (Path(client_cert[0]), Path(client_cert[1])) if client_cert else (None, None)
            )
            verify = client_context(ca, cert, key)
        self._http = httpx.Client(base_url=base_url.rstrip("/"), verify=verify, timeout=timeout)

    def close(self) -> None:
        self._http.close()

    def _call(
        self,
        method: str,
        path: str,
        *,
        token: str | None = None,
        api_key: str | None = None,
        json: object | None = None,
    ) -> httpx.Response:
        headers = {}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        if api_key:
            headers["X-API-Key"] = api_key
        try:
            response = self._http.request(method, path, headers=headers, json=json)
        except httpx.HTTPError as exc:
            raise RegistryError(f"Registry no disponible: {exc}") from exc
        if response.status_code >= 400:
            try:
                detail = response.json().get("detail", response.text)
            except ValueError:
                detail = response.text
            raise RegistryError(str(detail), response.status_code)
        return response

    def register(self, cp_id: str, location: str, enrollment_key: str) -> str:
        r = self._call(
            "POST",
            "/api/v1/charging-points",
            api_key=enrollment_key,
            json={"cp_id": cp_id, "location": location},
        )
        return str(r.json()["token"])

    def authenticate(self, cp_id: str, token: str) -> SessionKey:
        data = self._call("POST", f"/api/v1/charging-points/{cp_id}/session", token=token).json()
        return SessionKey(data["encryption_key"], int(data["key_version"]), bool(data["renewed"]))

    def change_location(self, cp_id: str, token: str, location: str) -> None:
        self._call(
            "PUT",
            f"/api/v1/charging-points/{cp_id}/location",
            token=token,
            json={"location": location},
        )

    def rotate_token(self, cp_id: str, token: str) -> str:
        return str(
            self._call("POST", f"/api/v1/charging-points/{cp_id}/token", token=token).json()[
                "token"
            ]
        )

    def unregister(self, cp_id: str, token: str) -> None:
        self._call("DELETE", f"/api/v1/charging-points/{cp_id}", token=token)
