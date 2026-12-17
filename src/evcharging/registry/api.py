"""EV Registry: alta, baja y autenticación de puntos de recarga (API REST sobre HTTPS).

Credenciales:

* **Enrollment key** (``X-API-Key``): la tiene el instalador/Monitor y solo
  permite dar de alta CPs nuevos.
* **Token del CP** (``Authorization: Bearer``): se entrega una sola vez en el
  alta; en BD solo se guarda su hash. Sirve para autenticarse, cambiar la
  ubicación, rotar el token o darse de baja.
* **Operator key** (``X-API-Key``): consultas y bajas administrativas.
"""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response, status
from pydantic import BaseModel, Field

from evcharging import __version__
from evcharging.db.store import AlreadyExistsError, CPRecord, NotFoundError, Store
from evcharging.security.audit import AuditEvent, AuditLogger
from evcharging.security.crypto import (
    KeyVault,
    constant_time_in,
    generate_key,
    generate_token,
    hash_token,
    verify_token,
)
from evcharging.security.lockout import LockoutTracker

CP_ID = r"^[A-Za-z0-9_-]{1,32}$"


class RegisterRequest(BaseModel):
    cp_id: str = Field(pattern=CP_ID, examples=["CP_01"])
    location: str = Field(min_length=1, max_length=120, examples=["Alicante"])


class RegisterResponse(BaseModel):
    cp_id: str
    token: str = Field(description="Se muestra una sola vez: guárdelo de forma segura")


class SessionResponse(BaseModel):
    cp_id: str
    encryption_key: str
    key_version: int
    renewed: bool


class LocationRequest(BaseModel):
    location: str = Field(min_length=1, max_length=120)


class CPInfo(BaseModel):
    cp_id: str
    location: str
    status: str
    has_key: bool
    key_version: int
    registered_at: str

    @classmethod
    def of(cls, rec: CPRecord) -> CPInfo:
        return cls(
            cp_id=rec.id,
            location=rec.location,
            status=rec.registry_status,
            has_key=rec.sealed_key is not None,
            key_version=rec.key_version,
            registered_at=rec.registered_at.isoformat(),
        )


def create_app(
    store: Store,
    vault: KeyVault,
    audit: AuditLogger,
    enrollment_keys: list[str],
    operator_keys: list[str],
    lockout: LockoutTracker | None = None,
) -> FastAPI:
    lockout = lockout or LockoutTracker()
    app = FastAPI(
        title="EVCharging Registry API",
        version=__version__,
        description="Alta, baja y autenticación de puntos de recarga.",
        docs_url="/api/docs",
        openapi_url="/api/openapi.json",
        redoc_url=None,
    )

    def ip(request: Request) -> str:
        return request.client.host if request.client else "desconocida"

    def guard(request: Request, *keys: str) -> None:
        for key in keys:
            remaining = lockout.blocked_for(key)
            if remaining:
                raise HTTPException(
                    status.HTTP_429_TOO_MANY_REQUESTS,
                    f"Bloqueado por intentos fallidos. Reintente en {int(remaining)} s",
                    headers={"Retry-After": str(int(remaining) + 1)},
                )

    def fail(
        request: Request, event: AuditEvent, cp_id: str | None, reason: str, code: int, *keys: str
    ) -> HTTPException:
        audit.record(event, ip=ip(request), cp_id=cp_id, reason=reason)
        for key in keys:
            if lockout.failure(key):
                audit.record(
                    AuditEvent.AUTH_BLOCKED,
                    ip=ip(request),
                    cp_id=cp_id,
                    key=key,
                    lockout_s=lockout.lockout_s,
                )
        return HTTPException(code, reason)

    def api_key(
        allowed: list[str],
    ) -> Any:
        def dependency(request: Request, x_api_key: Annotated[str | None, Header()] = None) -> None:
            key = f"ip:{ip(request)}"
            guard(request, key)
            if not constant_time_in(x_api_key, allowed):
                raise fail(
                    request,
                    AuditEvent.API_UNAUTHORIZED,
                    None,
                    "API key ausente o inválida",
                    status.HTTP_401_UNAUTHORIZED,
                    key,
                )

        return Depends(dependency)

    enrollment = api_key(enrollment_keys)
    operator = api_key(operator_keys)

    def cp_token(
        cp_id: str, request: Request, authorization: Annotated[str | None, Header()] = None
    ) -> CPRecord:
        keys = (f"cp:{cp_id}", f"ip:{ip(request)}")
        guard(request, *keys)
        token = authorization.removeprefix("Bearer ").strip() if authorization else None
        rec = store.get_cp(cp_id)
        if rec is None:
            raise fail(
                request,
                AuditEvent.AUTH_FAILED,
                cp_id,
                "CP no registrado",
                status.HTTP_404_NOT_FOUND,
                *keys,
            )
        if not verify_token(token, rec.token_hash):
            raise fail(
                request,
                AuditEvent.AUTH_FAILED,
                cp_id,
                "Token inválido",
                status.HTTP_401_UNAUTHORIZED,
                *keys,
            )
        for key in keys:
            lockout.success(key)
        return rec

    authenticated = Depends(cp_token)

    @app.get("/health", tags=["sistema"])
    def health() -> dict[str, Any]:
        ok = store.ping()
        if not ok:
            raise HTTPException(503, "Base de datos no disponible")
        return {"status": "ok", "version": __version__}

    @app.post(
        "/api/v1/charging-points", status_code=201, tags=["alta y baja"], dependencies=[enrollment]
    )
    def register(body: RegisterRequest, request: Request) -> RegisterResponse:
        token = generate_token()
        try:
            store.create_cp(
                body.cp_id, body.location, hash_token(token), vault.seal(generate_key())
            )
        except AlreadyExistsError:
            audit.record(
                AuditEvent.CP_REGISTER_REJECTED,
                ip=ip(request),
                cp_id=body.cp_id,
                reason="Ya registrado",
            )
            raise HTTPException(409, f"{body.cp_id} ya está registrado") from None
        audit.record(
            AuditEvent.CP_REGISTERED, ip=ip(request), cp_id=body.cp_id, location=body.location
        )
        return RegisterResponse(cp_id=body.cp_id, token=token)

    @app.delete("/api/v1/charging-points/{cp_id}", status_code=204, tags=["alta y baja"])
    def unregister(cp_id: str, request: Request, rec: CPRecord = authenticated) -> Response:
        store.delete_cp(rec.id)
        audit.record(AuditEvent.CP_UNREGISTERED, ip=ip(request), cp_id=rec.id, by="cp")
        return Response(status_code=204)

    @app.delete(
        "/api/v1/admin/charging-points/{cp_id}",
        status_code=204,
        tags=["operación"],
        dependencies=[operator],
    )
    def admin_unregister(cp_id: str, request: Request) -> Response:
        if not store.delete_cp(cp_id):
            raise HTTPException(404, "CP no registrado")
        audit.record(AuditEvent.CP_UNREGISTERED, ip=ip(request), cp_id=cp_id, by="operator")
        return Response(status_code=204)

    @app.post("/api/v1/charging-points/{cp_id}/session", tags=["autenticación"])
    def authenticate(request: Request, rec: CPRecord = authenticated) -> SessionResponse:
        """Devuelve la clave simétrica del CP. Si estaba revocada genera una nueva."""
        renewed = False
        version = rec.key_version
        if rec.sealed_key is None:
            key = generate_key()
            try:
                version = store.issue_key(rec.id, vault.seal(key))
            except NotFoundError:
                raise HTTPException(404, "CP no registrado") from None
            renewed = True
            audit.record(AuditEvent.KEY_ISSUED, ip=ip(request), cp_id=rec.id, key_version=version)
        else:
            key = vault.open(rec.sealed_key)
            store.set_registry_status(rec.id, "active")
        audit.record(AuditEvent.AUTH_SUCCESS, ip=ip(request), cp_id=rec.id, key_version=version)
        return SessionResponse(
            cp_id=rec.id, encryption_key=key, key_version=version, renewed=renewed
        )

    @app.put("/api/v1/charging-points/{cp_id}/location", tags=["alta y baja"])
    def change_location(
        body: LocationRequest, request: Request, rec: CPRecord = authenticated
    ) -> CPInfo:
        store.set_location(rec.id, body.location)
        audit.record(
            AuditEvent.CP_LOCATION_CHANGED,
            ip=ip(request),
            cp_id=rec.id,
            previous=rec.location,
            location=body.location,
        )
        updated = store.get_cp(rec.id)
        assert updated is not None
        return CPInfo.of(updated)

    @app.post("/api/v1/charging-points/{cp_id}/token", tags=["autenticación"])
    def rotate_token(request: Request, rec: CPRecord = authenticated) -> RegisterResponse:
        """Sustituye el token del CP por uno nuevo (el anterior deja de valer)."""
        token = generate_token()
        store.set_token_hash(rec.id, hash_token(token))
        audit.record(AuditEvent.CP_TOKEN_ROTATED, ip=ip(request), cp_id=rec.id)
        return RegisterResponse(cp_id=rec.id, token=token)

    @app.get("/api/v1/charging-points", tags=["operación"], dependencies=[operator])
    def list_cps() -> list[CPInfo]:
        return [CPInfo.of(rec) for rec in store.list_cps()]

    @app.get("/api/v1/charging-points/{cp_id}", tags=["operación"], dependencies=[operator])
    def get_cp(cp_id: str) -> CPInfo:
        rec = store.get_cp(cp_id)
        if rec is None:
            raise HTTPException(404, "CP no registrado")
        return CPInfo.of(rec)

    return app
