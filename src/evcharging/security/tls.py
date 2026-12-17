"""Contextos TLS para sockets y clientes HTTP.

Política: TLS 1.2 como mínimo, verificación del servidor contra la CA propia
y, si se activa, autenticación mutua (mTLS) del cliente.
"""

from __future__ import annotations

import ssl
from pathlib import Path


def server_context(
    cert: Path, key: Path, ca: Path | None = None, require_client_cert: bool = False
) -> ssl.SSLContext:
    ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(certfile=str(cert), keyfile=str(key))
    if require_client_cert:
        if ca is None:
            raise ValueError("mTLS requiere la CA para validar a los clientes (EVC_TLS_CA)")
        ctx.load_verify_locations(cafile=str(ca))
        ctx.verify_mode = ssl.CERT_REQUIRED
    return ctx


def client_context(
    ca: Path | None, cert: Path | None = None, key: Path | None = None
) -> ssl.SSLContext:
    """Cliente que verifica al servidor con ``ca`` (o el almacén del sistema)."""
    ctx = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=str(ca) if ca else None)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    if cert is not None and key is not None:
        ctx.load_cert_chain(certfile=str(cert), keyfile=str(key))
    return ctx
