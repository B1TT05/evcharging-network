"""Arranque del Registry."""

from __future__ import annotations

import logging

import uvicorn

from evcharging.common.config import RegistrySettings, TLSSettings
from evcharging.db.engine import make_engine, upgrade
from evcharging.db.store import Store
from evcharging.registry.api import create_app
from evcharging.security.audit import AuditLogger
from evcharging.security.crypto import KeyVault
from evcharging.security.lockout import LockoutTracker

log = logging.getLogger(__name__)


def run(settings: RegistrySettings, tls: TLSSettings) -> None:
    if settings.master_key is None:
        raise SystemExit("Falta EVC_MASTER_KEY (la misma que usa la Central)")
    if settings.enrollment_key is None:
        raise SystemExit("Falta EVC_ENROLLMENT_KEY: sin ella nadie podría dar de alta CPs")
    if not tls.server_enabled:
        log.warning("Registry SIN TLS: los tokens viajarían en claro. Solo para desarrollo.")
    upgrade(settings.database_url)
    store = Store(make_engine(settings.database_url))
    app = create_app(
        store=store,
        vault=KeyVault(settings.master_key.get_secret_value()),
        audit=AuditLogger("registry", settings.audit_log_path, sink=store.add_audit),
        enrollment_keys=[settings.enrollment_key.get_secret_value()],
        operator_keys=[k.get_secret_value() for k in settings.operator_keys],
        lockout=LockoutTracker(settings.auth_max_failures, 300, settings.auth_lockout_s),
    )
    log.info(
        "Registry en %s://%s:%s",
        "https" if tls.server_enabled else "http",
        settings.host,
        settings.port,
    )
    uvicorn.run(
        app,
        host=settings.host,
        port=settings.port,
        log_level="warning",
        ssl_certfile=str(tls.cert) if tls.server_enabled else None,
        ssl_keyfile=str(tls.key) if tls.server_enabled else None,
        ssl_ca_certs=str(tls.ca) if tls.require_client_cert and tls.ca else None,
        ssl_cert_reqs=2 if tls.require_client_cert else 0,
    )
