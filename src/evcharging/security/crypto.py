"""Primitivas criptográficas.

* **Tokens de CP**: 256 bits aleatorios. En BD solo se guarda su SHA-256
  (al ser aleatorios y largos no necesitan un KDF lento como las contraseñas).
* **Claves de sesión de CP**: Fernet (AES-128-CBC + HMAC-SHA256), una por CP.
  Cifran la telemetría extremo a extremo Engine -> Central a través de Kafka.
* **Cifrado en reposo**: las claves de CP se guardan en BD cifradas con la
  *master key* (otra clave Fernet que solo conocen Central y Registry).
"""

from __future__ import annotations

import hashlib
import hmac
import json
import secrets
from typing import Any

from cryptography.fernet import Fernet, InvalidToken


class DecryptionError(Exception):
    """Clave incorrecta, mensaje manipulado o caducado."""


def generate_token() -> str:
    return secrets.token_urlsafe(32)


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def verify_token(token: str | None, stored_hash: str | None) -> bool:
    if not token or not stored_hash:
        return False
    return hmac.compare_digest(hash_token(token), stored_hash)


def constant_time_in(candidate: str | None, allowed: list[str]) -> bool:
    """``candidate in allowed`` sin filtrar información por tiempos."""
    if not candidate:
        return False
    found = False
    for value in allowed:
        found |= hmac.compare_digest(candidate.encode(), value.encode())
    return found


def generate_key() -> str:
    return Fernet.generate_key().decode("ascii")


def encrypt_json(payload: dict[str, Any], key: str) -> str:
    data = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return Fernet(key.encode("ascii")).encrypt(data).decode("ascii")


def decrypt_json(token: str, key: str, ttl: int | None = None) -> dict[str, Any]:
    try:
        raw = Fernet(key.encode("ascii")).decrypt(token.encode("ascii"), ttl=ttl)
    except (InvalidToken, ValueError, TypeError) as exc:
        raise DecryptionError("Mensaje no comprensible") from exc
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise DecryptionError("Contenido inesperado")
    return value


class KeyVault:
    """Cifra/descifra secretos en reposo con la master key."""

    def __init__(self, master_key: str) -> None:
        try:
            self._fernet = Fernet(master_key.encode("ascii"))
        except (ValueError, TypeError) as exc:
            raise ValueError("EVC_MASTER_KEY no es una clave Fernet válida") from exc

    def seal(self, secret: str) -> str:
        return self._fernet.encrypt(secret.encode("utf-8")).decode("ascii")

    def open(self, sealed: str) -> str:
        try:
            return self._fernet.decrypt(sealed.encode("ascii")).decode("utf-8")
        except InvalidToken as exc:
            raise DecryptionError("No se puede abrir el secreto: master key distinta") from exc
