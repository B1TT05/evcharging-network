from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from evcharging.db.engine import make_engine, upgrade
from evcharging.db.store import Store
from evcharging.security.audit import AuditLogger
from evcharging.security.crypto import KeyVault, generate_key


@pytest.fixture
def db_url(tmp_path: Path) -> str:
    url = f"sqlite:///{tmp_path / 'test.db'}"
    upgrade(url)
    return url


@pytest.fixture
def store(db_url: str) -> Iterator[Store]:
    engine = make_engine(db_url)
    yield Store(engine)
    engine.dispose()


@pytest.fixture
def vault() -> KeyVault:
    return KeyVault(generate_key())


@pytest.fixture
def audit(store: Store, tmp_path: Path) -> AuditLogger:
    return AuditLogger("test", tmp_path / "audit.jsonl", sink=store.add_audit)
