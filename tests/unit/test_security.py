import pytest

from evcharging.security.crypto import (
    DecryptionError,
    KeyVault,
    constant_time_in,
    decrypt_json,
    encrypt_json,
    generate_key,
    generate_token,
    hash_token,
    verify_token,
)
from evcharging.security.lockout import LockoutTracker


def test_tokens_are_random_and_only_hash_is_needed() -> None:
    t1, t2 = generate_token(), generate_token()
    assert t1 != t2 and len(t1) >= 43
    stored = hash_token(t1)
    assert t1 not in stored
    assert verify_token(t1, stored)
    assert not verify_token(t2, stored)
    assert not verify_token(None, stored)
    assert not verify_token(t1, None)


def test_encrypt_decrypt_and_wrong_key() -> None:
    key = generate_key()
    token = encrypt_json({"cp_id": "CP_01", "energy_kwh": 1.5}, key)
    assert "CP_01" not in token
    assert decrypt_json(token, key) == {"cp_id": "CP_01", "energy_kwh": 1.5}
    with pytest.raises(DecryptionError):
        decrypt_json(token, generate_key())
    with pytest.raises(DecryptionError):
        decrypt_json(token[:-4] + "AAAA", key)


def test_vault_seals_with_master_key() -> None:
    vault = KeyVault(generate_key())
    sealed = vault.seal("secreto")
    assert "secreto" not in sealed
    assert vault.open(sealed) == "secreto"
    with pytest.raises(DecryptionError):
        KeyVault(generate_key()).open(sealed)
    with pytest.raises(ValueError, match="EVC_MASTER_KEY"):
        KeyVault("no-es-una-clave")


def test_constant_time_in() -> None:
    assert constant_time_in("b", ["a", "b"])
    assert not constant_time_in("c", ["a", "b"])
    assert not constant_time_in(None, ["a"])
    assert not constant_time_in("a", [])


def test_lockout_blocks_and_expires() -> None:
    now = [0.0]
    tracker = LockoutTracker(max_failures=3, window_s=60, lockout_s=100, clock=lambda: now[0])
    assert not tracker.failure("cp:1")
    assert not tracker.failure("cp:1")
    assert tracker.failure("cp:1")
    assert tracker.blocked_for("cp:1") == pytest.approx(100)
    assert tracker.blocked_for("cp:2") == 0
    now[0] = 101
    assert tracker.blocked_for("cp:1") == 0


def test_lockout_window_and_success_reset() -> None:
    now = [0.0]
    tracker = LockoutTracker(max_failures=2, window_s=10, lockout_s=100, clock=lambda: now[0])
    tracker.failure("k")
    now[0] = 20  # fuera de la ventana: el fallo anterior ya no cuenta
    assert not tracker.failure("k")
    tracker.success("k")
    assert not tracker.failure("k")
