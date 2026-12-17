from pathlib import Path

from typer.testing import CliRunner

from evcharging import __version__
from evcharging.cli import app
from evcharging.security.crypto import KeyVault

runner = CliRunner()


def test_version() -> None:
    result = runner.invoke(app, ["version"])
    assert result.exit_code == 0
    assert __version__ in result.stdout


def test_keys_are_generated_once_with_private_permissions(tmp_path: Path) -> None:
    out = tmp_path / "secrets"
    assert runner.invoke(app, ["keys", "--out", str(out)]).exit_code == 0
    master = (out / "master_key").read_text().strip()
    KeyVault(master)  # es una clave Fernet válida
    assert (out / "operator_key").stat().st_mode & 0o077 == 0
    assert runner.invoke(app, ["keys", "--out", str(out)]).exit_code == 0
    assert (out / "master_key").read_text().strip() == master


def test_pki_init(tmp_path: Path) -> None:
    out = tmp_path / "certs"
    result = runner.invoke(
        app,
        [
            "pki",
            "init",
            "--out",
            str(out),
            "--server",
            "central:central,127.0.0.1",
            "--client",
            "cp-01",
        ],
    )
    assert result.exit_code == 0, result.stdout
    assert {p.name for p in out.iterdir()} >= {"ca.pem", "central.pem", "cp-01.pem"}


def test_migrate(tmp_path: Path) -> None:
    url = f"sqlite:///{tmp_path / 'm.db'}"
    assert runner.invoke(app, ["migrate", "--database-url", url]).exit_code == 0
