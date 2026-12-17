import socket
import ssl
import threading
from pathlib import Path

import pytest

from evcharging.security import pki
from evcharging.security.tls import client_context, server_context


@pytest.fixture(scope="module")
def certs(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out = tmp_path_factory.mktemp("certs")
    pki.create_ca(out)
    pki.issue(out, "central", ["localhost", "127.0.0.1"])
    pki.issue(out, "cp-client", client=True)
    return out


def _echo_server(ctx: ssl.SSLContext) -> tuple[int, threading.Thread]:
    srv = socket.create_server(("127.0.0.1", 0))
    port = srv.getsockname()[1]

    def run() -> None:
        conn, _ = srv.accept()
        try:
            with ctx.wrap_socket(conn, server_side=True) as tls:
                tls.sendall(tls.recv(100))
        except (ssl.SSLError, OSError):
            pass
        finally:
            srv.close()

    t = threading.Thread(target=run, daemon=True)
    t.start()
    return port, t


def test_private_keys_are_private(certs: Path) -> None:
    assert (certs / "ca-key.pem").stat().st_mode & 0o077 == 0
    assert (certs / "central-key.pem").stat().st_mode & 0o077 == 0


def test_tls_roundtrip_verifies_server(certs: Path) -> None:
    port, t = _echo_server(server_context(certs / "central.pem", certs / "central-key.pem"))
    ctx = client_context(certs / "ca.pem")
    with (
        socket.create_connection(("127.0.0.1", port)) as raw,
        ctx.wrap_socket(raw, server_hostname="localhost") as tls,
    ):
        tls.sendall(b"hola")
        assert tls.recv(100) == b"hola"
        assert tls.version() in ("TLSv1.2", "TLSv1.3")
    t.join(2)


def test_client_rejects_wrong_hostname(certs: Path) -> None:
    port, t = _echo_server(server_context(certs / "central.pem", certs / "central-key.pem"))
    ctx = client_context(certs / "ca.pem")
    with (
        socket.create_connection(("127.0.0.1", port)) as raw,
        pytest.raises(ssl.SSLCertVerificationError),
    ):
        ctx.wrap_socket(raw, server_hostname="evil.example")
    t.join(2)


def test_client_rejects_untrusted_ca(certs: Path, tmp_path: Path) -> None:
    other = tmp_path / "other"
    pki.create_ca(other)
    port, t = _echo_server(server_context(certs / "central.pem", certs / "central-key.pem"))
    with (
        socket.create_connection(("127.0.0.1", port)) as raw,
        pytest.raises(ssl.SSLCertVerificationError),
    ):
        client_context(other / "ca.pem").wrap_socket(raw, server_hostname="localhost")
    t.join(2)


def test_mtls_requires_client_certificate(certs: Path) -> None:
    server = server_context(
        certs / "central.pem", certs / "central-key.pem", certs / "ca.pem", require_client_cert=True
    )
    port, t = _echo_server(server)
    with (
        socket.create_connection(("127.0.0.1", port)) as raw,
        client_context(certs / "ca.pem").wrap_socket(raw, server_hostname="localhost") as tls,
    ):
        with pytest.raises((ssl.SSLError, ConnectionError, OSError)):
            tls.sendall(b"x")
            if not tls.recv(10):
                raise ConnectionError
    t.join(2)

    port, t = _echo_server(server)
    ctx = client_context(certs / "ca.pem", certs / "cp-client.pem", certs / "cp-client-key.pem")
    with (
        socket.create_connection(("127.0.0.1", port)) as raw,
        ctx.wrap_socket(raw, server_hostname="localhost") as tls,
    ):
        tls.sendall(b"ok")
        assert tls.recv(10) == b"ok"
    t.join(2)


def test_mtls_without_ca_is_a_configuration_error(certs: Path) -> None:
    with pytest.raises(ValueError, match="mTLS"):
        server_context(certs / "central.pem", certs / "central-key.pem", require_client_cert=True)
