"""Servidor TCP (TLS) al que se conectan los Monitores de los CPs."""

from __future__ import annotations

import logging
import socket
import ssl
import threading
import time

from evcharging.central.core import Central
from evcharging.common.protocol import FramedConnection, Kind, Message, ProtocolError

log = logging.getLogger(__name__)

AUTH_DEADLINE_S = 10.0


class MonitorServer:
    def __init__(
        self,
        central: Central,
        host: str,
        port: int,
        tls: ssl.SSLContext | None = None,
    ) -> None:
        self.central = central
        self.host = host
        self.port = port
        self.tls = tls
        self._stop = threading.Event()
        self._sock: socket.socket | None = None
        self.ready = threading.Event()

    @property
    def bound_port(self) -> int:
        assert self._sock is not None
        return int(self._sock.getsockname()[1])

    def serve_forever(self) -> None:
        sock = socket.create_server((self.host, self.port), reuse_port=False)
        sock.settimeout(1.0)
        self._sock = sock
        log.info(
            "Servidor de Monitores en %s:%s (%s)",
            self.host,
            self.bound_port,
            "TLS" if self.tls else "SIN CIFRAR",
        )
        self.ready.set()
        while not self._stop.is_set():
            try:
                conn, addr = sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            threading.Thread(
                target=self._handle,
                args=(conn, addr),
                daemon=True,
                name=f"monitor-{addr[0]}:{addr[1]}",
            ).start()
        sock.close()

    def stop(self) -> None:
        self._stop.set()

    def _wrap(self, conn: socket.socket) -> socket.socket:
        if self.tls is None:
            return conn
        conn.settimeout(AUTH_DEADLINE_S)
        return self.tls.wrap_socket(conn, server_side=True)

    def _handle(self, raw: socket.socket, addr: tuple[str, int]) -> None:
        ip = addr[0]
        try:
            sock = self._wrap(raw)
        except (ssl.SSLError, OSError) as exc:
            log.warning("Handshake TLS fallido desde %s: %s", ip, exc)
            raw.close()
            return
        sock.settimeout(1.0)
        link = FramedConnection(sock, peer=ip)
        cp_id: str | None = None
        connected_at = time.monotonic()
        try:
            while not self._stop.is_set() and not link.closed:
                if cp_id is None and time.monotonic() - connected_at > AUTH_DEADLINE_S:
                    log.warning("%s no se autenticó a tiempo; se cierra", ip)
                    break
                try:
                    frames = link.read()
                except TimeoutError:
                    continue
                for frame in frames:
                    if frame is None:
                        link.send(Message.of(Kind.NACK))
                        continue
                    cp_id = self._dispatch(link, ip, cp_id, frame)
        except (ConnectionError, OSError, ProtocolError):
            pass
        finally:
            if cp_id is not None:
                self.central.disconnected(cp_id, link)
            link.close()

    def _dispatch(
        self, link: FramedConnection, ip: str, cp_id: str | None, frame: str
    ) -> str | None:
        try:
            msg = Message.decode(frame, maxsplit=2)
        except ProtocolError:
            link.send(Message.of(Kind.NACK))
            return cp_id

        if msg.kind == Kind.AUTH:
            claimed, token = msg.arg(0), msg.arg(1)
            if cp_id is not None and claimed != cp_id:
                link.send(Message.of(Kind.AUTH_KO, "La conexión ya pertenece a otro CP"))
                return cp_id
            result = self.central.authenticate(link, claimed, token, ip)
            if not result.ok:
                link.send(Message.of(Kind.AUTH_KO, result.reason or "Rechazado"))
                return cp_id
            link.send(Message.of(Kind.AUTH_OK))
            self.central.after_auth(claimed)
            return claimed

        if cp_id is None:
            link.send(Message.of(Kind.NACK))  # nada se acepta antes de autenticarse
            return None
        if msg.kind == Kind.PING:
            self.central.heartbeat(cp_id)
            link.send(Message.of(Kind.ACK))
        elif msg.kind == Kind.STATUS:
            ok = self.central.engine_status(cp_id, msg.arg(0))
            link.send(Message.of(Kind.ACK if ok else Kind.NACK))
        elif msg.kind in (Kind.ACK, Kind.NACK):
            pass
        else:
            link.send(Message.of(Kind.NACK))
        return cp_id
