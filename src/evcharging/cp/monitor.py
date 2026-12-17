"""EV CP Monitor: puente entre el Engine (local) y la Central (remota, TLS).

1. Se da de alta en el Registry si no tiene token (con la *enrollment key*).
2. Obtiene del Registry la clave simétrica del CP y se la pasa al Engine.
3. Se autentica en la Central con su token y le reenvía el estado del Engine.
4. Reenvía al Engine las órdenes de la Central. Si la Central revoca la clave,
   pide una nueva al Registry y se re-autentica sin intervención humana.
5. Si pierde al Engine informa de avería (KO); si pierde a la Central
   reconecta con espera exponencial.
"""

from __future__ import annotations

import logging
import socket
import ssl
import threading
import time
from dataclasses import dataclass

from evcharging.common.protocol import FramedConnection, Kind, Message, ProtocolError
from evcharging.cp.registry_client import CredentialStore, RegistryClient, RegistryError, SessionKey

log = logging.getLogger(__name__)


@dataclass
class MonitorConfig:
    cp_id: str
    location: str
    engine_host: str
    engine_port: int
    central_host: str
    central_port: int
    enrollment_key: str | None = None
    heartbeat_interval_s: float = 2.0
    auto_register: bool = True


class Monitor:
    def __init__(
        self,
        config: MonitorConfig,
        registry: RegistryClient,
        credentials: CredentialStore,
        central_tls: ssl.SSLContext | None,
    ) -> None:
        self.config = config
        self.registry = registry
        self.credentials = credentials
        self.central_tls = central_tls
        self.stop_event = threading.Event()
        self.session_key: SessionKey | None = None
        self.engine_status = "KO"
        self._engine: FramedConnection | None = None
        self._central: FramedConnection | None = None
        self._authenticated = threading.Event()
        self._engine_seen = 0.0
        self._key_lock = threading.Lock()
        self.last_error: str | None = None

    # ------------------------------------------------------------ Registry
    def ensure_registered(self) -> str:
        token = self.credentials.load()
        if token:
            return token
        if not (self.config.auto_register and self.config.enrollment_key):
            raise RegistryError(
                f"{self.config.cp_id} no tiene token y no hay enrollment key para darlo de alta"
            )
        token = self.registry.register(
            self.config.cp_id, self.config.location, self.config.enrollment_key
        )
        self.credentials.save(token)
        log.info("%s dado de alta en el Registry (%s)", self.config.cp_id, self.config.location)
        return token

    def refresh_key(self) -> SessionKey:
        with self._key_lock:
            token = self.ensure_registered()
            key = self.registry.authenticate(self.config.cp_id, token)
            self.session_key = key
            log.info(
                "Clave de cifrado v%s obtenida del Registry%s",
                key.version,
                " (nueva)" if key.renewed else "",
            )
            self._send_key_to_engine()
            return key

    def _send_key_to_engine(self) -> None:
        if self.session_key and self._engine:
            self._engine.send(Message.of(Kind.KEY, self.session_key.key, self.session_key.version))

    def _registry_loop(self) -> None:
        delay = 1.0
        while not self.stop_event.is_set() and self.session_key is None:
            try:
                self.refresh_key()
                self.last_error = None
            except RegistryError as exc:
                self.last_error = str(exc)
                log.error("Registry: %s", exc)
                if exc.status in (401, 404, 409):
                    log.error(
                        "Credenciales del CP no válidas. Revise el token en %s o pida "
                        "al operador que lo dé de baja para volver a registrarlo",
                        self.credentials.path,
                    )
                self.stop_event.wait(delay)
                delay = min(delay * 2, 30)

    # ------------------------------------------------------------ Engine
    def _engine_loop(self) -> None:
        delay = 1.0
        while not self.stop_event.is_set():
            try:
                raw = socket.create_connection(
                    (self.config.engine_host, self.config.engine_port), timeout=5
                )
            except OSError:
                self._engine_lost()
                self.stop_event.wait(delay)
                delay = min(delay * 2, 10)
                continue
            delay = 1.0
            raw.settimeout(1.0)
            conn = FramedConnection(raw, peer="engine")
            self._engine = conn
            self._engine_seen = time.monotonic()
            log.info(
                "Conectado al Engine en %s:%s", self.config.engine_host, self.config.engine_port
            )
            self._send_key_to_engine()
            try:
                while not self.stop_event.is_set():
                    if time.monotonic() - self._engine_seen > 5:
                        log.error("El Engine no responde")
                        break
                    try:
                        frames = conn.read()
                    except TimeoutError:
                        continue
                    for frame in frames:
                        if frame is not None:
                            self._from_engine(Message.decode(frame))
            except (ConnectionError, OSError, ProtocolError):
                pass
            finally:
                self._engine = None
                conn.close()
                self._engine_lost()

    def _engine_lost(self) -> None:
        if self.engine_status != "KO":
            log.error("Conexión con el Engine perdida: se informa de AVERÍA a la Central")
        self.engine_status = "KO"
        self._to_central(Message.of(Kind.STATUS, "KO"))

    def _from_engine(self, msg: Message) -> None:
        self._engine_seen = time.monotonic()
        if msg.kind == Kind.STATUS:
            if msg.arg(0) != self.engine_status:
                log.info("Engine: %s -> %s", self.engine_status, msg.arg(0))
            self.engine_status = msg.arg(0)
            self._to_central(msg)
        elif msg.kind == Kind.NEED_KEY:
            self._send_key_to_engine()

    # ------------------------------------------------------------ Central
    def _to_central(self, msg: Message) -> None:
        if self._central and self._authenticated.is_set():
            self._central.send(msg)

    def _connect_central(self) -> FramedConnection:
        raw = socket.create_connection(
            (self.config.central_host, self.config.central_port), timeout=10
        )
        sock: socket.socket = raw
        if self.central_tls is not None:
            sock = self.central_tls.wrap_socket(raw, server_hostname=self.config.central_host)
        sock.settimeout(1.0)
        return FramedConnection(sock, peer="central")

    def _authenticate_central(self, conn: FramedConnection) -> None:
        token = self.credentials.load()
        if not token:
            raise RegistryError("Sin token del Registry")
        conn.send(Message.of(Kind.AUTH, self.config.cp_id, token))

    def _central_loop(self) -> None:
        delay = 1.0
        while not self.stop_event.is_set():
            if self.session_key is None:
                self.stop_event.wait(0.5)
                continue
            try:
                conn = self._connect_central()
            except (OSError, ssl.SSLError) as exc:
                self.last_error = f"Imposible conectar con la Central: {exc}"
                log.error(self.last_error)
                self.stop_event.wait(delay)
                delay = min(delay * 2, 30)
                continue
            self._central = conn
            try:
                self._authenticate_central(conn)
                threading.Thread(target=self._heartbeat, args=(conn,), daemon=True).start()
                while not self.stop_event.is_set() and not conn.closed:
                    try:
                        frames = conn.read()
                    except TimeoutError:
                        continue
                    for frame in frames:
                        if frame is not None:
                            self._from_central(conn, Message.decode(frame, maxsplit=4))
                        if conn.closed:
                            break
                delay = 1.0
            except (ConnectionError, OSError, ProtocolError, RegistryError) as exc:
                log.warning("Conexión con la Central perdida: %s", exc)
            finally:
                self._authenticated.clear()
                self._central = None
                conn.close()
            self.stop_event.wait(delay)
            delay = min(delay * 2, 30)

    def _heartbeat(self, conn: FramedConnection) -> None:
        while not self.stop_event.is_set() and not conn.closed:
            if self._authenticated.is_set():
                conn.send(Message.of(Kind.PING))
                conn.send(Message.of(Kind.STATUS, self.engine_status))
            self.stop_event.wait(self.config.heartbeat_interval_s)

    def _from_central(self, conn: FramedConnection, msg: Message) -> None:
        if msg.kind == Kind.AUTH_OK:
            self._authenticated.set()
            self.last_error = None
            log.info("Autenticado en la Central")
            conn.send(Message.of(Kind.STATUS, self.engine_status))
        elif msg.kind == Kind.AUTH_KO:
            self.last_error = f"Central rechazó la autenticación: {msg.arg(0)}"
            log.error(self.last_error)
            if "revocada" in msg.arg(0).lower():
                threading.Thread(target=self._rekey, args=(conn,), daemon=True).start()
            else:
                conn.close()
        elif msg.kind == Kind.KEY_REVOKED:
            log.warning("La Central ha revocado la clave: se solicita una nueva al Registry")
            if self._engine:
                self._engine.send(msg)
            threading.Thread(target=self._rekey, args=(conn,), daemon=True).start()
        elif msg.kind in (
            Kind.START,
            Kind.CANCEL,
            Kind.STOP,
            Kind.RESUME,
            Kind.CRYPTO_ERROR,
            Kind.CRYPTO_OK,
        ):
            if msg.kind == Kind.CRYPTO_ERROR:
                log.error("La Central no puede descifrar nuestros mensajes")
            if not (self._engine and self._engine.send(msg)):
                log.error("No se pudo entregar %s al Engine", msg.kind)
            conn.send(Message.of(Kind.ACK))

    def _rekey(self, conn: FramedConnection) -> None:
        try:
            self.refresh_key()
            self._authenticate_central(conn)
        except RegistryError as exc:
            log.error("No se pudo renovar la clave: %s", exc)
            self.session_key = None
            conn.close()
            threading.Thread(target=self._registry_loop, daemon=True).start()

    # ------------------------------------------------------------ arranque
    def run(self) -> None:
        threads = [
            threading.Thread(target=self._registry_loop, name="registry", daemon=True),
            threading.Thread(target=self._engine_loop, name="engine", daemon=True),
            threading.Thread(target=self._central_loop, name="central", daemon=True),
        ]
        for t in threads:
            t.start()
        try:
            while not self.stop_event.is_set():
                self.stop_event.wait(1)
        except KeyboardInterrupt:
            self.stop_event.set()
