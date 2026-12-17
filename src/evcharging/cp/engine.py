"""EV CP Engine: simula el hardware del punto de recarga.

* Recibe del Monitor (socket local) la clave de cifrado y las órdenes de la
  Central (START, CANCEL, STOP, RESUME...).
* Publica la telemetría **cifrada** en Kafka cada segundo y, al terminar, el
  mensaje final con el que la Central emite el ticket.
* Guarda la sesión en curso en disco: si el Engine cae a mitad de una carga, al
  volver envía el estado final y no se pierde lo ya suministrado.
"""

from __future__ import annotations

import json
import logging
import os
import random
import socket
import threading
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from evcharging.common import topics
from evcharging.common.bus import Publisher
from evcharging.common.protocol import FramedConnection, Kind, Message, ProtocolError
from evcharging.security.crypto import encrypt_json, generate_key

log = logging.getLogger(__name__)


@dataclass
class ActiveSession:
    session_id: str
    driver_id: str
    price_per_kwh: float
    energy_kwh: float = 0.0
    plugged: bool = False
    ended: bool = False
    end_reason: str | None = None


class SessionJournal:
    """Persistencia atómica de la sesión en curso."""

    def __init__(self, state_dir: Path, cp_id: str) -> None:
        self.path = state_dir / f"{cp_id}-engine-session.json"

    def save(self, session: ActiveSession) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(asdict(session)), encoding="utf-8")
        os.replace(tmp, self.path)

    def load(self) -> ActiveSession | None:
        try:
            return ActiveSession(**json.loads(self.path.read_text(encoding="utf-8")))
        except (FileNotFoundError, ValueError, TypeError):
            return None

    def clear(self) -> None:
        self.path.unlink(missing_ok=True)


class Engine:
    def __init__(
        self,
        cp_id: str,
        bus: Publisher,
        journal: SessionJournal,
        power_kw: float = 22.0,
        time_acceleration: float = 60.0,
        flush: Callable[[], bool] | None = None,
    ) -> None:
        self.cp_id = cp_id
        self.bus = bus
        self.journal = journal
        self.power_kw = power_kw
        self.time_acceleration = time_acceleration
        self._flush = flush or (lambda: True)
        self._lock = threading.RLock()
        self.faulted = False
        self.stopped = False
        self.key: str | None = None
        self.key_version = 0
        self._good_key: str | None = None
        self.session: ActiveSession | None = None
        self.notices: list[str] = []
        self.send_to_monitor: Callable[[Message], bool] = lambda _m: False
        self.on_notice: Callable[[str], None] = lambda _t: None
        self.started_at = time.time()
        recovered = journal.load()
        if recovered is not None:
            if not recovered.ended:
                recovered.ended = True
                recovered.end_reason = recovered.end_reason or "Engine reiniciado durante la carga"
            self.session = recovered
            journal.save(recovered)
            self._notice(
                f"Sesión {recovered.session_id[:8]} recuperada tras un reinicio: "
                f"{recovered.energy_kwh:.3f} kWh pendientes de notificar"
            )

    # ------------------------------------------------------------ estado
    def _notice(self, text: str) -> None:
        log.info(text)
        self.notices.append(text)
        del self.notices[:-50]
        self.on_notice(text)

    @property
    def status(self) -> str:
        with self._lock:
            if self.faulted:
                return "KO"
            if self.session is not None and self.session.plugged and not self.session.ended:
                return "CHARGING"
            if self.stopped:
                return "STOPPED"
            if self.session is not None and not self.session.ended:
                return "RESERVED"
            return "OK"

    def state(self) -> dict[str, Any]:
        """Instantánea para el panel del punto de recarga."""
        with self._lock:
            s = self.session
            return {
                "cp_id": self.cp_id,
                "status": self.status,
                "faulted": self.faulted,
                "stopped": self.stopped,
                "power_kw": self.power_kw,
                "has_key": self.key is not None,
                "key_ok": self.key is not None and self.key == self._good_key,
                "key_version": self.key_version,
                "session": None
                if s is None
                else {
                    "session_id": s.session_id,
                    "driver_id": s.driver_id,
                    "price_per_kwh": s.price_per_kwh,
                    "energy_kwh": round(s.energy_kwh, 3),
                    "amount_eur": round(s.energy_kwh * s.price_per_kwh, 2),
                    "plugged": s.plugged,
                    "ended": s.ended,
                    "end_reason": s.end_reason,
                },
                "notices": list(self.notices[-30:]),
            }

    # ------------------------------------------------------------ telemetría
    def _publish(self, session: ActiveSession, ended: bool) -> bool:
        if not self.key:
            return False
        payload: dict[str, Any] = {
            "cp_id": self.cp_id,
            "session_id": session.session_id,
            "driver_id": session.driver_id,
            "energy_kwh": round(session.energy_kwh, 3),
            "ended": ended,
            "ts": time.time(),
        }
        if ended and session.end_reason:
            payload["reason"] = session.end_reason
        envelope = {
            "cp_id": self.cp_id,
            "key_version": self.key_version,
            "ts": payload["ts"],
            "data": encrypt_json(payload, self.key),
        }
        try:
            self.bus.publish(topics.CP_TELEMETRY, envelope, key=self.cp_id)
        except Exception as exc:
            log.warning("No se pudo publicar la telemetría: %s", exc)
            return False
        return True

    def _flush_ended(self) -> None:
        """Intenta entregar el mensaje final; si no puede, queda en el diario."""
        session = self.session
        if session is None or not session.ended:
            return
        if not self.key:
            self.send_to_monitor(Message.of(Kind.NEED_KEY))
            return
        if self._publish(session, ended=True) and self._flush():
            self.journal.clear()
            self.session = None
            self._notice(
                f"Fin de suministro notificado a la Central ({session.energy_kwh:.3f} kWh)"
            )

    def _end(self, reason: str | None) -> None:
        session = self.session
        if session is None or session.ended:
            return
        session.ended = True
        session.end_reason = reason
        self.journal.save(session)
        self._notice(
            f"Suministro finalizado: {session.energy_kwh:.3f} kWh, "
            f"{session.energy_kwh * session.price_per_kwh:.2f} €"
            + (f" ({reason})" if reason else "")
        )
        self._flush_ended()

    def tick(self, seconds: float = 1.0) -> None:
        """Avanza la simulación ``seconds`` segundos reales."""
        with self._lock:
            session = self.session
            if session is None:
                return
            if session.ended:
                self._flush_ended()
                return
            if not session.plugged:
                return
            power = self.power_kw * random.uniform(0.85, 1.0)
            session.energy_kwh += power * seconds * self.time_acceleration / 3600
            self.journal.save(session)
            self._publish(session, ended=False)

    # ------------------------------------------------------------ órdenes del Monitor
    def handle(self, msg: Message) -> None:
        with self._lock:
            if msg.kind == Kind.KEY:
                self.key = self._good_key = msg.arg(0) or None
                self.key_version = int(msg.arg(1, "0") or 0)
                self._notice(f"Clave de cifrado recibida (versión {self.key_version})")
                self._flush_ended()
            elif msg.kind == Kind.START:
                self._start(msg.arg(0), msg.arg(1), float(msg.arg(2, "0") or 0))
            elif msg.kind == Kind.CANCEL:
                if (
                    self.session
                    and self.session.session_id == msg.arg(0)
                    and not self.session.plugged
                ):
                    self.session = None
                    self.journal.clear()
                    self._notice(f"Reserva cancelada: {msg.arg(1)}")
            elif msg.kind == Kind.STOP:
                self.stopped = True
                self._notice("Parado por la Central")
                if self.session and not self.session.ended:
                    if self.session.plugged:
                        self._end("Parada ordenada por la Central")
                    else:
                        self.session = None
                        self.journal.clear()
            elif msg.kind == Kind.RESUME:
                if self.stopped:
                    self._notice("Reanudado por la Central")
                self.stopped = False
            elif msg.kind == Kind.KEY_REVOKED:
                self.key = self._good_key = None
                self._notice("Clave revocada por la Central: esperando una nueva")
            elif msg.kind == Kind.CRYPTO_ERROR:
                self._notice("La Central no entiende nuestros mensajes (clave incorrecta)")
            elif msg.kind == Kind.CRYPTO_OK:
                self._notice("Comunicación cifrada restablecida")

    def _start(self, driver_id: str, session_id: str, price: float) -> None:
        if self.faulted or self.stopped:
            self._notice(f"Reserva de {driver_id} ignorada: el CP no está operativo")
            return
        self._flush_ended()
        if self.session is not None:
            self._notice("Reserva ignorada: hay una sesión en curso o pendiente de notificar")
            return
        self.session = ActiveSession(
            session_id=session_id, driver_id=driver_id, price_per_kwh=price
        )
        self.journal.save(self.session)
        self._notice(f"Reservado para {driver_id}: enchufe el vehículo para empezar")

    # ------------------------------------------------------------ acciones locales
    def plug(self) -> bool:
        with self._lock:
            if self.session is None or self.session.ended or self.faulted or self.stopped:
                self._notice("No hay ninguna reserva activa")
                return False
            if not self.key:
                self._notice("Sin clave de cifrado: no se puede iniciar el suministro")
                self.send_to_monitor(Message.of(Kind.NEED_KEY))
                return False
            self.session.plugged = True
            self.journal.save(self.session)
            self._notice(f"Vehículo enchufado: suministrando a {self.session.driver_id}")
            return True

    def unplug(self) -> bool:
        with self._lock:
            if self.session is None or not self.session.plugged or self.session.ended:
                self._notice("No hay ningún vehículo enchufado")
                return False
            self._end(None)
            return True

    def set_fault(self, faulted: bool) -> None:
        with self._lock:
            if faulted == self.faulted:
                return
            self.faulted = faulted
            self._notice("AVERÍA simulada" if faulted else "Avería reparada")
            if faulted and self.session and not self.session.ended:
                if self.session.plugged:
                    self._end("Avería del punto de recarga")
                else:
                    self.session = None
                    self.journal.clear()

    def corrupt_key(self) -> None:
        """Simula una clave incorrecta (para demostrar la detección en la Central)."""
        with self._lock:
            self.key = generate_key()
            self._notice("Clave INCORRECTA simulada")

    def restore_key(self) -> None:
        with self._lock:
            self.key = self._good_key
            self._notice("Clave correcta restaurada")


class EngineServer:
    """Socket local que atiende al Monitor y le envía el estado cada segundo."""

    def __init__(self, engine: Engine, host: str, port: int) -> None:
        self.engine = engine
        self.host = host
        self.port = port
        self.stop_event = threading.Event()
        self.ready = threading.Event()
        self._current: FramedConnection | None = None
        self._sock: socket.socket | None = None
        engine.send_to_monitor = self._send

    @property
    def connected(self) -> bool:
        """Hay un Monitor conectado al Engine."""
        return self._current is not None

    @property
    def bound_port(self) -> int:
        assert self._sock is not None
        return int(self._sock.getsockname()[1])

    def _send(self, message: Message) -> bool:
        conn = self._current
        return conn.send(message) if conn else False

    def serve_forever(self) -> None:
        sock = socket.create_server((self.host, self.port))
        sock.settimeout(1.0)
        self._sock = sock
        self.ready.set()
        log.info(
            "Engine %s escuchando al Monitor en %s:%s",
            self.engine.cp_id,
            self.host,
            self.bound_port,
        )
        threading.Thread(target=self._status_loop, daemon=True, name="engine-status").start()
        while not self.stop_event.is_set():
            try:
                raw, addr = sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            if self._current is not None:
                self._current.close()
            raw.settimeout(1.0)
            conn = FramedConnection(raw, peer=addr[0])
            self._current = conn
            log.info("Monitor conectado desde %s", addr[0])
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()
        sock.close()

    def _status_loop(self) -> None:
        while not self.stop_event.is_set():
            self._send(Message.of(Kind.STATUS, self.engine.status))
            if self.engine.key is None:
                self._send(Message.of(Kind.NEED_KEY))
            self.stop_event.wait(1.0)

    def _serve(self, conn: FramedConnection) -> None:
        try:
            while not self.stop_event.is_set() and not conn.closed:
                try:
                    frames = conn.read()
                except TimeoutError:
                    continue
                for frame in frames:
                    if frame is None:
                        conn.send(Message.of(Kind.NACK))
                        continue
                    msg = Message.decode(frame)
                    if msg.kind == Kind.PING:
                        conn.send(Message.of(Kind.ACK))
                    elif msg.kind not in (Kind.ACK, Kind.NACK):
                        self.engine.handle(msg)
        except (ConnectionError, OSError, ProtocolError):
            pass
        finally:
            if self._current is conn:
                self._current = None
            conn.close()
            log.warning("Monitor desconectado")


def charging_loop(engine: Engine, stop: threading.Event) -> None:
    while not stop.is_set():
        engine.tick(1.0)
        stop.wait(1.0)


def auto_driver(
    engine: Engine, stop: threading.Event, plug_delay: float, min_s: float, max_s: float
) -> None:
    """Modo demostración: enchufa tras cada reserva y desenchufa al cabo de un rato."""
    while not stop.is_set():
        session = engine.session
        if session is not None and not session.plugged and not session.ended:
            stop.wait(plug_delay)
            if engine.plug():
                stop.wait(random.uniform(min_s, max_s))
                engine.unplug()
        stop.wait(0.5)


HELP = """
Teclas (escriba la letra y pulse Intro):
  E  enchufar vehículo        D  desenchufar (fin del suministro)
  C  simular avería           O  reparar avería
  X  simular clave incorrecta R  restaurar clave correcta
  S  estado                   Q  salir
"""


def keyboard_loop(engine: Engine, stop: threading.Event) -> None:
    print(HELP)
    actions: dict[str, Callable[[], object]] = {
        "E": engine.plug,
        "D": engine.unplug,
        "C": lambda: engine.set_fault(True),
        "O": lambda: engine.set_fault(False),
        "X": engine.corrupt_key,
        "R": engine.restore_key,
    }
    while not stop.is_set():
        try:
            line = input("> ").strip().upper()
        except EOFError:
            stop.wait(3600)
            continue
        if line == "Q":
            stop.set()
        elif line == "S":
            s = engine.session
            print(
                f"Estado: {engine.status} | clave v{engine.key_version}"
                f"{' (sin clave)' if not engine.key else ''}"
                + (
                    f" | sesión {s.session_id[:8]} {s.driver_id} {s.energy_kwh:.3f} kWh"
                    if s
                    else ""
                )
            )
        elif line in actions:
            actions[line]()
        elif line:
            print(HELP)
