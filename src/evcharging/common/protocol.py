"""Protocolo de tramas sobre TCP: ``<STX><DATA><ETX><LRC>``.

* ``STX`` (0x02) y ``ETX`` (0x03) delimitan la trama.
* ``DATA`` es texto UTF-8 con la forma ``TIPO#arg1#arg2...``.
* ``LRC`` es el XOR de todos los bytes de ``DATA``; detecta corrupción.

TCP es un flujo de bytes: un ``recv`` puede traer varias tramas pegadas o
media trama. :class:`FrameReader` acumula en un buffer y solo entrega tramas
completas. Una trama con LRC incorrecto se entrega como ``None`` para que el
receptor responda ``NACK``.
"""

from __future__ import annotations

import contextlib
import socket
import threading
from collections.abc import Iterator
from dataclasses import dataclass

STX = 0x02
ETX = 0x03
ENCODING = "utf-8"
SEPARATOR = "#"
MAX_FRAME_BYTES = 64 * 1024


class ProtocolError(Exception):
    """Trama imposible de procesar (demasiado grande o mal formada)."""


def lrc(data: bytes) -> int:
    value = 0
    for byte in data:
        value ^= byte
    return value


def encode_frame(payload: str) -> bytes:
    data = payload.encode(ENCODING)
    if STX in data or ETX in data:
        raise ProtocolError("El contenido no puede incluir los bytes STX/ETX")
    if len(data) > MAX_FRAME_BYTES:
        raise ProtocolError("Trama demasiado grande")
    return bytes([STX]) + data + bytes([ETX, lrc(data)])


@dataclass(frozen=True, slots=True)
class Message:
    """Mensaje de aplicación: ``kind`` y argumentos posicionales."""

    kind: str
    args: tuple[str, ...] = ()

    @classmethod
    def of(cls, kind: str, *args: object) -> Message:
        return cls(kind, tuple(str(a) for a in args))

    def encode(self) -> str:
        for arg in self.args:
            if SEPARATOR in arg and arg is not self.args[-1]:
                raise ProtocolError(f"Argumento con '{SEPARATOR}': {arg!r}")
        return SEPARATOR.join((self.kind, *self.args))

    @classmethod
    def decode(cls, payload: str, maxsplit: int = -1) -> Message:
        parts = payload.split(SEPARATOR, maxsplit) if maxsplit >= 0 else payload.split(SEPARATOR)
        kind = parts[0].strip().upper()
        if not kind:
            raise ProtocolError("Mensaje vacío")
        return cls(kind, tuple(parts[1:]))

    def arg(self, index: int, default: str = "") -> str:
        return self.args[index] if index < len(self.args) else default


class FrameReader:
    """Extrae tramas completas de un socket (bloqueante)."""

    def __init__(self, sock: socket.socket, bufsize: int = 4096) -> None:
        self._sock = sock
        self._bufsize = bufsize
        self._buffer = bytearray()

    def read(self) -> list[str | None]:
        """Lee del socket y devuelve 0..n tramas.

        Lanza :class:`ConnectionError` si el otro extremo cerró y
        ``TimeoutError`` si el socket tiene timeout y no llegó nada.
        """
        chunk = self._sock.recv(self._bufsize)
        if not chunk:
            raise ConnectionError("Conexión cerrada por el otro extremo")
        return self.feed(chunk)

    def feed(self, chunk: bytes) -> list[str | None]:
        self._buffer.extend(chunk)
        if len(self._buffer) > 2 * MAX_FRAME_BYTES:
            self._buffer.clear()
            raise ProtocolError("Buffer desbordado: el emisor no respeta el protocolo")
        return list(self._extract())

    def _extract(self) -> Iterator[str | None]:
        while True:
            start = self._buffer.find(STX)
            if start < 0:
                self._buffer.clear()
                return
            if start > 0:
                del self._buffer[:start]
            end = self._buffer.find(ETX, 1)
            if end < 0 or len(self._buffer) < end + 2:
                return
            data = bytes(self._buffer[1:end])
            checksum = self._buffer[end + 1]
            del self._buffer[: end + 2]
            if lrc(data) != checksum:
                yield None
                continue
            try:
                yield data.decode(ENCODING)
            except UnicodeDecodeError:
                yield None


class FramedConnection:
    """Socket con envío serializado (varios hilos pueden enviar a la vez)."""

    def __init__(self, sock: socket.socket, peer: str = "") -> None:
        self.sock = sock
        self.peer = peer
        self.reader = FrameReader(sock)
        self._send_lock = threading.Lock()
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    def send(self, message: Message | str) -> bool:
        payload = message.encode() if isinstance(message, Message) else message
        frame = encode_frame(payload)
        with self._send_lock:
            if self._closed:
                return False
            try:
                self.sock.sendall(frame)
            except OSError:
                return False
        return True

    def read(self) -> list[str | None]:
        return self.reader.read()

    def close(self) -> None:
        with self._send_lock:
            if self._closed:
                return
            self._closed = True
        with contextlib.suppress(OSError):
            self.sock.shutdown(socket.SHUT_RDWR)
        self.sock.close()


class Kind:
    """Tipos de mensaje de los sockets Monitor<->Central y Monitor<->Engine."""

    # Monitor -> Central
    AUTH = "AUTH"  # AUTH#<cp_id>#<token>
    PING = "PING"
    STATUS = "STATUS"  # STATUS#<OK|KO|STOPPED|RESERVED|CHARGING>
    # Central -> Monitor
    AUTH_OK = "AUTH_OK"
    AUTH_KO = "AUTH_KO"  # AUTH_KO#<motivo>
    START = "START"  # START#<driver_id>#<session_id>#<precio>
    CANCEL = "CANCEL"  # CANCEL#<session_id>#<motivo>
    STOP = "STOP"
    RESUME = "RESUME"
    KEY_REVOKED = "KEY_REVOKED"
    CRYPTO_ERROR = "CRYPTO_ERROR"
    CRYPTO_OK = "CRYPTO_OK"
    # Monitor -> Engine
    KEY = "KEY"  # KEY#<clave>#<versión>
    # Engine -> Monitor
    NEED_KEY = "NEED_KEY"
    # Ambos sentidos
    ACK = "ACK"
    NACK = "NACK"
