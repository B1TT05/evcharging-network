import socket

import pytest

from evcharging.common.protocol import (
    ETX,
    STX,
    FramedConnection,
    FrameReader,
    Message,
    ProtocolError,
    encode_frame,
    lrc,
)


def test_frame_layout_and_lrc() -> None:
    frame = encode_frame("PING")
    assert frame[0] == STX
    assert frame[-2] == ETX
    assert frame[-1] == lrc(b"PING")
    assert frame[1:-2] == b"PING"


def _reader() -> FrameReader:
    a, _ = socket.socketpair()
    return FrameReader(a)


def test_reader_handles_glued_and_split_frames() -> None:
    reader = _reader()
    data = encode_frame("A#1") + encode_frame("B#2") + encode_frame("C")
    assert reader.feed(data[:5]) == []
    assert reader.feed(data[5:9]) == ["A#1"]
    assert reader.feed(data[9:]) == ["B#2", "C"]


def test_reader_skips_garbage_and_flags_bad_lrc() -> None:
    reader = _reader()
    bad = bytearray(encode_frame("STATUS#OK"))
    bad[-1] ^= 0xFF
    assert reader.feed(b"basura" + bytes(bad) + encode_frame("PING")) == [None, "PING"]


def test_reader_supports_utf8() -> None:
    assert _reader().feed(encode_frame("AUTH_KO#Token inválido · ñ")) == [
        "AUTH_KO#Token inválido · ñ"
    ]


def test_reader_rejects_oversized_stream() -> None:
    reader = _reader()
    with pytest.raises(ProtocolError):
        reader.feed(bytes([STX]) + b"x" * 200_000)


def test_encode_rejects_control_bytes() -> None:
    with pytest.raises(ProtocolError):
        encode_frame("a\x03b")


def test_message_roundtrip_and_maxsplit() -> None:
    msg = Message.of("START", "D1", "abc", 0.35)
    assert msg.encode() == "START#D1#abc#0.35"
    decoded = Message.decode("auth#CP_1#tok#en", maxsplit=2)
    assert decoded.kind == "AUTH"
    assert decoded.args == ("CP_1", "tok#en")
    assert decoded.arg(5, "x") == "x"


def test_message_rejects_separator_in_middle_argument() -> None:
    with pytest.raises(ProtocolError):
        Message.of("START", "D#1", "x").encode()


def test_framed_connection_over_socketpair() -> None:
    a, b = socket.socketpair()
    left, right = FramedConnection(a), FramedConnection(b)
    assert left.send(Message.of("PING"))
    assert left.send("STATUS#OK")
    received: list[str | None] = []
    while len(received) < 2:
        received += right.read()
    assert received == ["PING", "STATUS#OK"]
    left.close()
    assert not left.send("PING")
    with pytest.raises(ConnectionError):
        right.read()
