"""
Length-prefixed JSON TCP framing protocol for CoBuy master-worker communication.
Uses UTF-8 JSON (never pickle) with a 4-byte unsigned big-endian length header.
"""

import json
import socket
import struct
import time
from typing import Any, Dict, Tuple

HEADER_FMT = "!I"
HEADER_SIZE = struct.calcsize(HEADER_FMT)
MAX_MESSAGE_BYTES = 256 * 1024 * 1024  # 256 MB safety cap


def send_msg(sock: socket.socket, payload: Dict[str, Any]) -> Tuple[int, float]:
    """
    Serialize payload to JSON and send over TCP with a 4-byte length prefix.
    Returns (bytes_sent, elapsed_seconds).
    """
    t0 = time.perf_counter()
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    frame = struct.pack(HEADER_FMT, len(body)) + body
    sock.sendall(frame)
    return len(frame), time.perf_counter() - t0


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    chunks = []
    remaining = n
    while remaining > 0:
        chunk = sock.recv(min(remaining, 65536))
        if not chunk:
            raise ConnectionError("Socket closed while reading message")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def recv_msg(sock: socket.socket) -> Tuple[Dict[str, Any], int, float]:
    """
    Receive one length-prefixed JSON message from TCP socket.
    Returns (payload_dict, bytes_received, elapsed_seconds).
    """
    t0 = time.perf_counter()
    header = _recv_exact(sock, HEADER_SIZE)
    (length,) = struct.unpack(HEADER_FMT, header)
    if length > MAX_MESSAGE_BYTES:
        raise ValueError(f"Message length {length} exceeds safety limit")
    body = _recv_exact(sock, length)
    payload = json.loads(body.decode("utf-8"))
    return payload, HEADER_SIZE + length, time.perf_counter() - t0
