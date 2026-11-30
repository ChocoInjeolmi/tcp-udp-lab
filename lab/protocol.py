"""Wire format shared by the TCP and UDP paths.

Every message starts with the same 20-byte header so the two transports can be
compared fairly. The only difference is how the bytes travel:

* UDP: one message == one datagram. The datagram boundary *is* the message
  boundary, so no extra framing is needed (but delivery is not guaranteed).
* TCP: the socket is a continuous byte stream with no message boundaries, so we
  prefix every message with a 2-byte length ("length-prefixed framing").

Header layout (network byte order, struct format ``!2sBBIId``)::

    0      2    3    4         8         12                20
    +------+----+----+---------+---------+-----------------+
    | 'NL' |ver |type| flow_id |   seq   |  t_send (float64)| payload ...
    +------+----+----+---------+---------+-----------------+
"""

from __future__ import annotations

import struct
from dataclasses import dataclass

MAGIC = b"NL"
VERSION = 1

HEADER = struct.Struct("!2sBBIId")
HEADER_SIZE = HEADER.size  # 20 bytes
TCP_LEN_PREFIX = struct.Struct("!H")  # 2-byte frame length for TCP framing
MAX_FRAME = 65535

# Message types
PROBE = 1   # client -> server, asks for an echo (latency measurement)
ECHO = 2    # server -> client, reply to PROBE (payload copied back)
DATA = 3    # client -> server, bulk throughput data (not echoed)
END = 4     # client -> server, end of a bulk transfer
RESULT = 5  # server -> client, summary of what the server received

TYPE_NAMES = {PROBE: "PROBE", ECHO: "ECHO", DATA: "DATA", END: "END", RESULT: "RESULT"}

# RESULT payload: bytes received, packets received, out-of-order packets,
# seconds between first and last DATA packet as seen by the server.
RESULT_BODY = struct.Struct("!QIId")


class ProtocolError(ValueError):
    pass


@dataclass
class Message:
    type: int
    flow_id: int
    seq: int
    t_send: float
    payload: bytes = b""

    def pack(self) -> bytes:
        return HEADER.pack(MAGIC, VERSION, self.type, self.flow_id, self.seq, self.t_send) + self.payload

    @classmethod
    def unpack(cls, data: bytes) -> "Message":
        if len(data) < HEADER_SIZE:
            raise ProtocolError(f"message too short: {len(data)} bytes")
        magic, version, mtype, flow_id, seq, t_send = HEADER.unpack_from(data)
        if magic != MAGIC:
            raise ProtocolError(f"bad magic {magic!r}")
        if version != VERSION:
            raise ProtocolError(f"unsupported version {version}")
        return cls(mtype, flow_id, seq, t_send, bytes(data[HEADER_SIZE:]))


def frame(packed: bytes) -> bytes:
    """Wrap a packed message for the TCP byte stream."""
    if len(packed) > MAX_FRAME:
        raise ProtocolError("frame too large")
    return TCP_LEN_PREFIX.pack(len(packed)) + packed


async def read_frame(reader) -> bytes:
    """Read exactly one length-prefixed frame from an asyncio StreamReader.

    ``readexactly`` is what turns TCP's byte stream back into messages: a
    single ``recv`` may return half a message or three messages glued together.
    """
    prefix = await reader.readexactly(TCP_LEN_PREFIX.size)
    (length,) = TCP_LEN_PREFIX.unpack(prefix)
    return await reader.readexactly(length)


def pack_result(nbytes: int, packets: int, out_of_order: int, duration: float) -> bytes:
    return RESULT_BODY.pack(nbytes, packets, out_of_order, duration)


def unpack_result(payload: bytes) -> dict:
    nbytes, packets, ooo, duration = RESULT_BODY.unpack_from(payload)
    return {"bytes": nbytes, "packets": packets, "out_of_order": ooo, "duration": duration}


def describe(packed: bytes, transport: str) -> dict:
    """Break a packed message into labelled fields for the dashboard's
    'packet anatomy' panel."""
    msg = Message.unpack(packed)
    fields = [
        {"name": "magic", "bytes": packed[0:2].hex(" "), "value": MAGIC.decode()},
        {"name": "version", "bytes": packed[2:3].hex(" "), "value": str(VERSION)},
        {"name": "type", "bytes": packed[3:4].hex(" "), "value": TYPE_NAMES.get(msg.type, str(msg.type))},
        {"name": "flow_id", "bytes": packed[4:8].hex(" "), "value": str(msg.flow_id)},
        {"name": "seq", "bytes": packed[8:12].hex(" "), "value": str(msg.seq)},
        {"name": "t_send", "bytes": packed[12:20].hex(" "), "value": f"{msg.t_send:.6f}"},
        {"name": "payload", "bytes": packed[20:36].hex(" ") + (" …" if len(msg.payload) > 16 else ""),
         "value": f"{len(msg.payload)} bytes"},
    ]
    if transport == "tcp":
        fields.insert(0, {"name": "length", "bytes": TCP_LEN_PREFIX.pack(len(packed)).hex(" "),
                          "value": f"{len(packed)} (TCP framing)"})
    return {"transport": transport, "total": len(packed) + (2 if transport == "tcp" else 0), "fields": fields}
