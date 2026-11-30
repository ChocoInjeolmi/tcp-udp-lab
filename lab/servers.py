"""TCP and UDP echo / sink servers.

Run standalone on any machine:

    python -m lab.servers --host 0.0.0.0 --tcp-port 9000 --udp-port 9001

* PROBE  -> answered immediately with an ECHO (same seq, timestamp, payload)
* DATA   -> counted (throughput test), not answered
* END    -> answered with a RESULT summary of the DATA received for that flow
"""

from __future__ import annotations

import argparse
import asyncio
import socket
import time

from . import clock
from . import protocol as P


class BulkSession:
    """Server-side bookkeeping for one throughput-test flow."""

    def __init__(self) -> None:
        self.nbytes = 0
        self.packets = 0
        self.out_of_order = 0
        self.max_seq = -1
        self.first = None
        self.last = None
        self.touched = time.monotonic()

    def add(self, seq: int, size: int) -> None:
        now = time.perf_counter()
        if self.first is None:
            self.first = now
        self.last = now
        self.touched = time.monotonic()
        self.nbytes += size
        self.packets += 1
        if seq < self.max_seq:
            self.out_of_order += 1
        else:
            self.max_seq = seq

    def result(self) -> bytes:
        duration = (self.last - self.first) if self.first is not None else 0.0
        return P.pack_result(self.nbytes, self.packets, self.out_of_order, duration)


# ----------------------------------------------------------------- UDP
class UdpEchoServer(asyncio.DatagramProtocol):
    def __init__(self, log=print) -> None:
        self.transport = None
        self.sessions: dict[tuple, BulkSession] = {}
        self.peers: set = set()
        self.log = log

    def connection_made(self, transport) -> None:
        self.transport = transport

    def datagram_received(self, data: bytes, addr) -> None:
        try:
            msg = P.Message.unpack(data)
        except P.ProtocolError:
            return  # not ours: UDP servers must tolerate garbage
        if addr not in self.peers:
            self.peers.add(addr)
            self.log(f"[udp] first datagram from {addr[0]}:{addr[1]} (no handshake, no connection)")
        if msg.type == P.PROBE:
            reply = P.Message(P.ECHO, msg.flow_id, msg.seq, msg.t_send, msg.payload)
            self.transport.sendto(reply.pack(), addr)
        elif msg.type == P.DATA:
            key = (addr, msg.flow_id)
            session = self.sessions.get(key)
            if session is None:
                session = self.sessions[key] = BulkSession()
            session.add(msg.seq, len(data))
        elif msg.type == P.END:
            session = self.sessions.get((addr, msg.flow_id), BulkSession())
            reply = P.Message(P.RESULT, msg.flow_id, msg.seq, msg.t_send, session.result())
            self.transport.sendto(reply.pack(), addr)
            self._expire()

    def _expire(self) -> None:
        cutoff = time.monotonic() - 60
        for key in [k for k, s in self.sessions.items() if s.touched < cutoff]:
            del self.sessions[key]

    def error_received(self, exc) -> None:  # e.g. ICMP port unreachable on Windows
        pass


# ----------------------------------------------------------------- TCP
def make_tcp_handler(log=print):
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        sock = writer.get_extra_info("socket")
        if sock is not None:
            # Disable Nagle's algorithm: send small echoes immediately instead of
            # waiting to batch them (otherwise latency would jump by up to ~200 ms).
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        log(f"[tcp] connection accepted from {peer[0]}:{peer[1]} (3-way handshake done)")
        session: BulkSession | None = None
        try:
            while True:
                raw = await P.read_frame(reader)
                msg = P.Message.unpack(raw)
                if msg.type == P.PROBE:
                    reply = P.Message(P.ECHO, msg.flow_id, msg.seq, msg.t_send, msg.payload)
                    writer.write(P.frame(reply.pack()))
                elif msg.type == P.DATA:
                    if session is None:
                        session = BulkSession()
                    session.add(msg.seq, len(raw) + P.TCP_LEN_PREFIX.size)
                elif msg.type == P.END:
                    body = (session or BulkSession()).result()
                    writer.write(P.frame(P.Message(P.RESULT, msg.flow_id, msg.seq, msg.t_send, body).pack()))
                    session = None
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        except P.ProtocolError as exc:
            log(f"[tcp] protocol error from {peer}: {exc}")
        finally:
            log(f"[tcp] connection from {peer[0]}:{peer[1]} closed")
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionError, OSError):
                pass

    return handle


async def start_servers(host: str, tcp_port: int, udp_port: int, log=print):
    loop = asyncio.get_running_loop()
    tcp_server = await asyncio.start_server(make_tcp_handler(log), host, tcp_port)
    udp_transport, udp_protocol = await loop.create_datagram_endpoint(
        lambda: UdpEchoServer(log), local_addr=(host, udp_port))
    return tcp_server, udp_transport, udp_protocol


async def serve_forever(host: str, tcp_port: int, udp_port: int, quiet: bool = False) -> None:
    log = (lambda *_: None) if quiet else (lambda m: print(m, flush=True))
    tcp_server, udp_transport, _ = await start_servers(host, tcp_port, udp_port, log)
    tcp_addr = tcp_server.sockets[0].getsockname()
    udp_addr = udp_transport.get_extra_info("sockname")
    print(f"[server] TCP echo listening on {tcp_addr[0]}:{tcp_addr[1]}", flush=True)
    print(f"[server] UDP echo listening on {udp_addr[0]}:{udp_addr[1]}", flush=True)
    async with tcp_server:
        await tcp_server.serve_forever()


def run_in_process(host: str, tcp_port: int, udp_port: int, quiet: bool = True) -> None:
    """Entry point for multiprocessing (must be a top-level function on Windows)."""
    import multiprocessing

    parent = multiprocessing.parent_process()

    async def with_watchdog():
        server = asyncio.create_task(serve_forever(host, tcp_port, udp_port, quiet))
        # Exit if the dashboard process dies without cleaning up (e.g. killed),
        # so we never leave an orphan holding the ports.
        while parent is None or parent.is_alive():
            if server.done():
                return server.result()
            await asyncio.sleep(1)
        server.cancel()

    try:
        clock.run(with_watchdog())
    except KeyboardInterrupt:
        pass


def main_with(host: str, tcp_port: int, udp_port: int) -> None:
    try:
        clock.run(serve_forever(host, tcp_port, udp_port))
    except KeyboardInterrupt:
        print("\n[server] stopped")


def main() -> None:
    ap = argparse.ArgumentParser(description="TCP/UDP Lab echo servers")
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--tcp-port", type=int, default=9000)
    ap.add_argument("--udp-port", type=int, default=9001)
    args = ap.parse_args()
    main_with(args.host, args.tcp_port, args.udp_port)


if __name__ == "__main__":
    main()
