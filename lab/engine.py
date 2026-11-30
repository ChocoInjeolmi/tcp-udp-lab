"""Client-side measurement engine.

Every tick the engine sends one PROBE over TCP and one over UDP to the echo
servers, through the same emulated link, and measures:

* round-trip time (RTT) for every reply
* jitter (RFC 3550 style smoothed RTT variation)
* loss (UDP only - TCP never loses data, it retransmits instead)
* reordering (UDP), retransmissions and head-of-line blocking (TCP)

It can also run a bulk throughput test over both protocols on fresh sockets.
"""

from __future__ import annotations

import asyncio
import collections
import math
import random
import socket
import time

from . import protocol as P
from .impair import LinkModel, LinkSettings

UDP_TIMEOUT = 2.0          # seconds without an echo before a datagram counts as lost
HISTORY_POINTS = 12000     # samples kept for newly connected dashboards
UDP_BULK_CHUNK = 1400      # payload per datagram: fits a 1500-byte Ethernet MTU
TCP_BULK_CHUNK = 32 * 1024


class ProtoStats:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.sent = 0
        self.received = 0
        self.lost = 0
        self.late = 0
        self.out_of_order = 0
        self.retransmits = 0
        self.hol_blocked = 0
        self.rtts: collections.deque = collections.deque(maxlen=600)
        self.last = None
        self.jitter = 0.0
        self._prev = None

    def on_rtt(self, rtt_ms: float) -> None:
        self.received += 1
        self.last = rtt_ms
        self.rtts.append(rtt_ms)
        if self._prev is not None:
            # RFC 3550 interarrival jitter estimator: J += (|D| - J) / 16
            self.jitter += (abs(rtt_ms - self._prev) - self.jitter) / 16
        self._prev = rtt_ms

    def snapshot(self) -> dict:
        r = sorted(self.rtts)

        def pct(p):
            if not r:
                return None
            return r[min(len(r) - 1, int(round(p / 100 * (len(r) - 1))))]

        done = self.received + self.lost
        return {
            "sent": self.sent,
            "received": self.received,
            "lost": self.lost,
            "loss_pct": (100.0 * self.lost / done) if done else 0.0,
            "late": self.late,
            "out_of_order": self.out_of_order,
            "retransmits": self.retransmits,
            "hol_blocked": self.hol_blocked,
            "rtt_last": self.last,
            "rtt_avg": (sum(r) / len(r)) if r else None,
            "rtt_min": r[0] if r else None,
            "rtt_p50": pct(50),
            "rtt_p95": pct(95),
            "rtt_max": r[-1] if r else None,
            "jitter": self.jitter,
        }


class _UdpClient(asyncio.DatagramProtocol):
    def __init__(self, lab: "Lab") -> None:
        self.lab = lab

    def datagram_received(self, data, addr) -> None:
        self.lab._on_udp(data)

    def error_received(self, exc) -> None:
        self.lab._udp_error(exc)


class _BulkUdpClient(asyncio.DatagramProtocol):
    def __init__(self, flow_id: int) -> None:
        self.flow_id = flow_id
        self.result: asyncio.Future = asyncio.get_running_loop().create_future()

    def datagram_received(self, data, addr) -> None:
        try:
            msg = P.Message.unpack(data)
        except P.ProtocolError:
            return
        if msg.type == P.RESULT and msg.flow_id == self.flow_id and not self.result.done():
            self.result.set_result(P.unpack_result(msg.payload))

    def error_received(self, exc) -> None:
        pass


class Lab:
    def __init__(self, host: str, tcp_port: int, udp_port: int, rng: random.Random | None = None) -> None:
        self.host = host
        self.tcp_port = tcp_port
        self.udp_port = udp_port
        self.link = LinkModel(LinkSettings(), rng)
        self.rate_hz = 20.0
        self.payload_size = 64
        self.running = True

        self.tcp = ProtoStats()
        self.udp = ProtoStats()
        self.tcp_state = {"connected": False, "handshake_ms": None, "connects": 0}
        self.udp_state = {"ready": False, "local": None}
        self.throughput = {"running": False, "phase": None, "results": []}

        self.t0 = time.perf_counter()
        self.history: collections.deque = collections.deque(maxlen=HISTORY_POINTS)
        self.events: collections.deque = collections.deque(maxlen=300)
        self._new_samples: list = []
        self._new_events: list = []
        self._event_id = 0
        self._last_packed = {"tcp": None, "udp": None}

        self._new_flow()
        self._udp = None
        self._tcp_writer = None
        self._tcp_queue: collections.deque = collections.deque()
        self._tcp_wakeup: asyncio.Event | None = None
        self._tasks: list = []
        self._agg = {"udp_lost": [], "udp_ooo": [], "tcp_retx": [], "tcp_hol": 0, "udp_late": 0}
        self._last_udp_error = 0.0

    # ------------------------------------------------------------ lifecycle
    def _new_flow(self) -> None:
        self.flow_id = random.getrandbits(32)
        self._udp_seq = 0
        self._tcp_seq = 0
        self._udp_max_rx = -1
        self._udp_pending: dict[int, float] = {}
        self._tcp_pending: dict[int, float] = {}

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        self._tcp_wakeup = asyncio.Event()
        transport, _ = await loop.create_datagram_endpoint(
            lambda: _UdpClient(self), remote_addr=(self.host, self.udp_port))
        self._udp = transport
        local = transport.get_extra_info("sockname")
        self.udp_state = {"ready": True, "local": f"{local[0]}:{local[1]}"}
        self.log("info", "udp", f"UDP socket bound to {local[0]}:{local[1]} - no handshake needed, "
                                f"datagrams go straight to {self.host}:{self.udp_port}")
        self._tasks = [
            asyncio.create_task(self._tcp_loop()),
            asyncio.create_task(self._probe_loop()),
            asyncio.create_task(self._sweeper()),
        ]

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        if self._udp:
            self._udp.close()
        if self._tcp_writer:
            self._tcp_writer.close()

    # ------------------------------------------------------------ events
    def log(self, level: str, proto: str, msg: str) -> None:
        self._event_id += 1
        ev = {"id": self._event_id, "t": round(time.perf_counter() - self.t0, 3),
              "level": level, "proto": proto, "msg": msg}
        self.events.append(ev)
        self._new_events.append(ev)

    def _add_sample(self, proto: str, t_sent: float, rtt_ms: float | None) -> None:
        s = {"t": round(t_sent - self.t0, 3), "p": proto,
             "r": None if rtt_ms is None else round(rtt_ms, 3)}
        self.history.append(s)
        self._new_samples.append(s)

    # ------------------------------------------------------------ settings
    def settings(self) -> dict:
        s = self.link.settings
        return {"loss_pct": round(s.loss * 100, 2), "delay_ms": s.delay_ms, "jitter_ms": s.jitter_ms,
                "rate_hz": self.rate_hz, "payload": self.payload_size, "running": self.running,
                "rto_ms": round(self.link.rto() * 1000)}

    def update_settings(self, d: dict) -> dict:
        def num(key, lo, hi):
            v = float(d[key])
            if math.isnan(v):
                raise ValueError(f"{key} is not a number")
            return min(hi, max(lo, v))

        s = self.link.settings
        changes = []
        if "loss_pct" in d:
            s.loss = num("loss_pct", 0, 50) / 100
            changes.append(f"loss={s.loss * 100:g}%")
        if "delay_ms" in d:
            s.delay_ms = num("delay_ms", 0, 1000)
            changes.append(f"delay={s.delay_ms:g} ms")
        if "jitter_ms" in d:
            s.jitter_ms = num("jitter_ms", 0, 500)
            changes.append(f"jitter=±{s.jitter_ms:g} ms")
        if "rate_hz" in d:
            self.rate_hz = num("rate_hz", 1, 100)
            changes.append(f"rate={self.rate_hz:g}/s")
        if "payload" in d:
            self.payload_size = int(num("payload", 0, 1200))
            changes.append(f"payload={self.payload_size} B")
        if "running" in d:
            self.running = bool(d["running"])
            changes.append("probing resumed" if self.running else "probing paused")
        if changes:
            self.log("info", "lab", "Settings: " + ", ".join(changes))
        return self.settings()

    def reset(self) -> None:
        self._new_flow()  # new flow id: replies still in flight are ignored
        self.tcp.reset()
        self.udp.reset()
        self.history.clear()
        self.link.reset_tcp()
        self.log("info", "lab", "Statistics reset")

    # ------------------------------------------------------------ probing
    def _payload(self) -> bytes:
        return bytes(self.payload_size)

    async def _probe_loop(self) -> None:
        loop = asyncio.get_running_loop()
        next_t = loop.time()
        while True:
            if self.running:
                self._send_udp_probe()
                self._send_tcp_probe()
            next_t += 1.0 / self.rate_hz
            delay = next_t - loop.time()
            if delay < -0.5:  # we fell far behind (e.g. laptop slept): don't burst
                next_t = loop.time()
                delay = 0
            await asyncio.sleep(max(0.0, delay))

    def _send_udp_probe(self) -> None:
        if self._udp is None or self._udp.is_closing():
            return
        self._udp_seq += 1
        seq = self._udp_seq
        t = time.perf_counter()
        packed = P.Message(P.PROBE, self.flow_id, seq, t, self._payload()).pack()
        self._last_packed["udp"] = packed
        self.udp.sent += 1
        self._udp_pending[seq] = t
        fate = self.link.udp_fate()
        if fate is None:
            return  # dropped by the link; we only find out when the echo never comes back
        if fate <= 0:
            self._udp_send(packed)
        else:
            asyncio.get_running_loop().call_later(fate, self._udp_send, packed)

    def _udp_send(self, packed: bytes) -> None:
        if self._udp is not None and not self._udp.is_closing():
            self._udp.sendto(packed)

    def _on_udp(self, data: bytes) -> None:
        try:
            msg = P.Message.unpack(data)
        except P.ProtocolError:
            return
        if msg.type != P.ECHO or msg.flow_id != self.flow_id:
            return
        t_sent = self._udp_pending.pop(msg.seq, None)
        if t_sent is None:
            self.udp.late += 1  # already declared lost
            self._agg["udp_late"] += 1
            return
        rtt = (time.perf_counter() - msg.t_send) * 1000
        if msg.seq < self._udp_max_rx:
            self.udp.out_of_order += 1
            self._agg["udp_ooo"].append(msg.seq)
        else:
            self._udp_max_rx = msg.seq
        self.udp.on_rtt(rtt)
        self._add_sample("udp", t_sent, rtt)

    def _udp_error(self, exc) -> None:
        now = time.perf_counter()
        if now - self._last_udp_error > 5:
            self._last_udp_error = now
            self.log("warn", "udp", f"ICMP error for UDP socket ({exc}). Is the UDP server running? "
                                    "UDP itself can't tell - only the OS reports this.")

    async def _tcp_loop(self) -> None:
        while True:
            t = time.perf_counter()
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(self.host, self.tcp_port), 5)
            except (OSError, asyncio.TimeoutError) as exc:
                self.tcp_state["connected"] = False
                self.log("error", "tcp", f"TCP connect to {self.host}:{self.tcp_port} failed "
                                         f"({exc.__class__.__name__}) - retrying in 2 s")
                await asyncio.sleep(2)
                continue
            hs = (time.perf_counter() - t) * 1000
            sock = writer.get_extra_info("socket")
            if sock is not None:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            local = writer.get_extra_info("sockname")
            self.tcp_state = {"connected": True, "handshake_ms": hs,
                              "connects": self.tcp_state["connects"] + 1,
                              "local": f"{local[0]}:{local[1]}"}
            self.log("info", "tcp", f"Connected {local[0]}:{local[1]} -> {self.host}:{self.tcp_port}. "
                                    f"3-way handshake (SYN, SYN-ACK, ACK) took {hs:.2f} ms")
            self.link.reset_tcp()
            self._tcp_pending.clear()
            self._tcp_queue.clear()
            self._tcp_writer = writer
            sender = asyncio.create_task(self._tcp_sender(writer))
            try:
                while True:
                    self._on_tcp(await P.read_frame(reader))
            except (asyncio.IncompleteReadError, ConnectionError, OSError):
                self.log("error", "tcp", "TCP connection closed by peer - reconnecting")
            finally:
                sender.cancel()
                self._tcp_writer = None
                self.tcp_state["connected"] = False
                writer.close()
            await asyncio.sleep(1)

    def _send_tcp_probe(self) -> None:
        if self._tcp_writer is None:
            return
        self._tcp_seq += 1
        seq = self._tcp_seq
        t = time.perf_counter()
        packed = P.Message(P.PROBE, self.flow_id, seq, t, self._payload()).pack()
        self._last_packed["tcp"] = packed
        self.tcp.sent += 1
        self._tcp_pending[seq] = t
        plan = self.link.tcp_plan(asyncio.get_running_loop().time())
        if plan.retransmits:
            self.tcp.retransmits += plan.retransmits
            self._agg["tcp_retx"].append((seq, plan.retransmits, plan.rto_wait))
        if plan.hol_wait > 0.001:
            self.tcp.hol_blocked += 1
            self._agg["tcp_hol"] += 1
        self._tcp_queue.append((plan.deliver_at, P.frame(packed)))
        self._tcp_wakeup.set()

    async def _tcp_sender(self, writer: asyncio.StreamWriter) -> None:
        """Releases queued frames onto the socket at their emulated delivery
        time. The queue is FIFO and delivery times never decrease, which is
        exactly TCP's in-order guarantee."""
        loop = asyncio.get_running_loop()
        while True:
            if not self._tcp_queue:
                self._tcp_wakeup.clear()
                await self._tcp_wakeup.wait()
                continue
            at, data = self._tcp_queue[0]
            wait = at - loop.time()
            if wait > 0:
                await asyncio.sleep(wait)
                continue
            self._tcp_queue.popleft()
            writer.write(data)
            if writer.transport.get_write_buffer_size() > 64 * 1024:
                await writer.drain()  # flow control: let the kernel catch up

    def _on_tcp(self, raw: bytes) -> None:
        msg = P.Message.unpack(raw)
        if msg.type != P.ECHO or msg.flow_id != self.flow_id:
            return
        t_sent = self._tcp_pending.pop(msg.seq, None)
        if t_sent is None:
            return
        rtt = (time.perf_counter() - msg.t_send) * 1000
        self.tcp.on_rtt(rtt)
        self._add_sample("tcp", t_sent, rtt)

    async def _sweeper(self) -> None:
        """Declares overdue UDP probes lost and batches noisy events."""
        while True:
            await asyncio.sleep(0.25)
            now = time.perf_counter()
            overdue = [s for s, t in self._udp_pending.items() if now - t > UDP_TIMEOUT]
            for seq in overdue:
                t = self._udp_pending.pop(seq)
                self.udp.lost += 1
                self._add_sample("udp", t, None)
                self._agg["udp_lost"].append(seq)
            self._flush_events()

    def _flush_events(self) -> None:
        a = self._agg
        if a["udp_lost"]:
            seqs = a["udp_lost"]
            self.log("loss", "udp", f"{len(seqs)} datagram(s) lost (seq {_seqs(seqs)}). "
                                    "UDP has no ACKs and never retransmits - the data is gone.")
        if a["udp_ooo"]:
            self.log("warn", "udp", f"{len(a['udp_ooo'])} datagram(s) arrived out of order "
                                    f"(seq {_seqs(a['udp_ooo'])}). UDP does not reorder.")
        if a["udp_late"]:
            self.log("warn", "udp", f"{a['udp_late']} echo(es) arrived after the {UDP_TIMEOUT:g} s timeout.")
        for seq, n, wait in a["tcp_retx"][:6]:
            self.log("retx", "tcp", f"seq {seq} lost on the link {n}x -> retransmitted after "
                                    f"{wait * 1000:.0f} ms of RTO timers. Delivered anyway.")
        if len(a["tcp_retx"]) > 6:
            self.log("retx", "tcp", f"... and {len(a['tcp_retx']) - 6} more retransmissions")
        if a["tcp_hol"]:
            self.log("warn", "tcp", f"{a['tcp_hol']} segment(s) arrived fine but waited behind an earlier "
                                    "lost segment (head-of-line blocking).")
        self._agg = {"udp_lost": [], "udp_ooo": [], "tcp_retx": [], "tcp_hol": 0, "udp_late": 0}

    # ------------------------------------------------------------ throughput
    async def run_throughput(self, megabytes: float) -> dict:
        if self.throughput["running"]:
            raise RuntimeError("a throughput test is already running")
        total = int(max(0.1, min(200.0, megabytes)) * 1_000_000)
        self.throughput["running"] = True
        try:
            self.throughput["phase"] = "tcp"
            self.log("info", "tcp", f"Throughput test: sending {total / 1e6:g} MB over a new TCP connection")
            tcp = await self._bulk_tcp(total)
            self.throughput["phase"] = "udp"
            self.log("info", "udp", f"Throughput test: blasting {total / 1e6:g} MB of UDP datagrams")
            udp = await self._bulk_udp(total)
            result = {"size_mb": total / 1e6, "tcp": tcp, "udp": udp,
                      "t": round(time.perf_counter() - self.t0, 3)}
            self.throughput["results"].insert(0, result)
            del self.throughput["results"][5:]
            self.log("info", "lab",
                     f"Throughput: TCP {tcp['mbps']:.1f} Mbit/s, {tcp['delivered_pct']:.1f}% delivered | "
                     f"UDP {udp['mbps']:.1f} Mbit/s goodput, {udp['delivered_pct']:.1f}% delivered")
            return result
        except Exception as exc:
            self.log("error", "lab", f"Throughput test failed: {exc!r}")
            raise
        finally:
            self.throughput["running"] = False
            self.throughput["phase"] = None

    async def _bulk_tcp(self, total: int) -> dict:
        flow = random.getrandbits(32)
        t0 = time.perf_counter()
        reader, writer = await asyncio.wait_for(asyncio.open_connection(self.host, self.tcp_port), 5)
        handshake = (time.perf_counter() - t0) * 1000
        chunk = bytes(TCP_BULK_CHUNK)
        n = math.ceil(total / len(chunk))
        try:
            for i in range(n):
                writer.write(P.frame(P.Message(P.DATA, flow, i, 0.0, chunk).pack()))
                if i % 4 == 3:
                    await writer.drain()  # back-pressure from TCP flow control
            writer.write(P.frame(P.Message(P.END, flow, n, 0.0).pack()))
            await writer.drain()
            raw = await asyncio.wait_for(P.read_frame(reader), 60)
            res = P.unpack_result(P.Message.unpack(raw).payload)
        finally:
            writer.close()
        elapsed = time.perf_counter() - t0
        delivered = res["packets"] * len(chunk)
        return {"handshake_ms": handshake, "packets": n, "received_packets": res["packets"],
                "sent_bytes": n * len(chunk), "delivered_bytes": delivered,
                "delivered_pct": 100.0 * res["packets"] / n, "out_of_order": res["out_of_order"],
                "seconds": elapsed, "mbps": delivered * 8 / elapsed / 1e6}

    async def _bulk_udp(self, total: int) -> dict:
        loop = asyncio.get_running_loop()
        flow = random.getrandbits(32)
        transport, proto = await loop.create_datagram_endpoint(
            lambda: _BulkUdpClient(flow), remote_addr=(self.host, self.udp_port))
        chunk = bytes(UDP_BULK_CHUNK)
        n = math.ceil(total / len(chunk))
        try:
            t0 = time.perf_counter()
            for i in range(n):
                transport.sendto(P.Message(P.DATA, flow, i, 0.0, chunk).pack())
                if i % 64 == 63:
                    await asyncio.sleep(0)
                    # UDP has no flow control; only our own send buffer limits us
                    while transport.get_write_buffer_size() > 1 << 20:
                        await asyncio.sleep(0.001)
            while transport.get_write_buffer_size() > 0:
                await asyncio.sleep(0.001)
            send_time = time.perf_counter() - t0
            res = None
            for _ in range(20):  # END itself may be lost, so repeat it
                transport.sendto(P.Message(P.END, flow, n, 0.0).pack())
                try:
                    res = await asyncio.wait_for(asyncio.shield(proto.result), 0.1)
                    break
                except asyncio.TimeoutError:
                    continue
        finally:
            transport.close()
        if res is None:
            res = {"packets": 0, "out_of_order": 0, "bytes": 0, "duration": 0.0}
        delivered = res["packets"] * len(chunk)
        return {"packets": n, "received_packets": res["packets"],
                "sent_bytes": n * len(chunk), "delivered_bytes": delivered,
                "delivered_pct": 100.0 * res["packets"] / n, "out_of_order": res["out_of_order"],
                "seconds": send_time, "send_mbps": n * len(chunk) * 8 / send_time / 1e6,
                "mbps": delivered * 8 / send_time / 1e6}

    # ------------------------------------------------------------ dashboard
    def take_delta(self) -> dict:
        samples, events = self._new_samples, self._new_events
        self._new_samples, self._new_events = [], []
        return {"samples": samples, "events": events}

    def full_history(self) -> dict:
        return {"samples": list(self.history), "events": list(self.events), "full": True}

    def state(self) -> dict:
        anatomy = {k: P.describe(v, k) for k, v in self._last_packed.items() if v is not None}
        return {
            "now": round(time.perf_counter() - self.t0, 3),
            "target": {"host": self.host, "tcp_port": self.tcp_port, "udp_port": self.udp_port},
            "settings": self.settings(),
            "tcp": {**self.tcp.snapshot(), **self.tcp_state, "queued": len(self._tcp_queue)},
            "udp": {**self.udp.snapshot(), **self.udp_state, "in_flight": len(self._udp_pending)},
            "throughput": self.throughput,
            "anatomy": anatomy,
        }


def _seqs(seqs: list) -> str:
    shown = ", ".join(str(s) for s in seqs[:8])
    return shown + (", ..." if len(seqs) > 8 else "")
