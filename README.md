# TCP/UDP Lab

**See the difference between TCP and UDP with your own eyes.** TCP/UDP Lab sends the same probe traffic over a real TCP connection and a real UDP socket at the same time. Both go through one emulated "bad network". A live dashboard shows how each protocol handles loss, delay and jitter.

![TCP/UDP Lab dashboard under the "Congested" preset](docs/screenshot.png)

*Screenshot: the "Congested" preset (8% loss, 60 ms delay, ±25 ms jitter). UDP lost 7.9% of its datagrams (red diamonds), yet the datagrams that did arrive came back in about 61 ms on average. TCP delivered 100%, but its retransmissions and head-of-line blocking show up as the blue spikes of 250 to 740 ms.*

---

## Why I built this

Every networking course says *"TCP is reliable, UDP is fast"*. On a laptop you can't see that, because on `localhost` nothing is ever lost and both protocols look identical. This project turns that sentence into something you can measure:

| Question | What the lab shows |
|---|---|
| What does "reliable" cost? | TCP never loses a probe, but each loss costs a retransmission timeout (RTO) of 200 ms or more |
| Why do games and video calls use UDP? | Under loss, UDP's latency stays flat while TCP's spikes |
| What is head-of-line blocking? | Probes that arrived fine still wait behind a lost one (the "head-of-line waits" counter) |
| What is "connectionless"? | TCP shows a 3-way handshake time; UDP just sends |
| Why does TCP need framing? | The packet anatomy panel shows the extra 2-byte length prefix that turns TCP's byte stream back into messages |
| What happens without flow control? | The bulk test sends a UDP blast that overruns the receiver's buffer and loses packets even on loopback |

## Features

- **Live RTT chart** for TCP and UDP side by side, with each lost UDP datagram marked
- **Per-probe delivery strips**: green means delivered, amber means delivered slowly, red means lost
- **Network condition controls**: packet loss, delay and jitter sliders, plus presets (Perfect LAN, Home Wi-Fi, 4G, Congested, Satellite, Disaster)
- **Statistics per protocol**: average, p95 and max RTT, RFC 3550 jitter, loss %, out-of-order count, retransmissions, head-of-line waits, handshake time
- **Bulk throughput test**: a new TCP connection with flow control compared with a raw UDP blast, showing goodput and delivered %
- **Packet anatomy**: a byte-by-byte hex view of the actual message on the wire, with IP, TCP or UDP, framing, header and payload layers
- **Protocol event log**: human-readable entries such as "seq 530 lost on the link, retransmitted after 220 ms", "UDP datagrams lost (seq 495)" and "3-way handshake took 0.41 ms"
- **No dependencies**: pure Python standard library (`asyncio`, `socket`, `struct`). Even the web server is written by hand on top of TCP streams.

## Quick start

Requirements: **Python 3.10 or newer** (developed and tested on Python 3.12, Windows 11). There is nothing to `pip install`.

```bash
git clone https://github.com/ChocoInjeolmi/tcp-udp-lab.git
cd tcp-udp-lab
python run.py
```

Your browser opens **http://127.0.0.1:8080**. Click a preset such as **Congested** and watch the chart.

Useful options:

```bash
python run.py --loss 5 --delay 40 --jitter 10   # start with impairment already on
python run.py --web-port 8081                   # if port 8080 is taken
python run.py --tcp-port 9100 --udp-port 9101   # if 9000/9001 are taken
python run.py --no-browser                      # don't open a browser automatically
```

### Across two real machines

The echo servers and the dashboard only talk through sockets, so they can run on different computers:

```bash
# Machine A (server). Allow TCP 9000 and UDP 9001 in the firewall.
python run.py --server-only

# Machine B (client + dashboard)
python run.py --target <IP-of-machine-A>
```

On a real Wi-Fi network you will see real jitter, and sometimes real loss, even with the emulator turned off.

## How it works

```
 ┌──────────────────────── process 1: run.py ─────────────────────────┐     ┌──── process 2 ────┐
 │                                                                    │     │                   │
 │  Probe engine (lab/engine.py)        Link emulator (lab/impair.py) │     │ lab/servers.py    │
 │  every 1/rate s:                     ┌────────────────────────┐    │ TCP │                   │
 │    PROBE seq=n ──► TCP ────────────► │ loss? delay? jitter?   │ ───┼────►│ TCP echo  :9000   │
 │    PROBE seq=n ──► UDP ────────────► │ TCP: retransmit after  │ ───┼────►│ UDP echo  :9001   │
 │                                      │  RTO, keep order (HOL) │    │ UDP │                   │
 │  ◄── ECHO: RTT = now - t_send ────── │ UDP: drop or reorder   │ ◄──┼─────│ (echo immediately)│
 │                                      └────────────────────────┘    │     └───────────────────┘
 │  Dashboard (lab/web.py): hand-written HTTP/1.1 + Server-Sent Events│
 └────────────────────────────────┬───────────────────────────────────┘
                                  │ TCP :8080 (HTTP, SSE stream every 250 ms)
                                  ▼
                            Browser (static/)
```

1. **Wire format** (`lab/protocol.py`). Every message has the same 20-byte header (`magic`, `version`, `type`, `flow_id`, `seq`, `t_send`), packed with `struct`.
   - **UDP**: one message is one datagram, and the datagram boundary is the message boundary.
   - **TCP**: the socket is a byte stream, so each message gets a 2-byte length prefix and the receiver uses `readexactly()` to cut the stream back into messages. A unit test feeds a stream in 3-byte chunks to prove that this framing works.
2. **Echo servers** (`lab/servers.py`) run in a **separate OS process**. The TCP server uses `asyncio.start_server` and turns on `TCP_NODELAY` so Nagle's algorithm doesn't batch small echoes. The UDP server is a `DatagramProtocol` with no connection state at all.
3. **Probe engine** (`lab/engine.py`) sends one numbered probe per tick over each protocol and timestamps it with `perf_counter()`.
   - A UDP probe with no echo after 2 s counts as **lost**. If its seq is lower than the highest seq already seen, it counts as **out of order**.
   - TCP probes are never lost. They are delayed instead.
4. **Link emulator** (`lab/impair.py`). On localhost nothing is ever lost, so the client→server path goes through a model of a lossy link:
   - **UDP**: each datagram is dropped with probability *loss*, otherwise delayed by *delay ± jitter*. Different delays can reorder datagrams.
   - **TCP**: a lost segment is retransmitted after an RTO (minimum 200 ms, doubling on each repeat, as in real TCP). The emulated stream is FIFO with non-decreasing delivery times, so every later segment waits behind the retransmitted one. That is **head-of-line blocking**.
5. **Dashboard** (`lab/web.py`, `static/`). The HTTP server is written directly on asyncio TCP streams: it parses the request line, the headers and `Content-Length` itself. `/events` is a long-lived **Server-Sent Events** connection. The browser draws the charts on `<canvas>` without any chart library.

### Where each TCP/UDP concept lives in the code

| Concept | Code |
|---|---|
| 3-way handshake timing | `Lab._tcp_loop` measures `open_connection()` |
| Byte stream and message framing | `protocol.frame()`, `protocol.read_frame()` |
| Nagle's algorithm turned off | `TCP_NODELAY` in `servers.py` and `engine.py` |
| Flow control and back-pressure | `await writer.drain()` in `_bulk_tcp` and `_tcp_sender` |
| Retransmission, RTO back-off | `LinkModel.tcp_plan()` |
| Head-of-line blocking | `LinkModel.tcp_plan()` (`deliver_at = max(...)`) and the FIFO `_tcp_sender` |
| Connectionless datagrams | `UdpEchoServer.datagram_received` (no per-client state for probes) |
| Loss detection with no ACKs | `Lab._sweeper` (timeout-based) |
| Reordering | `Lab._on_udp` (seq lower than the highest seen) |
| No congestion or flow control in UDP | `_bulk_udp`: blast, then compare sent and received counts |
| ICMP "port unreachable" | `_UdpClient.error_received` → event log |

## Experiments to try

1. **Perfect LAN.** Both RTTs are far below 1 ms, so on a clean link the protocols look the same. Note the TCP handshake time in the header.
2. **Congested (8% loss).** UDP's line stays flat but has red gaps. TCP has no gaps but spikes to 250 ms or more. Compare *p95 RTT* in the two cards.
3. **Satellite (280 ms delay).** The RTO grows to about 640 ms, so each lost TCP segment now costs over half a second.
4. **Reordering.** Set the rate to 100/s and jitter to ±50 ms. UDP's *out of order* counter climbs, while TCP's order never changes.
5. **Bulk test, 50 MB.** TCP shows 100.00% delivered. UDP usually loses some datagrams on the same machine because the receiver's socket buffer overflows, which is what "no flow control" means.
6. **Stop the server** while the dashboard runs (kill the server process, or start with `--target` pointing at nothing). TCP reports connection errors immediately, but UDP can't tell, because only the OS's ICMP errors give it a hint.

## Tests

```bash
python -m unittest -v
```

There are 13 tests: protocol round-trip and framing across split reads, loss-rate statistics, TCP ordering and head-of-line blocking in the link model, jitter and percentiles, and integration tests over real loopback sockets. The integration tests check a clean link, a lossy link (UDP loses, TCP delivers everything), the emulated delay, and the throughput test.

## Project structure

```
tcp-udp-lab/
├── run.py              # one-command launcher (servers + dashboard)
├── lab/
│   ├── protocol.py     # 20-byte header, TCP length-prefix framing
│   ├── servers.py      # TCP + UDP echo/sink servers (standalone: python -m lab.servers)
│   ├── engine.py       # probes, statistics, throughput test
│   ├── impair.py       # loss / delay / jitter / RTO / head-of-line model
│   ├── clock.py        # high-resolution asyncio loop (Windows timer fix)
│   └── web.py          # hand-written HTTP/1.1 + Server-Sent Events server
├── static/             # dashboard (HTML, CSS, vanilla JS canvas charts)
├── tests/test_lab.py
├── docs/screenshot.png
└── AI_DEVELOPMENT.md   # how Agentic AI was used to build this
```

## Limitations

- Loss, delay and jitter are **emulated in the application** on the client→server path. The kernel's TCP stack on loopback never really loses anything. The model follows real TCP behaviour (minimum RTO 200 ms, exponential back-off, in-order delivery) but leaves out fast retransmit, SACK and congestion-window dynamics.
- The bulk throughput test is **not** emulated: it uses the real loopback link, so all of its UDP losses are real.
- Loopback throughput numbers measure the speed of your CPU and OS, not of a network.

## Built with Agentic AI

This project was developed with an AI coding agent (Claude Code) as a pair programmer. The agent planned the work, wrote code, ran it, found and fixed its own bugs, and verified the result. See **[AI_DEVELOPMENT.md](AI_DEVELOPMENT.md)** for the full process, including the bugs it found along the way.
