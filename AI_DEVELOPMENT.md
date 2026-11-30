# How Agentic AI was used

This project was built with **Claude Code**, an agentic AI coding tool running in the Claude desktop app, as a development partner. An agentic tool doesn't just suggest code in a chat window. It works in a loop: **plan → write files → run them → read the output → fix → verify**, using a terminal, the file system and a browser.

This document records that process honestly, including what went wrong.

## 1. Requirements and design

I gave the agent the assignment text (use TCP/UDP in the backend, show how the protocol works, use Agentic AI). Before writing any code, it asked two decisions of me:

- **What to build.** It offered four options: a TCP vs UDP comparison lab, an IoT sensor visualizer, a multiplayer mini game, or TCP chat with UDP file transfer. I chose the **comparison lab** because it shows the protocols' behaviour most directly.
- **Which stack.** I chose **Python with only the standard library**, so the professor can run it with a single `python run.py` and nothing to install.

The agent then planned the architecture:

- a separate echo-server process
- a probe engine
- an application-level link emulator, because loopback never loses packets
- a hand-written HTTP + SSE dashboard

## 2. Implementation

The agent wrote the modules one at a time (`protocol.py`, `impair.py`, `servers.py`, `engine.py`, `web.py`, `run.py`, then the frontend). It added comments that explain the networking concept behind each decision, such as why TCP needs length-prefix framing, why `TCP_NODELAY` is set, and why `drain()` matters.

## 3. Bugs the agent found by running its own code

These came up because the agent ran the code and checked the numbers, not because the code failed to compile.

| # | Symptom the agent noticed | Root cause | Fix |
|---|---|---|---|
| 1 | With 30 ms delay and ±10 ms jitter, the **minimum UDP RTT was 5 ms**. That is impossible, since the minimum one-way delay was 20 ms. | On Windows, asyncio's clock (`time.monotonic`) ticks only every **15.6 ms**, and asyncio fires timers up to one tick *early*. | `lab/clock.py`: an event loop driven by `perf_counter()` plus `timeBeginPeriod(1)`. After the fix, the minimum RTT was 21 ms, as expected. |
| 2 | After a test run was killed, port 9000 was **still in use**. | The echo-server child process was orphaned: daemon processes aren't cleaned up when the parent is killed hard. | The server process now watches its parent and exits when the parent dies. |
| 3 | The integration test for emulated delay failed (RTT 24 ms < 38 ms). | The test used the default asyncio loop, so it **reproduced bug #1**. | The tests now run on the same precise loop as the app. The test guards against the bug coming back. |
| 4 | The head-of-line unit test crashed with `pop from empty list`. | The scripted random generator supplied too few values, because `random.uniform()` also calls `random()` internally. | Supplied enough scripted values. |
| 5 | A headless Edge screenshot never finished. | The dashboard keeps a Server-Sent Events connection open, so the page never goes idle. | Used headless Chrome with `--timeout` instead. |

## 4. Verification

- **Smoke test.** The agent started the whole system, queried `/api/state` and checked the statistics: under emulated loss, UDP lost datagrams and TCP retransmitted, with every TCP probe delivered.
- **Automated tests.** 13 `unittest` tests, all passing, including integration tests over real sockets.
- **Browser check.** The agent opened the dashboard in a browser, clicked a preset, ran the throughput test, and inspected the layout at desktop and narrow widths.
- **Screenshot.** The agent captured `docs/screenshot.png` from the running system.

## 5. What I learned and checked myself

The agent wrote most of the code. My job was to choose the direction, review it, and make sure I understand it. I can now explain:

- why the TCP probe line has spikes and gaps never appear, while the UDP line is the opposite
- how `read_frame()` rebuilds messages from TCP's byte stream
- why the UDP bulk test loses packets even on one machine (no flow control, so the receive buffer overflows)
- why measuring time correctly on Windows needed extra work (bug #1)
