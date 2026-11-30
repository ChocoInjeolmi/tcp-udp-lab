"""TCP/UDP Lab - start everything with one command.

    python run.py                      # local demo: servers + dashboard
    python run.py --server-only        # only the echo servers (run on machine A)
    python run.py --target 192.168.0.12  # dashboard against servers on machine A

Then open http://127.0.0.1:8080 (opened automatically).
"""

from __future__ import annotations

import argparse
import asyncio
import multiprocessing
import socket
import sys
import time
import webbrowser

from lab import clock, servers
from lab.engine import Lab
from lab.web import start_dashboard


def wait_for_port(host: str, port: int, timeout: float = 10.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.1)
    return False


async def main_async(args) -> None:
    lab = Lab(args.target, args.tcp_port, args.udp_port)
    if args.loss or args.delay or args.jitter:
        lab.update_settings({"loss_pct": args.loss, "delay_ms": args.delay, "jitter_ms": args.jitter})
    await lab.start()
    server, push, _ = await start_dashboard(lab, args.web_host, args.web_port)
    url = f"http://{'127.0.0.1' if args.web_host in ('0.0.0.0', '') else args.web_host}:{args.web_port}"
    print(f"[dashboard] {url}", flush=True)
    print("[dashboard] press Ctrl+C to stop", flush=True)
    if not args.no_browser:
        webbrowser.open(url)
    try:
        async with server:
            await server.serve_forever()
    finally:
        push.cancel()
        await lab.stop()


def main() -> None:
    ap = argparse.ArgumentParser(description="TCP vs UDP live lab")
    ap.add_argument("--target", default="127.0.0.1",
                    help="host running the echo servers (default: start them locally)")
    ap.add_argument("--tcp-port", type=int, default=9000)
    ap.add_argument("--udp-port", type=int, default=9001)
    ap.add_argument("--web-host", default="127.0.0.1", help="dashboard bind address")
    ap.add_argument("--web-port", type=int, default=8080)
    ap.add_argument("--server-only", action="store_true", help="run only the TCP/UDP echo servers")
    ap.add_argument("--server-host", default="0.0.0.0", help="bind address for the echo servers")
    ap.add_argument("--loss", type=float, default=0, help="initial emulated loss in percent")
    ap.add_argument("--delay", type=float, default=0, help="initial emulated one-way delay in ms")
    ap.add_argument("--jitter", type=float, default=0, help="initial emulated jitter in ms")
    ap.add_argument("--no-browser", action="store_true")
    args = ap.parse_args()

    if args.server_only:
        servers.main_with(args.server_host, args.tcp_port, args.udp_port)
        return

    proc = None
    if args.target in ("127.0.0.1", "localhost"):
        # The servers run in their own OS process, so the two sides really only
        # talk to each other through sockets, like two machines would.
        proc = multiprocessing.Process(
            target=servers.run_in_process,
            args=("127.0.0.1", args.tcp_port, args.udp_port), daemon=True)
        proc.start()
        if not wait_for_port("127.0.0.1", args.tcp_port):
            print(f"[error] echo servers did not start - is port {args.tcp_port} or "
                  f"{args.udp_port} already in use? Try --tcp-port/--udp-port.", file=sys.stderr)
            proc.terminate()
            sys.exit(1)
        print(f"[server] TCP echo on 127.0.0.1:{args.tcp_port}, UDP echo on 127.0.0.1:{args.udp_port} "
              f"(pid {proc.pid})", flush=True)
    try:
        clock.run(main_async(args))
    except KeyboardInterrupt:
        print("\nstopped")
    except OSError as exc:
        print(f"[error] {exc}. Is port {args.web_port} in use? Try --web-port 8081.", file=sys.stderr)
        sys.exit(1)
    finally:
        if proc is not None:
            proc.terminate()


if __name__ == "__main__":
    main()
