"""A deliberately small HTTP/1.1 server written directly on asyncio TCP streams.

The dashboard itself is another TCP application: the browser opens a TCP
connection, sends an HTTP request as text, and for ``/events`` the connection
stays open and the server keeps pushing Server-Sent Events down it.
No web framework is used, so the whole request/response cycle is visible here.
"""

from __future__ import annotations

import asyncio
import json
import mimetypes
from pathlib import Path

from .engine import Lab

STATIC_DIR = Path(__file__).resolve().parent.parent / "static"
PUSH_INTERVAL = 0.25  # seconds between dashboard updates
MAX_BODY = 64 * 1024

REASONS = {200: "OK", 202: "Accepted", 400: "Bad Request", 404: "Not Found",
           405: "Method Not Allowed", 409: "Conflict", 413: "Payload Too Large", 500: "Internal Server Error"}


class Dashboard:
    def __init__(self, lab: Lab) -> None:
        self.lab = lab
        self.subscribers: set[asyncio.Queue] = set()
        self._bg: set[asyncio.Task] = set()

    # ------------------------------------------------------------ push loop
    async def broadcast_loop(self) -> None:
        while True:
            await asyncio.sleep(PUSH_INTERVAL)
            msg = json.dumps({**self.lab.state(), **self.lab.take_delta()})
            for q in list(self.subscribers):
                if q.full():  # slow browser tab: drop its oldest update
                    q.get_nowait()
                q.put_nowait(msg)

    # ------------------------------------------------------------ HTTP
    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request_line = (await asyncio.wait_for(reader.readline(), 10)).decode("latin-1").strip()
            if not request_line:
                return
            method, target, _version = request_line.split(" ", 2)
            headers = {}
            while True:
                line = (await reader.readline()).decode("latin-1")
                if line in ("\r\n", "\n", ""):
                    break
                k, _, v = line.partition(":")
                headers[k.strip().lower()] = v.strip()
            length = int(headers.get("content-length", "0") or 0)
            if length > MAX_BODY:
                await self._send(writer, 413, {"error": "body too large"})
                return
            body = await reader.readexactly(length) if length else b""
            path = target.split("?", 1)[0]
            await self.route(method, path, body, writer)
        except (asyncio.IncompleteReadError, ConnectionError, asyncio.TimeoutError, ValueError):
            pass
        finally:
            writer.close()

    async def route(self, method: str, path: str, body: bytes, writer) -> None:
        if path == "/events" and method == "GET":
            await self._sse(writer)
        elif path == "/api/state" and method == "GET":
            await self._send(writer, 200, {**self.lab.state(), **self.lab.full_history()})
        elif path == "/api/settings" and method == "POST":
            try:
                data = json.loads(body or b"{}")
                settings = self.lab.update_settings(data)
            except (ValueError, TypeError, KeyError) as exc:
                await self._send(writer, 400, {"error": str(exc)})
                return
            await self._send(writer, 200, settings)
        elif path == "/api/reset" and method == "POST":
            self.lab.reset()
            await self._send(writer, 200, {"ok": True})
        elif path == "/api/throughput" and method == "POST":
            if self.lab.throughput["running"]:
                await self._send(writer, 409, {"error": "a test is already running"})
                return
            try:
                mb = float(json.loads(body or b"{}").get("mb", 10))
            except (ValueError, TypeError, AttributeError):
                await self._send(writer, 400, {"error": "mb must be a number"})
                return
            task = asyncio.create_task(self._run_throughput(mb))
            self._bg.add(task)
            task.add_done_callback(self._bg.discard)
            await self._send(writer, 202, {"started": True, "mb": mb})
        elif method == "GET":
            await self._static(path, writer)
        else:
            await self._send(writer, 405, {"error": "method not allowed"})

    async def _run_throughput(self, mb: float) -> None:
        try:
            await self.lab.run_throughput(mb)
        except Exception:
            pass  # already logged to the dashboard by the engine

    async def _static(self, path: str, writer) -> None:
        rel = "index.html" if path in ("/", "") else path.lstrip("/")
        file = (STATIC_DIR / rel).resolve()
        if STATIC_DIR not in file.parents or not file.is_file():  # blocks ../ traversal
            await self._send(writer, 404, {"error": "not found"})
            return
        ctype = mimetypes.guess_type(file.name)[0] or "application/octet-stream"
        if ctype.startswith("text/") or ctype in ("application/javascript",):
            ctype += "; charset=utf-8"
        await self._raw(writer, 200, file.read_bytes(), ctype)

    async def _sse(self, writer) -> None:
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                     b"Cache-Control: no-cache\r\nConnection: keep-alive\r\n\r\n")
        q: asyncio.Queue = asyncio.Queue(maxsize=40)
        first = json.dumps({**self.lab.state(), **self.lab.full_history()})
        writer.write(f"data: {first}\n\n".encode())
        await writer.drain()
        self.subscribers.add(q)
        try:
            while True:
                msg = await q.get()
                writer.write(f"data: {msg}\n\n".encode())
                await writer.drain()
        except (ConnectionError, OSError):
            pass
        finally:
            self.subscribers.discard(q)

    async def _send(self, writer, status: int, obj) -> None:
        await self._raw(writer, status, json.dumps(obj).encode(), "application/json")

    async def _raw(self, writer, status: int, body: bytes, ctype: str) -> None:
        head = (f"HTTP/1.1 {status} {REASONS.get(status, '')}\r\n"
                f"Content-Type: {ctype}\r\nContent-Length: {len(body)}\r\n"
                f"Cache-Control: no-store\r\nConnection: close\r\n\r\n").encode()
        writer.write(head + body)
        await writer.drain()


async def start_dashboard(lab: Lab, host: str, port: int):
    dash = Dashboard(lab)
    server = await asyncio.start_server(dash.handle, host, port)
    push = asyncio.create_task(dash.broadcast_loop())
    return server, push, dash
