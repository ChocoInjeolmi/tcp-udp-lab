"""High-resolution event loop for accurate emulated delays.

asyncio's default clock is ``time.monotonic()``. On Windows (Python < 3.13)
that clock only ticks every ~15.6 ms, and asyncio fires timers up to one clock
tick *early*. A 20 ms emulated delay could therefore turn into 5 ms and the
latency numbers would be wrong. We fix it by:

1. driving the loop from ``time.perf_counter()`` (sub-microsecond resolution)
2. asking Windows for 1 ms scheduler granularity (``timeBeginPeriod(1)``)
"""

from __future__ import annotations

import asyncio
import sys
import time


def _make_precise(base):
    class PreciseLoop(base):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self._clock_resolution = 1e-6

        def time(self) -> float:
            return time.perf_counter()

    return PreciseLoop


def new_loop() -> asyncio.AbstractEventLoop:
    if sys.platform == "win32":
        try:
            import ctypes
            ctypes.windll.winmm.timeBeginPeriod(1)
        except (OSError, AttributeError):
            pass
        return _make_precise(asyncio.ProactorEventLoop)()
    return _make_precise(asyncio.SelectorEventLoop)()


def run(coro):
    """Like ``asyncio.run`` but with the precise loop."""
    if hasattr(asyncio, "Runner"):  # Python 3.11+
        with asyncio.Runner(loop_factory=new_loop) as runner:
            return runner.run(coro)
    loop = new_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(coro)
    finally:
        try:
            loop.run_until_complete(loop.shutdown_asyncgens())
        finally:
            asyncio.set_event_loop(None)
            loop.close()
