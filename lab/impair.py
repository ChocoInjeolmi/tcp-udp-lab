"""Network impairment emulator ("bad network in a box").

On localhost nothing is ever lost or delayed, which makes TCP and UDP look
identical. This module puts an emulated lossy link on the *client -> server*
path so the difference becomes visible:

* UDP has no recovery. A datagram that the link drops is simply gone, and
  datagrams with different random delays can arrive out of order.
* TCP sits on the same lossy link, but it is a reliable, in-order byte stream.
  A lost segment is retransmitted after a retransmission timeout (RTO, doubled
  on every further loss), and every message *behind* it has to wait, because
  TCP must hand data to the application in order (head-of-line blocking).

The emulator decides each message's fate; the sockets underneath are real.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, asdict

MIN_RTO = 0.200     # seconds; Linux uses a 200 ms minimum RTO
MAX_RETRIES = 8


@dataclass
class LinkSettings:
    loss: float = 0.0       # probability (0..1) that a packet is dropped by the link
    delay_ms: float = 0.0   # base one-way delay
    jitter_ms: float = 0.0  # +/- random variation added to the delay

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class TcpPlan:
    deliver_at: float   # when the bytes reach the server (loop clock)
    retransmits: int    # how many times the link dropped the segment
    rto_wait: float     # time spent waiting for retransmission timers
    hol_wait: float     # time spent stuck behind an earlier, slower segment


class LinkModel:
    def __init__(self, settings: LinkSettings | None = None, rng: random.Random | None = None):
        self.settings = settings or LinkSettings()
        self.rng = rng or random.Random()
        self._tcp_last_delivery = 0.0

    # -- helpers ---------------------------------------------------------
    def _one_way_delay(self) -> float:
        s = self.settings
        d = s.delay_ms + self.rng.uniform(-s.jitter_ms, s.jitter_ms)
        return max(0.0, d) / 1000.0

    def rto(self) -> float:
        """Initial retransmission timeout. Real TCP derives it from the smoothed
        RTT; here we use a simple estimate based on the configured delay."""
        s = self.settings
        return max(MIN_RTO, 2 * (s.delay_ms + 2 * s.jitter_ms) / 1000.0)

    def reset_tcp(self) -> None:
        """Forget the in-order queue (new TCP connection)."""
        self._tcp_last_delivery = 0.0

    # -- UDP -------------------------------------------------------------
    def udp_fate(self) -> float | None:
        """Return the delay in seconds before the datagram arrives, or None if
        the link drops it."""
        if self.rng.random() < self.settings.loss:
            return None
        return self._one_way_delay()

    # -- TCP -------------------------------------------------------------
    def tcp_plan(self, now: float) -> TcpPlan:
        """Decide when a TCP segment sent at ``now`` is delivered in order."""
        retransmits = 0
        rto_wait = 0.0
        rto = self.rto()
        while retransmits < MAX_RETRIES and self.rng.random() < self.settings.loss:
            rto_wait += rto
            rto *= 2  # exponential back-off
            retransmits += 1
        scheduled = now + rto_wait + self._one_way_delay()
        deliver_at = max(scheduled, self._tcp_last_delivery)
        hol_wait = deliver_at - scheduled
        self._tcp_last_delivery = deliver_at
        return TcpPlan(deliver_at, retransmits, rto_wait, hol_wait)
