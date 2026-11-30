"""Unit + integration tests. Run with:  python -m unittest -v"""

import asyncio
import random
import unittest

from lab import clock
from lab import protocol as P
from lab.engine import Lab, ProtoStats
from lab.impair import LinkModel, LinkSettings
from lab.servers import start_servers


class ProtocolTests(unittest.TestCase):
    def test_roundtrip(self):
        m = P.Message(P.PROBE, 0xDEADBEEF, 42, 1234.5, b"hello")
        packed = m.pack()
        self.assertEqual(len(packed), P.HEADER_SIZE + 5)
        self.assertEqual(P.Message.unpack(packed), m)

    def test_rejects_garbage(self):
        with self.assertRaises(P.ProtocolError):
            P.Message.unpack(b"xx")
        with self.assertRaises(P.ProtocolError):
            P.Message.unpack(b"ZZ" + bytes(30))

    def test_tcp_framing_survives_split_and_merged_reads(self):
        """TCP is a byte stream: frames must be recovered no matter how the
        bytes are chopped up in transit."""
        msgs = [P.Message(P.PROBE, 1, i, 0.0, bytes(i * 7)).pack() for i in range(5)]
        stream = b"".join(P.frame(m) for m in msgs)

        async def go():
            reader = asyncio.StreamReader()
            for i in range(0, len(stream), 3):  # deliver 3 bytes at a time
                reader.feed_data(stream[i:i + 3])
            reader.feed_eof()
            return [await P.read_frame(reader) for _ in msgs]

        self.assertEqual(asyncio.run(go()), msgs)

    def test_describe_tcp_has_length_prefix(self):
        packed = P.Message(P.PROBE, 7, 9, 1.0, bytes(10)).pack()
        self.assertEqual(P.describe(packed, "tcp")["fields"][0]["name"], "length")
        self.assertEqual(P.describe(packed, "udp")["fields"][0]["name"], "magic")


class LinkModelTests(unittest.TestCase):
    def test_no_impairment(self):
        link = LinkModel(LinkSettings(), random.Random(1))
        self.assertEqual(link.udp_fate(), 0.0)
        plan = link.tcp_plan(10.0)
        self.assertEqual((plan.deliver_at, plan.retransmits, plan.hol_wait), (10.0, 0, 0.0))

    def test_udp_loss_rate(self):
        link = LinkModel(LinkSettings(loss=0.25), random.Random(2))
        drops = sum(link.udp_fate() is None for _ in range(20000))
        self.assertAlmostEqual(drops / 20000, 0.25, delta=0.02)

    def test_tcp_never_drops_and_stays_in_order(self):
        link = LinkModel(LinkSettings(loss=0.3, delay_ms=50, jitter_ms=40), random.Random(3))
        times = [link.tcp_plan(i * 0.01).deliver_at for i in range(2000)]
        self.assertEqual(times, sorted(times), "TCP delivery must be in order")

    def test_tcp_retransmission_causes_head_of_line_blocking(self):
        class Scripted(random.Random):
            def __init__(self, values):
                super().__init__(0)
                self.values = list(values)

            def random(self):
                return self.values.pop(0)

        # 1st segment: lost once (0.0 < loss), then every draw is 0.9 (> loss).
        link = LinkModel(LinkSettings(loss=0.5, delay_ms=10), Scripted([0.0] + [0.9] * 20))
        first = link.tcp_plan(0.0)
        self.assertEqual(first.retransmits, 1)
        self.assertAlmostEqual(first.deliver_at, link.rto() + 0.010)
        later = [link.tcp_plan(0.02 * (i + 1)) for i in range(3)]
        for p in later:
            self.assertEqual(p.retransmits, 0)
            self.assertGreater(p.hol_wait, 0, "segments behind a retransmission must wait")
            self.assertAlmostEqual(p.deliver_at, first.deliver_at)


class StatsTests(unittest.TestCase):
    def test_percentiles_and_jitter(self):
        s = ProtoStats()
        for v in [10, 20, 10, 20, 10]:
            s.on_rtt(v)
        snap = s.snapshot()
        self.assertEqual(snap["rtt_min"], 10)
        self.assertEqual(snap["rtt_max"], 20)
        self.assertAlmostEqual(snap["rtt_avg"], 14)
        self.assertGreater(snap["jitter"], 0)


class IntegrationTests(unittest.TestCase):
    """Real sockets on 127.0.0.1, run on the same high-resolution loop as the app."""

    def run_lab(self, scenario):
        async def go():
            tcp_server, udp_transport, _ = await start_servers("127.0.0.1", 0, 0, log=lambda *_: None)
            tcp_port = tcp_server.sockets[0].getsockname()[1]
            udp_port = udp_transport.get_extra_info("sockname")[1]
            lab = Lab("127.0.0.1", tcp_port, udp_port, random.Random(4))
            try:
                return await scenario(lab)
            finally:
                await lab.stop()
                udp_transport.close()
                tcp_server.close()
                await tcp_server.wait_closed()

        return clock.run(go())

    def test_probes_over_clean_link(self):
        async def scenario(lab):
            lab.update_settings({"rate_hz": 50})
            await lab.start()
            await asyncio.sleep(1.5)
            return lab, lab.tcp_state["connected"]

        lab, connected = self.run_lab(scenario)
        tcp, udp = lab.tcp.snapshot(), lab.udp.snapshot()
        self.assertTrue(connected)
        self.assertGreater(tcp["received"], 30)
        self.assertGreater(udp["received"], 30)
        self.assertEqual(udp["lost"], 0)

    def test_lossy_link_udp_loses_tcp_retransmits(self):
        async def scenario(lab):
            lab.update_settings({"rate_hz": 50, "loss_pct": 30, "delay_ms": 5})
            await lab.start()
            await asyncio.sleep(1.0)
            lab.update_settings({"running": False})
            await asyncio.sleep(3.0)  # let UDP timeouts and TCP retransmissions finish
            return lab

        lab = self.run_lab(scenario)
        tcp, udp = lab.tcp.snapshot(), lab.udp.snapshot()
        self.assertGreater(udp["lost"], 0, "UDP should lose datagrams on a lossy link")
        self.assertEqual(udp["received"] + udp["lost"], udp["sent"])
        self.assertGreater(tcp["retransmits"], 0)
        self.assertEqual(tcp["received"], tcp["sent"], "TCP must deliver everything")

    def test_emulated_delay_is_respected(self):
        async def scenario(lab):
            lab.update_settings({"rate_hz": 50, "delay_ms": 40})
            await lab.start()
            await asyncio.sleep(1.5)
            return lab

        lab = self.run_lab(scenario)
        for snap in (lab.tcp.snapshot(), lab.udp.snapshot()):
            self.assertGreaterEqual(snap["rtt_min"], 39.5)
            self.assertLess(snap["rtt_p50"], 60)

    def test_throughput(self):
        async def scenario(lab):
            await lab.start()
            return await lab.run_throughput(1)

        result = self.run_lab(scenario)
        self.assertEqual(result["tcp"]["delivered_pct"], 100.0)
        self.assertGreater(result["tcp"]["mbps"], 0)
        self.assertGreater(result["udp"]["received_packets"], 0)


if __name__ == "__main__":
    unittest.main()
