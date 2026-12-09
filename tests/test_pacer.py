"""cs-burst-pacer: frame identity, per-device pacing order, group release, gate and spool behaviour.

No broker, no ChirpStack and no third-party package: UplinkFrame bytes are hand-encoded (field 1 = phy_payload,
field 5 = rx_info, as in chirpstack_api.gw.UplinkFrame), and the MQTT client is a fake.
"""
import base64
import hashlib
import importlib.util
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location("pacer", Path(__file__).parents[1] / "pacer.py")
pacer = importlib.util.module_from_spec(spec)
sys.modules["pacer"] = pacer                 # dataclasses resolve annotations through sys.modules
spec.loader.exec_module(pacer)


def data_up(dev_addr: str, f_cnt: int, confirmed=False, body=b"\x01\x02") -> bytes:
    mhdr = (4 if confirmed else 2) << 5
    return bytes([mhdr]) + bytes.fromhex(dev_addr)[::-1] + b"\x00" + f_cnt.to_bytes(2, "little") + body + b"\xaa\xbb\xcc\xdd"


def join_req(dev_eui: str, join_eui="0000000000000001") -> bytes:
    return b"\x00" + bytes.fromhex(join_eui)[::-1] + bytes.fromhex(dev_eui)[::-1] + b"\x12\x34" + b"\x00\x00\x00\x00"


def ld(fno: int, data: bytes) -> bytes:
    tag, n, out = (fno << 3) | 2, len(data), b""
    for v in (tag, n):
        while True:
            b = v & 0x7F; v >>= 7
            out += bytes([b | (0x80 if v else 0)])
            if not v:
                break
    return out + data


def uplink_frame(phy: bytes, gateway="0102030405060708") -> bytes:
    """A protobuf UplinkFrame shape: rx_info (5) before and tx_info (4) after phy_payload (1), as real encoders vary."""
    rx = ld(1, gateway.encode()) + bytes([0x18, 0x9c, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01])  # gw id + rssi varint
    return ld(5, rx) + ld(1, phy) + ld(4, bytes([0x08, 0xa0, 0x8d, 0x06]))


T = "gateway/0102030405060708/event/up"


def item(core_seq, phy, arrived, topic=T, payload=None):
    return pacer.PacerCore.make(topic, payload if payload is not None else uplink_frame(phy), arrived, core_seq)


class Identity(unittest.TestCase):
    def test_protobuf_phy_found_between_other_fields(self):
        phy = data_up("26011234", 7)
        self.assertEqual(pacer.protobuf_phy(uplink_frame(phy)), phy)
        self.assertEqual(pacer.phy_of(uplink_frame(phy)), (phy, "protobuf"))

    def test_json_payload(self):
        phy = data_up("26011234", 7)
        j = json.dumps({"phyPayload": base64.b64encode(phy).decode(), "rxInfo": [{}]}).encode()
        self.assertEqual(pacer.phy_of(j), (phy, "json"))

    def test_garbage_is_unknown_not_an_exception(self):
        self.assertEqual(pacer.phy_of(b"\xff\xff\xff"), (None, "unknown"))
        self.assertEqual(pacer.phy_of(b"{not json"), (None, "unknown"))

    def test_keys(self):
        self.assertEqual(pacer.key_of(data_up("26011234", 1)), "devaddr:26011234")
        self.assertEqual(pacer.key_of(data_up("26011234", 1, confirmed=True)), "devaddr:26011234")
        self.assertEqual(pacer.key_of(join_req("70b3d5e75e00aaaa")), "deveui:70b3d5e75e00aaaa")
        rejoin0 = b"\xc0\x00" + b"\x00\x00\x13" + bytes.fromhex("70b3d5e75e00bbbb")[::-1] + b"\x00\x00" + b"\x00" * 4
        self.assertEqual(pacer.key_of(rejoin0), "deveui:70b3d5e75e00bbbb")
        self.assertIsNone(pacer.key_of(b"\x60" + b"\x00" * 12))       # UnconfirmedDataDown: never paced
        self.assertIsNone(pacer.key_of(b"\x40\x01"))                     # truncated
        self.assertIsNone(pacer.key_of(None))


class Pacing(unittest.TestCase):
    def setUp(self):
        self.c = pacer.PacerCore(pace_s=0.4, dedup_s=0.2)

    def test_pace_must_exceed_dedup(self):
        with self.assertRaises(ValueError):
            pacer.PacerCore(pace_s=0.2, dedup_s=0.2)

    def test_live_traffic_is_not_delayed(self):
        self.c.add(item(1, data_up("26011234", 1), 100.0))
        self.c.add(item(2, data_up("26015678", 9), 100.0))
        self.assertEqual([i.seq for i in self.c.due(100.0)], [1, 2])
        self.c.add(item(3, data_up("26011234", 2), 160.0))               # a minute later: immediate
        self.assertEqual([i.seq for i in self.c.due(160.0)], [3])

    def test_a_device_backlog_is_released_one_group_per_pace_in_order(self):
        for n in range(5):                                                # 5 frames of one device arrive together
            self.c.add(item(n + 1, data_up("26011234", 100 + n), 100.0 + n * 0.001))
        released = []
        for k in range(12):
            t = 100.0 + k * 0.2 + 1e-9
            released += [(round(t, 1), i.seq) for i in self.c.due(t)]
        self.assertEqual([s for _, s in released], [1, 2, 3, 4, 5])
        times = [t for t, _ in released]
        self.assertTrue(all(b - a >= 0.4 - 1e-9 for a, b in zip(times, times[1:])), times)

    def test_receptions_of_one_frame_from_several_gateways_go_together(self):
        phy = data_up("26011234", 42)
        self.c.add(item(1, data_up("26011234", 41), 100.0))
        for n, gwid in enumerate(("aa", "bb", "cc")):
            self.c.add(item(2 + n, phy, 100.01 + n * 0.02, topic=f"gateway/{gwid}/event/up"))
        self.assertEqual([i.seq for i in self.c.due(100.0)], [1])
        self.assertEqual(self.c.due(100.2), [])
        self.assertEqual([i.seq for i in self.c.due(100.4)], [2, 3, 4])  # one group, released at once

    def test_a_late_copy_within_the_dedup_window_follows_its_group_immediately(self):
        phy = data_up("26011234", 42)
        self.c.add(item(1, phy, 100.0))
        self.assertEqual([i.seq for i in self.c.due(100.0)], [1])
        self.c.add(item(2, phy, 100.05, topic="gateway/bb/event/up"))
        self.assertEqual([i.seq for i in self.c.due(100.05)], [2])

    def test_a_retransmission_after_the_dedup_window_is_a_new_paced_group(self):
        phy = data_up("26011234", 42)
        self.c.add(item(1, phy, 100.0))
        self.c.due(100.0)
        self.c.add(item(2, phy, 100.3))                                  # same PHYPayload, 300 ms later
        self.assertEqual(self.c.due(100.3), [])
        self.assertEqual([i.seq for i in self.c.due(100.4)], [2])

    def test_devices_are_independent(self):
        for n in range(3):
            self.c.add(item(10 + n, data_up("26011234", n), 100.0))
            self.c.add(item(20 + n, data_up("2601beef", n), 100.0))
        self.assertEqual(sorted(i.seq for i in self.c.due(100.0)), [10, 20])
        self.assertEqual(sorted(i.seq for i in self.c.due(100.4)), [11, 21])

    def test_a_requeued_older_frame_goes_before_newer_queued_ones(self):
        self.c.add(item(5, data_up("26011234", 6), 101.0))
        self.c.add(item(9, data_up("26011234", 5), 100.0))               # re-queued with its original arrival time
        self.assertEqual([i.seq for i in self.c.due(102.0)], [9])

    def test_non_uplink_events_and_unknown_frames_pass_through_unpaced(self):
        self.c.add(pacer.PacerCore.make("gateway/aa/event/stats", b"\x0a\x01\x00", 100.0, 1))
        self.c.add(pacer.PacerCore.make(T, b"\xff\xff", 100.0, 2))
        self.assertEqual([i.seq for i in self.c.due(100.0)], [1, 2])

    def test_next_due_and_lag(self):
        self.assertIsNone(self.c.next_due(100.0))
        for n in range(2):
            self.c.add(item(n + 1, data_up("26011234", n), 100.0))
        self.c.due(100.0)
        self.assertAlmostEqual(self.c.next_due(100.1), 100.4)
        self.assertAlmostEqual(self.c.max_lag(100.1), 0.1)


class FakeInfo:
    def __init__(self, ok): self.ok = ok
    def wait_for_publish(self, timeout=None): pass
    def is_published(self): return self.ok


class FakeClient:
    def __init__(self):
        self.published, self.retained, self.acked, self.fail = [], {}, [], False
        self.disconnected, self.unsubscribed = False, []
    def disconnect(self): self.disconnected = True
    def loop_stop(self): pass
    def unsubscribe(self, topic): self.unsubscribed.append(topic)
    def publish(self, topic, payload, qos=0, retain=False):
        if retain:
            self.retained[topic] = payload
            return FakeInfo(True)
        if not self.fail:
            self.published.append((topic, payload))
        return FakeInfo(not self.fail)
    def ack(self, mid, qos): self.acked.append(mid)


class Service(unittest.TestCase):
    """The pacer process with a fake broker client, a temp spool and an injected monotonic clock."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.t = 1000.0
        self.env = {"SPOOL_PATH": os.path.join(self.tmp.name, "spool.db"), "HOLD_FILE": os.path.join(self.tmp.name, "HOLD"),
                    "PACE_MS": "400", "RESUME_S": "0", "RESEND_S": "5", "HEALTH_EVERY_S": "0"}
        self.health = True
        self._healthy = pacer.healthy
        pacer.healthy = lambda target, timeout=2.0: self.health
        self.p = self.make()
        self.cl = FakeClient()

    def make(self, **env):
        return pacer.Pacer({**self.env, **env}, clock=lambda: self.t, wall=lambda: 1.7e9 + self.t)

    def tearDown(self):
        pacer.healthy = self._healthy
        self.tmp.cleanup()

    def msg(self, phy, mid, qos=1, topic=T, payload=None):
        return SimpleNamespace(topic=topic, payload=payload if payload is not None else uplink_frame(phy), mid=mid, qos=qos)

    def reconciles(self, p):
        m = p.m
        self.assertEqual(m.total("received") + m.total("resent"),
                         m.total("released") + m.total("passthrough") + m.total("refused") + m.total("cancelled")
                         + p.core.depth())

    def test_spooled_before_ack_and_deleted_after_publish(self):
        self.p.on_message(self.cl, None, self.msg(data_up("26011234", 1), mid=7))
        self.assertEqual(self.cl.acked, [7])
        self.assertEqual(len(self.p.spool.all()), 1)
        self.assertTrue(self.p.gate(self.t))
        self.p.release(self.cl, self.t)
        self.assertEqual(self.cl.published, [("pacer/" + T, uplink_frame(data_up("26011234", 1)))])   # bytes verbatim
        self.assertEqual(self.p.spool.all(), [])
        self.reconciles(self.p)

    def test_qos0_deliveries_are_not_acked(self):
        self.p.on_message(self.cl, None, self.msg(data_up("26011234", 1), mid=8, qos=0))
        self.assertEqual(self.cl.acked, [])

    def test_a_failed_publish_keeps_the_frame_in_spool_and_queue(self):
        self.p.on_message(self.cl, None, self.msg(data_up("26011234", 1), mid=1))
        self.cl.fail = True
        self.p.release(self.cl, self.t)
        self.assertEqual(len(self.p.spool.all()), 1)
        self.assertEqual(self.p.core.depth(), 1)
        self.reconciles(self.p)

    def test_closed_gate_requeues_frames_released_just_before(self):
        self.p.on_message(self.cl, None, self.msg(data_up("26011234", 1), mid=1))
        self.assertTrue(self.p.gate(self.t))
        self.p.release(self.cl, self.t)
        self.health = False
        self.assertFalse(self.p.gate(self.t + 2))                        # within RESEND_S: re-queued
        self.assertEqual(self.p.core.depth(), 1)
        self.assertEqual(self.p.m.total("resent"), 1)
        self.health = True
        self.assertTrue(self.p.gate(self.t + 3))
        self.p.release(self.cl, self.t + 3)
        self.assertEqual(len(self.cl.published), 2)                      # at least once
        self.reconciles(self.p)                                          # the resend is on the input side of the identity

    def test_hold_file_closes_the_gate(self):
        Path(self.env["HOLD_FILE"]).touch()
        self.assertFalse(self.p.gate(self.t))
        self.assertEqual(self.p.reason, "hold")

    def test_resume_delay_after_recovery(self):
        p = self.make(RESUME_S="5")
        self.assertFalse(p.gate(self.t))
        self.assertEqual(p.reason, "resuming")
        self.assertTrue(p.gate(self.t + 5))

    def test_crash_recovery_reloads_the_spool_in_arrival_order(self):
        for n in range(3):
            self.p.on_message(self.cl, None, self.msg(data_up("26011234", n), mid=n))
        again = self.make()
        self.assertEqual(again.core.depth(), 3)
        self.assertEqual([i.seq for i in again.core.due(self.t + 1)], [1])

    # R3: never drop silently
    def test_spool_full_passes_through_unpaced_and_is_counted_not_dropped(self):
        p = self.make(SPOOL_PATH=os.path.join(self.tmp.name, "small.db"), SPOOL_MAX_ROWS="1")
        p.on_message(self.cl, None, self.msg(data_up("26011234", 1), mid=1))
        p.on_message(self.cl, None, self.msg(data_up("2601beef", 2), mid=2))      # no backlog for this device
        self.assertEqual(self.cl.published, [("pacer/" + T, uplink_frame(data_up("2601beef", 2)))])
        self.assertEqual(p.m.total("passthrough"), 1)
        self.assertIn('passthrough{reason="spool_full"}', p.m.c)
        self.assertEqual(self.cl.acked, [1, 2])
        self.reconciles(p)

    def test_spool_storage_error_passes_through(self):
        def broken(*a, **k):
            raise pacer.sqlite3.OperationalError("disk I/O error")
        self.p.spool.put = broken
        self.p.on_message(self.cl, None, self.msg(data_up("26011234", 1), mid=1))
        self.assertIn('passthrough{reason="spool_error"}', self.p.m.c)
        self.assertEqual(len(self.cl.published), 1)
        self.reconciles(self.p)

    def test_passthrough_that_cannot_publish_is_refused_with_its_reason(self):
        p = self.make(SPOOL_PATH=os.path.join(self.tmp.name, "small2.db"), SPOOL_MAX_ROWS="0")
        self.cl.fail = True
        p.on_message(self.cl, None, self.msg(data_up("26011234", 1), mid=1))
        self.assertIn('refused{reason="spool_full+publish_failed"}', p.m.c)
        self.reconciles(p)

    def test_unknown_frames_are_released_unpaced_and_counted_never_discarded(self):
        self.p.on_message(self.cl, None, self.msg(None, mid=1, payload=b"\xff\xfe\x00garbage"))
        self.p.on_message(self.cl, None, self.msg(None, mid=2, topic="gateway/aa/event/stats", payload=b"\x0a\x01\x00"))
        self.assertIn('unpaced{reason="unknown_frame"}', self.p.m.c)
        self.assertTrue(self.p.gate(self.t))
        self.p.release(self.cl, self.t)
        self.assertEqual(len(self.cl.published), 2)
        self.assertEqual(self.p.m.c.get('released{lane="unpaced"}'), 2)
        self.reconciles(self.p)

    # R2 support: the heartbeat and /health that the bypass and the alerting read
    def test_tick_publishes_a_retained_heartbeat_from_the_release_loop(self):
        self.p.on_message(self.cl, None, self.msg(data_up("26011234", 1), mid=1))
        self.p.tick(self.cl, self.t, self.t)
        hb = json.loads(self.cl.retained[pacer.STATUS_TOPIC])
        self.assertEqual((hb["reason"], hb["gate_open"], hb["pending"]), ("ok", True, 0))

    def test_health_turns_503_when_the_loop_stalls_or_a_frame_waits_too_long_with_the_gate_open(self):
        self.p.tick(self.cl, self.t, self.t)
        self.assertIsNone(self.p.health_problem(self.t + 1))
        self.assertIn("stalled", self.p.health_problem(self.t + 11))
        self.p.on_message(self.cl, None, self.msg(data_up("26011234", 1), mid=1))
        self.p.core.due = lambda now: []                                  # a pacing bug: nothing ever comes out
        self.t += 31
        self.p.tick(self.cl, self.t, self.t)
        self.assertIn("waited", self.p.health_problem(self.t))

    def test_spacing_counts_from_the_acknowledged_send(self):
        for n in range(2):
            self.p.on_message(self.cl, None, self.msg(data_up("26011234", n), mid=n))
        self.assertTrue(self.p.gate(self.t))
        slow = FakeClient()
        orig = slow.publish
        def publish(topic, payload, qos=0, retain=False):
            self.t += 0.15                                               # the broker acknowledges 150 ms later
            return orig(topic, payload, qos, retain)
        slow.publish = publish
        self.p.release(slow, self.t)
        self.assertEqual(len(slow.published), 1)
        self.p.release(slow, self.t + 0.3)                               # 0.45 s after pick-up, only 0.3 s after the ack
        self.assertEqual(len(slow.published), 1)
        self.p.release(slow, self.t + 0.401)                             # just past PACE after the ack
        self.assertEqual(len(slow.published), 2)

    def test_two_consecutive_publish_timeouts_force_a_reconnect(self):
        self.cl.reconnects = 0
        self.cl.reconnect = lambda: setattr(self.cl, "reconnects", self.cl.reconnects + 1)
        self.cl.fail = True
        for n in range(3):
            self.p.on_message(self.cl, None, self.msg(data_up("2601%04x" % n, 1), mid=n))
        self.assertTrue(self.p.gate(self.t))
        self.p.release(self.cl, self.t)                                  # first publish fails: streak 1
        self.p.release(self.cl, self.t + 0.5)                            # second: streak 2, reconnect
        self.assertEqual(self.cl.reconnects, 1)
        self.assertEqual(self.p.m.total("forced_reconnects"), 1)
        self.cl.fail = False
        self.p.release(self.cl, self.t + 1)
        self.assertEqual(len(self.cl.published), 3)                      # nothing lost: all three out after recovery
        self.reconciles(self.p)

    def test_planned_stop_publishes_a_stopping_heartbeat_and_keeps_the_session(self):
        self.p.on_message(self.cl, None, self.msg(data_up("26011234", 1), mid=1))
        self.p.shutdown(self.cl)
        hb = json.loads(self.cl.retained[pacer.STATUS_TOPIC])
        self.assertEqual((hb["reason"], hb["pending"]), ("stopping", 1))
        self.assertTrue(self.cl.disconnected)
        self.assertEqual(self.cl.unsubscribed, [])                      # the persistent session keeps its subscription
        self.assertEqual(len(self.p.spool.all()), 1)                     # nothing lost: still spooled

    def test_spool_full_keeps_per_device_order_in_memory(self):
        # coordinator review: a pass-through would overtake this device's spooled frames and lose the FCnt race
        p = self.make(SPOOL_PATH=os.path.join(self.tmp.name, "of.db"), SPOOL_MAX_ROWS="1")
        p.on_message(self.cl, None, self.msg(data_up("26011234", 1), mid=1))      # spooled
        p.on_message(self.cl, None, self.msg(data_up("26011234", 2), mid=2))      # same device: memory, behind it
        p.on_message(self.cl, None, self.msg(data_up("2601beef", 9), mid=3))      # no backlog: straight through
        self.assertIn('memory_queued{reason="spool_full"}', p.m.c)
        self.assertEqual(len(self.cl.published), 1)                              # only 2601beef passed through
        self.assertTrue(p.gate(self.t))
        p.release(self.cl, self.t)
        p.release(self.cl, self.t + 0.401)
        fcnts = [pacer.protobuf_phy(pl)[6] for _, pl in self.cl.published[1:]]
        self.assertEqual(fcnts, [1, 2])                                           # in order
        self.assertEqual(p.overflow_bytes, 0)
        self.reconciles(p)

    def test_memory_overflow_is_bounded_then_passes_through(self):
        p = self.make(SPOOL_PATH=os.path.join(self.tmp.name, "of2.db"), SPOOL_MAX_ROWS="1", OVERFLOW_MAX_BYTES="10")
        p.on_message(self.cl, None, self.msg(data_up("26011234", 1), mid=1))
        p.on_message(self.cl, None, self.msg(data_up("26011234", 2), mid=2))
        self.assertIn('passthrough{reason="spool_full"}', p.m.c)
        self.reconciles(p)

    def test_clock_steps_do_not_affect_pacing(self):
        p = pacer.Pacer(self.env, clock=lambda: self.t, wall=lambda: 0.0)   # wall clock broken: pacing unaffected
        for n in range(2):
            p.on_message(self.cl, None, self.msg(data_up("26011234", n), mid=n))
        self.assertTrue(p.gate(self.t))
        p.release(self.cl, self.t)
        self.assertEqual(len(self.cl.published), 1)


class MixedPaths(unittest.TestCase):
    """R4: every gateway path (Basic Station bridge, Semtech UDP bridge, Kerlink MQTT forwarder) publishes
    gw.UplinkFrame to gateway/<id>/event/up. Protobuf is every path's default; JSON is accepted. Copies of ONE radio
    frame from different paths and encodings must form ONE group."""

    def frames(self, phy):
        pb_bridge = ld(1, phy) + ld(5, ld(1, b"aa00000000000001") + bytes([0x18, 0x9c, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01]))
        pb_forwarder = ld(4, bytes([0x08, 0xa0, 0x8d, 0x06])) + ld(5, ld(1, b"bb00000000000002")) + ld(1, phy)
        js = json.dumps({"phyPayload": base64.b64encode(phy).decode(), "rxInfo": {"gatewayId": "cc00000000000003"}}).encode()
        return {"basic_station_bridge": ("gateway/aa00000000000001/event/up", pb_bridge),
                "udp_bridge": ("gateway/aa00000000000009/event/up", pb_bridge),
                "kerlink_mqtt_forwarder": ("gateway/bb00000000000002/event/up", pb_forwarder),
                "json_any": ("gateway/cc00000000000003/event/up", js)}

    def test_every_path_yields_the_same_key_and_group(self):
        phy = data_up("26011234", 77)
        items = {k: pacer.PacerCore.make(t, p, 100.0, n) for n, (k, (t, p)) in enumerate(self.frames(phy).items())}
        self.assertEqual({i.key for i in items.values()}, {"devaddr:26011234"})
        self.assertEqual(len({i.group for i in items.values()}), 1)

    def test_mixed_path_copies_are_released_together(self):
        c = pacer.PacerCore()
        phy = data_up("26011234", 77)
        c.add(item(1, data_up("26011234", 76), 100.0))
        for n, (t, p) in enumerate(self.frames(phy).values()):
            c.add(pacer.PacerCore.make(t, p, 100.01 + n * 0.03, 10 + n))
        c.due(100.0)
        self.assertEqual(sorted(i.seq for i in c.due(100.4)), [10, 11, 12, 13])


class Bypass(unittest.TestCase):
    """R2: automatic fail-open (bypass.py)."""

    def setUp(self):
        spec = importlib.util.spec_from_file_location("bypass", Path(__file__).parents[1] / "bypass.py")
        self.bp = importlib.util.module_from_spec(spec)
        sys.modules["bypass"] = self.bp
        spec.loader.exec_module(self.bp)
        self.b = self.bp.BypassCore(stale_s=10, max_hold_s=30, started=0.0)
        self.hb = lambda now, **kw: self.b.on_heartbeat({"gate_open": True, "reason": "ok", "oldest_pending_age_s": 0, **kw}, now)

    def test_healthy_pacer_no_bypass_and_released_frames_are_untracked(self):
        self.hb(20)
        self.assertEqual(self.b.on_input(T, b"f1", 20), [])
        self.b.on_output(T, b"f1")
        self.hb(59)
        self.assertEqual(self.b.decide(60, chirpstack_up=True), [])
        self.assertFalse(self.b.active)

    def test_startup_grace_waits_for_the_retained_heartbeat(self):
        self.b.on_input(T, b"f1", 1)
        self.assertEqual(self.b.decide(5, True), [])

    def test_stale_heartbeat_forwards_waiting_frames_oldest_first_then_new_frames_at_once(self):
        self.hb(20)
        self.b.on_input(T, b"old", 21)
        self.b.on_input(T, b"new", 25)
        self.assertEqual(self.b.decide(31, True), [(T, b"old"), (T, b"new")])
        self.assertTrue(self.b.active)
        self.assertEqual(self.b.on_input(T, b"live", 32), [(T, b"live")])

    def test_a_pacer_holding_while_chirpstack_is_up_is_overridden(self):
        self.b.on_input(T, b"stuck", 10)
        for now in range(11, 42):
            self.hb(now, reason="chirpstack_unhealthy", gate_open=False)   # a false-down health signal
        self.assertEqual(self.b.decide(41, chirpstack_up=True), [(T, b"stuck")])

    def test_a_legitimate_hold_is_not_overridden(self):
        self.b.on_input(T, b"held", 10)
        for now in range(11, 102):
            self.hb(now, reason="chirpstack_unhealthy", gate_open=False)
        self.assertEqual(self.b.decide(101, chirpstack_up=False), [])     # ChirpStack really down: the spool is the point
        self.hb(101, reason="hold", gate_open=False)
        self.assertEqual(self.b.decide(101, chirpstack_up=True), [])      # operator hold

    def test_after_a_legitimate_outage_the_pacer_gets_max_hold_to_resume(self):
        # e2e 2026-11-09: held frames are older than MAX_HOLD_S when ChirpStack returns; that alone must not fire
        self.b.on_input(T, b"held", 10)
        for now in range(11, 101):
            self.hb(now, reason="chirpstack_unhealthy", gate_open=False)
            self.assertEqual(self.b.decide(now, chirpstack_up=False), [])
        self.hb(101, reason="resuming", gate_open=False)
        self.assertEqual(self.b.decide(101, chirpstack_up=True), [])     # 90 s old frame, but the hold just ended
        self.hb(120, reason="resuming", gate_open=False)
        self.assertEqual(self.b.decide(120, chirpstack_up=True), [])
        self.hb(131, reason="resuming", gate_open=False)                 # still not released 30 s after recovery
        self.assertEqual(self.b.decide(131, chirpstack_up=True), [(T, b"held")])

    def test_a_gate_open_pacer_that_never_releases_is_overridden(self):
        self.b.on_input(T, b"lost-in-pacer", 10)
        self.hb(41)
        self.assertEqual(self.b.decide(41, True), [(T, b"lost-in-pacer")])

    def test_stands_down_only_when_the_pacer_reports_a_short_backlog_no_flapping(self):
        self.hb(20)
        self.b.on_input(T, b"x", 21)
        self.b.decide(31, True)
        self.hb(32, oldest_pending_age_s=60)                              # alive but still stuck
        self.b.decide(33, True)
        self.assertTrue(self.b.active)
        self.hb(40, oldest_pending_age_s=1)
        self.b.decide(40, True)
        self.assertFalse(self.b.active)

    def test_a_stamped_release_still_matches_its_input_no_false_failover(self):
        # coordinator review of 4e45700f: with STAMP_GW_TIME=1 the output payload differs from the input
        phy = data_up("26011234", 5)
        raw = json.dumps({"phyPayload": base64.b64encode(phy).decode(), "rxInfo": {"gatewayId": "aa"}}).encode()
        stamped, did = pacer.stamp_gw_time(raw, 1.7e9)
        self.assertTrue(did and stamped != raw)
        pb = uplink_frame(phy)
        self.hb(20)
        self.b.on_input(T, raw, 20)
        self.b.on_input(T, pb, 20)
        self.b.on_output(T, stamped)                                     # released late, stamped
        self.b.on_output(T, pb)
        self.assertEqual(len(self.b.pending), 0)
        self.hb(59)
        self.assertEqual(self.b.decide(60, True), [])
        self.assertFalse(self.b.active)

    def test_activation_spaces_each_devices_backlog_instead_of_dumping_it(self):
        self.hb(20)
        for n in range(3):
            self.b.on_input(T, uplink_frame(data_up("26011234", n)), 21 + n * 0.01)
        self.b.on_input(T, uplink_frame(data_up("2601beef", 9)), 21.5)
        first = self.b.decide(31, True)                                  # heartbeat stale: active
        self.assertTrue(self.b.active)
        self.assertEqual(len(first), 2)                                  # one per device now
        self.assertEqual(self.b.due(31.2), [])
        self.assertEqual(len(self.b.due(31.41)), 1)
        self.assertEqual(len(self.b.due(31.82)), 1)
        live = self.b.on_input(T, uplink_frame(data_up("2601beef", 10)), 32.0)   # an idle device: immediate
        self.assertEqual(len(live), 1)

    def test_standing_down_hands_undrained_frames_back_to_the_pacer(self):
        self.hb(20)
        for n in range(4):
            self.b.on_input(T, uplink_frame(data_up("26011234", n)), 21)
        self.b.decide(31, True)
        self.hb(32, oldest_pending_age_s=1)
        self.assertEqual(self.b.decide(32, True), [])
        self.assertFalse(self.b.active)
        self.assertEqual(self.b.counts["handed_back"], 3)
        self.assertEqual(self.b.drain.depth(), 0)

    def test_a_planned_stop_is_honoured_for_the_grace_period_then_fails_open(self):
        self.b.on_input(T, b"held", 19)
        self.b.on_heartbeat({"gate_open": False, "reason": "stopping", "oldest_pending_age_s": 1}, 20)
        self.assertEqual(self.b.decide(45, True), [])                   # heartbeat 25 s old, but a planned stop
        self.assertEqual(self.b.decide(79, True), [])
        self.assertEqual(self.b.decide(81, True), [(T, b"held")])       # restart never came: fail open

    def test_a_restarted_pacer_clears_the_stopping_state(self):
        self.b.on_heartbeat({"gate_open": False, "reason": "stopping"}, 20)
        self.hb(25)
        self.assertIsNone(self.b.stopping_since)
        self.assertEqual(self.b.decide(26, True), [])

    def test_tracking_is_bounded_by_bytes_and_eviction_is_counted(self):
        b = self.bp.BypassCore(max_track_bytes=250, started=0.0)
        for n in range(3):
            b.on_input(T, bytes([n]) * 100, 1)
        self.assertEqual((len(b.pending), b.tracked_bytes, b.counts["untracked_evicted"]), (2, 200, 1))
        b.on_output(T, bytes([2]) * 100)
        self.assertEqual(b.tracked_bytes, 100)

    def test_tracking_is_bounded_and_eviction_is_counted(self):
        b = self.bp.BypassCore(max_track=2, started=0.0)
        for n in range(3):
            b.on_input(T, bytes([n]), 1)
        self.assertEqual((len(b.pending), b.counts["untracked_evicted"]), (2, 1))


class StampHook(unittest.TestCase):
    def test_json_frame_gets_broker_arrival_gw_time_only_when_missing(self):
        phy = data_up("26011234", 1)
        arrived = datetime(2026, 11, 9, 10, 0, 0, 500000, tzinfo=timezone.utc).timestamp()
        j = json.dumps({"phyPayload": base64.b64encode(phy).decode(), "rxInfo": {"gatewayId": "aa"}}).encode()
        out, did = pacer.stamp_gw_time(j, arrived)
        self.assertTrue(did)
        self.assertEqual(json.loads(out)["rxInfo"]["gwTime"], "2026-11-09T10:00:00.500000Z")
        kept = json.dumps({"phyPayload": base64.b64encode(phy).decode(),
                           "rxInfo": {"gatewayId": "bb", "gwTime": "2026-11-09T09:59:59Z"}}).encode()
        self.assertEqual(pacer.stamp_gw_time(kept, arrived), (kept, False))     # a gateway time is never replaced

    def test_stamping_is_off_by_default(self):
        with tempfile.TemporaryDirectory() as d:
            p = pacer.Pacer({"SPOOL_PATH": os.path.join(d, "s.db"), "HOLD_FILE": os.path.join(d, "H")})
            self.assertFalse(p.stamp)
            self.assertEqual(p.core.pace_s, 0.4)


if __name__ == "__main__":
    unittest.main()


# ── reorder of gateway backlog replays (bench run 2026-11-10: lorafwd replayed newest-first) ───────────────────────────────────────────────────────

def varint(v: int) -> bytes:
    out = b""
    while True:
        b = v & 0x7F; v >>= 7
        out += bytes([b | (0x80 if v else 0)])
        if not v:
            return out


def frame_at(phy: bytes, gw_time: float | None, gateway="0102030405060708") -> bytes:
    """UplinkFrame with rx_info.gw_time (UplinkRxInfo field 3, a Timestamp: seconds 1, nanos 2)."""
    rx = ld(1, gateway.encode())
    if gw_time is not None:
        secs = int(gw_time)
        rx += ld(3, b"\x08" + varint(secs) + b"\x10" + varint(int(round((gw_time - secs) * 1e9))))
    rx += bytes([0x30]) + varint(100)                                    # rssi (field 6), a varint after it
    return ld(5, rx) + ld(1, phy)


WALL = 1_794_332_119.0                                                  # arrival wall clock in these tests


def rp(seq, fcnt, gw_age, arrived, dev="26011234", wall=WALL):
    """A data uplink received `gw_age` seconds before it arrived here."""
    phy = data_up(dev, fcnt)
    gwt = None if gw_age is None else wall - gw_age
    return pacer.PacerCore.make(T, frame_at(phy, gwt), arrived, seq, wall)


class GatewayTime(unittest.TestCase):
    def test_fcnt_of(self):
        self.assertEqual(pacer.fcnt_of(data_up("26011234", 0x1234)), 0x1234)
        self.assertIsNone(pacer.fcnt_of(join_req("70b3d5e75e00aaaa")))
        self.assertIsNone(pacer.fcnt_of(None))

    def test_protobuf_gw_time(self):
        t = pacer.gw_time_of(frame_at(data_up("26011234", 1), 1794332106.912))
        self.assertAlmostEqual(t, 1794332106.912, places=3)
        self.assertIsNone(pacer.gw_time_of(frame_at(data_up("26011234", 1), None)))
        self.assertIsNone(pacer.gw_time_of(uplink_frame(data_up("26011234", 1))))   # a varint field 3 is not gw_time
        self.assertIsNone(pacer.gw_time_of(b"\xff\xff"))

    def test_json_gw_time_with_nanoseconds(self):
        phy = data_up("26011234", 1)
        j = json.dumps({"phyPayload": base64.b64encode(phy).decode(),
                        "rxInfo": {"gwTime": "2026-11-10T17:35:06.912345678Z"}}).encode()
        expect = datetime(2026, 11, 10, 17, 35, 6, 912345, tzinfo=timezone.utc).timestamp()
        self.assertAlmostEqual(pacer.gw_time_of(j), expect, places=5)
        self.assertIsNone(pacer.gw_time_of(b'{"rxInfo": {}}'))


class Reorder(unittest.TestCase):
    def setUp(self):
        self.c = pacer.PacerCore(pace_s=0.4, dedup_s=0.2, replay_s=5.0, reorder_s=2.0, reorder_max_s=20.0)

    def drain(self, start, until, step=0.05):
        out, t = [], start
        while t <= until + 1e-9:
            out += [(round(t, 2), i.fcnt) for i in self.c.due(t)]
            t += step
        return out

    def test_b5d_newest_first_backlog_is_released_in_fcnt_order(self):
        # lorafwd sent 73 (13 s old) first, then 72, 68, 69, 70, 71 (all older): ChirpStack rejected 68-72.
        for n, (f, age) in enumerate([(73, 13), (72, 28), (68, 107), (69, 92), (70, 77), (71, 62)]):
            self.assertEqual(self.c.add(rp(n + 1, f, age, 100.0 + n * 0.01)), n == 0)   # only the first starts a hold
        self.assertEqual(self.c.due(100.5), [])                                         # holding the backlog
        self.assertAlmostEqual(self.c.next_due(100.5), 102.05, places=6)                # 2 s after the latest replay
        got = self.drain(100.5, 106.0)
        self.assertEqual([f for _, f in got], [68, 69, 70, 71, 72, 73])
        times = [t for t, _ in got]
        self.assertGreaterEqual(times[0], 102.05 - 1e-9)
        self.assertTrue(all(b - a >= 0.4 - 1e-9 for a, b in zip(times, times[1:])), times)

    def test_live_traffic_is_not_held(self):
        self.assertFalse(self.c.add(rp(1, 10, 0.3, 100.0)))                 # fresh gw_time
        self.assertFalse(self.c.add(rp(2, 5, None, 100.0, dev="26015678")))   # no gw_time at all
        self.assertEqual(sorted(i.fcnt for i in self.c.due(100.0)), [5, 10])

    def test_a_live_frame_arriving_during_the_hold_joins_in_fcnt_order(self):
        self.c.add(rp(1, 21, 30, 100.0))
        self.c.add(rp(2, 23, 0.2, 100.5))                                    # live, newer
        self.c.add(rp(3, 22, 20, 100.6))                                     # replay, extends the hold
        self.assertEqual(self.c.due(102.0), [])                              # hold now ends at 102.6
        self.assertEqual([f for _, f in self.drain(102.6, 104.0)], [21, 22, 23])

    def test_hold_is_capped(self):
        first = None
        for n in range(40):                                                  # a replay every second for 40 s
            self.c.add(rp(n + 1, 100 + n, 60, 100.0 + n))
            if self.c.due(100.0 + n) and first is None:
                first = 100.0 + n
        self.assertEqual(first, 120.0)                                       # REORDER_MAX_S after the first replay

    def test_fcnt_wrap(self):
        self.c.last["devaddr:26011234"] = pacer._Last(0.0, None, 0.0, 65534)
        for n, f in enumerate([1, 65535, 0]):
            self.c.add(rp(n + 1, f, 30, 100.0 + n * 0.01))
        self.assertEqual([f for _, f in self.drain(102.1, 104.0)], [65535, 0, 1])

    def test_a_frame_older_than_the_last_released_goes_last(self):
        self.c.last["devaddr:26011234"] = pacer._Last(0.0, None, 0.0, 50)
        for n, f in enumerate([52, 49, 51]):
            self.c.add(rp(n + 1, f, 30, 100.0 + n * 0.01))
        self.assertEqual([f for _, f in self.drain(102.1, 104.0)], [51, 52, 49])

    def test_other_devices_are_not_held(self):
        self.c.add(rp(1, 7, 30, 100.0))
        self.c.add(rp(2, 3, 0.1, 100.0, dev="26015678"))
        self.assertEqual([i.fcnt for i in self.c.due(100.0)], [3])

    def test_b5e_spread_replay_newest_first_is_still_ordered_with_the_default_window(self):
        # B5e: lorafwd spread its replay over ~5 s. Worst case of that spread: the newest frame first, the older ones
        # 4.5 s later. The default REORDER window (6 s) still gathers them; the old 2 s window would not.
        c = pacer.PacerCore(pace_s=0.4, dedup_s=0.2)                          # defaults: the deployed behaviour
        self.assertEqual(c.reorder_s, 6.0)
        c.add(rp(1, 89, 10, 100.0))
        for n, f in enumerate([84, 85, 86, 87, 88]):
            c.add(rp(2 + n, f, 80 - n * 15, 104.5 + n * 0.3))
        got, t = [], 100.0
        while t <= 115.0:
            got += [i.fcnt for i in c.due(t)]
            t += 0.05
        self.assertEqual(got, [84, 85, 86, 87, 88, 89])
        old = pacer.PacerCore(pace_s=0.4, dedup_s=0.2, reorder_s=2.0)
        old.add(rp(1, 89, 10, 100.0))
        released_early = old.due(102.1)
        self.assertEqual([i.fcnt for i in released_early], [89])               # the B5d failure mode, for contrast

    def test_window_comes_from_the_environment(self):
        with tempfile.TemporaryDirectory() as d:
            env = {"SPOOL_PATH": os.path.join(d, "s.db"), "HOLD_FILE": os.path.join(d, "HOLD"),
                   "REPLAY_S": "7", "REORDER_MS": "4500", "REORDER_MAX_S": "15"}
            p = pacer.Pacer(env=env)
            self.assertEqual((p.core.replay_s, p.core.reorder_s, p.core.reorder_max_s), (7.0, 4.5, 15.0))

    def test_order_mode_ends_when_the_queue_empties(self):
        self.c.add(rp(1, 7, 30, 100.0))
        self.drain(100.0, 103.0)
        self.assertNotIn("devaddr:26011234", self.c.ordered)
        self.assertNotIn("devaddr:26011234", self.c.queues)


# ── v2: external bench, 2026-11-13 (one Seeed E5 every 10 s, iFemtoCell + mqtt-forwarder PR #77, ChirpStack 4.20) ──

def gw_topic(n):
    return f"gateway/dd000000790{n}000{n}/event/up"


def gw_id(topic):
    return topic.split("/")[1]


def uplink_with_id(phy, topic=T, uplink_id=None):
    """An UplinkFrame whose rx_info carries gateway_id (1) and uplink_id (2), as gateway forwarders set them."""
    uid = uplink_id if uplink_id is not None else int.from_bytes(hashlib.sha256(phy + topic.encode()).digest()[:4], "big") or 1
    v, enc = uid, b""
    while True:
        b = v & 0x7F; v >>= 7
        enc += bytes([b | (0x80 if v else 0)])
        if not v:
            break
    rx = ld(1, gw_id(topic).encode()) + b"\x10" + enc
    return ld(5, rx) + ld(1, phy), uid


def up_event(dev_addr, receptions, f_cnt, f_port=1):
    """A ChirpStack integration uplink event (JSON marshaler) naming the receptions it accepted. data_up() frames carry
    FPort 1. Zero values are omitted, as protobuf JSON does."""
    ev = {"deduplicationId": "x", "devAddr": dev_addr, "data": "c2VjcmV0",
          "rxInfo": [{"gatewayId": g, "uplinkId": u, "rssi": -80} for g, u in receptions]}
    if f_cnt:
        ev["fCnt"] = f_cnt
    if f_port:
        ev["fPort"] = f_port
    return json.dumps(ev).encode()


EV = "application/7d9c/device/0102030405060708/event/up"


class V2MultiGatewayGrouping(unittest.TestCase):
    """C1: two gateways drain the same 60-frame backlog ~1 s apart. Grouping by arrival (DEDUP_S of the first copy)
    released the second gateway's copies as separate frames: ChirpStack rejected them and lost their rx_info."""

    def setUp(self):
        self.c = pacer.PacerCore(pace_s=0.4, dedup_s=0.2)

    def test_queued_copies_go_together_however_far_apart_they_arrived(self):
        for n in range(5):
            self.c.add(item(n + 1, data_up("26011234", 100 + n), 100.0 + n * 0.01, topic=gw_topic(1)))
        for n in range(5):
            self.c.add(item(n + 11, data_up("26011234", 100 + n), 101.0 + n * 0.01, topic=gw_topic(2)))
        groups, t = [], 101.5
        while self.c.depth():
            out = self.c.due(t)
            if out:
                groups.append(sorted(i.seq for i in out))
            t += 0.1
        self.assertEqual(groups, [[1, 11], [2, 12], [3, 13], [4, 14], [5, 15]])

    def test_two_gateway_replay_backlog_in_reorder_mode_keeps_both_copies_per_frame(self):
        c = pacer.PacerCore(pace_s=0.4, dedup_s=0.2, replay_s=5.0, reorder_s=6.0)
        wall0, seq = 1.7e9, 0
        for gw, lag in ((1, 0.0), (2, 1.0)):                            # newest first, as lorafwd drains
            for n in reversed(range(60)):
                seq += 1
                it = item(seq, data_up("26011234", 500 + n), 100.0 + lag + (59 - n) * 0.005, topic=gw_topic(gw))
                it.wall, it.gw_time = wall0 + lag, wall0 - 600 + n * 10
                c.add(it)
        released, t = [], 100.0
        while c.depth() and t < 200:
            out = c.due(t)
            if out:
                released.append(out)
            t += 0.05
        self.assertEqual(len(released), 60)
        self.assertTrue(all(len(g) == 2 and len({i.topic for i in g}) == 2 for g in released))
        self.assertEqual([g[0].fcnt for g in released], list(range(500, 560)))

    def test_a_late_copy_counts_its_dedup_window_from_the_release_not_from_arrival(self):
        phy = data_up("26011234", 42)
        self.c.add(item(1, data_up("26011234", 41), 100.0))
        self.c.add(item(2, phy, 100.0))
        self.c.due(100.0)
        self.assertEqual([i.seq for i in self.c.due(120.0)], [2])       # released 20 s after it arrived
        self.c.add(item(3, phy, 120.1, topic=gw_topic(2)))
        self.assertEqual(self.c.next_due(120.1), 120.1)
        self.assertEqual([i.seq for i in self.c.due(120.1)], [3])       # inside ChirpStack's window: at once


class V2Stall(unittest.TestCase):
    """B1/C1: a 60-frame backlog takes ~24 s at PACE 0.4 s plus a reorder hold; its last frame waited ~32 s, past the
    fixed 30 s MAX_HOLD_S, although nothing was stuck."""

    def test_pacer_core_stall_is_time_without_a_release_not_frame_age(self):
        c = pacer.PacerCore(pace_s=0.4, dedup_s=0.2)
        for n in range(100):
            c.add(item(n + 1, data_up("26011234", n), 100.0))
        t = 100.0
        while c.depth():
            c.due(t)
            self.assertLess(c.max_stall(t), 0.45)
            t += 0.05
        self.assertGreater(t - 100.0, 39)                                # the last frame was ~40 s old

    def test_a_device_that_stops_being_released_stalls(self):
        c = pacer.PacerCore(pace_s=0.4, dedup_s=0.2)
        for n in range(3):
            c.add(item(n + 1, data_up("26011234", n), 100.0))
        c.due(100.0)
        self.assertAlmostEqual(c.max_stall(131.0), 31.0)
        self.assertAlmostEqual(c.max_stall(131.0, since=120.0), 11.0)   # counted from when the gate opened


class V2Identity(unittest.TestCase):
    def test_reception_identity_from_protobuf_and_json(self):
        phy = data_up("26011234", 3)
        pb, uid = uplink_with_id(phy, gw_topic(1))
        self.assertEqual(pacer.rx_ident(pb, gw_topic(1)), (gw_id(gw_topic(1)), uid))
        js = json.dumps({"phyPayload": base64.b64encode(phy).decode(),
                         "rxInfo": {"gatewayId": "AA00000000000001", "uplinkId": 77}}).encode()
        self.assertEqual(pacer.rx_ident(js, T), ("aa00000000000001", 77))

    def test_no_uplink_id_means_no_identity(self):
        self.assertIsNone(pacer.rx_ident(uplink_frame(data_up("26011234", 3)), T))   # never cancellable

    def test_accepted_receptions_from_a_json_event(self):
        self.assertEqual(pacer.accepted_receptions(up_event("26011234", [("AA01", 5), ("bb02", 0)], 0x10002, 3)),
                         ("devaddr:26011234", 2, 3, [("aa01", 5)]))                 # 32-bit FCnt -> its 16 low bits
        self.assertEqual(pacer.accepted_receptions(up_event("26011234", [("aa01", 5)], 0, 0))[1:3], (0, 0))   # omitted zeros
        self.assertIsNone(pacer.accepted_receptions(b"{bad")[0])

    def test_accepted_receptions_from_a_protobuf_event(self):
        try:
            from chirpstack_api import integration
        except ImportError:
            self.skipTest("chirpstack_api not installed")
        ev = integration.UplinkEvent(dev_addr="26011234", f_cnt=1, f_port=7)
        r = ev.rx_info.add(); r.gateway_id = "aa01"; r.uplink_id = 9
        self.assertEqual(pacer.accepted_receptions(ev.SerializeToString()), ("devaddr:26011234", 1, 7, [("aa01", 9)]))

    def test_fport_of(self):
        self.assertEqual(pacer.fport_of(data_up("26011234", 1)), 1)
        fopts = bytes([0x40]) + bytes.fromhex("26011234")[::-1] + b"\x02" + b"\x01\x00" + b"\x03\x04" + b"\x09\xaa" + b"\x00" * 4
        self.assertEqual(pacer.fport_of(fopts), 9)                        # after 2 bytes of FOpts
        self.assertIsNone(pacer.fport_of(bytes([0x40]) + b"\x00" * 7 + b"\x00" * 4))   # no FPort: MAC-only, no payload

    def test_topic_matches(self):
        self.assertTrue(pacer.topic_matches("application/+/device/+/event/up", EV))
        self.assertFalse(pacer.topic_matches("application/+/device/+/event/up", T))
        self.assertFalse(pacer.topic_matches("application/+/device/+/event/up", EV + "/x"))
        self.assertTrue(pacer.topic_matches("application/#", EV))


class V2Service(unittest.TestCase):
    setUp, tearDown, make, msg, reconciles = Service.setUp, Service.tearDown, Service.make, Service.msg, Service.reconciles

    def frame(self, n, topic=T, mid=None):
        payload, uid = uplink_with_id(data_up("26011234", n), topic)
        return SimpleNamespace(topic=topic, payload=payload, mid=n if mid is None else mid, qos=1), (gw_id(topic), uid)

    def event(self, receptions, f_cnt, mid=900, dev="26011234"):
        return SimpleNamespace(topic=EV, payload=up_event(dev, receptions, f_cnt), mid=mid, qos=1)

    def test_heartbeat_carries_stalled_s_and_a_draining_backlog_is_healthy(self):
        for n in range(100):
            self.p.on_message(self.cl, None, self.msg(data_up("26011234", n), mid=n))
        start = self.t
        while self.p.core.depth():
            self.p.tick(self.cl, self.t, self.t)
            self.assertIsNone(self.p.health_problem(self.t))
            self.t += 0.1
        self.assertGreater(self.t - start, 39)
        hb = json.loads(self.cl.retained[pacer.STATUS_TOPIC])
        self.assertIn("stalled_s", hb)
        self.assertEqual(len(self.cl.published), 100)

    def test_chirpstack_accepted_receptions_are_cancelled_from_queue_and_spool(self):
        rx = []
        for n in range(4):
            m, r = self.frame(n)
            self.p.on_message(self.cl, None, m)
            rx.append(r)
        self.p.on_message(self.cl, None, self.event([rx[1]], 1, mid=900))
        self.p.on_message(self.cl, None, self.event([rx[2]], 2, mid=901))
        self.assertIn(901, self.cl.acked)
        self.assertEqual(self.p.core.depth(), 2)
        self.assertEqual(len(self.p.spool.all()), 2)
        self.assertEqual(self.p.m.total("cancelled"), 2)
        self.assertEqual(self.p.m.total("received"), 4)                  # an event is not a frame
        self.reconciles(self.p)

    def test_only_the_receptions_chirpstack_names_are_cancelled(self):
        """CANCEL_COPIES=0 (default): exactly the 34031cd behaviour."""
        m1, r1 = self.frame(7, topic=gw_topic(1))
        m2, _ = self.frame(7, topic=gw_topic(2), mid=70)
        self.p.on_message(self.cl, None, m1)
        self.p.on_message(self.cl, None, m2)
        self.p.on_message(self.cl, None, self.event([r1], 7))           # deduplicated without gateway 2's copy
        self.assertEqual([i.topic for q in self.p.core.queues.values() for i in q], [gw_topic(2)])

    def test_a_delivered_but_not_accepted_frame_is_kept(self):
        """Review P1: a publish or a TCP probe proves nothing. Without ChirpStack's event the spool copy stays."""
        m, _ = self.frame(1)
        self.p.on_message(self.cl, None, m)
        self.p.on_message(self.cl, None, self.event([("dd00000079010001", 12345)], 1))   # another frame's reception
        self.assertEqual(self.p.core.depth(), 1)
        self.assertEqual(len(self.p.spool.all()), 1)

    def test_frames_without_an_uplink_id_are_never_cancelled(self):
        self.p.on_message(self.cl, None, self.msg(data_up("26011234", 1), mid=1))
        self.p.on_message(self.cl, None, self.event([(gw_id(T), 1)], 1))
        self.assertEqual(self.p.core.depth(), 1)

    def test_an_event_for_an_already_released_frame_changes_nothing(self):
        m, r = self.frame(1)
        self.p.on_message(self.cl, None, m)
        self.p.tick(self.cl, self.t, self.t)
        self.p.on_message(self.cl, None, self.event([r], 1))
        self.assertEqual(self.p.m.total("cancelled"), 0)
        self.reconciles(self.p)

    def test_an_unreadable_event_is_counted_and_acked(self):
        self.p.on_message(self.cl, None, SimpleNamespace(topic=EV, payload=b"nope", mid=5, qos=1))
        self.assertEqual(self.p.m.total("integration_events_unread"), 1)
        self.assertIn(5, self.cl.acked)
        self.assertEqual(self.p.m.total("received"), 0)

    def test_c2_kill_minus_9_restarted_pacer_does_not_re_release_what_chirpstack_accepted(self):
        """C2: the pacer is killed 3 s after the link returns with 60 frames spooled; the bypass delivers them and
        ChirpStack accepts them; v1's restarted pacer re-released 61 spooled frames (72 duplicates at ChirpStack)."""
        rx = []
        for n in range(60):
            m, r = self.frame(n)
            self.p.on_message(self.cl, None, m)
            rx.append(r)
        self.p.spool.db.close()                                          # kill -9: nothing else runs
        again = self.make()
        self.assertEqual(again.core.depth(), 60)
        for n, r in enumerate(rx[:58]):                                  # ChirpStack accepted 58; 2 were rejected
            again.on_message(self.cl, None, self.event([r], n, mid=1000 + n))   # queued for its session, delivered on connect
        self.t += 10
        while again.core.depth():
            again.tick(self.cl, self.t, self.t)
            self.t += 0.5
        self.assertEqual(len(self.cl.published), 2)                      # only the 2 ChirpStack never accepted
        self.assertEqual(again.spool.all(), [])
        self.assertEqual(again.m.total("cancelled"), 58)


class BypassProbeDisagreement(unittest.TestCase):
    """Field report 2026-11-18: with ChirpStack stopped, its name resolved through the host's DNS search domains to
    another host with the port open. The bypass saw ChirpStack up and overrode the pacer's hold 30 s later, silently
    until then. A disagreement that lasts PROBE_DISAGREE_S is now said and counted; a restart's transient is not."""

    def setUp(self):
        Bypass.setUp(self)

    def hb_as(self, now, reason):
        self.b.on_heartbeat({"gate_open": False, "reason": reason, "oldest_pending_age_s": 0}, now)

    def test_said_once_per_episode_and_counted_once_it_has_lasted(self):
        def step(now, up, reason="chirpstack_unhealthy"):
            self.hb_as(now, reason)                                      # a fresh heartbeat each second, as in service
            self.b.decide(now, up)
        with self.assertLogs("cs-burst-bypass", "WARNING") as logs:
            for now in range(11, 21):
                step(now, True)
            self.assertEqual(self.b.counts["probe_disagreement"], 0)     # 9 s: not yet PROBE_DISAGREE_S (10 s)
            for now in range(21, 26):
                step(now, True)
        self.assertEqual(sum("PROBE DISAGREEMENT" in m for m in logs.output), 1)
        self.assertEqual(self.b.counts["probe_disagreement"], 1)
        step(26, False)                                                  # the probe agrees again: episode over
        self.assertIsNone(self.b.disagree_since)
        for now in range(27, 38):
            step(now, True)
        self.assertEqual(self.b.counts["probe_disagreement"], 2)

    def test_a_restart_transient_is_not_reported(self):
        """Field re-test 2026-11-18: ChirpStack's port opens or closes a second before the pacer's HTTP check agrees."""
        self.hb_as(11, "chirpstack_unhealthy")
        self.b.decide(11, True)
        self.b.decide(12, True)
        self.b.decide(13, False)
        self.hb_as(20, "chirpstack_unhealthy")
        self.b.decide(20, True)
        self.b.decide(21.5, True)
        self.hb_as(22, "resuming")
        self.b.decide(22, True)
        self.assertEqual(self.b.counts["probe_disagreement"], 0)

    def test_no_disagreement_when_both_say_down_or_the_pacer_holds_for_another_reason(self):
        self.hb_as(11, "chirpstack_unhealthy")
        self.b.decide(11, False)
        self.hb_as(12, "hold")
        self.b.decide(12, True)
        self.hb_as(13, "ok")
        self.b.decide(13, True)
        self.assertEqual(self.b.counts["probe_disagreement"], 0)


class V2Bypass(unittest.TestCase):
    setUp = Bypass.setUp

    def frame(self, n, dev="26011234"):
        return uplink_frame(data_up(dev, n))

    def drain(self, frames, start, step, hb_from=None):
        """Release `frames` (topic, payload) one every `step` s from `start`, with a fresh heartbeat; return the first
        time the bypass activates, or None."""
        t = start
        for topic, p in frames:
            self.b.on_output(topic, p, t)
            self.hb(t, stalled_s=step)
            if self.b.decide(t, True):
                return t, frames.index((topic, p))
            t += step
        return None

    def test_a_long_backlog_draining_at_pace_does_not_activate_the_bypass(self):
        self.hb(20)
        frames = [(gw_topic(1 + n % 2), self.frame(n // 2)) for n in range(120)]   # two gateways' copies of 60 frames
        for n, (topic, p) in enumerate(frames):
            self.b.on_input(topic, p, 21 + n * 0.01)
        self.hb(29, stalled_s=0)                                         # ~8 s of reorder hold + resume first
        self.assertEqual(self.b.decide(29, True), [])
        pairs = [frames[i:i + 2] for i in range(0, 120, 2)]
        t = 29.0
        for pair in pairs:
            for topic, p in pair:
                self.b.on_output(topic, p, t)
            self.hb(t, stalled_s=0.4)
            self.assertEqual(self.b.decide(t, True), [], f"fired at {t:.1f}s")
            t += 0.4
        self.assertGreater(t - 21, 31)                                   # the last frame waited past 30 s
        self.assertFalse(self.b.active)

    def test_review_p2_newest_first_replay_drained_in_fcnt_order_does_not_activate(self):
        """Review reproduction: 60 newest-first frames, 8 s before draining, then 401 ms releases. v2's per-frame
        budgets (arrival order) fired with four frames left while the pacer's stall was 0 s."""
        self.hb(20)
        frames = [(T, self.frame(n)) for n in reversed(range(60))]     # newest first
        for n, (topic, p) in enumerate(frames):
            self.b.on_input(topic, p, 21 + n * 0.005)
        self.hb(29, stalled_s=0)
        self.assertEqual(self.b.decide(29, True), [])
        self.assertIsNone(self.drain(list(reversed(frames)), 29.0, 0.401))  # released oldest FCnt first
        self.assertFalse(self.b.active)

    def test_review_p3_a_long_legitimate_hold_keeps_the_backlog_allowance(self):
        """Review reproduction: 100 queued frames, then a long legitimate hold, then a steady drain. v2 rebased every
        frame to the hold's end and fired with 26 frames left while the pacer's stall was 0 s."""
        frames = [(T, self.frame(n)) for n in range(100)]
        for n, (topic, p) in enumerate(frames):
            self.b.on_input(topic, p, 20 + n * 0.01)
        for now in range(21, 200):                                       # ChirpStack really down for ~3 minutes
            self.hb(now, reason="chirpstack_unhealthy", gate_open=False)
            self.assertEqual(self.b.decide(now, chirpstack_up=False), [])
        self.hb(205, stalled_s=0)                                        # resumed; RESUME_S before the first release
        self.assertEqual(self.b.decide(205, True), [])
        self.assertIsNone(self.drain(frames, 205.0, 0.401))
        self.assertFalse(self.b.active)

    def test_a_pacer_that_stops_mid_drain_is_caught_by_progress(self):
        self.hb(20)
        frames = [(T, self.frame(n)) for n in range(500)]               # a deadline of ~230 s for the whole backlog
        for n, (topic, p) in enumerate(frames):
            self.b.on_input(topic, p, 21 + n * 0.001)
        self.assertIsNone(self.drain(frames[:10], 22.0, 0.4))           # 10 released, then nothing
        for now in range(26, 60):
            self.hb(now, stalled_s=now - 25.6)
            out = self.b.decide(now, True)
            if out:
                break
        self.assertTrue(self.b.active)
        self.assertLessEqual(now, 57)                                    # ~MAX_HOLD_S after the last release

    def test_a_skipped_frame_is_caught_while_the_devices_later_frames_flow(self):
        self.hb(20)
        self.b.on_input(T, self.frame(0), 21)                            # the pacer never releases this one
        for k in range(1, 120):
            self.b.on_input(T, self.frame(k), 21 + k)
            self.b.on_output(T, self.frame(k), 21 + k)
            self.hb(21 + k)
            out = self.b.decide(21 + k, True)
            if out:
                break
        self.assertTrue(self.b.active)
        self.assertEqual(out, [(T, self.frame(0))])
        self.assertLessEqual(k, 55)                                      # each new frame adds only PACE_S to the deadline

    def test_stand_down_reads_stalled_s_not_the_backlog_age(self):
        self.hb(20)
        self.b.on_input(T, b"x", 21)
        self.b.decide(31, True)
        self.hb(32, oldest_pending_age_s=25, stalled_s=0.4)              # old but draining
        self.b.decide(32, True)
        self.assertFalse(self.b.active)


class V2Sync(unittest.TestCase):
    """e2e kill -9: with only RESUME_S, one frame in 20 was released ~35 ms before its queued ChirpStack event arrived.
    After every connect the gate waits for the pacer's own marker, queued behind the session's backlog."""
    setUp, tearDown, make, msg = Service.setUp, Service.tearDown, Service.make, Service.msg

    class Client(FakeClient):
        def subscribe(self, topics): self.subs = topics

    def test_shadow_subscribes_to_gateway_input_at_qos_zero(self):
        p = self.make(INTEGRATION_TOPIC="")
        cl = self.Client()
        p.on_connect(cl)
        self.assertIn((p.in_topic, 0), cl.subs)
        self.assertNotIn((p.in_topic, 1), cl.subs)

    def test_active_subscribes_to_gateway_and_integration_at_qos_one(self):
        p = self.make(INTEGRATION_TOPIC="application/+/device/+/event/up")
        cl = self.Client()
        p.on_connect(cl)
        self.assertIn((p.in_topic, 1), cl.subs)
        self.assertIn((p.integration_topic, 1), cl.subs)

    def test_gate_waits_for_the_marker_then_releases(self):
        cl = self.Client()
        self.p.on_connect(cl)
        self.assertIn(self.p.sync_topic, [t for t, _ in cl.subs])
        token = cl.published[-1][1]
        self.assertFalse(self.p.gate(self.t))
        self.assertEqual(self.p.reason, "syncing")
        self.p.on_message(cl, None, SimpleNamespace(topic="pacer/_sync/other", payload=token.encode(), mid=1, qos=1))
        self.assertFalse(self.p.gate(self.t + 1))                          # another pacer's marker: not ours
        self.p.on_message(cl, None, SimpleNamespace(topic=self.p.sync_topic, payload=b"stale", mid=2, qos=1))
        self.assertFalse(self.p.gate(self.t + 1))                          # a marker from an earlier connection
        self.p.on_message(cl, None, SimpleNamespace(topic=self.p.sync_topic, payload=token.encode(), mid=3, qos=1))
        self.assertTrue(self.p.gate(self.t + 1))
        self.assertEqual(self.p.m.total("received"), 0)                   # markers are not frames

    def test_gate_opens_after_sync_max_s_without_the_marker(self):
        p = self.make(SYNC_MAX_S="30", SYNC_IDLE_S="1000")
        p.on_connect(self.Client())
        self.assertFalse(p.gate(self.t + 29))
        self.assertTrue(p.gate(self.t + 30))

    def test_a_quiet_queue_gets_the_marker_again_and_never_opens_the_gate_on_silence(self):
        """Codex P2 (2026-11-16): 10 s of silence is not proof the backlog is complete. A broker that pauses 11 s
        mid-backlog must not open the gate; the pacer re-sends the same marker, which queues behind the rest."""
        p = self.make(SYNC_IDLE_S="10", SYNC_MAX_S="300")
        cl = self.Client()
        p.on_connect(cl)
        token = cl.published[-1][1]
        markers = lambda: [x for t, x in cl.published if t == p.sync_topic]
        for k in range(1, 61):                                           # 60 s of backlog, one frame a second
            self.t += 1
            p.on_message(cl, None, self.msg(data_up("26011234", k), mid=k))
            self.assertFalse(p.gate(self.t), f"opened at {k} s while the backlog was still arriving")
        self.assertEqual(len(markers()), 1)                              # busy queue: no re-send
        self.t += 11                                                     # the broker pauses 11 s mid-backlog
        self.assertFalse(p.gate(self.t))
        self.assertEqual(markers(), [token, token])                      # re-sent, same token
        for k in range(61, 81):                                          # the rest of the backlog
            self.t += 0.1
            p.on_message(cl, None, self.msg(data_up("26011234", k), mid=k))
            self.assertFalse(p.gate(self.t))
        self.t += 30
        self.assertFalse(p.gate(self.t))                                 # silence alone never opens it
        p.on_message(cl, None, SimpleNamespace(topic=p.sync_topic, payload=token.encode(), mid=999, qos=1))
        self.assertTrue(p.gate(self.t))                                  # only the marker does
        self.assertEqual(p.m.total("sync_gave_up"), 0)
        self.assertGreaterEqual(p.m.total("sync_marker_resent"), 1)

    def test_the_hard_cap_is_a_counted_degraded_release(self):
        p = self.make(SYNC_IDLE_S="10", SYNC_MAX_S="60")
        p.on_connect(self.Client())
        for s in range(0, 60, 5):
            self.assertFalse(p.gate(self.t + s))
        with self.assertLogs("cs-burst-pacer", "ERROR") as logs:
            self.assertTrue(p.gate(self.t + 60))
        self.assertIn("DEGRADED", logs.output[0])
        self.assertEqual(p.m.total("sync_gave_up"), 1)

    def test_every_reconnect_syncs_again(self):
        cl = self.Client()
        self.p.on_connect(cl)
        self.p.on_message(cl, None, SimpleNamespace(topic=self.p.sync_topic, payload=cl.published[-1][1].encode(), mid=1, qos=1))
        self.assertTrue(self.p.gate(self.t))
        self.p.on_connect(cl)
        self.assertFalse(self.p.gate(self.t + 1))


class V2ResendSkipsAccepted(unittest.TestCase):
    """e2e kill -9: a frame released just before the gate closed was accepted by ChirpStack, then re-queued by the
    RESEND_S rule and released again. A reception ChirpStack reported accepted is not re-queued."""
    setUp, tearDown, make, msg = Service.setUp, Service.tearDown, Service.make, Service.msg

    def test_an_accepted_frame_is_not_re_queued_when_the_gate_closes(self):
        a, uid = uplink_with_id(data_up("26011234", 1))
        ra = (gw_id(T), uid)
        b, _ = uplink_with_id(data_up("26011234", 2))
        self.p.on_message(self.cl, None, SimpleNamespace(topic=T, payload=a, mid=1, qos=1))
        self.p.on_message(self.cl, None, SimpleNamespace(topic=T, payload=b, mid=2, qos=1))
        self.assertTrue(self.p.gate(self.t))
        self.p.release(self.cl, self.t)
        self.p.release(self.cl, self.t + 0.5)
        self.assertEqual(len(self.cl.published), 2)
        self.p.on_message(self.cl, None, SimpleNamespace(topic=EV, payload=up_event("26011234", [ra], 1), mid=3, qos=1))
        self.health = False
        self.assertFalse(self.p.gate(self.t + 1))
        self.assertEqual(self.p.core.depth(), 1)                         # only the frame ChirpStack never confirmed
        self.assertEqual(self.p.m.total("resend_skipped_accepted"), 1)

    def test_the_gate_closed_log_line_says_how_many_accepted_frames_it_skipped(self):
        """Field report 2026-11-18: "re-queued 0" alone read as a re-send bug; the frames had been accepted."""
        a, uid = uplink_with_id(data_up("26011234", 1))
        b, _ = uplink_with_id(data_up("26011234", 2))
        self.p.on_message(self.cl, None, SimpleNamespace(topic=T, payload=a, mid=1, qos=1))
        self.p.on_message(self.cl, None, SimpleNamespace(topic=T, payload=b, mid=2, qos=1))
        self.assertTrue(self.p.gate(self.t))
        self.p.release(self.cl, self.t)
        self.p.release(self.cl, self.t + 0.5)
        self.p.on_message(self.cl, None, SimpleNamespace(topic=EV, payload=up_event("26011234", [(gw_id(T), uid)], 1), mid=3, qos=1))
        self.health = False
        with self.assertLogs("cs-burst-pacer", "WARNING") as logs:
            self.assertFalse(self.p.gate(self.t + 1))
        self.assertEqual(self.p.requeue_skipped, 1)
        self.assertTrue(any("re-queued 1 frame(s)" in m and "skipped 1 already accepted" in m for m in logs.output), logs.output)



class V2AcceptedIdentity(unittest.TestCase):
    """Review of 37349a1, P1: uplink ids are random 32-bit values. An acceptance must match the frame (DevAddr, FCnt,
    FPort) as well as the reception, and must expire."""
    setUp, tearDown, make, msg = Service.setUp, Service.tearDown, Service.make, Service.msg

    def send(self, p, dev, fcnt, uid, mid):
        payload, _ = uplink_with_id(data_up(dev, fcnt), T, uplink_id=uid)
        p.on_message(self.cl, None, SimpleNamespace(topic=T, payload=payload, mid=mid, qos=1))

    def accept(self, p, dev, fcnt, uid, mid, f_port=1):
        p.on_message(self.cl, None, SimpleNamespace(topic=EV, payload=up_event(dev, [(gw_id(T), uid)], fcnt, f_port), mid=mid, qos=1))

    def test_reviewer_repro_an_event_for_fcnt_1_does_not_cancel_a_queued_fcnt_2_with_the_same_reception_id(self):
        self.send(self.p, "26011234", 2, 4242, 1)
        self.accept(self.p, "26011234", 1, 4242, 2)
        self.assertEqual(self.p.core.depth(), 1)
        self.assertEqual(len(self.p.spool.all()), 1)

    def test_another_device_with_the_same_reception_id_is_not_cancelled(self):
        self.send(self.p, "2601beef", 5, 4242, 1)
        self.accept(self.p, "26011234", 5, 4242, 2)
        self.assertEqual(self.p.core.depth(), 1)

    def test_a_different_fport_is_not_cancelled(self):
        self.send(self.p, "26011234", 5, 4242, 1)
        self.accept(self.p, "26011234", 5, 4242, 2, f_port=2)
        self.assertEqual(self.p.core.depth(), 1)
        self.accept(self.p, "26011234", 5, 4242, 3, f_port=1)
        self.assertEqual(self.p.core.depth(), 0)

    def resend_after_outage(self, accept_dev, accept_age_s):
        self.accept(self.p, accept_dev, 5, 4242, 50)                   # an earlier acceptance with the same reception id
        self.t += accept_age_s
        self.send(self.p, "2601beef", 5, 4242, 1)
        self.assertTrue(self.p.gate(self.t))
        self.p.release(self.cl, self.t)
        self.health = False
        self.p.gate(self.t + 1)                                          # outage noticed: RESEND_S re-queue

    def test_reviewer_repro_another_devices_old_acceptance_does_not_skip_the_resend(self):
        self.resend_after_outage("26011234", 3600)
        self.assertEqual(self.p.core.depth(), 1)
        self.assertEqual(len(self.p.spool.all()), 1)                     # B's frame kept: nothing accepted it

    def test_another_devices_recent_acceptance_does_not_skip_the_resend(self):
        self.resend_after_outage("26011234", 1)
        self.assertEqual(self.p.core.depth(), 1)

    def test_an_expired_acceptance_of_the_same_frame_does_not_skip_the_resend(self):
        self.resend_after_outage("2601beef", 61)                         # ACCEPTED_TTL_S 60
        self.assertEqual(self.p.core.depth(), 1)
        self.assertEqual(len(self.p.accepted_recent), 0)                 # and it was dropped from the cache

    def test_a_fresh_acceptance_of_the_same_frame_skips_the_resend(self):
        self.resend_after_outage("2601beef", 1)
        self.assertEqual(self.p.core.depth(), 0)


class V2RepeatedCopies(unittest.TestCase):
    """External bench 2026-11-17 (34031cd, C2 kill -9): a confirmed-uplink device without ACK during the cut repeated
    FCnt 19 ×8 and FCnt 20 ×6; byte-identical frames, each a reception with its own uplink id. The bypass delivered one
    copy of each, ChirpStack accepted it, the restarted pacer cancelled only that reception and released the other 12,
    which ChirpStack rejected (7 UPLINK_F_CNT_RESET, 5 UPLINK_F_CNT_RETRANSMISSION)."""
    tearDown, make, msg, reconciles = Service.tearDown, Service.make, Service.msg, Service.reconciles
    DEV = "01330a98"
    COPIES = "1"

    def setUp(self):
        Service.setUp(self)
        self.p = self.make(CANCEL_COPIES=self.COPIES)

    def copy(self, fcnt, uid, mid, dev=DEV, body=b"\x01\x02"):
        payload, _ = uplink_with_id(data_up(dev, fcnt, confirmed=True, body=body), T, uplink_id=uid)
        self.p.on_message(self.cl, None, SimpleNamespace(topic=T, payload=payload, mid=mid, qos=1))

    def accept(self, fcnt, uid, mid, dev=DEV):
        self.p.on_message(self.cl, None, SimpleNamespace(topic=EV, payload=up_event(dev, [(gw_id(T), uid)], fcnt), mid=mid, qos=1))

    def queued(self):
        return sorted((i.fcnt, i.rx[1]) for q in self.p.core.queues.values() for i in q)

    def test_bench_repro_repeats_of_an_accepted_frame_are_all_cancelled(self):
        for k in range(8):
            self.copy(19, 1000 + k, mid=k)
        for k in range(6):
            self.copy(20, 2000 + k, mid=10 + k)
        self.copy(21, 3000, mid=30)                                      # a later frame: kept
        self.accept(19, 1007, 900)                                       # the copy the bypass delivered
        self.accept(20, 2005, 901)
        self.assertEqual(self.queued(), [(21, 3000)])
        self.assertEqual(len(self.p.spool.all()), 1)
        self.assertEqual(self.p.m.total("cancelled"), 14)
        self.reconciles(self.p)

    def test_another_gateways_identical_copy_is_cancelled_but_not_other_frames(self):
        """ChirpStack deduplicated FCnt 7 without gateway 2's copy; its event comes after the dedup window closed."""
        for top, fc, uid, mid in ((gw_topic(1), 7, 71, 1), (gw_topic(2), 7, 72, 2), (gw_topic(2), 8, 82, 3)):
            payload, _ = uplink_with_id(data_up(self.DEV, fc, confirmed=True), top, uplink_id=uid)
            self.p.on_message(self.cl, None, SimpleNamespace(topic=top, payload=payload, mid=mid, qos=1))
        self.p.on_message(self.cl, None, SimpleNamespace(
            topic=EV, payload=up_event(self.DEV, [(gw_id(gw_topic(1)), 71)], 7), mid=900, qos=1))
        self.assertEqual([i.fcnt for q in self.p.core.queues.values() for i in q], [8])
        self.reconciles(self.p)

    def test_codex_p2_an_event_naming_an_already_released_reception_cancels_its_queued_copy(self):
        """Review of 2cb1fc8, P2: R1 released, byte-identical R2 queued, the event names R1 (not queued any more)."""
        self.copy(19, 1000, mid=1)
        self.assertTrue(self.p.gate(self.t))
        self.p.release(self.cl, self.t)                                  # R1 out, in `recent`
        self.copy(19, 1001, mid=2)                                       # R2 queued
        self.accept(19, 1000, 900)
        self.assertEqual(self.queued(), [])
        self.copy(19, 1002, mid=3)                                       # and a later copy is cancelled on arrival
        self.assertEqual(self.queued(), [])
        self.assertEqual(len(self.p.spool.all()), 0)
        self.assertEqual(self.p.m.total("cancelled"), 2)
        self.reconciles(self.p)

    def test_a_cancelled_arrival_is_acked_only_after_its_spool_row_is_gone(self):
        self.copy(19, 1000, mid=1)
        self.accept(19, 1000, 900)
        at_ack = {}
        ack = self.cl.ack
        def checking_ack(mid, qos):
            at_ack[mid] = len(self.p.spool.all())
            ack(mid, qos)
        self.cl.ack = checking_ack
        self.copy(19, 1001, mid=2)
        self.assertEqual(at_ack, {2: 0})

    def test_a_copy_arriving_after_the_event_is_cancelled_on_arrival(self):
        """The session queue does not promise that a redelivered copy comes before the event."""
        self.copy(19, 1000, mid=1)
        self.accept(19, 1000, 900)
        self.copy(19, 1001, mid=2)                                       # same bytes, later, own uplink id
        self.assertEqual(self.queued(), [])
        self.assertEqual(len(self.p.spool.all()), 0)
        self.assertIn(2, self.cl.acked)                                  # acknowledged to the broker all the same
        self.assertEqual(self.p.m.total("cancelled"), 2)
        self.reconciles(self.p)

    def test_the_named_reception_arriving_after_the_event_is_cancelled_on_arrival(self):
        """A forwarder QoS 1 resend of the very reception ChirpStack accepted (same uplink id)."""
        self.copy(19, 1000, mid=1)
        self.p.tick(self.cl, self.t, self.t)
        self.t += 10
        self.p.tick(self.cl, self.t, self.t)                             # released
        self.accept(19, 1000, 900)
        self.copy(19, 1000, mid=2)
        self.assertEqual(self.queued(), [])

    def test_other_frames_are_not_cancelled(self):
        """Other bytes: another FCnt, another payload under the same FCnt (not a repeat), another device."""
        self.copy(19, 1000, mid=1)
        self.accept(19, 1000, 900)
        self.copy(20, 1001, mid=2)
        self.copy(19, 1002, mid=3, body=b"\x09\x09")
        self.copy(19, 1003, mid=4, dev="01330a99")
        self.assertEqual(self.queued(), [(19, 1002), (19, 1003), (20, 1001)])

    def test_an_expired_acceptance_does_not_cancel_a_later_copy(self):
        self.copy(19, 1000, mid=1)
        self.accept(19, 1000, 900)
        self.t += 61                                                     # ACCEPTED_TTL_S 60
        self.p.on_message(self.cl, None, SimpleNamespace(topic=EV, payload=up_event("26019999", [(gw_id(T), 5)], 1), mid=901, qos=1))
        self.assertEqual((len(self.p.accepted_recent), len(self.p.accepted_frames)), (1, 0))   # only the new one left
        self.copy(19, 1001, mid=2)
        self.assertEqual(self.queued(), [(19, 1001)])

    def test_a_released_copy_of_an_accepted_frame_is_not_requeued_after_an_outage(self):
        """The event names a reception already released (nothing queued to learn the bytes from); the RESEND_S window
        has the released copies, so their siblings are skipped as well."""
        self.copy(19, 1000, mid=1)
        self.copy(19, 1001, mid=2)
        self.assertTrue(self.p.gate(self.t))
        self.p.release(self.cl, self.t)                                  # both released (one group)
        self.assertEqual(self.queued(), [])
        self.p.on_accepted(up_event(self.DEV, [(gw_id(T), 1000)], 19))   # nothing queued: records the reception only
        self.copy(19, 1000, mid=3)                                       # the named reception again: cancelled
        self.health = False
        self.p.gate(self.t + 1)                                          # RESEND_S re-queue of 1000 and 1001
        self.assertEqual(self.queued(), [])                              # 1001 is a copy of the accepted frame: skipped
        self.assertEqual(self.p.m.total("resend_skipped_accepted"), 2)


class V2RepeatedCopiesOff(V2RepeatedCopies):
    """CANCEL_COPIES=0 (default): only the reception ChirpStack names is cancelled (34031cd). Codex on 2cb1fc8, P1: with
    ChirpStack's skip_fcnt_check, identical bytes can be a legitimate new uplink (an ABP device that reset its counter
    sends the same frame again), so nothing byte-identical may be suppressed unless the operator opts in."""
    COPIES = "0"

    def test_bench_repro_repeats_of_an_accepted_frame_are_all_cancelled(self):
        """The C2 scenario: as on the external bench with 34031cd, the 12 other repeats stay and are released."""
        for k in range(8):
            self.copy(19, 1000 + k, mid=k)
        for k in range(6):
            self.copy(20, 2000 + k, mid=10 + k)
        self.accept(19, 1007, 900)
        self.accept(20, 2005, 901)
        self.assertEqual(len(self.queued()), 12)
        self.assertEqual(self.p.m.total("cancelled"), 2)
        self.reconciles(self.p)

    def test_abp_identical_bytes_after_a_counter_reset_are_delivered(self):
        """Codex acceptance test: FCnt 0 accepted, the device resets and sends the identical frame 20 s later."""
        self.copy(0, 1000, mid=1)
        self.accept(0, 1000, 900)
        self.t += 20
        self.copy(0, 1001, mid=2)
        self.assertEqual(self.queued(), [(0, 1001)])
        self.assertTrue(self.p.gate(self.t))
        self.p.release(self.cl, self.t)
        self.assertEqual(len(self.cl.published), 1)
        self.assertEqual(len(self.p.accepted_frames), 0)

    def test_another_gateways_identical_copy_is_cancelled_but_not_other_frames(self):
        for top, fc, uid, mid in ((gw_topic(1), 7, 71, 1), (gw_topic(2), 7, 72, 2)):
            payload, _ = uplink_with_id(data_up(self.DEV, fc, confirmed=True), top, uplink_id=uid)
            self.p.on_message(self.cl, None, SimpleNamespace(topic=top, payload=payload, mid=mid, qos=1))
        self.p.on_message(self.cl, None, SimpleNamespace(
            topic=EV, payload=up_event(self.DEV, [(gw_id(gw_topic(1)), 71)], 7), mid=900, qos=1))
        self.assertEqual([i.topic for q in self.p.core.queues.values() for i in q], [gw_topic(2)])   # kept

    def test_codex_p2_an_event_naming_an_already_released_reception_cancels_its_queued_copy(self):
        self.copy(19, 1000, mid=1)
        self.assertTrue(self.p.gate(self.t))
        self.p.release(self.cl, self.t)
        self.copy(19, 1001, mid=2)
        self.accept(19, 1000, 900)
        self.assertEqual(self.queued(), [(19, 1001)])                     # kept

    def test_a_cancelled_arrival_is_acked_only_after_its_spool_row_is_gone(self):
        """No cancel on arrival in this mode (34031cd): even the exact reception again (a forwarder QoS 1 resend) is
        spooled, acked, and released."""
        self.copy(19, 1000, mid=1)
        self.accept(19, 1000, 900)
        at_ack = {}
        ack = self.cl.ack
        self.cl.ack = lambda mid, qos: (at_ack.__setitem__(mid, len(self.p.spool.all())), ack(mid, qos))
        self.copy(19, 1000, mid=2)
        self.assertEqual(at_ack, {2: 1})                                  # spooled before the ack
        self.assertEqual(self.queued(), [(19, 1000)])

    def test_the_named_reception_arriving_after_the_event_is_cancelled_on_arrival(self):
        self.copy(19, 1000, mid=1)
        self.accept(19, 1000, 900)
        self.copy(19, 1000, mid=2)
        self.assertEqual(self.queued(), [(19, 1000)])

    def test_a_copy_arriving_after_the_event_is_cancelled_on_arrival(self):
        self.copy(19, 1000, mid=1)
        self.accept(19, 1000, 900)
        self.copy(19, 1001, mid=2)
        self.assertEqual(self.queued(), [(19, 1001)])

    def test_other_frames_are_not_cancelled(self):
        super().test_other_frames_are_not_cancelled()

    def test_an_expired_acceptance_does_not_cancel_a_later_copy(self):
        self.copy(19, 1000, mid=1)
        self.accept(19, 1000, 900)
        self.copy(19, 1001, mid=2)
        self.assertEqual(self.queued(), [(19, 1001)])
        self.assertEqual(len(self.p.accepted_frames), 0)

    def test_a_released_copy_of_an_accepted_frame_is_not_requeued_after_an_outage(self):
        """Only the exact accepted reception is skipped by the RESEND_S re-queue in this mode."""
        self.copy(19, 1000, mid=1)
        self.copy(19, 1001, mid=2)
        self.assertTrue(self.p.gate(self.t))
        self.p.release(self.cl, self.t)
        self.p.on_accepted(up_event(self.DEV, [(gw_id(T), 1000)], 19))
        self.health = False
        self.p.gate(self.t + 1)
        self.assertEqual(self.queued(), [(19, 1001)])
        self.assertEqual(self.p.m.total("resend_skipped_accepted"), 1)


class V2BypassReorder(unittest.TestCase):
    """Radio bench 2026-11-16, T3: lorafwd replayed FCnt 120, 119, 121 while the pacer was dead (kill -9). The bypass
    forwarded them in that order and ChirpStack dropped 119 as a frame-counter rollback. The bypass's drain must apply
    the pacer's FCnt reorder to a gateway replay."""
    setUp = Bypass.setUp

    def replay(self, fcnt, wall_now, lag):
        payload = uplink_frame(data_up("0199cc9a", fcnt))
        return payload, wall_now, lag

    def frame_with_gw_time(self, fcnt, gw_time):
        rx = ld(1, b"dd00000000000456") + ld(3, bytes([0x08]) + (lambda v: bytes(  # Timestamp{seconds}
            [(v >> (7 * i) & 0x7F) | (0x80 if v >> (7 * (i + 1)) else 0) for i in range(5) if i == 0 or v >> (7 * i)]))(gw_time))
        return ld(5, rx) + ld(1, data_up("0199cc9a", fcnt))

    def test_a_replay_forwarded_by_the_bypass_comes_out_in_fcnt_order(self):
        wall0 = 1.7e9
        self.hb(20)
        for i, (fcnt, age) in enumerate(((120, 300), (119, 400), (121, 200))):   # replay order as seen on the bench
            p = self.frame_with_gw_time(fcnt, int(wall0 - age))
            self.assertEqual(pacer.gw_time_of(p), int(wall0 - age))
            self.b.on_input(T, p, 21 + i * 0.001, wall0 + i * 0.001)
        out, t = list(self.b.decide(31, True)), 31.0                     # heartbeat stale: active
        self.assertTrue(self.b.active)
        while t < 60:
            t += 0.1
            out += self.b.due(t)
        self.assertEqual([pacer.fcnt_of(pacer.phy_of(p)[0]) for _, p in out], [119, 120, 121])

    def test_without_the_wall_clock_the_replay_keeps_arrival_order(self):
        """What the bench hit: the same frames, no wall-clock arrival, so no replay is recognised."""
        wall0 = 1.7e9
        self.hb(20)
        for i, (fcnt, age) in enumerate(((120, 300), (119, 400), (121, 200))):
            self.b.on_input(T, self.frame_with_gw_time(fcnt, int(wall0 - age)), 21 + i * 0.001)
        out, t = list(self.b.decide(31, True)), 31.0
        while t < 60:
            t += 0.1
            out += self.b.due(t)
        self.assertEqual([pacer.fcnt_of(pacer.phy_of(p)[0]) for _, p in out], [120, 119, 121])


class V2NoSpin(unittest.TestCase):
    """Radio bench 2026-11-16: with the gate closed and frames due, the release loop waited 0 s, spun, and published
    heartbeats in a tight loop, starving paho's network thread (the 'QoS 1 stall after a reconnect'; the sync marker
    never came back; locally 400 queued frames took 45 s instead of under 1 s)."""
    setUp, tearDown, make, msg = Service.setUp, Service.tearDown, Service.make, Service.msg

    def queue_frames(self, p, n=5):
        for i in range(n):
            p.on_message(self.cl, None, self.msg(data_up("26011234", i), mid=i))

    def test_closed_gate_with_frames_due_waits_the_health_interval(self):
        p = self.make(HEALTH_EVERY_S="1", RESUME_S="5")
        self.queue_frames(p)
        for n, (reason, setup) in enumerate((("chirpstack_unhealthy", lambda: setattr(self, "health", False)),
                                             ("resuming", lambda: setattr(self, "health", True)))):
            with self.subTest(reason=reason):
                setup()
                self.t += 1                                              # the health probe runs once per interval
                p.tick(self.cl, self.t, self.t)
                self.assertEqual(p.reason, reason)
                self.assertEqual(p.wait_s(self.t), 1.0)                 # was 0.0: the spin

    def test_syncing_gate_waits_and_the_marker_wakes_the_loop(self):
        p = self.make(HEALTH_EVERY_S="1")
        cl = V2Sync.Client()
        p.on_connect(cl)
        self.queue_frames(p)
        p.tick(cl, self.t, self.t)
        self.assertEqual((p.reason, p.wait_s(self.t)), ("syncing", 1.0))
        p.wake.clear()
        p.on_message(cl, None, SimpleNamespace(topic=p.sync_topic, payload=cl.published[0][1].encode(), mid=99, qos=1))
        self.assertTrue(p.wake.is_set())                                 # releases start at once, not after 1 s

    def test_open_gate_still_releases_on_time(self):
        p = self.make(HEALTH_EVERY_S="1")
        self.queue_frames(p, 2)
        p.tick(self.cl, self.t, self.t)                                  # releases the first frame
        self.assertEqual(p.reason, "ok")
        self.assertAlmostEqual(p.wait_s(self.t + 0.1), 0.3, places=3)    # next frame at PACE 0.4 s

    def test_no_setting_can_make_the_loop_spin(self):
        self.queue_frames(self.p, 2)                                     # fixture: HEALTH_EVERY_S=0
        self.p.tick(self.cl, self.t, self.t)
        self.assertGreaterEqual(self.p.wait_s(self.t), 0.005)
        self.health = False
        self.p.tick(self.cl, self.t + 1, self.t)
        self.assertGreaterEqual(self.p.wait_s(self.t + 1), 0.1)

    def test_heartbeat_is_rate_limited_but_sent_at_once_on_a_state_change(self):
        class Counting(FakeClient):
            def publish(s, topic, payload, qos=0, retain=False):
                if topic == pacer.STATUS_TOPIC:
                    s.hb = getattr(s, "hb", 0) + 1
                return FakeClient.publish(s, topic, payload, qos, retain)
        cl = Counting()
        for i in range(200):                                             # a busy loop within one second
            self.p.tick(cl, self.t + i * 0.001, self.t)
        self.assertEqual(cl.hb, 1)
        self.health = False                                              # gate closes: reported at once
        self.p.tick(cl, self.t + 0.5, self.t)
        self.assertEqual(cl.hb, 2)
        self.p.tick(cl, self.t + 1.6, self.t)                            # and then about once a second
        self.assertEqual(cl.hb, 3)


class V2Reconnect(unittest.TestCase):
    """Bench B8, 2026-11-16: after a broker restart the pacer reconnected and released a frame 86 ms before ChirpStack's
    gateway backend had subscribed again; the frame went to nobody. A (re)connect now restarts RESUME_S and re-queues
    the RESEND_S window, minus what ChirpStack reported accepted."""
    setUp, tearDown, make, msg = Service.setUp, Service.tearDown, Service.make, Service.msg

    def test_reconnect_waits_resume_s_and_requeues_recent_releases_except_accepted(self):
        p = self.make(RESUME_S="5", RESEND_S="5", HEALTH_EVERY_S="1")
        cl = V2Sync.Client()
        a, uid_a = uplink_with_id(data_up("26011234", 1))
        b, _ = uplink_with_id(data_up("26011234", 2))
        p.on_message(cl, None, SimpleNamespace(topic=T, payload=a, mid=1, qos=1))
        p.on_message(cl, None, SimpleNamespace(topic=T, payload=b, mid=2, qos=1))
        self.assertFalse(p.gate(self.t)); self.t += 5
        self.assertTrue(p.gate(self.t))
        p.release(cl, self.t); p.release(cl, self.t + 0.5)
        p.on_message(cl, None, SimpleNamespace(topic=EV, payload=up_event("26011234", [(gw_id(T), uid_a)], 1), mid=3, qos=1))
        self.t += 1
        rows = len(p.spool.all())
        p.on_connect(cl)                                                  # broker restarted: pacer reconnects
        self.assertEqual((p.core.depth(), len(p.spool.all())), (0, rows))  # paho's thread does no recovery work...
        self.assertFalse(p.gate(self.t))                                  # ...the release thread does, in gate()
        self.assertEqual(p.core.depth(), 1)                               # frame 2 re-queued; frame 1 was accepted
        p.on_message(cl, None, SimpleNamespace(topic=p.sync_topic, payload=cl.published[-1][1].encode(), mid=4, qos=1))
        self.assertFalse(p.gate(self.t))                                  # synced, but RESUME_S starts again
        self.assertEqual(p.reason, "resuming")
        self.assertFalse(p.gate(self.t + 4))
        self.assertTrue(p.gate(self.t + 5))


class V2ReconnectRace(unittest.TestCase):
    """Codex P1 (2026-11-16): on_connect ran on paho's thread while release() was publishing. A frame popped from the
    queue but not yet in `recent` escaped the re-queue, and the batch carried on past the new sync barrier."""
    setUp, tearDown, make, msg = Service.setUp, Service.tearDown, Service.make, Service.msg

    class Blocking(FakeClient):
        """publish() of the first uplink blocks until the test lets it go, like a QoS 1 wait across a reconnect."""
        def __init__(s):
            super().__init__()
            import threading
            s.entered, s.go, s.n = threading.Event(), threading.Event(), 0
        def subscribe(s, topics): pass
        def publish(s, topic, payload, qos=0, retain=False):
            if topic.startswith("pacer/gateway/"):
                s.n += 1
                if s.n == 1:
                    s.entered.set()
                    assert s.go.wait(5)
            return FakeClient.publish(s, topic, payload, qos, retain)

    def test_a_reconnect_during_a_release_stops_the_batch_and_requeues_the_in_flight_frame(self):
        import threading
        p = self.make(RESEND_S="5")
        cl = self.Blocking()
        for k in (1, 2, 3):                                               # three devices: one batch of three
            p.on_message(cl, None, self.msg(data_up("2601123%d" % k, 1), mid=k))
        self.assertTrue(p.gate(self.t))
        th = threading.Thread(target=p.release, args=(cl, self.t))
        th.start()
        self.assertTrue(cl.entered.wait(5))                               # frame 1 is being published...
        p.on_connect(cl)                                                  # ...when the broker connection comes back
        cl.go.set()
        th.join(5)
        out = [t for t, _ in cl.published if t.startswith("pacer/gateway/")]
        self.assertEqual(len(out), 1)                                     # the batch stopped: 2 and 3 were not sent
        self.assertEqual(p.m.total("release_interrupted"), 1)
        self.assertFalse(p.gate(self.t + 1))                              # recovery: closed until the marker
        self.assertEqual(p.reason, "syncing")
        self.assertEqual(p.core.depth(), 3)                               # 2 and 3 kept, and the in-flight 1 re-queued
        self.assertEqual(p.m.total("resent"), 1)

    def test_a_publish_held_across_a_reconnect_longer_than_resend_s_is_still_requeued(self):
        """Codex re-review of 3c4b4d8, P1: the in-flight publish completed 10 s after the reconnect; it was recorded
        at the tick's time, aged out of RESEND_S, and had already left the spool: lost."""
        import threading
        p = self.make(RESEND_S="5")
        cl = self.Blocking()
        for k in (1, 2):
            p.on_message(cl, None, self.msg(data_up("2601123%d" % k, 1), mid=k))
        self.assertTrue(p.gate(self.t))
        th = threading.Thread(target=p.release, args=(cl, self.t))
        th.start()
        self.assertTrue(cl.entered.wait(5))
        p.on_connect(cl)
        self.t += 10                                                      # the publish completes 10 s later (> RESEND_S)
        cl.go.set()
        th.join(5)
        self.t += 0.1
        self.assertFalse(p.gate(self.t))
        self.assertEqual(p.m.total("resent"), 1)                          # the straddling frame is recoverable
        self.assertEqual(p.core.depth(), 2)
        self.assertEqual(len(p.spool.all()), 2)                           # and durable again

    def test_a_reconnect_after_the_last_publish_but_before_the_prune_loses_nothing(self):
        """Codex re-review of dfdb542, P1: the publish completed with no reconnect yet; the reconnect came right after,
        and the release thread stalled > RESEND_S before pruning `recent`. The prune dropped the frame and the recovery
        found it nowhere."""
        p = self.make(RESEND_S="5")
        cl = V2Sync.Client()
        p.on_message(cl, None, self.msg(data_up("26011234", 1), mid=1))
        self.assertTrue(p.gate(self.t))
        clock, fired = p.clock, []
        def stalling_clock():
            caller = sys._getframe(1)                                     # release()'s clock read for the prune
            if caller.f_code.co_name == "release" and "it" in caller.f_locals and not fired \
                    and caller.f_lineno > caller.f_code.co_firstlineno and len(p.recent) == 1:
                fired.append(1)
                p.on_connect(cl)                                          # the reconnect lands now...
                self.t += 10                                              # ...and the thread stalls 10 s (> RESEND_S)
            return clock()
        p.clock = stalling_clock
        p.release(cl, self.t)
        p.clock = clock
        self.assertEqual(fired, [1])
        self.assertEqual(len([x for x in cl.published if x[0].startswith("pacer/gateway/")]), 1)
        self.assertFalse(p.gate(self.t + 0.1))
        self.assertEqual(p.m.total("resent"), 1)                          # still recoverable
        self.assertEqual(len(p.spool.all()), 1)

    def test_two_reconnects_before_recovery_keep_the_first_boundary(self):
        """Codex re-review of bfecde5, P1: a second reconnect overwrote the first one's time, and a frame released just
        before the first fell out of the window."""
        p = self.make(RESEND_S="5")
        cl = V2Sync.Client()
        p.on_message(cl, None, self.msg(data_up("26011234", 1), mid=1))
        self.assertTrue(p.gate(self.t))
        p.release(cl, self.t)                                             # t: frame published
        self.t += 1
        p.on_connect(cl)                                                  # t+1: reconnect A
        self.t += 19
        p.on_connect(cl)                                                  # t+20: reconnect B, before any recovery
        self.t += 1
        self.assertFalse(p.gate(self.t))
        self.assertEqual(p.m.total("resent"), 1)
        self.assertEqual(len(p.spool.all()), 1)
        self.assertIsNone(p.pending_ref)                                  # both covered: nothing left pending

    def test_a_reconnect_during_recovery_stays_pending(self):
        p = self.make(RESEND_S="5")
        cl = V2Sync.Client()
        p.on_connect(cl)
        put_many = p.spool.put_many
        def reconnect_meanwhile(rows):
            self.t += 1
            p.on_connect(cl)                                              # paho thread, mid-recovery
            return put_many(rows)
        p.on_message(cl, None, self.msg(data_up("26011234", 1), mid=1))
        p.gate(self.t)                                                    # recovers the first connect (nothing recent)
        p.on_message(cl, None, SimpleNamespace(topic=p.sync_topic, payload=cl.published[-1][1].encode(), mid=2, qos=1))
        self.assertTrue(p.gate(self.t))
        p.release(cl, self.t)
        self.t += 1
        p.on_connect(cl)
        p.spool.put_many = reconnect_meanwhile
        p.gate(self.t)                                                    # recovery runs; a third connect lands inside it
        p.spool.put_many = put_many
        self.assertNotEqual(p.epoch, p.recovered_epoch)                   # the newer connect is still to recover
        self.assertIsNotNone(p.pending_ref)

    def test_a_marker_arriving_during_gate_is_not_counted_as_a_give_up(self):
        p = self.make(SYNC_MAX_S="300")
        cl = V2Sync.Client()
        p.on_connect(cl)
        token = cl.published[-1][1]
        real = p.lock
        class Hook:                                                       # the marker lands right after gate's locked block
            def __enter__(s): return real.__enter__()
            def __exit__(s, *a):
                r = real.__exit__(*a)
                caller = sys._getframe(1)                                 # only after gate's sync block read the token
                if (caller.f_code.co_name == "gate" and "token" in caller.f_locals
                        and p.sync_token is not None and not getattr(s, "done", False)):
                    s.done = True
                    p.on_message(cl, None, SimpleNamespace(topic=p.sync_topic, payload=token.encode(), mid=1, qos=1))
                return r
        p.lock = Hook()
        p.gate(self.t)
        p.lock = real
        self.assertIsNone(p.sync_token)                                   # the marker did land mid-gate
        self.assertEqual(p.m.total("sync_gave_up"), 0)

    def test_put_many_is_linear(self):
        import time as _t
        p = self.make()
        rows = [("t", b"x", 0.0)] * 20000
        t0 = _t.monotonic()
        self.assertEqual(len(p.spool.put_many(rows)), 20000)
        self.assertLess(_t.monotonic() - t0, 5)                           # quadratic: ~2e8 checks, far longer
        self.assertEqual(p.spool.rows, 20000)

    def test_put_many_rollback_keeps_the_row_count(self):
        p = self.make()
        p.spool.put("t", b"x", 0.0)
        with self.assertRaises(Exception):
            p.spool.put_many([("t", b"y", 0.0), ("t", None, 0.0)])         # NOT NULL fails mid-transaction
        self.assertEqual((p.spool.rows, len(p.spool.all())), (1, 1))

    def test_a_reconnect_between_gate_and_release_publishes_nothing(self):
        p = self.make()
        cl = V2Sync.Client()
        p.on_message(cl, None, self.msg(data_up("26011234", 1), mid=1))
        self.assertTrue(p.gate(self.t))
        p.on_connect(cl)                                                  # paho thread, after the gate said open
        p.release(cl, self.t)
        self.assertEqual([t for t, _ in cl.published if t.startswith("pacer/gateway/")], [])
        self.assertEqual(p.core.depth(), 1)

    def test_a_marker_for_an_older_connection_cannot_open_a_newer_one(self):
        p = self.make()
        cl = V2Sync.Client()
        p.on_connect(cl)
        old = cl.published[-1][1]
        p.on_connect(cl)
        p.on_message(cl, None, SimpleNamespace(topic=p.sync_topic, payload=old.encode(), mid=1, qos=1))
        self.assertFalse(p.gate(self.t))
        self.assertEqual(p.reason, "syncing")

    def test_a_large_requeue_is_one_spool_transaction_off_paho_thread(self):
        """Codex P2: hundreds of re-queued frames, one synchronous=FULL commit each, on paho's network thread."""
        p = self.make(RESEND_S="5")
        cl = V2Sync.Client()
        for k in range(500):
            p.on_message(cl, None, self.msg(data_up("26%06x" % k, 1), mid=k))
        self.assertTrue(p.gate(self.t))
        p.release(cl, self.t)
        calls = []
        put, put_many = p.spool.put, p.spool.put_many
        p.spool.put = lambda *a: calls.append("put") or put(*a)
        p.spool.put_many = lambda rows: calls.append(len(rows)) or put_many(rows)
        p.on_connect(cl)
        self.assertEqual(calls, [])                                       # nothing on paho's thread
        p.gate(self.t + 1)
        self.assertEqual(calls, [500])                                    # one batch on the release thread
        self.assertEqual((p.core.depth(), len(p.spool.all())), (500, 500))


class V2BypassHandback(unittest.TestCase):
    """Codex P3 (2026-11-16): the pacer recovers while the bypass is holding a replay to reorder it. The bypass forwards
    none of the held frames and counts them handed back; the pacer, whose persistent session also received them,
    releases them (covered end to end by the radio bench T3b)."""
    setUp = Bypass.setUp
    frame_with_gw_time = V2BypassReorder.frame_with_gw_time

    def test_stand_down_during_a_reorder_hold_hands_every_held_frame_back(self):
        wall0 = 1.7e9
        self.hb(20)
        for i, (fcnt, age) in enumerate(((120, 300), (119, 400), (121, 200))):
            self.b.on_input(T, self.frame_with_gw_time(fcnt, int(wall0 - age)), 29 + i * 0.001, wall0 + i * 0.001)
        self.assertEqual(self.b.decide(31, True), [])                    # active, holding the replay (REORDER_MS)
        self.assertTrue(self.b.active)
        self.hb(33, stalled_s=0)                                          # the pacer is back mid-hold
        self.assertEqual(self.b.decide(33, True), [])
        self.assertFalse(self.b.active)
        self.assertEqual(self.b.counts["handed_back"], 3)
        out = []
        for t in range(34, 80):
            self.hb(t, stalled_s=0)
            out += self.b.decide(t, True)
        self.assertEqual(out, [])                                         # nothing from the old hold leaks out later


class V2BenchFeedback(unittest.TestCase):
    """External bench 2026-11-16 (eafca16): three remarks."""
    setUp, tearDown, make, msg = Service.setUp, Service.tearDown, Service.make, Service.msg

    def test_json_gw_time_keeps_its_zone_outside_utc(self):
        """gw_time_of took the digits of "+00:00" as part of the fraction, lost the zone and read the time as local."""
        import time as _t
        old = os.environ.get("TZ")
        os.environ["TZ"] = "Asia/Kolkata"
        _t.tzset()
        try:
            for stamp in ("2026-11-10T17:35:06.912345678Z", "2026-11-10T17:35:06.912345678+00:00",
                          "2026-11-10T18:35:06.912345678+01:00", "2026-11-10T17:35:06.9Z"):
                j = json.dumps({"rxInfo": {"gwTime": stamp}}).encode()
                frac = 0.9 if stamp.endswith(".9Z") else 0.912345
                expect = datetime(2026, 11, 10, 17, 35, 6, tzinfo=timezone.utc).timestamp() + frac
                self.assertAlmostEqual(pacer.gw_time_of(j), expect, places=5, msg=stamp)
        finally:
            if old is None:
                os.environ.pop("TZ", None)
            else:
                os.environ["TZ"] = old
            _t.tzset()

    def bypass(self):
        b = Bypass.setUp.__get__(self)
        b()
        return self.b

    def test_bypass_untracks_a_frame_chirpstack_accepted_without_the_pacer_releasing_it(self):
        """'a device backlog is 0s overdue while the pacer reports ok': the pacer cancelled the frame (ChirpStack had it
        from elsewhere), never output it, and the bypass waited for that output until MAX_HOLD_S."""
        b = self.bypass()
        self.hb(20)
        p, uid = uplink_with_id(data_up("26011234", 7))
        b.on_input(T, p, 21)
        self.assertEqual(b.on_accepted(up_event("26011234", [(gw_id(T), uid)], 7), 22), 1)
        for t in range(23, 80):
            self.hb(t)
            self.assertEqual(b.decide(t, True), [])
        self.assertFalse(b.active)
        self.assertEqual((b.counts["untracked_accepted"], len(b.pending), b.by_rx), (1, 0, {}))

    def test_bypass_ignores_an_event_for_another_device_or_reception(self):
        b = self.bypass()
        p, uid = uplink_with_id(data_up("26011234", 7))
        b.on_input(T, p, 21)
        self.assertEqual(b.on_accepted(up_event("26019999", [(gw_id(T), uid)], 7), 22), 0)   # same reception id, other device
        self.assertEqual(b.on_accepted(up_event("26011234", [(gw_id(T), uid + 1)], 7), 22), 0)
        self.assertEqual(len(b.pending), 1)

    def test_bypass_reused_uplink_id_untracks_exactly_the_accepted_frame(self):
        """Codex on 292733c: by_rx was keyed by (gateway, uplink id) only, so FCnt 121 reusing 120's uplink id overwrote
        it, accepting 120 untracked 121, and 120 stayed pending with no index entry. Keyed now by the pacer's identity."""
        b = self.bypass()
        self.hb(20)
        pa, uid = uplink_with_id(data_up("26011234", 120))
        pb, _ = uplink_with_id(data_up("26011234", 121), uplink_id=uid)
        b.on_input(T, pa, 21)
        b.on_input(T, pb, 22)
        self.assertEqual(len(b.by_rx), 2)
        self.assertEqual(b.on_accepted(up_event("26011234", [(gw_id(T), uid)], 120), 23), 1)
        self.assertEqual([x[1] for x in b.pending.values()], [pb])          # 121 still tracked ...
        self.assertEqual(b.on_accepted(up_event("26011234", [(gw_id(T), uid)], 120, f_port=2), 23), 0)   # other FPort
        for t in range(24, 80):                                              # ... and still triggers the bypass
            self.hb(t)
            if b.decide(t, True) or b.active:
                break
        self.assertTrue(b.active)
        self.assertEqual((b.by_rx, len(b.pending)), ({}, 0))                  # activation clears the index

    def test_bypass_reused_uplink_id_accepting_the_later_frame_leaves_the_earlier(self):
        b = self.bypass()
        pa, uid = uplink_with_id(data_up("26011234", 120))
        pb, _ = uplink_with_id(data_up("26011234", 121), uplink_id=uid)
        b.on_input(T, pa, 21)
        b.on_input(T, pb, 22)
        self.assertEqual(b.on_accepted(up_event("26011234", [(gw_id(T), uid)], 121), 23), 1)
        self.assertEqual([x[1] for x in b.pending.values()], [pa])
        self.assertEqual(b.on_accepted(up_event("26011234", [(gw_id(T), uid)], 120), 24), 1)   # 120 keeps its entry
        self.assertEqual((b.by_rx, len(b.pending)), ({}, 0))

    def test_bypass_index_follows_eviction_and_output(self):
        b = self.bypass()
        b.max_track = 2
        frames = [uplink_with_id(data_up("26011234", f)) for f in (1, 2, 3)]
        for i, (p, _u) in enumerate(frames):
            b.on_input(T, p, 21 + i)                                          # the third evicts the first
        self.assertEqual(b.counts["untracked_evicted"], 1)
        self.assertEqual(len(b.by_rx), 2)
        self.assertEqual(b.on_accepted(up_event("26011234", [(gw_id(T), frames[0][1])], 1), 25), 0)
        b.on_output(T, frames[1][0], 26)
        self.assertEqual(len(b.by_rx), 1)
        self.assertEqual(sum(len(v) for v in b.by_rx.values()), len(b.pending))

    def test_bypass_overdue_message_shows_a_fraction(self):
        b = self.bypass()
        self.hb(20)
        b.on_input(T, b"f1", 20)
        for t in range(21, 51):
            self.hb(t)
        self.assertIn("0.4s overdue", b.failure(50.4, True))

    class Broker:
        """Just enough MQTT session semantics for the QoS 0 queueing check: persistent sessions with an in-order queue,
        QoS 0 queued only with queue_qos0_messages, session_present on reconnect."""
        def __init__(self, queue_qos0, keeps_sessions=True):
            self.queue_qos0, self.keeps_sessions, self.sessions, self.online = queue_qos0, keeps_sessions, {}, {}

        def route(self, topic, payload, qos):
            for cid, s in self.sessions.items():
                if topic in s["subs"]:
                    if cid in self.online:
                        self.online[cid].on_message(self.online[cid], None, SimpleNamespace(topic=topic, payload=payload, qos=0))
                    elif qos > 0 or self.queue_qos0:
                        s["queue"].append((topic, payload))

    def probe_factory(self, broker, fail_connect_on=None):
        """`fail_connect_on`: raise on the n-th probe connect (1-based), as a broker that goes away would."""
        connects = [0]
        class C:
            def __init__(s, clean):
                s.clean, s.cid, s.looping = clean, "probe", False
            def connect(s, host, port, keepalive=30):
                connects[0] += 1
                if connects[0] == fail_connect_on:
                    raise ConnectionRefusedError("broker gone")
                if s.clean or not broker.keeps_sessions:
                    broker.sessions.pop(s.cid, None)
                present = s.cid in broker.sessions
                sess = broker.sessions.setdefault(s.cid, {"subs": set(), "queue": []})
                broker.online[s.cid] = s
                s.on_connect(s, None, SimpleNamespace(session_present=present), 0, None)
                for topic, payload in sess["queue"]:
                    s.on_message(s, None, SimpleNamespace(topic=topic, payload=payload, qos=0))
                sess["queue"].clear()
            def loop_start(s): s.looping = True
            def loop_stop(s): s.looping = False
            def subscribe(s, topic, qos):
                broker.sessions[s.cid]["subs"].add(topic)
                s.on_subscribe(s, None, 1, [qos], None)
            def disconnect(s):
                broker.online.pop(s.cid, None)
                if s.clean:
                    broker.sessions.pop(s.cid, None)
                s.on_disconnect(s, None, None, 0, None)
        class Main(FakeClient):
            acks = True                                               # False: the broker never acknowledges
            def publish(s, topic, payload, qos=0, retain=False):
                if s.acks:
                    broker.route(topic, payload, qos)
                return FakeInfo(s.acks)
        made = []
        def factory(clean):
            made.append(C(clean))
            return made[-1], "h", 1
        factory.made = made
        return factory, Main()

    def qos0(self, p, main, level="WARNING"):
        with self.assertLogs("cs-burst-pacer", level) as logs:
            r = p.check_qos0_queueing(main, timeout=0.1)
        return r, "\n".join(logs.output)

    def test_qos0_queueing_check(self):
        for queues, expect in ((True, 1), (False, 0)):
            with self.subTest(queue_qos0_messages=queues):
                broker = self.Broker(queues)
                p = self.make()
                p._probe_client, main = self.probe_factory(broker)
                r, out = self.qos0(p, main, "INFO")
                self.assertEqual((r, p.m.g["broker_queues_qos0"]), (expect, expect))
                if not expect:
                    self.assertIn("queue_qos0_messages true", out)
                self.assertNotIn("probe", broker.sessions)                # the probe session is removed
                self.assertFalse(any(c.looping for c in p._probe_client.made))

    def test_qos0_check_with_a_refused_subscription_proves_nothing(self):
        """An ACL that refuses the probe's subscription (SUBACK 0x80) must not be reported as 'does not queue'."""
        broker = self.Broker(False)
        p = self.make()
        factory, main = self.probe_factory(broker)
        def refusing(clean):
            c, h, port = factory(clean)
            c.subscribe = lambda topic, qos: c.on_subscribe(c, None, 1, [0x80], None)
            return c, h, port
        p._probe_client = refusing
        r, out = self.qos0(p, main)
        self.assertEqual((r, p.m.g["broker_queues_qos0"]), (-1, -1))
        self.assertIn("subscription refused", out)
        self.assertNotIn("probe", broker.sessions)

    def test_qos0_check_is_inconclusive_unless_every_step_is_observed(self):
        """Codex on 292733c: 0 is logged as a broker misconfiguration, so it needs proof. An unacknowledged publish (a
        delayed main client), a broker that drops the probe's session, or a broker gone mid-check is -1, never 0, and
        the probe session is removed whatever happened."""
        cases = (("unacked", dict(), "not acknowledged"),
                 ("no session kept", dict(keeps_sessions=False), "session not kept"),
                 ("reconnect raises", dict(fail_connect_on=2), "could not run"))
        for name, kw, why in cases:
            with self.subTest(name):
                broker = self.Broker(False, keeps_sessions=kw.get("keeps_sessions", True))
                p = self.make()
                p._probe_client, main = self.probe_factory(broker, kw.get("fail_connect_on"))
                if name == "unacked":
                    main.acks = False
                r, out = self.qos0(p, main)
                self.assertEqual((r, p.m.g["broker_queues_qos0"]), (-1, -1))
                self.assertIn(why, out)
                self.assertNotIn("BROKER DOES NOT QUEUE", out)
                self.assertNotIn("probe", broker.sessions)                # cleanup ran (finally)
                self.assertFalse(any(c.looping for c in p._probe_client.made))

    def test_qos0_check_warns_when_the_probe_session_cannot_be_removed(self):
        broker = self.Broker(True)
        p = self.make()
        p._probe_client, main = self.probe_factory(broker, fail_connect_on=3)   # the clean cleanup connect fails
        r, out = self.qos0(p, main)
        self.assertEqual(r, 1)                                       # the verdict was observed before cleanup
        self.assertIn("could not remove the probe session", out)
