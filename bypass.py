#!/usr/bin/env python3
"""cs-burst-bypass: automatic fail-open for cs-burst-pacer (requirement R2: a hung or broken pacer must not hold uplinks).

A separate, minimal process. It holds no spool and never paces. It OBSERVES three topics on the same broker:
  gateway/+/event/+          what the gateways sent (input);
  pacer/gateway/+/event/+    what reached ChirpStack (the pacer's output, or this bypass's own);
  pacer/_status/pacer        the pacer's heartbeat, published by its RELEASE LOOP (a hung loop stops it).
It tracks each input frame until the same frame appears on the output.

FAIL-OPEN. The bypass becomes ACTIVE when either:
  * the heartbeat is older than STALE_S (pacer crashed, hung, or cut off from the broker); or
  * a device's backlog is OVERDUE, AND the wait is not a legitimate hold. A backlog starts with the device's oldest
    waiting frame, or at the end of the last legitimate hold if that is later (the REFERENCE). It is overdue when
      - it has not fully drained by REFERENCE + MAX_HOLD_S + PACE_S x (its frames released since the reference + its
        frames still waiting): one budget for the whole backlog, whatever order the pacer releases it in (it reorders
        gateway replays by FCnt, so the newest frame may arrive first and leave last); or
      - none of its frames has come out for MAX_HOLD_S since the reference or its last release (a pacer that stops).
    A long backlog draining at PACE_S is therefore never overdue (external two-gateway bench 2026-11-13: a fixed age
    limit fired on a healthy drain), and a skipped frame is still caught while the device's later frames keep flowing,
    because each new frame adds only PACE_S to the budget while time advances by its interval. Legitimate means the heartbeat
    says "hold" (operator switch) or "chirpstack_unhealthy"/"resuming", and this bypass's own, differently-made
    ChirpStack probe (a TCP connect, not the pacer's HTTP check) agrees ChirpStack is down. A pacer that holds while
    ChirpStack is up (a wrong health signal, a pacing bug) is therefore overridden.
While ACTIVE, every frame still waiting and every new frame is forwarded straight to the output, spaced per device by
the pacer's own PacerCore rules (no spool, no gate). An idle device's frame goes at once, as today; a device's backlog
is spaced instead of being dumped into the race. When the pacer's own heartbeat reports it fresh, gate open and
nothing older than MAX_HOLD_S / 2, the bypass stands down. Frames it had not yet drained are left to the pacer, which
holds them too.

WHY THE BYPASS CANNOT LOSE FRAMES BEYOND TODAY'S PATH. It never consumes for anyone: the pacer's persistent session
and spool keep every frame regardless, so the pacer still releases everything it holds when it recovers. The bypass
only adds an earlier, direct copy, and only for frames that are already late.
CANCEL. The pacer cancels a queued frame only when ChirpStack's own integration event says it accepted that
reception (pacer.py, ACCEPTED-BY-CHIRPSTACK CANCEL), so a frame forwarded here is not sent twice once ChirpStack
has it, and a frame forwarded here that ChirpStack did NOT accept is still released by the pacer.
DUPLICATES are bounded and absorbed. A frame forwarded here and released by the pacer before ChirpStack's event reached
it reaches ChirpStack twice. The second copy has a frame counter ChirpStack has already accepted or passed, so it is rejected
by the same check that makes bursts lossy (no second integration event). Its downlink window has closed long
before, so even a confirmed uplink cannot get a second over-the-air ACK. The bench plan verifies both.
If the bypass itself is down, the pacer works as designed. Its absence is alerted (stale /metrics), not silent.

Never logs payloads or credentials.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import socket
import threading
import time
import sys
from collections import OrderedDict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from pacer import PacerCore, accepted_receptions, gateway_identity_matches, identity_checked_gateways, key_of, phy_of, topic_matches                         # dependency-free: frame identity and per-device pacing

log = logging.getLogger("cs-burst-bypass")
STATUS_TOPIC = "pacer/_status/pacer"
BYPASS_STATUS_TOPIC = "pacer/_status/bypass"
LEGIT_HOLD_IF_CHIRPSTACK_DOWN = {"chirpstack_unhealthy", "resuming", "startup"}


class _Backlog:
    """One device's waiting frames, and its progress since the reference (see FAIL-OPEN)."""
    __slots__ = ("start", "waiting", "ref", "out", "last_out")

    def __init__(self, start: float):
        self.start, self.waiting = start, OrderedDict()
        self.ref, self.out, self.last_out = None, 0, None


class BypassCore:
    """Pure decision logic; clock passed in. Returned lists are (input topic, payload) pairs to publish.

    IDENTITY is (gateway topic, sha256 of the radio frame's PHYPayload), observed on the ACTUAL output topic, so a
    payload the pacer legitimately rewrote (the D4 gw_time stamp) still matches its input. Without that, every
    stamped release would look unreleased and trigger a false fail-over (coordinator review of 4e45700f). Frames
    without a decodable PHYPayload are never rewritten, so they are identified by their whole payload.
    ACTIVATION does not dump the backlog in one go: waiting and new frames go through a per-device PacerCore (the
    pacer's own pacing rules, no spool, no gate), so a device's backlog is spaced instead of re-creating the race.
    MEMORY is bounded by bytes (MAX_TRACK_BYTES) and by count; evictions are counted."""

    def __init__(self, stale_s: float = 10.0, max_hold_s: float = 30.0, max_track: int = 500_000, grace_s: float | None = None,
                 started: float = 0.0, max_track_bytes: int = 64 * 1024 * 1024, pace_s: float = 0.4, dedup_s: float = 0.2,
                 replay_s: float = 5.0, reorder_s: float = 6.0, reorder_max_s: float = 20.0):
        self.stale_s, self.max_hold_s, self.max_track, self.max_track_bytes = stale_s, max_hold_s, max_track, max_track_bytes
        self.grace_until = started + (stale_s if grace_s is None else grace_s)   # let a retained heartbeat arrive first
        self.pending: OrderedDict[tuple[str, bytes], tuple] = OrderedDict()   # k -> (arrived, payload, device, wall, accepted id)
        self.by_key: dict[str, _Backlog] = {}                         # per device: its current backlog
        self.pace_s = pace_s
        self.tracked_bytes = 0
        # The drain applies the pacer's FCnt REORDER too: radio bench 2026-11-16 (T3), the gateway replayed 120, 119, 121
        # while the pacer was dead, the bypass forwarded them in that order and ChirpStack dropped 119 as a rollback.
        self._drain_args = (pace_s, dedup_s, replay_s, reorder_s, reorder_max_s)
        self.drain = PacerCore(*self._drain_args)
        self.seq = 0
        self.hb: dict = {}
        self.hb_at: float | None = None
        self.legit_at = -1e18                                         # last moment a hold was legitimate (see failure())
        self.stopping_grace_s, self.stopping_since = 60.0, None       # a PLANNED pacer stop (final heartbeat 'stopping')
        self.active, self.active_since, self.reason = False, None, "startup"
        # Item.accepted_id() (key, fcnt, fport, gateway id, uplink id) -> the tracked frames with that identity, the SAME
        # identity the pacer cancels on: a reused uplink id with another FCnt is another entry, never overwritten.
        self.by_rx: dict[tuple, dict[tuple[str, bytes], None]] = {}
        self.counts = {"seen": 0, "forwarded": 0, "untracked_evicted": 0, "activations": 0, "handed_back": 0,
                       "untracked_accepted": 0, "probe_disagreement": 0}
        self.disagree_since: float | None = None                      # pacer says ChirpStack is down, our probe says up
        self.disagree_warned = False
        # A ChirpStack stopping or starting opens/closes its port a moment before the pacer's HTTP check agrees, so a
        # disagreement is only reported once it has lasted this long (field re-test 2026-11-18: 4 transient ones).
        self.probe_disagree_s = 10.0

    @staticmethod
    def ident(topic: str, payload: bytes) -> tuple[str, bytes]:
        phy, _ = phy_of(payload)
        return topic, hashlib.sha256(phy if phy else payload).digest()

    @staticmethod
    def device(payload: bytes) -> str:
        """The pacing key (DevAddr / DevEUI), or "_" for frames the pacer does not pace."""
        return key_of(phy_of(payload)[0]) or "_"

    def _untrack(self, k: tuple[str, bytes], now: float | None = None) -> tuple | None:
        """Stop tracking a frame; `now` given means it came OUT (progress for its device)."""
        hit = self.pending.pop(k, None)
        if hit is not None:
            aid = hit[4]
            ks = self.by_rx.get(aid) if aid is not None else None
            if ks is not None:
                ks.pop(k, None)
                if not ks:
                    del self.by_rx[aid]
            self.tracked_bytes -= len(hit[1])
            b = self.by_key.get(hit[2])
            if b is not None:
                b.waiting.pop(k, None)
                if now is not None:
                    b.out, b.last_out = b.out + 1, now
                if not b.waiting:
                    del self.by_key[hit[2]]                           # backlog drained: the next frame starts a new one
        return hit

    def _enqueue(self, topic: str, payload: bytes, arrived: float, wall: float = 0.0) -> None:
        """`wall` is the frame's wall-clock arrival: without it a gateway replay is not recognised and not reordered."""
        self.seq += 1
        self.drain.add(PacerCore.make(topic, payload, arrived, self.seq, wall))

    def due(self, now: float) -> list[tuple[str, bytes]]:
        out = [(i.topic, i.payload) for i in self.drain.due(now)]
        self.counts["forwarded"] += len(out)
        return out

    def next_due(self, now: float) -> float | None:
        return self.drain.next_due(now)

    def on_input(self, topic: str, payload: bytes, now: float, wall: float = 0.0) -> list[tuple[str, bytes]]:
        self.counts["seen"] += 1
        if self.active:
            self._enqueue(topic, payload, now, wall)                 # live frames queue behind the device's backlog
            return self.due(now)
        k = self.ident(topic, payload)
        self._untrack(k)
        dev = self.device(payload)
        aid = PacerCore.make(topic, payload, now, 0).accepted_id()
        self.pending[k] = (now, payload, dev, wall, aid)
        if aid is not None:
            self.by_rx.setdefault(aid, {})[k] = None
        b = self.by_key.get(dev)
        if b is None:
            b = self.by_key[dev] = _Backlog(now)
        b.waiting[k] = now
        self.tracked_bytes += len(payload)
        while self.pending and (len(self.pending) > self.max_track or self.tracked_bytes > self.max_track_bytes):
            self._untrack(next(iter(self.pending)))                  # bounded memory; counted, never silent
            self.counts["untracked_evicted"] += 1
        return []

    def on_accepted(self, payload: bytes, now: float) -> int:
        """ChirpStack accepted these receptions (its integration uplink event): stop tracking them. The pacer CANCELS
        such frames and never outputs them, so without this the bypass waited for an output that cannot come and
        activated MAX_HOLD_S later (external bench 2026-11-16: ChirpStack switched to the gateways' topic; one bypass
        activation, "a device backlog is 0s overdue while the pacer reports 'ok'")."""
        key, fcnt, fport, rxs = accepted_receptions(payload)
        n = 0
        if key is None:
            return 0
        for g, u in rxs:                                             # the pacer's full identity, see Item.accepted_id()
            for k in list(self.by_rx.get((key, fcnt, fport, g, u), ())):
                self._untrack(k, now)                                # ChirpStack has it: progress for the device
                n += 1
        self.counts["untracked_accepted"] += n
        return n

    def on_output(self, input_topic: str, payload: bytes, now: float | None = None) -> None:
        self._untrack(self.ident(input_topic, payload), now)

    def on_heartbeat(self, status: dict, now: float) -> None:
        self.hb, self.hb_at = status, now
        if status.get("reason") == "stopping":
            self.stopping_since = self.stopping_since if self.stopping_since is not None else now
        else:
            self.stopping_since = None

    def oldest_age(self, now: float) -> float:
        return now - next(iter(self.pending.values()))[0] if self.pending else 0.0

    def stall(self, now: float) -> float:
        """How many seconds the most overdue device backlog is past its deadline (FAIL-OPEN); 0 when none is."""
        worst = 0.0
        for b in self.by_key.values():
            ref = max(b.start, self.legit_at)
            if b.ref != ref:                                          # new reference (a hold ended later): recount from it
                b.ref, b.out, b.last_out = ref, 0, None
            drained_by = ref + self.max_hold_s + self.pace_s * (b.out + len(b.waiting))
            progress_by = max(ref, b.last_out if b.last_out is not None else ref) + self.max_hold_s
            worst = max(worst, now - drained_by, now - progress_by)
        return worst

    def failure(self, now: float, chirpstack_up: bool) -> str | None:
        if self.stopping_since is not None and now - self.stopping_since <= self.stopping_grace_s:
            self.legit_at = now                                      # planned stop: the spool and the broker queue hold everything
            return None
        hb_age = float("inf") if self.hb_at is None else now - self.hb_at
        if hb_age > self.stale_s:
            return "pacer heartbeat stale" if self.hb_at is not None else "no pacer heartbeat"
        r = self.hb.get("reason")
        disagree = r == "chirpstack_unhealthy" and chirpstack_up
        if disagree:
            if self.disagree_since is None:
                self.disagree_since, self.disagree_warned = now, False
            if not self.disagree_warned and now - self.disagree_since >= self.probe_disagree_s:
                # Said well before the backlog turns overdue: the usual cause is a probe that reaches something else,
                # e.g. a stopped container's name resolved by the host's DNS search domains (see README, Requirements).
                self.disagree_warned = True
                self.counts["probe_disagreement"] += 1
                log.warning("PROBE DISAGREEMENT for %.0fs: the pacer reports ChirpStack unhealthy but this bypass's probe "
                            "reaches it. If ChirpStack is really down, the probe target resolves or connects to something "
                            "else; the bypass will override the pacer's hold once a backlog is overdue",
                            now - self.disagree_since)
        elif self.disagree_since is not None:
            if self.disagree_warned:
                log.info("probe disagreement over after %.0fs", now - self.disagree_since)
            self.disagree_since, self.disagree_warned = None, False
        if r == "hold" or (r in LEGIT_HOLD_IF_CHIRPSTACK_DOWN and not chirpstack_up):
            self.legit_at = now                                      # operator hold, or ChirpStack really down: the spool is the point
            return None
        # Deadlines count from the later of a backlog's start and the END of a legitimate hold, so the pacer gets its
        # full allowance to resume and drain after ChirpStack returns (e2e 2026-11-09: counting from arrival fired the
        # bypass the moment ChirpStack came back, racing the pacer's resume).
        late = self.stall(now)
        if late > 0:
            return (f"a device backlog is {late:.1f}s overdue while the pacer reports '{r}' and chirpstack is "
                    f"{'up' if chirpstack_up else 'down'}")
        return None

    def pacer_recovered(self, now: float) -> bool:
        """Stand down only on the pacer's OWN report: a fresh heartbeat, gate open, and nothing it holds older than half
        MAX_HOLD_S. A pacer that is alive but stuck holding keeps reporting a growing backlog, so the bypass stays active
        instead of flapping every MAX_HOLD_S."""
        stalled = self.hb.get("stalled_s", self.hb.get("oldest_pending_age_s", 1e9))   # older pacers: age only
        return (self.hb_at is not None and now - self.hb_at <= self.stale_s / 2 and self.hb.get("gate_open") is True
                and float(stalled) <= self.max_hold_s / 2)

    def decide(self, now: float, chirpstack_up: bool) -> list[tuple[str, bytes]]:
        if now < self.grace_until:
            return []
        why = self.failure(now, chirpstack_up)
        if why and not self.active:
            self.active, self.active_since, self.reason = True, now, why
            self.counts["activations"] += 1
            n = len(self.pending)
            for (t, _h), (arrived, p, _d, wall, _aid) in self.pending.items():   # oldest first, then paced (and reordered) per device
                self._enqueue(t, p, arrived, wall)
            self.pending.clear()
            self.by_key.clear()
            self.by_rx.clear()
            self.tracked_bytes = 0
            log.error("BYPASS ACTIVE: %s; forwarding %d waiting frame(s), paced per device, and all new frames", why, n)
            return self.due(now)
        if self.active and why is None and self.pacer_recovered(now):
            left = self.drain.depth()
            if left:                                                 # the recovered pacer holds these too: it releases them
                self.drain = PacerCore(*self._drain_args)
                self.counts["handed_back"] += left
            self.active, self.active_since, self.reason = False, None, "pacer healthy"
            log.warning("bypass stood down: pacer heartbeat fresh and its own backlog is short; %d undrained frame(s) "
                        "left to the pacer", left)
            return []
        return self.due(now) if self.active else []


def tcp_up(target: str, timeout: float = 2.0) -> bool:
    try:
        host, port = target.removeprefix("tcp://").rsplit(":", 1)
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except Exception:
        return False


def run(env=os.environ) -> None:
    import paho.mqtt.client as mqtt
    in_topic, prefix = env.get("IN_TOPIC", "gateway/+/event/+"), env.get("OUT_PREFIX", "pacer/")
    identity_gateways = identity_checked_gateways(env)
    integration = env.get("INTEGRATION_TOPIC", "application/+/device/+/event/up")   # the pacer's; empty turns it off
    probe = env.get("CHIRPSTACK_TCP", "tcp://chirpstack:8080")
    stop = threading.Event()
    import signal
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *a: stop.set())
    core = BypassCore(float(env.get("STALE_S", "10")), float(env.get("MAX_HOLD_S", "30")),
                      int(env.get("MAX_TRACK", "500000")), started=time.monotonic(),
                      max_track_bytes=int(env.get("MAX_TRACK_BYTES", str(64 * 1024 * 1024))),
                      pace_s=float(env.get("PACE_MS", "400")) / 1000, replay_s=float(env.get("REPLAY_S", "5")),
                      reorder_s=float(env.get("REORDER_MS", "6000")) / 1000, reorder_max_s=float(env.get("REORDER_MAX_S", "20")))
    core.stopping_grace_s = float(env.get("STOPPING_GRACE_S", "60"))
    core.probe_disagree_s = float(env.get("PROBE_DISAGREE_S", "10"))
    lock, tick = threading.Lock(), [time.monotonic()]
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=env.get("CLIENT_ID", "cs-burst-bypass"),
                         clean_session=True, protocol=mqtt.MQTTv311)
    client.username_pw_set(env.get("MQTT_USERNAME", ""), env.get("MQTT_PASSWORD", ""))

    def publish(pairs):
        for t, p in pairs:
            client.publish(prefix + t, p, qos=1)

    def on_connect(c, u, f, rc, p=None):
        c.subscribe([(in_topic, 0), (prefix + in_topic, 0), (STATUS_TOPIC, 0)] + ([(integration, 0)] if integration else []))
        log.info("connected (rc=%s)", rc)

    def on_message(c, u, msg):
        if not gateway_identity_matches(identity_gateways, msg.topic, msg.payload):
            return
        now, out = time.monotonic(), []
        with lock:
            if msg.topic == STATUS_TOPIC:
                try:
                    core.on_heartbeat(json.loads(msg.payload), now)
                except ValueError:
                    pass
            elif integration and topic_matches(integration, msg.topic):
                core.on_accepted(msg.payload, now)
            elif msg.topic.startswith(prefix):
                core.on_output(msg.topic[len(prefix):], msg.payload, now)
            else:
                out = core.on_input(msg.topic, msg.payload, now, time.time())
        if out:
            publish(out)

    client.on_connect, client.on_message = on_connect, on_message
    host, port = env.get("MQTT_SERVER", "mosquitto:1883").rsplit(":", 1)
    client.connect(host, int(port), keepalive=30)
    client.loop_start()

    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            age = time.monotonic() - tick[0]
            with lock:
                body = "".join(f"cs_burst_bypass_{k}_total {v}\n" for k, v in core.counts.items())
                body += f"cs_burst_bypass_active {int(core.active)}\ncs_burst_bypass_tracked {len(core.pending)}\n"
                body += f"cs_burst_bypass_tracked_bytes {core.tracked_bytes}\ncs_burst_bypass_draining {core.drain.depth()}\n"
                body += f"cs_burst_bypass_oldest_tracked_age_seconds {core.oldest_age(time.monotonic()):.3f}\n"
                body += f"cs_burst_bypass_most_overdue_seconds {core.stall(time.monotonic()):.3f}\n"
            code = 503 if (self.path == "/health" and age > 10) else 200 if self.path in ("/health", "/metrics") else 404
            self.send_response(code)
            self.end_headers()
            self.wfile.write(body.encode())

        def log_message(self, *a):
            pass
    srv = ThreadingHTTPServer((env.get("METRICS_BIND", "0.0.0.0"), int(env.get("METRICS_PORT", "9111"))), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    while not stop.is_set():
        now = time.monotonic()
        up = tcp_up(probe)
        with lock:
            out = core.decide(now, up)
            state = {"active": core.active, "reason": core.reason, "ts": round(time.time(), 3)}
        publish(out)
        client.publish(BYPASS_STATUS_TOPIC, json.dumps(state, separators=(",", ":")), qos=0, retain=True)
        tick[0] = now
        with lock:
            nxt = core.next_due(time.monotonic())
        stop.wait(1.0 if nxt is None else max(0.02, min(1.0, nxt - time.monotonic())))   # finer ticks while draining
    client.disconnect()
    client.loop_stop()


if __name__ == "__main__":
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
    run()
