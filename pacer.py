#!/usr/bin/env python3
"""cs-burst-pacer: serialise each device's uplink backlog before ChirpStack sees it.

WHY. ChirpStack 4 (4.17 and 4.20 alike) processes uplinks concurrently. When a device's frames arrive as a burst,
the earliest lose the race on the frame counter: `device-session: FCntUp already updated`, and the frame is dropped
(chirpstack/chirpstack#1066, closed won't-fix; the maintainer's workaround is to space a device's frames more than the
200 ms deduplication delay). Bursts happen when ChirpStack restarts after an outage, when a gateway drains its
store-and-forward backlog, and on reconnections. Measured on a ChirpStack 4.20 test stack (2026-11-09): only 60 of
182 frames survived a 10-minute backlog delivered as a burst.

WHAT. One MQTT v3.1.1 client with a persistent session (fixed client id, clean_session false) on the ChirpStack broker:
  gateway/+/event/+  ->  durable local spool (SQLite, fsync)  ->  per-device pacing  ->  pacer/gateway/<gw>/event/<type>
ChirpStack's gateway backend subscribes to the pacer prefix instead of the gateways' topic (state and command topics stay
direct). Only `event/up` is paced; other events (stats, ack) pass straight through.

PACING (mirrors cs-standby-replay.py section 7):
  * key = DevAddr for data uplinks, DevEUI for (re)join requests; anything else is not paced;
  * copies of the SAME PHYPayload (several gateways' receptions) form one group: every copy still queued when the
    group is released goes with it, however far apart the copies arrived (two gateways draining their backlogs ~1 s
    apart, the external two-gateway bench 2026-11-13: only 18/78 frames kept both rx_info when grouping was by arrival);
    a copy arriving after its group was released follows at once if it is within DEDUP_S of that RELEASE, so
    ChirpStack's deduplication and RX diversity work as before;
  * successive groups of one key are released at least PACE_S apart, in arrival order; keys are independent;
  * live traffic (a device every minute or so) is never delayed: a key idle for longer than PACE_S releases at once.

REORDER (gateway backlogs). A gateway that drains its store-and-forward buffer may send its newest frame before the
older ones (lorafwd does: bench B5d 2026-11-10). ChirpStack then rejects every older frame of that device as a
frame-counter rollback ("Frame-counter reset or rollover detected"). So a data uplink whose gateway receive time
(rx_info.gw_time) is REPLAY_S or more behind its arrival here is a REPLAY; when one arrives, its device is held for
REORDER_MS after the latest replay (at most REORDER_MAX_S after the first) and its queue is then released in FCnt
order (16-bit, wrap-aware, relative to the last FCnt released). Live frames arriving meanwhile join the ordered queue.
Devices with no replay, joins and frames without gw_time keep plain arrival order. A gateway clock far behind real time
makes its frames look like replays: they are then only delayed by REORDER_MS, never dropped.

CHIRPSTACK GATE. ChirpStack 4.17's own subscription is not durable, so anything released while it is down is lost. The
pacer releases only while ChirpStack is healthy (HEALTH: tcp://host:port or an http(s) URL), waits RESUME_S after it
comes back (its MQTT subscription is established after the port opens), and re-queues whatever it released in the
RESEND_S before it noticed an outage. A re-sent frame that ChirpStack did process is a duplicate it drops on its frame
counter. An operator HOLD file (HOLD_FILE) closes the gate without restarting, which is the cut-over switch.

DURABILITY. A frame is acknowledged to the broker (QoS 1 deliveries) only after it is committed to the spool; it is
deleted only after its republish is acknowledged by the broker. A crash between the two re-sends it (at least once).
Gateways publish at QoS 0, so the broker must set `queue_qos0_messages true` for this session to be queued while the
pacer itself is down; the broker's max_queued_bytes then bounds that queue.

D4 HOOK (off by default, STAMP_GW_TIME=1): for a frame released STAMP_MIN_DELAY_S or more after it arrived, set
rx_info.gw_time to the pacer's broker-arrival time where the gateway supplied none, so ChirpStack can stamp the event
with the time it was received rather than the time it was released. This is a broker-arrival time, not a GPS time.
Whether ChirpStack uses it for the event time has not been verified; leave it off unless you have tested it.

FAIL-OPEN AND ACCOUNTING. A separate process, bypass.py, forwards directly whenever this pacer's heartbeat (published by
its release loop) goes stale or a device makes no progress for MAX_HOLD_S without a legitimate reason (a long backlog
draining at PACE_S is progress). Every frame received ends in exactly one counted outcome (released, passthrough,
refused, cancelled); none is dropped silently. See README.md: the failure-mode table and the bench plan.

ACCEPTED-BY-CHIRPSTACK CANCEL (INTEGRATION_TOPIC). Only ChirpStack can say it has a frame: its MQTT integration publishes
an uplink event, after deduplication, listing every reception it used (rxInfo[].gatewayId + uplinkId, the identity the
gateway forwarder gave each reception). This pacer subscribes to those events in its persistent session, so events
published while it is down are queued for it, and CANCELS the queued receptions they name (counted `cancelled`): a
frame ChirpStack already accepted, typically through the bypass while the pacer was down, is not sent a second time
(external kill -9 bench, 2026-11-13: 61 spooled frames re-released). Nothing else cancels: a frame delivered but not
accepted (rejected, lost in a ChirpStack restart, never consumed) keeps its spool copy and is released again.
A queued reception is cancelled only when the event matches the FRAME as well as the reception: same DevAddr, same
16-bit FCnt, same FPort, same (gateway id, uplink id). Uplink ids are random 32-bit values and can collide; a
collision across devices or frames therefore cannot cancel anything (review of 37349a1). Receptions without an uplink
id are never cancelled. The event carries the decrypted payload; it is never logged or
stored. INTEGRATION_TOPIC="" turns this off.
RECONNECT. A broker restart also drops ChirpStack's non-durable subscription; it subscribes again a moment after the
broker returns (radio bench 2026-11-16: 86 ms after the pacer had already released a frame into nothing). So every
(re)connect is treated like ChirpStack coming back: the gate waits RESUME_S again, and what was released in the last
RESEND_S before the drop is re-queued (minus what ChirpStack reported accepted).
SYNC. After every (re)connect the gate stays closed ("syncing") until the session's queued messages have arrived, so
events queued while the pacer was down cancel their frames BEFORE the first release (e2e kill -9: with only RESUME_S,
one frame in 20 was released ~35 ms before its event arrived). The pacer publishes a marker to SYNC_TOPIC/<client id>
right after subscribing; the broker queues it behind everything already waiting for the session, so its arrival means
the backlog has been delivered. If it never comes, the gate opens anyway once nothing has arrived for SYNC_IDLE_S
(10 s), or after SYNC_MAX_S (300 s) in all cases. The queue arrives at the spool's fsync rate (~40-50 frames/s
measured), so a fixed short cap gave up mid-backlog.

Never logs payloads or credentials.
"""
from __future__ import annotations

import base64
import bisect
import hashlib
import json
import logging
import os
import re
import socket
import signal
import sqlite3
import threading
from collections import OrderedDict
import time
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

log = logging.getLogger("cs-burst-pacer")


# ── frame identity (no dependency: a minimal protobuf reader for UplinkFrame.phy_payload = field 1) ─────────────

def _varint(buf: bytes, i: int) -> tuple[int, int]:
    shift = value = 0
    while True:
        if i >= len(buf) or shift > 63:
            raise ValueError("bad varint")
        b = buf[i]; i += 1
        value |= (b & 0x7F) << shift
        if not b & 0x80:
            return value, i
        shift += 7


def protobuf_phy(payload: bytes) -> bytes | None:
    """UplinkFrame.phy_payload (field 1, length-delimited), or None when the payload is not such a message."""
    i = 0
    try:
        while i < len(payload):
            tag, i = _varint(payload, i)
            fno, wt = tag >> 3, tag & 7
            if wt == 0:
                _, i = _varint(payload, i)
            elif wt == 1:
                i += 8
            elif wt == 2:
                n, i = _varint(payload, i)
                if fno == 1:
                    return payload[i:i + n] if i + n <= len(payload) else None
                i += n
            elif wt == 5:
                i += 4
            else:
                return None
    except ValueError:
        return None
    return None


def phy_of(payload: bytes) -> tuple[bytes | None, str]:
    """(PHYPayload, encoding). Gateway bridges and the MQTT forwarder publish protobuf by default; JSON is accepted."""
    if payload[:1] == b"{":
        try:
            return base64.b64decode(json.loads(payload)["phyPayload"]), "json"
        except Exception:
            return None, "unknown"
    phy = protobuf_phy(payload)
    return (phy, "protobuf") if phy else (None, "unknown")


def key_of(phy: bytes | None) -> str | None:
    """The pacing key: DevAddr for data uplinks, DevEUI for join and rejoin requests, None for anything else."""
    if not phy:
        return None
    mt = phy[0] >> 5
    if mt in (2, 4) and len(phy) >= 8:                        # Un/ConfirmedDataUp: DevAddr little-endian at 1..5
        return "devaddr:" + phy[1:5][::-1].hex()
    if mt == 0 and len(phy) >= 19:                             # JoinRequest: JoinEUI[1:9] DevEUI[9:17]
        return "deveui:" + phy[9:17][::-1].hex()
    if mt == 6 and len(phy) >= 2:                              # RejoinRequest: type 0/2 DevEUI[5:13], type 1 DevEUI[10:18]
        if phy[1] in (0, 2) and len(phy) >= 13:
            return "deveui:" + phy[5:13][::-1].hex()
        if phy[1] == 1 and len(phy) >= 18:
            return "deveui:" + phy[10:18][::-1].hex()
    return None


def fport_of(phy: bytes | None) -> int | None:
    """The FPort of a data uplink (after FHDR: DevAddr[1:5] FCtrl[5] FCnt[6:8] FOpts[8:8+FOptsLen]), None when absent."""
    if not (phy and phy[0] >> 5 in (2, 4) and len(phy) >= 8):
        return None
    i = 8 + (phy[5] & 0x0F)
    return phy[i] if len(phy) > i + 4 else None                   # + 4: MIC; FPort exists only with a FRMPayload part


def fcnt_of(phy: bytes | None) -> int | None:
    """The 16-bit FCnt of a data uplink (FHDR: DevAddr[1:5] FCtrl[5] FCnt[6:8], little-endian), else None."""
    if phy and phy[0] >> 5 in (2, 4) and len(phy) >= 8:
        return int.from_bytes(phy[6:8], "little")
    return None


def _ld_field(buf: bytes, want: int) -> bytes | None:
    """The first length-delimited field `want` of a protobuf message, or None."""
    i = 0
    try:
        while i < len(buf):
            tag, i = _varint(buf, i)
            fno, wt = tag >> 3, tag & 7
            if wt == 0:
                _, i = _varint(buf, i)
            elif wt == 1:
                i += 8
            elif wt == 2:
                n, i = _varint(buf, i)
                if fno == want:
                    return buf[i:i + n] if i + n <= len(buf) else None
                i += n
            elif wt == 5:
                i += 4
            else:
                return None
    except ValueError:
        return None
    return None


def gw_time_of(payload: bytes) -> float | None:
    """rx_info.gw_time (UplinkFrame field 5 -> UplinkRxInfo field 3, a Timestamp) as epoch seconds, or None."""
    if payload[:1] == b"{":
        try:
            rx = json.loads(payload).get("rxInfo")
            rx = rx[0] if isinstance(rx, list) and rx else rx
            t = rx.get("gwTime") if isinstance(rx, dict) else None
            if not t:
                return None
            t = t.replace("Z", "+00:00")
            if "." in t:                                         # fromisoformat takes at most 6 fractional digits
                head, rest = t.split(".", 1)
                n = 0
                while n < len(rest) and rest[n].isdigit():           # the fraction ends at the zone ("+00:00" has digits)
                    n += 1
                frac, tz = rest[:n], rest[n:]
                t = f"{head}.{frac[:6]}{tz}"
            return datetime.fromisoformat(t).timestamp()
        except Exception:
            return None
    rx = _ld_field(payload, 5)
    ts = _ld_field(rx, 3) if rx else None
    if ts is None:
        return None
    secs = nanos = 0
    i = 0
    try:
        while i < len(ts):
            tag, i = _varint(ts, i)
            if tag & 7 != 0:
                return None
            v, i = _varint(ts, i)
            if tag >> 3 == 1:
                secs = v
            elif tag >> 3 == 2:
                nanos = v
    except ValueError:
        return None
    return secs + nanos / 1e9 if secs else None


def rx_ident(payload: bytes, topic: str) -> tuple[str, int] | None:
    """(gateway id, uplink id) of the reception (UplinkFrame.rx_info: gateway_id = 1, uplink_id = 2), or None when the
    uplink id is missing or zero. The gateway id falls back to the topic's gateway/<id>/... segment."""
    gw_id, up = None, 0
    if payload[:1] == b"{":
        try:
            rx = json.loads(payload).get("rxInfo")
            rx = rx[0] if isinstance(rx, list) and rx else rx
            if isinstance(rx, dict):
                gw_id, up = rx.get("gatewayId"), int(rx.get("uplinkId") or 0)
        except Exception:
            return None
    else:
        rx = _ld_field(payload, 5)
        i = 0
        try:
            while rx and i < len(rx):
                tag, i = _varint(rx, i)
                fno, wt = tag >> 3, tag & 7
                if wt == 0:
                    v, i = _varint(rx, i)
                    if fno == 2:
                        up = v
                elif wt == 2:
                    n, i = _varint(rx, i)
                    if fno == 1:
                        gw_id = rx[i:i + n].decode("ascii", "replace")
                    i += n
                elif wt == 1:
                    i += 8
                elif wt == 5:
                    i += 4
                else:
                    break
        except ValueError:
            return None
    if not gw_id:
        parts = topic.split("/")
        gw_id = parts[1] if len(parts) > 2 and parts[0] == "gateway" else None
    return (gw_id.lower(), up) if gw_id and up else None


def accepted_receptions(payload: bytes) -> tuple[str | None, int, int, list[tuple[str, int]]]:
    """From a ChirpStack integration uplink event (JSON, or protobuf integration.UplinkEvent): the pacing key, the 16-bit
    FCnt, the FPort, and the (gateway id, uplink id) receptions ChirpStack used. Key None when it can't be read.
    Protobuf JSON omits zero values, so a missing fCnt or fPort is 0."""
    try:
        if payload[:1] == b"{":
            j = json.loads(payload)
            addr, fcnt, fport = j.get("devAddr"), int(j.get("fCnt") or 0), int(j.get("fPort") or 0)
            rxs = [(r.get("gatewayId"), int(r.get("uplinkId") or 0)) for r in j.get("rxInfo") or []]
        else:
            from chirpstack_api import integration
            ev = integration.UplinkEvent()
            ev.ParseFromString(payload)
            addr, fcnt, fport = ev.dev_addr, ev.f_cnt, ev.f_port
            rxs = [(r.gateway_id, r.uplink_id) for r in ev.rx_info]
    except Exception:
        return None, 0, 0, []
    key = "devaddr:" + addr.lower() if isinstance(addr, str) and len(addr) == 8 else None
    return key, fcnt & 0xFFFF, fport, [(g.lower(), u) for g, u in rxs if g and u]


def topic_matches(sub: str, topic: str) -> bool:
    """MQTT subscription match with + and # wildcards."""
    s, t = sub.split("/"), topic.split("/")
    for i, part in enumerate(s):
        if part == "#":
            return True
        if i >= len(t) or (part != "+" and part != t[i]):
            return False
    return len(s) == len(t)


def identity_checked_gateways(env):
    raw = env.get("MQTT_IDENTITY_GATEWAYS", "")
    if not raw:
        return frozenset()
    ids = raw.split(",")
    if any(not re.fullmatch(r"[a-f0-9]{16}", item) for item in ids):
        raise ValueError("MQTT_IDENTITY_GATEWAYS requires comma-separated lowercase 16-hex EUIs")
    return frozenset(ids)


def gateway_identity_matches(ids, topic, payload):
    """For admitted Native gateways, bind the broker-authorised topic to the decoded reception."""
    parts = topic.split("/")
    if len(parts) < 2 or parts[0] != "gateway" or parts[1] not in ids:
        return True
    if len(parts) != 4 or parts[2] != "event" or parts[3] not in ("up", "stats"):
        return False

    from chirpstack_api import gw
    from google.protobuf.json_format import Parse, ParseError
    from google.protobuf.message import DecodeError

    event = gw.UplinkFrame() if parts[3] == "up" else gw.GatewayStats()
    try:
        # Match the JSON/protobuf discriminator in the deployed ChirpStack v4.17 MQTT backend.
        if b"gatewayId" in payload:
            Parse(payload.decode("utf-8"), event)
        else:
            event.ParseFromString(payload)
    except (DecodeError, ParseError, UnicodeError, RecursionError, ValueError):
        return False
    if parts[3] == "up":
        return (event.HasField("rx_info") and not event.HasField("rx_info_legacy")
                and event.rx_info.gateway_id == parts[1])
    return not event.gateway_id_legacy and event.gateway_id == parts[1]


def is_uplink_event(topic: str) -> bool:
    return topic.rsplit("/", 1)[-1] == "up"


# ── the pacing core: pure, clock passed in, no I/O (unit-tested) ─────────────────────────────────────────────────

@dataclass(order=True)
class Item:
    arrived: float
    seq: int
    topic: str = field(compare=False)
    payload: bytes = field(compare=False, repr=False)
    key: str | None = field(compare=False, default=None)
    group: bytes | None = field(compare=False, default=None, repr=False)
    wall: float = field(compare=False, default=0.0)        # wall-clock arrival: spool, gw_time stamp, replay test
    fcnt: int | None = field(compare=False, default=None)
    gw_time: float | None = field(compare=False, default=None)
    rx: tuple[str, int] | None = field(compare=False, default=None)   # (gateway id, uplink id) of this reception
    fport: int | None = field(compare=False, default=None)

    def accepted_id(self) -> tuple | None:
        """Frame + reception identity matched against ChirpStack's events; None: never cancellable."""
        return None if self.rx is None or self.fcnt is None else (self.key, self.fcnt, self.fport, *self.rx)

    def frame_id(self) -> tuple | None:
        """The frame's bytes (device + PHYPayload hash): every reception of one transmission AND a device's repeats of
        it (a confirmed uplink re-sent without ACK) share it. ChirpStack rejects any copy once one is accepted."""
        return None if self.key is None or self.group is None else (self.key, self.group)


@dataclass
class _Last:
    released: float                 # pacing reference: the release, moved to the acknowledged send by Pacer.release
    group: bytes | None
    group_released: float           # when the group was handed out: ChirpStack's dedup window opens about then
    fcnt: int | None = None


class PacerCore:
    def __init__(self, pace_s: float = 0.4, dedup_s: float = 0.2,
                 replay_s: float = 5.0, reorder_s: float = 6.0, reorder_max_s: float = 20.0):
        if pace_s <= dedup_s:
            raise ValueError("pace must exceed the deduplication delay")
        self.pace_s, self.dedup_s = pace_s, dedup_s
        self.replay_s, self.reorder_s, self.reorder_max_s = replay_s, reorder_s, reorder_max_s
        self.queues: dict[str, list[Item]] = {}
        self.passthrough: list[Item] = []
        self.last: dict[str, _Last] = {}
        self.hold: dict[str, list[float]] = {}      # key -> [first replay arrived, release not before]
        self.ordered: set[str] = set()              # keys whose queue is kept in FCnt order until it empties

    @staticmethod
    def make(topic: str, payload: bytes, arrived: float, seq: int, wall: float = 0.0) -> Item:
        """`arrived` is a MONOTONIC time (pacing and grouping never see a wall-clock step); `wall` is metadata."""
        up = is_uplink_event(topic)
        phy, _ = phy_of(payload) if up else (None, "n/a")
        key = key_of(phy) if up else None
        fcnt = fcnt_of(phy) if key else None
        gwt = gw_time_of(payload) if fcnt is not None else None
        rx = rx_ident(payload, topic) if fcnt is not None else None
        return Item(arrived, seq, topic, payload, key, hashlib.sha256(phy).digest() if phy else None, wall, fcnt, gwt, rx,
                    fport_of(phy) if fcnt is not None else None)

    def is_replay(self, it: Item) -> bool:
        return (it.fcnt is not None and it.gw_time is not None and it.wall > 0
                and it.wall - it.gw_time >= self.replay_s)

    def _order(self, key: str, q: list[Item]) -> None:
        """Sort an ordered queue in place: FCnt after the last one released (16-bit wrap), then arrival. Without a
        released FCnt, relative to the earliest-arrived frame. Frames without an FCnt go last, in arrival order."""
        last = self.last.get(key)
        if last is not None and last.fcnt is not None:
            ref, off = last.fcnt, 0
        else:
            first = min((x for x in q if x.fcnt is not None), key=lambda x: (x.arrived, x.seq), default=None)
            ref, off = (first.fcnt if first else 0), 0x8000
        q.sort(key=lambda x: ((x.fcnt - ref + off) & 0xFFFF if x.fcnt is not None else 1 << 17, x.arrived, x.seq))

    def oldest_age(self, now: float) -> float:
        return self.max_lag(now)

    def _late_copy(self, key: str, head: Item, now: float) -> bool:
        """A copy of the group just released, still inside ChirpStack's deduplication window: it goes at once."""
        last = self.last.get(key)
        return last is not None and head.group == last.group and now - last.group_released < self.dedup_s

    def max_stall(self, now: float, since: float = -1e18) -> float:
        """The longest any device with queued frames has gone without a release, counted from the latest of: its
        oldest queued frame's arrival, its last release, and `since` (when the gate last opened). A long BACKLOG that
        drains one frame per PACE_S is progress, not a stall: the external bench (2026-11-13) had the last of 60 frames
        wait ~32 s at the default pace, past a 30 s age limit, although nothing was stuck."""
        worst = 0.0
        for key, q in self.queues.items():
            if not q:
                continue
            oldest = min(x.arrived for x in q) if key in self.ordered else q[0].arrived
            last = self.last.get(key)
            ref = max(oldest, last.released if last is not None else -1e18, since)
            worst = max(worst, now - ref)
        return worst

    def cancel(self, key: str | None, accepted: set[tuple], copies: bool = False,
               frames: set[tuple] = frozenset()) -> list[Item]:
        """Remove and return the queued items of `key` whose frame + reception identity ChirpStack reported accepted.
        With `copies` (CANCEL_COPIES=1 only) also every queued byte-identical copy of an exactly matched item and of the
        frame ids in `frames` (frames released here whose reception ChirpStack then named). External bench
        2026-11-17, a confirmed-uplink device repeated FCnt 19 ×8 during the cut; ChirpStack accepted one copy, the
        pacer cancelled only that reception and released the other repeats, which ChirpStack rejected."""
        q = self.queues.get(key) if key else None
        if not q:
            return []
        exact = [x for x in q if x.accepted_id() is not None and x.accepted_id() in accepted]
        hit = ({x.frame_id() for x in exact} | set(frames)) - {None} if copies else set()
        gone = [x for x in q if (x.accepted_id() is not None and x.accepted_id() in accepted) or x.frame_id() in hit]
        for x in gone:
            q.remove(x)
        if not q:
            del self.queues[key]
            self.ordered.discard(key)
            self.hold.pop(key, None)
        return gone

    def add(self, item: Item) -> bool:
        """Queue an item. True when it is a replay that STARTED a reorder hold for its device."""
        if item.key is None:
            bisect.insort(self.passthrough, item)
            return False
        q = self.queues.setdefault(item.key, [])
        started = False
        if self.is_replay(item):
            h = self.hold.get(item.key)
            if h is None:
                self.hold[item.key] = [item.arrived, item.arrived + self.reorder_s]
                started = True
            else:
                h[1] = min(max(h[1], item.arrived + self.reorder_s), h[0] + self.reorder_max_s)
            self.ordered.add(item.key)
        if item.key in self.ordered:
            q.append(item)
            self._order(item.key, q)
        else:
            bisect.insort(q, item)                                         # arrival order, also for re-queued items
        return started

    def depth(self) -> int:
        return len(self.passthrough) + sum(len(q) for q in self.queues.values())

    def max_lag(self, now: float) -> float:
        heads = [q[0].arrived for q in self.queues.values() if q] + [i.arrived for i in self.passthrough[:1]]
        return max((now - a for a in heads), default=0.0)

    def due(self, now: float) -> list[Item]:
        """Everything releasable at `now`, in release order."""
        out, self.passthrough = self.passthrough, []
        for key in list(self.queues):
            q = self.queues[key]
            h = self.hold.get(key)
            if h is not None:
                if now < h[1]:
                    continue                                               # gathering the device's backlog
                del self.hold[key]
            while q:
                head, last = q[0], self.last.get(key)
                same = self._late_copy(key, head, now)
                if not (same or last is None or now - last.released >= self.pace_s):
                    break
                q.pop(0)
                out.append(head)
                if not same:
                    self.last[key] = _Last(now, head.group, now, head.fcnt)
                    copies = [x for x in q if x.group == head.group]        # every queued copy, any arrival gap
                    for c in copies:
                        q.remove(c)
                        out.append(c)
            if not q:
                del self.queues[key]
                self.ordered.discard(key)
        stale = now - max(10 * self.pace_s, 60.0)
        for k in [k for k, v in self.last.items() if v.released < stale and k not in self.queues]:
            del self.last[k]
        return out

    def next_due(self, now: float) -> float | None:
        """Earliest time something becomes releasable (now if anything is due)."""
        if self.passthrough:
            return now
        t = None
        for key, q in self.queues.items():
            last = self.last.get(key)
            at = now if last is None else max(now, last.released + self.pace_s)
            if self._late_copy(key, q[0], now):
                at = now
            if key in self.hold:                                           # held: not before the hold ends
                at = max(at, self.hold[key][1])
            t = at if t is None else min(t, at)
        return t


# ── D4 hook: stamp a broker-arrival gw_time where the gateway supplied none (off by default) ─────────────────────

def stamp_gw_time(payload: bytes, arrived: float) -> tuple[bytes, bool]:
    """UplinkFrame carries ONE rx_info (a single message in chirpstack_api 4.x, `rxInfo` object in JSON): set its gw_time
    to `arrived` only when the gateway supplied none."""
    ts = datetime.fromtimestamp(arrived, tz=timezone.utc)
    if payload[:1] == b"{":
        try:
            j = json.loads(payload)
            rx = j.get("rxInfo")
            if not isinstance(rx, dict) or rx.get("gwTime"):
                return payload, False
            rx["gwTime"] = ts.isoformat().replace("+00:00", "Z")
            return json.dumps(j, separators=(",", ":")).encode(), True
        except Exception:
            return payload, False
    from chirpstack_api import gw                              # protobuf path needs the real message type
    uf = gw.UplinkFrame()
    uf.ParseFromString(payload)
    if not uf.HasField("rx_info") or uf.rx_info.HasField("gw_time"):
        return payload, False
    uf.rx_info.gw_time.FromDatetime(ts.replace(tzinfo=None))
    return uf.SerializeToString(), True


# ── spool, health, accounting, MQTT ──────────────────────────────────────────────────────────────────────────────
#
# ACCOUNTING (R3, never drop silently). Every frame received has exactly one terminal outcome:
#   released     paced (or immediately, if its device was idle), from the spool, while the gate is open;
#   passthrough  published at once, unpaced, without the spool: the spool is full or failing (reason label);
#   refused      could not be published at all, logged with its reason (only when the broker rejects the publish);
#   cancelled    ChirpStack's own uplink event says it accepted this reception (ACCEPTED-BY-CHIRPSTACK CANCEL);
# and until then it is `pending` (in the spool and queue). A frame re-queued because ChirpStack went down just after its
# release (RESEND_S) is released again and counted `resent`, so: received + resent == released + passthrough + refused
# + cancelled + pending.
# Undecodable or unknown frames are not refused: they take the unpaced lane of the same release path, so they are
# delivered exactly like today, behind the same gate. Duplicates after a re-queue are counted as `resent`.

STATUS_TOPIC = "pacer/_status/pacer"          # retained heartbeat for burst-bypass (bypass.py); outside ChirpStack's filter
SYNC_TOPIC = "pacer/_sync"                     # + "/<client id>": the pacer's own end-of-queue marker (SYNC)
MEMORY_SEQ_BASE = 1 << 50                     # in-memory overflow items: seq above any spool rowid, so ties sort AFTER spooled frames


class Spool:
    def __init__(self, path: str, max_rows: int):
        self.max_rows = max_rows
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("CREATE TABLE IF NOT EXISTS frames (seq INTEGER PRIMARY KEY AUTOINCREMENT, "
                        "topic TEXT NOT NULL, payload BLOB NOT NULL, arrived REAL NOT NULL)")
        self.lock = threading.Lock()
        self.rows = self.db.execute("SELECT count(*) FROM frames").fetchone()[0]

    def put(self, topic: str, payload: bytes, wall: float) -> int | None:
        """The new row's seq; None when the spool is at its cap. Raises sqlite3.Error on a storage failure."""
        with self.lock:
            if self.rows >= self.max_rows:
                return None
            seq = self.db.execute("INSERT INTO frames(topic, payload, arrived) VALUES (?,?,?)",
                                  (topic, payload, wall)).lastrowid
            self.rows += 1
            return seq

    def put_many(self, rows: list[tuple[str, bytes, float]]) -> list[int | None]:
        """put() for several rows in ONE transaction (one fsync): a reconnect re-queue of hundreds of frames must not pay
        a synchronous=FULL commit per frame. Raises sqlite3.Error (nothing inserted) on a storage failure."""
        with self.lock:
            out: list[int | None] = []
            inserted = 0
            self.db.execute("BEGIN")
            try:
                for topic, payload, wall in rows:
                    if self.rows + inserted >= self.max_rows:
                        out.append(None)
                        continue
                    out.append(self.db.execute("INSERT INTO frames(topic, payload, arrived) VALUES (?,?,?)",
                                               (topic, payload, wall)).lastrowid)
                    inserted += 1
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
            self.rows += inserted
            return out

    def delete(self, seq: int) -> None:
        with self.lock:
            self.rows -= self.db.execute("DELETE FROM frames WHERE seq = ?", (seq,)).rowcount

    def all(self):
        with self.lock:
            return self.db.execute("SELECT seq, topic, payload, arrived FROM frames ORDER BY seq").fetchall()


def healthy(target: str, timeout: float = 2.0) -> bool:
    try:
        if target.startswith(("http://", "https://")):
            with urllib.request.urlopen(target, timeout=timeout) as r:
                return 200 <= r.status < 300
        host, port = target.removeprefix("tcp://").rsplit(":", 1)
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except Exception:
        return False


class Metrics:
    def __init__(self):
        self.c: dict[str, int] = {}
        self.g: dict[str, float] = {"gate_open": 0, "pending": 0, "max_lag_seconds": 0.0, "paused_seconds_total": 0.0,
                                    "loop_age_seconds": 0.0}

    def inc(self, name: str, n: int = 1, **labels) -> None:
        k = name + ("{" + ",".join(f'{a}="{b}"' for a, b in sorted(labels.items())) + "}" if labels else "")
        self.c[k] = self.c.get(k, 0) + n

    def total(self, name: str) -> int:
        return sum(v for k, v in self.c.items() if k == name or k.startswith(name + "{"))

    def render(self) -> str:
        lines = [f"cs_burst_pacer_{k.replace('{', '_total{', 1) if '{' in k else k + '_total'} {v}" for k, v in sorted(self.c.items())]
        lines += [f"cs_burst_pacer_{k} {v:.3f}" if isinstance(v, float) else f"cs_burst_pacer_{k} {v}" for k, v in self.g.items()]
        return "\n".join(lines) + "\n"


class Pacer:
    def __init__(self, env=os.environ, clock=time.monotonic, wall=time.time):
        self.clock, self.wall = clock, wall
        self.in_topic = env.get("IN_TOPIC", "gateway/+/event/+")
        self.out_prefix = env.get("OUT_PREFIX", "pacer/")
        self.identity_gateways = identity_checked_gateways(env)
        self.health = env.get("HEALTH", "http://chirpstack:8080/")   # the chirpstack compose healthcheck's own signal
        self.health_every = float(env.get("HEALTH_EVERY_S", "1"))
        self.resume_s = float(env.get("RESUME_S", "5"))
        self.resend_s = float(env.get("RESEND_S", "5"))
        self.max_hold_s = float(env.get("MAX_HOLD_S", "30"))         # /health 503: gate open and a device made no progress this long
        self.stall_s = float(env.get("STALL_S", "10"))               # /health turns 503 when the release loop stops ticking
        self.overflow_max = int(env.get("OVERFLOW_MAX_BYTES", str(64 * 1024 * 1024)))   # in-memory, order-keeping overflow
        self.overflow_bytes, self.overflow_seq = 0, MEMORY_SEQ_BASE
        self.stopping = threading.Event()
        self.hold_file = env.get("HOLD_FILE", "/var/lib/cs-burst-pacer/HOLD")
        self.stamp = env.get("STAMP_GW_TIME", "0") == "1"
        self.integration_topic = env.get("INTEGRATION_TOPIC", "application/+/device/+/event/up")
        self.sync_max_s = float(env.get("SYNC_MAX_S", "300"))        # hard cap on the wait for the marker
        self.sync_idle_s = float(env.get("SYNC_IDLE_S", "10"))       # ...and give up early only when the queue has gone quiet
        self.last_rx = 0.0
        self.sync_topic = SYNC_TOPIC + "/" + env.get("CLIENT_ID", "cs-burst-pacer")
        self.sync_token: str | None = None                            # set on connect; None = synced (or never connected)
        self.sync_since = self.sync_sent = 0.0
        # Connection epochs. on_connect (paho's thread) only bumps `epoch` under the lock; the release thread notices
        # in gate(), re-queues and restarts RESUME_S there (`recovered_epoch`), and release() refuses to publish while
        # the two differ, so no release can straddle a reconnect and no recovery work runs on paho's network thread.
        self.epoch = self.recovered_epoch = 0
        self.heartbeat_every = float(env.get("HEARTBEAT_S", "1"))
        self._hb_at, self._hb_reason = -1e18, None
        self.accepted_ttl_s = float(env.get("ACCEPTED_TTL_S", "60"))  # how long an acceptance may skip a RESEND_S re-queue
        self.accepted_recent: OrderedDict[tuple, float] = OrderedDict()   # Item.accepted_id() -> when, oldest first
        self.accepted_frames: OrderedDict[tuple, float] = OrderedDict()   # Item.frame_id() of those -> when, oldest first
        # CANCEL_COPIES=1: an accepted reception also cancels byte-identical copies of its frame (other gateways, a
        # device's repeats). GLOBAL, off by default: with ChirpStack's skip_fcnt_check (e.g. ABP devices resetting their
        # counter) identical bytes can be a legitimate new uplink, and it would be suppressed. See README.
        self.cancel_copies = env.get("CANCEL_COPIES", "0") == "1"
        self.stamp_min = float(env.get("STAMP_MIN_DELAY_S", "2"))
        self.core = PacerCore(float(env.get("PACE_MS", "400")) / 1000, float(env.get("DEDUP_MS", "200")) / 1000,
                              float(env.get("REPLAY_S", "5")), float(env.get("REORDER_MS", "6000")) / 1000,
                              float(env.get("REORDER_MAX_S", "20")))
        self.spool = Spool(env.get("SPOOL_PATH", "/var/lib/cs-burst-pacer/spool.db"), int(env.get("SPOOL_MAX_ROWS", "1000000")))
        self.m = Metrics()
        self.lock = threading.Lock()
        self.wake = threading.Event()
        self.requeue_skipped = 0                                       # last _requeue_recent: accepted, so not re-queued
        self.recent: list[tuple[float, Item]] = []                     # (publish COMPLETED, item); written by the release
                                                                       # thread, changed and read elsewhere under the lock
        self.pending_ref: float | None = None                          # EARLIEST unrecovered on_connect's clock() (under the lock)
        self.open_since: float | None = None
        self.reason = "startup"
        self._health_at, self._health_ok = -1e18, False
        self.client = None
        self.publish_timeout = float(env.get("PUBLISH_TIMEOUT_S", "5"))
        self.publish_fail_streak = 0                                  # consecutive publish timeouts -> forced reconnect
        self.qos0_probe = env.get("QOS0_PROBE", "1") == "1"
        self.m.g["broker_queues_qos0"] = -1                           # 1 yes, 0 NO (cancel silently off), -1 not checked
        self.loop_tick = clock()
        now, now_wall = clock(), wall()
        for seq, topic, payload, arrived_wall in self.spool.all():     # crash recovery, in spool (arrival) order
            it = PacerCore.make(topic, bytes(payload), now - max(0.0, now_wall - arrived_wall), seq, arrived_wall)
            self.core.add(it)
            self.m.inc("received", recovered="spool")
        self.env = env

    # ── input ──
    def on_connect(self, client, *a) -> None:
        """Subscribe, then publish the end-of-queue marker (SYNC); the gate stays closed until it comes back."""
        # A shadow subscriber must not accumulate gateway events when disconnected, even if a gateway publishes QoS 1.
        input_qos = 1 if self.integration_topic else 0
        topics = [(self.in_topic, input_qos), (self.sync_topic, 1)] + ([(self.integration_topic, 1)] if self.integration_topic else [])
        client.subscribe(topics)
        now = self.clock()
        with self.lock:                                               # short: no I/O here, paho's thread must keep reading
            self.client = client
            self.epoch += 1
            # Several reconnects before the release thread recovers: keep the EARLIEST boundary, so the re-queue window
            # covers every one of them (Codex re-review of bfecde5, P1).
            self.pending_ref = now if self.pending_ref is None else min(self.pending_ref, now)
            self.sync_token, self.sync_since, self.sync_sent = os.urandom(8).hex(), now, now
            token = self.sync_token
        client.publish(self.sync_topic, token, qos=1)
        self.wake.set()                                               # the release thread re-queues and closes the gate
        log.info("connected, subscribed %s; holding releases until the session's queued messages have arrived",
                 ", ".join(t for t, _ in topics))

    def on_message(self, client, userdata, msg):
        with self.lock:
            self.last_rx = self.clock()
        if msg.topic.startswith(SYNC_TOPIC + "/"):                    # control, never a frame
            with self.lock:
                ours = (msg.topic == self.sync_topic and self.sync_token is not None
                        and msg.payload == self.sync_token.encode())
                if ours:
                    self.sync_token = None
            if ours:
                log.info("session queue delivered (%.1fs); releases may resume", self.clock() - self.sync_since)
                self.wake.set()
            if msg.qos > 0:
                client.ack(msg.mid, msg.qos)
            return
        if self.integration_topic and topic_matches(self.integration_topic, msg.topic):
            self.on_accepted(msg.payload)                            # a ChirpStack integration uplink event
            if msg.qos > 0:
                client.ack(msg.mid, msg.qos)
            return
        if not gateway_identity_matches(self.identity_gateways, msg.topic, msg.payload):
            self.m.inc("gateway_identity_denied")
            if msg.qos > 0:
                client.ack(msg.mid, msg.qos)
            return
        now, now_wall = self.clock(), self.wall()
        self.m.inc("received")
        try:
            seq = self.spool.put(msg.topic, msg.payload, now_wall)
            reason = None if seq is not None else "spool_full"
        except sqlite3.Error:
            seq, reason = None, "spool_error"
        if seq is None and self._overflow_ok(msg.topic, msg.payload):
            # Keep per-device ORDER under overload: an unpaced pass-through would overtake this device's spooled frames
            # and lose them the FCnt race inside the pacer. Queue it in memory behind them instead (bounded; a seq >=
            # MEMORY_SEQ_BASE marks "not in the spool"). Lost only if the pacer also crashes while the spool is unusable.
            self.overflow_seq += 1
            seq = self.overflow_seq
            self.overflow_bytes += len(msg.payload)
            self.m.inc("memory_queued", reason=reason)
        if seq is None:                                              # R3: never a drop; today's direct behaviour
            self.passthrough(client, msg.topic, msg.payload, reason)
        else:
            item = PacerCore.make(msg.topic, msg.payload, now, seq, now_wall)
            if is_uplink_event(msg.topic) and item.key is None:
                self.m.inc("unpaced", reason="unknown_frame" if phy_of(msg.payload)[1] == "unknown" else "unpaced_type")
            with self.lock:
                dup = self.cancel_copies and self._accepted_lately(item, now)
                if dup:                                              # a copy of a frame ChirpStack already accepted
                    self._drop(item)
                elif self.core.add(item):
                    self.m.inc("reorder_holds")
                    log.info("gateway backlog replay detected; holding that device %.1fs to release it in FCnt order",
                             self.core.reorder_s)
                if not dup and self.core.is_replay(item):
                    self.m.inc("replays")
            if dup:
                self.m.inc("cancelled", reason="accepted_by_chirpstack")
                log.info("chirpstack already accepted a copy of this frame; cancelled on arrival")
            self.wake.set()
        if msg.qos > 0:                                              # QoS 1: acknowledged only once spooled or published
            client.ack(msg.mid, msg.qos)

    def on_accepted(self, payload: bytes) -> None:
        """ChirpStack accepted these receptions: cancel them if they are still queued here."""
        key, fcnt, fport, rxs = accepted_receptions(payload)
        if key is None:
            self.m.inc("integration_events_unread")
            return
        ids = {(key, fcnt, fport, g, u) for g, u in rxs}
        n, now = 0, self.clock()
        with self.lock:
            for i in ids:                                            # remembered so a RESEND_S re-queue skips them
                self.accepted_recent[i] = now
                self.accepted_recent.move_to_end(i)
            self._expire_accepted(now)
            released = set()
            if self.cancel_copies:                                   # the named reception may be released already:
                released = {it.frame_id() for _t, it in self.recent if it.accepted_id() in ids} - {None}   # its bytes
            gone = self.core.cancel(key, ids, self.cancel_copies, released)
            if self.cancel_copies:                                   # later copies are cancelled on arrival
                for f in released | {it.frame_id() for it in gone if it.accepted_id() in ids} - {None}:
                    self.accepted_frames[f] = now
                    self.accepted_frames.move_to_end(f)
            for it in gone:
                self._drop(it)
                n += 1
        if n:
            self.m.inc("cancelled", n, reason="accepted_by_chirpstack")
            log.info("chirpstack already accepted %d queued reception(s); cancelled", n)

    def _drop(self, it: Item) -> None:
        """Forget a queued (or just received) item for good: its spool row or its overflow bytes. Under the lock."""
        if it.seq < MEMORY_SEQ_BASE:
            self.spool.delete(it.seq)
        else:
            self.overflow_bytes -= len(it.payload)

    def _expire_accepted(self, now: float) -> None:
        for d in (self.accepted_recent, self.accepted_frames):
            while d:
                i, t = next(iter(d.items()))
                if now - t <= self.accepted_ttl_s:
                    break
                del d[i]

    def _accepted_lately(self, it: Item, now: float) -> bool:
        """ChirpStack accepted this reception (or, with CANCEL_COPIES=1, a byte-identical frame) within ACCEPTED_TTL_S."""
        pairs = [(self.accepted_recent, it.accepted_id())] + ([(self.accepted_frames, it.frame_id())] if self.cancel_copies else [])
        for d, i in pairs:
            t = d.get(i) if i is not None else None
            if t is not None and now - t <= self.accepted_ttl_s:
                return True
        return False

    def _overflow_ok(self, topic: str, payload: bytes) -> bool:
        """In-memory overflow only for paced uplinks whose device already has frames waiting (the order to keep), within
        OVERFLOW_MAX_BYTES. Anything else passes straight through, as before."""
        if not is_uplink_event(topic) or self.overflow_bytes + len(payload) > self.overflow_max:
            return False
        key = key_of(phy_of(payload)[0])
        with self.lock:
            return key is not None and bool(self.core.queues.get(key))

    def passthrough(self, client, topic: str, payload: bytes, reason: str) -> None:
        if self._publish(client, self.out_prefix + topic, payload):
            self.m.inc("passthrough", reason=reason)
            log.error("spool %s: frame passed through unpaced", reason)
        else:
            self.m.inc("refused", reason=f"{reason}+publish_failed")
            log.error("spool %s and publish failed: frame refused (counted)", reason)

    def _publish(self, client, topic: str, payload: bytes) -> bool:
        """Publish at QoS 1 and wait for the broker's acknowledgement. Two consecutive timeouts force a reconnect.
        Known issue (test stack, 2026-11-09): after a client-side reconnect the paho client stopped completing QoS 1
        publishes for about 35 s until it happened to reconnect again. The persistent session keeps every queued frame
        across the forced reconnect, and the spool keeps everything unpublished."""
        try:
            info = client.publish(topic, payload, qos=1)
            info.wait_for_publish(timeout=self.publish_timeout)
            ok = info.is_published()
        except Exception:
            ok = False
        if ok:
            self.publish_fail_streak = 0
            return True
        self.publish_fail_streak += 1
        if self.publish_fail_streak >= 2:
            self.m.inc("forced_reconnects")
            log.warning("publish timed out %d times in a row; forcing an MQTT reconnect", self.publish_fail_streak)
            self.publish_fail_streak = 0
            try:
                client.reconnect()
            except Exception:
                log.exception("forced reconnect failed; paho will retry")
        return False

    # ── gate ──
    def gate(self, now: float) -> bool:
        """Release thread only. Also runs the reconnect recovery that on_connect only signalled."""
        with self.lock:
            epoch, ref = self.epoch, self.pending_ref
        if epoch != self.recovered_epoch:
            n = self._requeue_recent(now, ref=ref if ref is not None else now)
            skipped = self.requeue_skipped
            with self.lock:
                self.recovered_epoch, self.open_since = epoch, None
                if self.epoch == epoch:                              # no reconnect during this recovery: nothing pending
                    self.pending_ref = None                          # (else keep the earlier boundary: a superset window)
            if n or skipped:
                log.warning("reconnected: re-queued %d frame(s) released in the last %.0fs before it; skipped %d already "
                            "accepted by ChirpStack", n, self.resend_s, skipped)
        if now - self._health_at >= self.health_every:
            self._health_at, self._health_ok = now, healthy(self.health)
        hold = os.path.exists(self.hold_file)
        if not self._health_ok or hold:
            self.reason = "hold" if hold else "chirpstack_unhealthy"
            if self.open_since is not None:                          # just closed: re-queue what may have been lost
                n = self._requeue_recent(now)
                log.warning("gate closed (%s); re-queued %d frame(s) released in the last %.0fs; skipped %d already "
                            "accepted by ChirpStack", self.reason, n, self.resend_s, self.requeue_skipped)
            self.open_since = None
            return False
        resend, gave_up = None, False
        with self.lock:
            token = self.sync_token
            syncing = token is not None and now - self.sync_since < self.sync_max_s
            if syncing:
                # Silence is not proof the backlog is complete (Codex, 2026-11-16): a quiet queue gets the marker AGAIN,
                # same token. A re-sent marker queues behind whatever the broker still holds, so it is a barrier too.
                if now - max(self.sync_sent, self.last_rx) >= self.sync_idle_s and self.client is not None:
                    self.sync_sent, resend = now, self.client
            elif token is not None:
                self.sync_token, gave_up = None, True                # DEGRADED: see SYNC_MAX_S in the README
        if resend is not None:
            try:
                resend.publish(self.sync_topic, token, qos=1)
                self.m.inc("sync_marker_resent")
                log.warning("session queue marker not back after %.0fs and nothing received for %.0fs; sent it again",
                            now - self.sync_since, self.sync_idle_s)
            except Exception:
                log.exception("sync marker re-send failed")
        if syncing and self.sync_token is not None:              # (the marker may have just arrived: then open)
            self.reason = "syncing"                                  # the queued backlog may still be arriving
            self.open_since = None
            return False
        if gave_up:
            self.m.inc("sync_gave_up")
            log.error("DEGRADED: session queue marker not back after %.0fs (SYNC_MAX_S); releasing without the barrier. "
                      "A frame ChirpStack already accepted may be released again (at-least-once)", now - self.sync_since)
        if self.open_since is None:
            self.open_since = now
            log.info("chirpstack healthy; releasing after %.0fs", self.resume_s)
        if now - self.open_since < self.resume_s:
            self.reason = "resuming"
            return False
        self.reason = "ok"
        return True

    # ── output ──
    def release(self, client, now: float) -> None:
        """Release thread only. Publishes only while the connection epoch is the one gate() recovered for: a reconnect
        during the loop stops it before the next frame; a frame already handed to paho is in `recent`, so the
        recovery in the next gate() re-queues it (Codex P1, 2026-11-16)."""
        with self.lock:
            if self.epoch != self.recovered_epoch:
                return
            items = self.core.due(now)
        for n, it in enumerate(items):
            if self.epoch != self.recovered_epoch:                   # reconnected mid-batch: the rest goes back
                with self.lock:
                    for back in items[n:]:
                        self.core.add(back)
                self.m.inc("release_interrupted")
                log.warning("reconnected during a release; %d frame(s) kept for after the resync", len(items) - n)
                return
            payload = it.payload
            if self.stamp and it.key and now - it.arrived >= self.stamp_min:
                try:
                    payload, did = stamp_gw_time(payload, it.wall)
                    if did:
                        self.m.inc("stamped")
                except Exception:
                    log.exception("gw_time stamp failed; releasing the frame unchanged")
            if not self._publish(client, self.out_prefix + it.topic, payload):
                self.m.inc("publish_failures")
                with self.lock:
                    for back in items[n:]:                           # keep order: everything not yet published goes back
                        self.core.add(back)
                log.warning("publish failed; %d frame(s) kept for retry", len(items) - n)
                return
            if it.key:                                               # pace from the ACKNOWLEDGED send, not from when it was
                last = self.core.last.get(it.key)                    # picked: publish latency must not eat into the spacing
                if last is not None and last.group == it.group:      # (bench smoke 2026-11-09: 0.24 s gaps at PACE 0.4 s)
                    last.released = max(last.released, self.clock())
            if it.seq < MEMORY_SEQ_BASE:
                self.spool.delete(it.seq)
            else:
                self.overflow_bytes -= len(it.payload)
            with self.lock:                                          # on_accepted reads it (CANCEL_COPIES)
                self.recent.append((self.clock(), it))               # when the publish COMPLETED (Codex, 3c4b4d8 P1)
            self.m.inc("released", lane="paced" if it.key else "unpaced")
        # Prune only while no reconnect is pending recovery, decided under the lock on_connect takes: a reconnect either
        # comes after this prune (then connected_at >= now, and what is pruned was already older than RESEND_S before
        # it), or before it (then nothing is pruned and the recovery measures RESEND_S back from connected_at, so a frame
        # published after the reconnect, however late, is inside the window). Codex re-review of dfdb542, P1.
        now = self.clock()
        with self.lock:
            if self.epoch == self.recovered_epoch:
                self.recent = [(t, it) for t, it in self.recent if now - t <= self.resend_s]

    def status(self, now: float) -> dict:
        """The heartbeat. `stalled_s` (the longest any queued device has gone without a release since the gate opened)
        is what the bypass and /health judge; `oldest_pending_age_s` is informational: a long backlog is old but moving."""
        gate_open = self.reason == "ok"
        since = (self.open_since + self.resume_s) if (gate_open and self.open_since is not None) else now
        with self.lock:
            pending, lag, stall = self.core.depth(), self.core.max_lag(now), self.core.max_stall(now, since)
        return {"ts": round(self.wall(), 3), "gate_open": gate_open, "reason": self.reason,
                "pending": pending, "oldest_pending_age_s": round(lag, 3), "stalled_s": round(stall, 3)}

    def health_problem(self, now: float) -> str | None:
        """Why /health is 503 (the compose healthcheck and the alerting read it), or None."""
        if now - self.loop_tick > self.stall_s:
            return f"release loop stalled {now - self.loop_tick:.0f}s"
        st = self.status(now)
        if st["gate_open"] and st["stalled_s"] > self.max_hold_s:
            return f"gate open but a device has waited {st['stalled_s']:.0f}s without a release"
        return None

    def tick(self, client, now: float, last: float) -> None:
        """One iteration of the release loop. The heartbeat is published HERE, so a hung loop stops it (bypass.py)."""
        if self.gate(now):
            self.m.g["gate_open"] = 1
            self.release(client, now)
        else:
            self.m.g["gate_open"] = 0
            self.m.g["paused_seconds_total"] += now - last
        st = self.status(now)
        self.m.g["pending"], self.m.g["max_lag_seconds"] = st["pending"], st["oldest_pending_age_s"]
        if now - self._hb_at >= self.heartbeat_every or st["reason"] != self._hb_reason:   # at most ~1/s, at once on a change
            try:
                client.publish(STATUS_TOPIC, json.dumps(st, separators=(",", ":")), qos=0, retain=True)
                self._hb_at, self._hb_reason = now, st["reason"]
            except Exception:
                pass
        self.loop_tick = now

    def _requeue_recent(self, now: float, ref: float | None = None) -> int:
        """Re-queue what was released from RESEND_S before `ref` onwards (ChirpStack may not have processed it), except
        what ChirpStack has reported accepted. `ref` is now when the gate closes, and the reconnect's time when the broker
        connection dropped: a publish that completed after the reconnect is always inside the window."""
        ref = now if ref is None else ref
        # `recent` is read by on_accepted (paho's thread) too, so it is read and cleared under the lock. The lock is held
        # for the in-memory parts only, so paho's thread (on_message) is never blocked behind the spool write.
        with self.lock:
            self._expire_accepted(now)
            window = [it for t, it in self.recent if t >= ref - self.resend_s]
            done = ({it.frame_id() for it in window if self._accepted_lately(it, now)} - {None}) if self.cancel_copies else set()
            back = [it for it in window if not self._accepted_lately(it, now) and it.frame_id() not in done]   # nor copies
            self.recent.clear()
        self.requeue_skipped = len(window) - len(back)               # for the caller's log line (resend_skipped_accepted)
        if self.requeue_skipped:
            self.m.inc("resend_skipped_accepted", self.requeue_skipped)
        if not back:
            return 0
        try:
            seqs = self.spool.put_many([(it.topic, it.payload, it.wall) for it in back])
        except sqlite3.Error:
            seqs = [None] * len(back)
        with self.lock:
            for it, seq in zip(back, seqs):
                if seq is None and self.overflow_bytes + len(it.payload) <= self.overflow_max:
                    self.overflow_seq += 1                           # spool unusable: keep the resend in memory, in order
                    seq = self.overflow_seq
                    self.overflow_bytes += len(it.payload)
                if seq is not None:
                    it.seq = seq
                    self.core.add(it)
                    self.m.inc("resent")
                else:
                    self.m.inc("resend_lost")                   # spool and overflow both full; logged below
        return len(back)

    def _probe_client(self, clean: bool):
        import paho.mqtt.client as mqtt
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=self.env.get("CLIENT_ID", "cs-burst-pacer") + "-qos0probe",
                        clean_session=clean, protocol=mqtt.MQTTv311)
        c.username_pw_set(self.env.get("MQTT_USERNAME", ""), self.env.get("MQTT_PASSWORD", ""))
        host, port = self.env.get("MQTT_SERVER", "mosquitto:1883").rsplit(":", 1)
        return c, host, int(port)

    def check_qos0_queueing(self, client, timeout: float = 5.0) -> int:
        """Startup check (external bench 2026-11-16): ChirpStack publishes its integration events at QoS 0. A broker that
        does not queue QoS 0 messages for an offline persistent session (mosquitto: queue_qos0_messages false, the
        default) drops the events published while the pacer is down, so after a pacer restart the cancel silently does
        nothing and every frame the bypass delivered is released again. A throw-away persistent session goes offline,
        `client` publishes a QoS 0 message to it, and it comes back: the message must be waiting. The probe session
        is removed afterwards (clean reconnect). Returns 1 (queued), 0 (dropped: ERROR) or -1 (could not check)."""
        token, fence = os.urandom(8).hex().encode(), os.urandom(8).hex().encode()
        topic = SYNC_TOPIC + "/" + self.env.get("CLIENT_ID", "cs-burst-pacer") + "-qos0probe"
        got, got_fence, subbed, up, down = (threading.Event() for _ in range(5))
        granted, present = [], []
        def failed(rc):
            return bool(getattr(rc, "is_failure", rc not in (0, None)))
        def on_connect(cl, u, flags, rc, *a):
            if not failed(rc):
                present.append(bool(getattr(flags, "session_present", False)))
                up.set()
        def on_subscribe(cl, u, mid, codes=None, *a):
            granted.extend(not getattr(c, "is_failure", False) and not (isinstance(c, int) and c >= 0x80) for c in (codes or [0]))
            subbed.set()
        def on_message(cl, u, m):
            if m.payload == token:
                got.set()
            elif m.payload == fence:
                got_fence.set()
        def make(clean):
            up.clear(); down.clear()
            c, host, port = self._probe_client(clean)
            c.on_connect, c.on_subscribe, c.on_message = on_connect, on_subscribe, on_message
            c.on_disconnect = lambda *a: down.set()
            opened.append(c)
            c.connect(host, port, keepalive=30)
            c.loop_start()
            return c
        def close(c):
            try:
                c.disconnect()
                down.wait(timeout)
            finally:
                c.loop_stop()
        def published(info):
            info.wait_for_publish(timeout)
            return info.is_published()
        opened, result = [], -1
        # Every step must be observed, else the verdict is -1 (could not check), never 0: 0 is logged as a broker
        # misconfiguration, so it needs proof. The QoS 1 fence after the QoS 0 token makes the boundary observable:
        # the broker handles one client's publishes in order, so the fence's PUBACK means the token was routed while
        # the probe was offline, and on reconnect the fence (QoS 1, always queued) arriving without the token is the
        # proof that the token was dropped.
        try:
            c = make(False)
            if not up.wait(timeout):
                return self._qos0_verdict(-1, "probe could not connect")
            c.subscribe(topic, 1)
            if not (subbed.wait(timeout) and granted and all(granted)):
                return self._qos0_verdict(-1, "probe subscription refused or unanswered")   # e.g. an ACL
            c.disconnect()
            if not down.wait(timeout):
                return self._qos0_verdict(-1, "probe disconnect not confirmed")
            c.loop_stop()
            if not (published(client.publish(topic, token, qos=0)) and published(client.publish(topic, fence, qos=1))):
                return self._qos0_verdict(-1, "test messages not acknowledged by the broker")
            c = make(False)
            if not up.wait(timeout) or not present[-1]:
                return self._qos0_verdict(-1, "probe session not kept by the broker")
            if not got_fence.wait(timeout):
                return self._qos0_verdict(-1, "queued QoS 1 fence not delivered")
            got.wait(0.5)                                            # queued messages come in order: token before fence
            result = 1 if got.is_set() else 0
        except Exception:
            log.exception("QoS 0 queueing check could not run")
            result = -1
        finally:
            for c in opened:
                try:
                    c.loop_stop()
                except Exception:
                    pass
            try:                                                     # always remove the probe's persistent session
                c = make(True)
                if up.wait(timeout):
                    close(c)
                else:
                    c.loop_stop()
                    log.warning("QoS 0 check: could not remove the probe session (%s-qos0probe) from the broker",
                                self.env.get("CLIENT_ID", "cs-burst-pacer"))
            except Exception:
                log.warning("QoS 0 check: could not remove the probe session from the broker", exc_info=True)
        return self._qos0_verdict(result)

    def _qos0_verdict(self, result: int, why: str = "") -> int:
        self.m.g["broker_queues_qos0"] = result
        if result == 0 and self.integration_topic:
            log.error("BROKER DOES NOT QUEUE QoS 0 MESSAGES for offline sessions (mosquitto: queue_qos0_messages true). "
                      "ChirpStack's QoS 0 events published while the pacer is down are lost: after a pacer restart the "
                      "cancel cannot work and frames the bypass delivered are released again (duplicates). See README.")
        elif result == 1:
            log.info("broker queues QoS 0 messages for offline sessions: ChirpStack events survive a pacer restart")
        elif result == -1:
            log.warning("could not check whether the broker queues QoS 0 messages (broker_queues_qos0 = -1)%s",
                        ": " + why if why else "")
        return result

    def wait_s(self, now: float) -> float:
        """How long the release loop sleeps (a frame's arrival or the sync marker wakes it earlier). While the gate is
        closed nothing can be released, so it waits the health interval, never 0: radio bench 2026-11-16, a gate closed
        with frames due (syncing, resuming, ChirpStack down) made the loop spin, publishing heartbeats in a tight loop and
        starving paho's network thread. Messages and PUBACKs stalled, which was the 'QoS 1 stall after a reconnect' and
        why the sync marker never came back."""
        if self.reason != "ok":
            return max(0.1, self.health_every)                      # floors: no setting (HEALTH_EVERY_S=0) can spin it
        with self.lock:
            nxt = self.core.next_due(now)
        cap = max(0.1, self.health_every)
        return cap if nxt is None else min(cap, max(0.005, nxt - now))

    def run(self) -> None:
        import paho.mqtt.client as mqtt
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=self.env.get("CLIENT_ID", "cs-burst-pacer"),
                             clean_session=False, protocol=mqtt.MQTTv311, manual_ack=True)
        client.username_pw_set(self.env.get("MQTT_USERNAME", ""), self.env.get("MQTT_PASSWORD", ""))
        client.max_inflight_messages_set(int(self.env.get("MAX_INFLIGHT", "200")))   # paho default 20
        paho_log = logging.getLogger("paho")
        paho_log.setLevel(logging.WARNING)
        client.enable_logger(paho_log)                                # paho's own disconnect and keepalive reasons
        client.on_disconnect = lambda c, u, f, rc, p=None: log.warning("mqtt disconnected (rc=%s)", rc)
        client.on_connect = self.on_connect
        client.on_message = self.on_message
        host, port = self.env.get("MQTT_SERVER", "mosquitto:1883").rsplit(":", 1)
        client.connect(host, int(port), keepalive=30)
        client.loop_start()
        self._serve_metrics()
        if self.qos0_probe and self.integration_topic:
            threading.Thread(target=self.check_qos0_queueing, args=(client,), daemon=True).start()
        for sig in (signal.SIGTERM, signal.SIGINT):                  # PID 1 in the container: handle stop explicitly
            signal.signal(sig, lambda *a: (self.stopping.set(), self.wake.set()))
        last = self.clock()
        while True:
            if self.stopping.is_set():
                self.shutdown(client)
                return
            now = self.clock()
            self.tick(client, now, last)
            last = now
            self.wake.wait(self.wait_s(now))
            self.wake.clear()

    def shutdown(self, client) -> None:
        """Planned stop (compose stop, recreate, upgrade). Publishes a final retained heartbeat with reason 'stopping',
        which the bypass honours for STOPPING_GRACE_S instead of failing open, then disconnects CLEANLY. It never
        unsubscribes: the persistent session keeps its subscription, the broker queues for it, and everything spooled
        stays in the spool for the next start."""
        self.reason = "stopping"
        st = self.status(self.clock())
        try:
            info = client.publish(STATUS_TOPIC, json.dumps(st, separators=(",", ":")), qos=1, retain=True)
            info.wait_for_publish(timeout=3)
        except Exception:
            pass
        log.info("stopping: final heartbeat published, %d frame(s) kept in the spool", st["pending"])
        try:
            client.disconnect()
            client.loop_stop()
        except Exception:
            pass

    def _serve_metrics(self) -> None:
        pacer = self

        class H(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path == "/health":
                    problem = pacer.health_problem(pacer.clock())
                    body, code = (problem or "ok").encode() + b"\n", 503 if problem else 200
                elif self.path == "/metrics":
                    pacer.m.g["loop_age_seconds"] = pacer.clock() - pacer.loop_tick
                    body, code = pacer.m.render().encode(), 200
                else:
                    body, code = b"not found\n", 404
                self.send_response(code)
                self.send_header("Content-Type", "text/plain; version=0.0.4")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *a):
                pass
        srv = ThreadingHTTPServer((self.env.get("METRICS_BIND", "0.0.0.0"), int(self.env.get("METRICS_PORT", "9110"))), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()


if __name__ == "__main__":
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
    Pacer().run()
