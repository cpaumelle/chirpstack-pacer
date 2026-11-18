# chirpstack-pacer

> **Status: experimental.** Bench-tested with radio on two sites (ChirpStack 4.17 and 4.20, Kerlink gateways), not yet
> run in production. Its limits are listed under [Known issues](#known-issues). Feedback, bench results and pull
> requests are welcome: see [Contributing](#contributing). MIT licence.

A small sidecar that sits between the MQTT broker and ChirpStack v4. It makes sure uplinks that arrive **in bursts**
(after a gateway's backhaul comes back, after a ChirpStack outage, when many gateways reconnect) reach ChirpStack one
frame per device at a time and **in frame-counter order**. Without that, ChirpStack drops many of them. ChirpStack
needs no changes, and its replay protection stays fully on.

## The problem

ChirpStack 4 processes uplinks concurrently. When several frames of the **same device** arrive within its 200 ms
deduplication window, they race on the device session and the losers are dropped with `FCntUpAlreadyUpdated`. Upstream
considers this expected behaviour ([chirpstack/chirpstack#1066](https://github.com/chirpstack/chirpstack/issues/1066)).
The maintainer's workaround is to space a device's frames by more than the deduplication delay.

A second failure mode appears when a gateway replays a store-and-forward backlog **out of order**. Once ChirpStack has
accepted FCnt N, every older frame is rejected as `Frame-counter reset or rollover detected`. That's correct replay
protection, but it means the backlog is lost.

On a ChirpStack 4.20 test stack, a 10-minute backlog delivered as a burst kept **60 of 182** frames.

## What it does

```
gateways ──► broker  gateway/<id>/event/up ──► PACER ──► pacer/gateway/<id>/event/up ──► ChirpStack
                                                │                                        (event_topic only;
                                         SQLite spool                                     state/command stay direct)
                                         (fsync, at least once)

                                     BYPASS (separate process): forwards directly if the pacer crashes or hangs
```

1. **Per-device spacing.** Uplinks are keyed by DevAddr (data) or DevEUI (join and rejoin). Successive frames of
   one device are released at least `PACE_MS` (400 ms) apart. Copies of the same PHYPayload from several gateways are
   released **together**: every copy still queued goes with its group however far apart the copies arrived (two
   gateways drain a backlog about 1 s apart), and a copy arriving after the release follows at once while it is within
   `DEDUP_MS` of that release. ChirpStack's deduplication and RX diversity work as before.
   A device that has been idle longer than `PACE_MS` is released immediately, so live traffic isn't delayed.
2. **FCnt reorder of gateway replays.** A data uplink whose `rx_info.gw_time` is `REPLAY_S` (5 s) or more behind its
   arrival is a *replay*. Its device is held `REORDER_MS` (6 s) after its latest replay, at most `REORDER_MAX_S`
   (20 s) after the first, and its queue is then released in FCnt order (16-bit, wrap-aware, relative to the last FCnt
   released). Live frames of that device arriving meanwhile join the ordered queue. Other devices, joins and frames
   without `gw_time` keep plain arrival order.
3. **ChirpStack gate.** It releases only while `HEALTH` answers (an HTTP(S) URL or `tcp://host:port`), waits
   `RESUME_S` after ChirpStack comes back (its MQTT subscription is established after the port opens), and re-queues
   what it released in the `RESEND_S` before it noticed an outage, except frames ChirpStack has already reported
   accepted (see 6). A re-sent frame that ChirpStack did process is rejected on its frame counter, which is harmless.
   An operator `HOLD_FILE` closes the gate without a restart. After every (re)connect the gate also stays closed until
   the broker has delivered the messages queued for the pacer's session (it publishes itself a marker that is queued
   behind them). If nothing has arrived for `SYNC_IDLE_S`, it sends the same marker again (it queues behind whatever
   is still waiting); silence alone never opens the gate. After `SYNC_MAX_S` without the marker it releases anyway,
   in a **degraded** state: logged as an error and counted (`sync_gave_up`), and a frame ChirpStack already accepted
   may be released twice. A reconnect stops a release in progress before its next frame; the frame being published
   at that moment is re-queued with the `RESEND_S` window. All reconnect recovery runs on the release thread, not on
   the MQTT client's network thread.
4. **Durability.** It uses one MQTT v3.1.1 client with a persistent session (fixed client id, `clean_session=false`,
   manual acks). An input frame is acknowledged to the broker only after it's committed to the SQLite spool, and
   deleted from the spool only after its republish (QoS 1) is acknowledged. A crash re-sends: delivery is at least
   once. If the spool is full or failing, frames of a device that already has frames waiting are queued **in memory**
   behind them (`OVERFLOW_MAX_BYTES`), so order is kept. Anything else passes through unpaced and is counted.
5. **Fail-open bypass** (`bypass.py`, separate container). It watches the input, the output and the pacer's
   heartbeat (published by the pacer's release loop). It forwards directly if the heartbeat goes stale (`STALE_S`),
   or if a device's backlog is overdue without a legitimate reason: not drained by `MAX_HOLD_S` + `PACE_MS` × the
   backlog's frames after its start (or after the end of a legitimate hold), or no frame of it released for
   `MAX_HOLD_S`. A long backlog draining at `PACE_MS` is never overdue, in whatever order the pacer releases it. It
   applies the same per-device spacing, with no spool, and stands down when the pacer reports itself healthy.
6. **Accepted-by-ChirpStack cancel.** The pacer subscribes, in its persistent session, to ChirpStack's MQTT
   integration uplink events (`INTEGRATION_TOPIC`). Each event lists the receptions ChirpStack used
   (`rxInfo[].gatewayId` + `uplinkId`); the pacer cancels a queued reception only if the event matches both the
   frame (DevAddr, 16-bit FCnt, FPort) and the reception. Uplink ids are random 32-bit values, so a collision alone
   never cancels anything; an ambiguous frame is kept.
   **`CANCEL_COPIES=1`** (off by default) extends a match to every **byte-identical** copy of the frame: queued
   copies at once, copies arriving later and copies in a `RESEND_S` re-queue, for `ACCEPTED_TTL_S`; also when the
   reception ChirpStack names was already released here (from the in-memory release history). Those copies are other
   gateways' receptions and a device's own repeats (a confirmed uplink re-sent without ACK). With frame-counter
   validation on, ChirpStack would only reject them (external bench 2026-11-17: after a kill -9, 12 repeats of a
   confirmed-uplink device were released and rejected as `UPLINK_F_CNT_RETRANSMISSION` / `UPLINK_F_CNT_RESET`).
   **The setting is global, not per device. Enable it only if frame-counter validation is enforced for every device
   behind the pacer.** With ChirpStack's `skip_fcnt_check` (typically ABP devices that reset their counter), identical
   bytes can be a legitimate new uplink, and `CANCEL_COPIES=1` would silently suppress it. It is never enabled
   automatically. Limit: the release history is in memory, so copies of a frame released by a pacer process that then
   died are released again after the restart (ChirpStack rejects them).
   So a frame the bypass delivered while the pacer was down is not sent again once ChirpStack has it, and a frame
   ChirpStack did **not** accept (rejected, never consumed) keeps its spool copy and is released. Only ChirpStack's
   own event cancels; a successful publish or an open port never does. Receptions without an uplink id are never
   cancelled. The event's decrypted payload is never logged or stored.

**Accounting:** every frame received ends in exactly one counted outcome (`released`, `passthrough`, `refused`,
`cancelled`). Until then it's `pending`. `received + resent == released + passthrough + refused + cancelled + pending`. Nothing is dropped
silently. Payloads and credentials are never logged.

## Requirements

- ChirpStack v4 with the MQTT gateway backend. Gateways publish protobuf or JSON `UplinkFrame`, through
  chirpstack-gateway-bridge (UDP or Basic Station) or chirpstack-mqtt-forwarder.
- Mosquitto (or another v3.1.1 broker) with persistence, and **`queue_qos0_messages true`**, so the pacer's persistent
  session is queued while the pacer itself restarts. See `examples/mosquitto.conf`. This one is easy to miss and its
  failure is otherwise silent: ChirpStack publishes its integration events at QoS 0, so without it the events sent
  while the pacer is down are dropped, and after a pacer restart the cancel does nothing (every frame the bypass
  delivered is released again). The pacer checks it at startup with a throw-away persistent session
  (`<CLIENT_ID>-qos0probe`, topic `pacer/_sync/<CLIENT_ID>-qos0probe`, always removed afterwards). While it is
  offline the pacer publishes a QoS 0 token, then a QoS 1 fence; the fence's PUBACK shows the token was routed while
  the probe was offline, and on reconnect the fence must arrive. Gauge `broker_queues_qos0`: 1 if the token is queued
  too; 0 (and an ERROR) only if the fence arrives without it; -1 (WARNING with the reason) if any step was not observed,
  e.g. an ACL refusing that client id or topic, or a broker that kept no session. `QOS0_PROBE=0` turns the check off.
- ChirpStack's region `event_topic` pointed at the pacer's output prefix. See `examples/chirpstack-region.toml`.
- For the accepted-by-ChirpStack cancel: ChirpStack's MQTT integration on the **same broker**, so the pacer can
  subscribe to `application/+/device/+/event/up` (JSON or protobuf marshaler). Without it, set `INTEGRATION_TOPIC=""`:
  everything else works, and a frame the bypass delivered is sent again by the recovered pacer (rejected on FCnt).
- Probe names that resolve **only inside the stack**. `HEALTH` (pacer) and `CHIRPSTACK_TCP` (bypass) name ChirpStack's
  container. When that container stops, Docker no longer knows the name and can pass it to the host's resolver,
  which may append the host's DNS search domains and return **another machine** with the same port open. The probe
  then reports a stopped ChirpStack as up. Set `dns_search: "."` on both services (as `examples/docker-compose.yml`
  does), or use a name that cannot resolve outside the stack. The bypass warns (`PROBE DISAGREEMENT`, counter
  `cs_burst_bypass_probe_disagreement_total`) when the pacer has reported ChirpStack unhealthy for `PROBE_DISAGREE_S`
  (10 s) while its own probe reaches it; the second or so of disagreement while ChirpStack stops or starts is ignored.
- Gateway forwarders that set `rx_info.uplink_id` (chirpstack-gateway-bridge and chirpstack-mqtt-forwarder do).
- Python 3.12 if you run it outside the container; `paho-mqtt` 2.1 and `chirpstack-api` (protobuf, used only by the
  optional `STAMP_GW_TIME` hook).

## Quick start

```sh
cd examples
cp docker-compose.yml /path/to/your/chirpstack-stack/   # or merge the two services into your compose file
# set PACER_MQTT_USERNAME / PACER_MQTT_PASSWORD (a broker user that can read gateway/#, application/+/device/+/event/up
# and pacer/#, and write pacer/#)
# apply examples/mosquitto.conf settings, then switch ChirpStack's event_topic (examples/chirpstack-region.toml)
docker compose up -d --build burst-pacer burst-bypass
curl -s localhost:9110/metrics | grep cs_burst_pacer_
```

**Order matters for the cut-over.** Start the pacer and the bypass first and check both are healthy. Only then switch
ChirpStack's `event_topic`. To roll back, switch `event_topic` back to `gateway/+/event/+` first, then stop the
pacer.

## Configuration

### Pacer (`pacer.py`)

| Variable | Default | Meaning |
|---|---|---|
| `MQTT_SERVER` | `mosquitto:1883` | broker `host:port` |
| `MQTT_USERNAME` / `MQTT_PASSWORD` | empty | broker credentials |
| `CLIENT_ID` | `cs-burst-pacer` | fixed id of the persistent session |
| `IN_TOPIC` | `gateway/+/event/+` | input |
| `OUT_PREFIX` | `pacer/` | output is `OUT_PREFIX` + input topic |
| `PACE_MS` | `400` | per-device spacing; must exceed `DEDUP_MS` |
| `DEDUP_MS` | `200` | a copy arriving within this long after its group's release follows at once |
| `REPLAY_S` | `5` | `gw_time` lag that marks a gateway replay |
| `REORDER_MS` | `6000` | hold a replaying device this long after its latest replay |
| `REORDER_MAX_S` | `20` | upper bound on that hold |
| `HEALTH` | `http://chirpstack:8080/` | ChirpStack health probe (URL or `tcp://host:port`) |
| `HEALTH_EVERY_S` | `1` | probe interval |
| `RESUME_S` | `5` | wait after ChirpStack comes back |
| `RESEND_S` | `5` | re-queue what was released this long before an outage was noticed |
| `HOLD_FILE` | `/var/lib/cs-burst-pacer/HOLD` | if present, the gate is closed (operator switch) |
| `MAX_HOLD_S` | `30` | `/health` turns 503 if the gate is open and a queued device gets no release this long |
| `INTEGRATION_TOPIC` | `application/+/device/+/event/up` | ChirpStack uplink events that cancel accepted receptions; empty turns it off |
| `QOS0_PROBE` | `1` | startup check that the broker queues QoS 0 messages for offline sessions (see Requirements) |
| `ACCEPTED_TTL_S` | `60` | how long an acceptance stops a `RESEND_S` re-queue of the same reception (and, with `CANCEL_COPIES=1`, cancels the frame's later copies) |
| `CANCEL_COPIES` | `0` | `1`: an accepted reception also cancels byte-identical copies of its frame. Global; only if every device has frame-counter validation on (no `skip_fcnt_check`), see 6 above |
| `SYNC_IDLE_S` | `10` | after a (re)connect, send the marker again when no queued message has arrived for this long |
| `SYNC_MAX_S` | `300` | release without the marker after this long (degraded, `sync_gave_up`) |
| `HEARTBEAT_S` | `1` | heartbeat interval (also sent at once when the gate changes state) |
| `STALL_S` | `10` | `/health` turns 503 if the release loop stops |
| `SPOOL_PATH` | `/var/lib/cs-burst-pacer/spool.db` | SQLite spool |
| `SPOOL_MAX_ROWS` | `1000000` | spool bound |
| `OVERFLOW_MAX_BYTES` | `67108864` | in-memory, order-keeping overflow when the spool is unusable |
| `PUBLISH_TIMEOUT_S` | `5` | QoS 1 publish ack timeout; two in a row force a reconnect |
| `MAX_INFLIGHT` | `200` | paho in-flight window |
| `STAMP_GW_TIME` / `STAMP_MIN_DELAY_S` | `0` / `2` | optional: set `gw_time` to the broker-arrival time when the gateway gave none (unverified, leave off) |
| `METRICS_BIND` / `METRICS_PORT` | `0.0.0.0` / `9110` | `/metrics` and `/health` |
| `LOG_LEVEL` | `INFO` | |

### Bypass (`bypass.py`)

| Variable | Default | Meaning |
|---|---|---|
| `MQTT_SERVER`, `MQTT_USERNAME`, `MQTT_PASSWORD` | as above | |
| `CLIENT_ID` | `cs-burst-bypass` | clean session |
| `CHIRPSTACK_TCP` | `tcp://chirpstack:8080` | its own, differently made ChirpStack probe (a TCP connect: it must not resolve outside the stack, see Requirements) |
| `STALE_S` | `10` | heartbeat age that activates the bypass |
| `INTEGRATION_TOPIC` | `application/+/device/+/event/up` | stop tracking receptions ChirpStack reports accepted (the pacer cancels them, so no output ever comes), matched on the pacer's identity (device, FCnt, FPort, gateway, uplink id); empty turns it off |
| `MAX_HOLD_S` | `30` | backlog allowance: overdue after `MAX_HOLD_S` + `PACE_MS` × its frames, or `MAX_HOLD_S` without a release |
| `PACE_MS` | `400` | must match the pacer's |
| `STOPPING_GRACE_S` | `60` | after the pacer announces a clean stop |
| `PROBE_DISAGREE_S` | `10` | warn (`PROBE DISAGREEMENT`) when the pacer has reported ChirpStack unhealthy this long while this probe reaches it; keep it below `MAX_HOLD_S` |
| `MAX_TRACK` | `500000` | bound on frames tracked |
| `METRICS_PORT` | `9111` | `/metrics` and `/health` |

### Metrics

`cs_burst_pacer_*`: counters `received`, `released{lane}`, `passthrough{reason}`, `refused{reason}`, `resent`,
`cancelled{reason}`, `resend_skipped_accepted`, `resend_lost`, `integration_events_unread`, `sync_marker_resent`,
`sync_gave_up`, `release_interrupted`,
`memory_queued{reason}`, `unpaced{reason}`, `replays`, `reorder_holds`, `forced_reconnects`, `publish_failures`,
`stamped`; gauges `broker_queues_qos0`, `gate_open`, `pending`, `max_lag_seconds`, `paused_seconds_total`, `loop_age_seconds`.

`cs_burst_bypass_*`: counters `seen`, `forwarded`, `activations`, `handed_back`, `untracked_evicted`,
`untracked_accepted`, `probe_disagreement`; gauges `active`, `tracked`, `tracked_bytes`, `draining`,
`oldest_tracked_age_seconds`, `most_overdue_seconds`.

When the gate closes (or the broker connection drops), the pacer logs how many recent releases it re-queued **and how
many it skipped** because ChirpStack had already reported them accepted: `re-queued 0 … skipped 2` means ChirpStack
had those frames, so a loss after it lies downstream of ChirpStack's integration event, not in the re-send.

## Known issues

- **Residual duplicates.** A frame the bypass delivered and the pacer released before ChirpStack's event reached it
  arrives twice; ChirpStack rejects the second copy on FCnt. With the sync gate this needs the event to be published
  after the pacer reconnected, i.e. a short race, not the normal case.
- **A bypass that wrongly sees ChirpStack up during a real outage costs that outage's frames.** It overrides the
  pacer's hold once a backlog is overdue (`MAX_HOLD_S`) and forwards into the stopped ChirpStack. It also stays active
  for a while after ChirpStack returns and forwards devices' **new** frames while the pacer is still resuming, so the
  pacer's older spooled copies are then rejected on FCnt. That is no worse than running without the pacer, but the
  pacer's gain for that outage is lost. A field deployment hit this through DNS (see Requirements); the
  `PROBE DISAGREEMENT` warning is the tell. The bypass's probe checks only that something accepts a connection on the
  port, not that it is ChirpStack.
- **The sync marker is sometimes not echoed after a restart** (1 of 3 broker restarts on the bench, before markers
  were re-sent). The cause is not found yet. The pacer now sends the marker again after `SYNC_IDLE_S` of quiet;
  `sync_marker_resent` counts it, and `sync_gave_up` counts the degraded release at `SYNC_MAX_S`.
- **A restart waits for the queued backlog.** The pacer takes in its session's queued messages at the spool's fsync
  rate (about 40–50 frames/s measured), and releases nothing until they have all arrived (sync gate). A long pacer
  outage therefore adds that time before releases resume.
- A gateway whose clock is far behind real time makes its frames look like replays. They're delayed by up to
  `REORDER_MS`, never dropped.
- ChirpStack sets an event's `time` from `gw_time` only when it's recent. For older replayed frames, `time` is the
  arrival time; the original `gw_time` is still in `rx_info`.

## Bench evidence

Everything below is small-sample evidence from real gateways, not proof. Dated so you can see what each
fix was a response to.

### Single-site radio bench of v1 (2026-11-10)


One site, ChirpStack 4.17, Kerlink gateways (lorafwd 2.2.0 or Kerlink's Basic Station), a button device pressed
6–7 times per run. **Small samples**: treat these as evidence, not proof.

| Scenario | Result |
|---|---|
| ChirpStack stopped ~3.5 min, then restarted | 6/6 delivered, in order; bypass did not activate |
| Pacer killed (`docker kill`) | bypass engaged after ~9 s; 6/6 delivered; 2 duplicates rejected on FCnt |
| Pacer hung (`docker pause`) | bypass engaged after ~10 s; 6/6 delivered |
| Backhaul cut at the gateway, lorafwd `[database]` on, GWMP straight to the gateway bridge, replay came **newest-first** | without the reorder: 1/6 delivered (5 rejected as rollover); with it: **7/7**, in order, 0 rejections |
| Backhaul cut upstream (gateway link up, switch uplink pulled), same setup | **6/6**, in order, 0 rejections |
| Kerlink Basic Station with its SQLite buffer on, ~95 s cut | 6/6 delivered after reconnect, in order |

### Independent external bench of v1, and what v2 changes (2026-11-13/14)

Kerlink iFemtoCell (KerOS 6.4.0, lorafwd 2.2.0, chirpstack-mqtt-forwarder
[#77](https://github.com/chirpstack/chirpstack-mqtt-forwarder/pull/77) at 66c7165f), ChirpStack 4.20, one Seeed E5
every 10 s, 10-minute backhaul cuts, counted at ChirpStack:

| Run | Without the pacer | Pacer v1 |
|---|---|---|
| One gateway (×2) | 43/78, 33/78 (80 rejects) | **78/78, 78/78**, 0 rejects |
| Two gateways cut together | | 78/78, but only 18/78 frames kept both receptions, and the bypass took over |
| Pacer `kill -9` 3 s after restore | | 78/78, but 72 duplicates: the restarted pacer re-released what the bypass had delivered |

v2 groups queued copies by identity, judges the bypass on backlog progress instead of frame age, and cancels only
what ChirpStack reports accepted (6 above). Local checks (containers, a fake ChirpStack, no radio):
`tests/e2e/e2e-kill9.sh` gives 40 deliveries / 20 duplicates on v1 (and on v2 with `INTEGRATION_TOPIC=""`) and
20 / 0 on v2 (5 runs of 5). It now sends every frame 3 times (`REPEAT`), as a confirmed-uplink device repeats:
60 / 40 with `CANCEL_COPIES=0` (only the named receptions cancelled; the fake ChirpStack rejects the repeats, as the
check expects), 20 / 0 with `CANCEL_COPIES=1`; `REPEAT=1` gives 20 / 0. The two-gateway and kill -9 radio runs were
repeated on v2 by the external bench (below).

### External bench of v2 (2026-11-16 and 2026-11-17)

Same setup as the v1 external bench (ChirpStack 4.20, mosquitto with `queue_qos0_messages true`, one Seeed E5 every
10 s, 10-minute cuts), run twice on two code revisions; the second is the released behaviour with `CANCEL_COPIES=0`:

| Run | Result |
|---|---|
| Two gateways cut together (×2) | **79/79, 78/78** accepted, both receptions kept on every frame, bypass never active |
| Pacer `kill -9` 3 s after restore, restarted 90 s later (×2) | **78/78, 79/79**, 0 duplicates; 71 and 73 queued receptions cancelled as already accepted |
| Control: `kill -9` without the integration topic (first round) | 69 duplicates (the gain comes from the cancel) |

`broker_queues_qos0` read 1 at every start, including after each kill, and the bypass did not activate across two
ChirpStack restarts. In one kill run a second device's confirmed-uplink repeats of an already accepted frame (12
byte-identical copies) were released after the restart and rejected by ChirpStack; that led to the opt-in
`CANCEL_COPIES` (6 above).


### Single-site radio bench of v2 and what it fixed (2026-11-16)

Kerlink iFemtoCell, lorafwd with its database on, GWMP straight to the gateway bridge, ChirpStack 4.17, a Smilio
button and two Browan TBHH100, hand-made Ethernet cuts:

- **7-minute cut, 20 presses:** the gateway replayed out of order. All 20 were released in FCnt order and accepted,
  with 0 rejects and no bypass activation.
- **Pacer `kill -9` during the backlog:** no duplicates (44 accepted frames cancelled after the restart), but one frame
  was lost. The gateway replayed 120, 119, 121 and the **bypass** kept that order. Fixed: the bypass now reorders gateway
  replays like the pacer. A rerun (gateway order 125-128 before 122-124) went out 122..128, all accepted, none twice.
- **The "paho QoS 1 stall" was the pacer's own loop.** With the gate closed (syncing, resuming, ChirpStack down) and
  frames due, the release loop waited 0 s and spun, publishing heartbeats and starving paho's network thread. Messages
  and PUBACKs stalled, so the sync marker never came back. Fixed: a closed gate waits the health interval, the
  heartbeat is rate-limited, and the sync gate waits while the backlog keeps arriving. Locally, 400 frames and 400
  events queued during a restart went from 267 frames taken in after 45 s (stalled) to all of them in 18 s, with the
  marker back.
- **ChirpStack outage, 3 minutes, simulator traffic (no human step):** 57 frames from 13 devices were held, then all
  accepted in FCnt order, nothing sent twice; the pacer had drained 15 s after ChirpStack returned; the bypass rightly
  stayed out.
- **Broker restart:** the pacer reconnected in 3 s but released a frame 86 ms before ChirpStack's gateway backend had
  subscribed again (its subscription is not durable), and the frame was lost. Fixed: every (re)connect now waits
  `RESUME_S` and re-queues the last `RESEND_S` of releases, minus what ChirpStack reported accepted.

### Gateway-side notes (Kerlink, from the same bench)

- lorafwd's `[database]` holds a frame until a GWMP **PUSH_ACK** comes back. Behind a local chirpstack-mqtt-forwarder,
  the forwarder ACKs immediately, even while MQTT is down, so lorafwd's database never fills (see
  [chirpstack/chirpstack-mqtt-forwarder#77](https://github.com/chirpstack/chirpstack-mqtt-forwarder/pull/77)).
  Sending GWMP straight to the LNS's gateway bridge makes the ACK come from the far end.
- The newest-first replay was seen **once**, with `gwmp.limit.datagram 20000` (lorafwd packed 9 uplinks into one
  UDP packet). A second run replayed in order, spread over about 5 s. lorafwd can also pace its own replay
  (`database.delay.cooldown`, `gwmp.limit.datagram`). That combination hasn't been tested with this pacer yet.
- Kerlink's Basic Station (Python, KerOS 6) has an SQLite buffer that is **off by default**:
  `[database] enable = true` in `/etc/station/station.conf`. It only buffers once the router link is known to be
  down. Frames sent before that, up to `[router] sock_tmo`, are lost.

## Tests

```sh
python3 -m pytest -q tests      # or: python3 -m unittest discover -s tests
```

The tests use no broker and no ChirpStack: `UplinkFrame` bytes are hand-encoded and the MQTT client is faked. They
cover frame identity, pacing and grouping, the gate and spool, mixed paths, the bypass, and the reorder, including
the newest-first replay seen on the bench, and the v2 cases from the external bench and its review.

`tests/e2e/` has two throwaway Docker checks (own network and broker, fake ChirpStack; they clean up):
`e2e-smoke.sh` (burst spacing, ChirpStack outage, pacer pause) and `e2e-kill9.sh` (pacer killed with a spooled
backlog; the restarted pacer must not re-release what ChirpStack accepted). Both exit nonzero on a failed step or a
wrong count.

## Contributing

This is an experiment shared so others hitting burst losses on ChirpStack can try it and say what they find.

- **Bench results are the most useful feedback**, good or bad: your ChirpStack version, gateways and forwarder, how
  the burst was produced, what ChirpStack accepted and rejected, and the pacer's counters before and after. Open an
  issue with them.
- **Bugs:** an issue with the pacer log around the event (it never logs payloads or credentials) and your settings.
- **Pull requests:** keep a change small, add a unit test that fails without it, and run `python3 -m pytest -q tests`.
  Changes to release, cancel or reconnect behaviour should also pass both `tests/e2e/` scripts.
- Background on the problem: [chirpstack/chirpstack#1066](https://github.com/chirpstack/chirpstack/issues/1066).
  This project is not affiliated with ChirpStack; please don't file its issues upstream.

## Licence

MIT, see [LICENSE](LICENSE).
