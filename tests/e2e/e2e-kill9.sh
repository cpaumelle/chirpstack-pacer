#!/usr/bin/env bash
# Throwaway end-to-end check of the accepted-by-ChirpStack cancel (external bench C2, 2026-11-13): the pacer is killed
# (-9) with a spooled backlog, the bypass delivers it, a fake ChirpStack accepts it in FCnt order and publishes its
# integration uplink events; the restarted pacer must CANCEL what was accepted, not release it again.
# Each frame is sent REPEAT times (default 3) with its own uplink id, as a confirmed-uplink device repeats a frame it got
# no ACK for (external bench 2026-11-17). CANCEL_COPIES=1: every copy must be cancelled. CANCEL_COPIES=0 (default): only
# the reception ChirpStack names is; the other 20 x (REPEAT - 1) are released and the fake ChirpStack rejects them.
# Own network, own broker, fake ChirpStack health. Cleans up. Exits nonzero on any failed step or wrong count.
set -euo pipefail
N=pacer-e2e-k9-$$; IMG=chirpstack-pacer:e2e-k9; REPEAT=${REPEAT:-3}; CANCEL_COPIES=${CANCEL_COPIES:-0}
cleanup() { docker rm -f $N-mq $N-cs $N-pacer $N-bypass $N-tool >/dev/null 2>&1; docker network rm $N >/dev/null 2>&1; docker rmi -f $IMG >/dev/null 2>&1; }
trap cleanup EXIT
cd "$(dirname "$0")/../.." && docker build -q -t $IMG . >/dev/null || { echo "BUILD FAIL"; exit 1; }
docker network create $N >/dev/null
printf 'listener 1883\nallow_anonymous true\npersistence false\nqueue_qos0_messages true\nmax_queued_messages 0\n' > /tmp/$N.conf
docker run -d --name $N-mq --network $N --network-alias mosquitto -v /tmp/$N.conf:/mosquitto/config/mosquitto.conf:ro eclipse-mosquitto:2 >/dev/null
docker run -d --name $N-cs --network $N --network-alias chirpstack $IMG python3 -m http.server 8080 >/dev/null
sleep 2
E="-e MQTT_SERVER=mosquitto:1883 -e MQTT_PASSWORD=x"
docker run -d --name $N-pacer --network $N $E -e HEALTH=http://chirpstack:8080/ -e RESUME_S=3 -e PACE_MS=400 -e CANCEL_COPIES=$CANCEL_COPIES $IMG >/dev/null
docker run -d --name $N-bypass --network $N $E -e STALE_S=6 -e MAX_HOLD_S=12 $IMG python3 /app/bypass.py >/dev/null
sleep 4
# tool container: subscriber on the pacer output + a publisher, both in Python with paho from the image
docker run -d --name $N-tool --network $N $IMG sleep 300 >/dev/null
docker exec -d $N-tool python3 -c '
import paho.mqtt.client as m, time, json
c=m.Client(m.CallbackAPIVersion.VERSION2,"sub"); c.connect("mosquitto",1883)
f=open("/tmp/out.jsonl","a")
from chirpstack_api import gw
def on(cl,u,msg):
    x=gw.UplinkFrame(); x.ParseFromString(msg.payload); p=x.phy_payload
    f.write(json.dumps({"t":time.monotonic(),"topic":msg.topic,"fcnt":p[6:8].hex(),"stamped":x.rx_info.HasField("gw_time")})+"\n"); f.flush()
c.on_message=on; c.subscribe("pacer/gateway/+/event/up"); c.loop_forever()'
sleep 1
PUB='
import paho.mqtt.client as m, sys, time
def ld(f,d):
    out=b""; v=(f<<3)|2; n=len(d)
    for x in (v,n):
        while True:
            b=x&0x7f; x>>=7; out+=bytes([b|(0x80 if x else 0)])
            if not x: break
    return out+d
def vi(x):
    out=b""
    while True:
        b=x&0x7f; x>>=7; out+=bytes([b|(0x80 if x else 0)])
        if not x: return out
def rx(uid): return ld(5, ld(1, b"0102030405060708")+b"\x10"+vi(uid))
def phy(addr,fc): return bytes([0x40])+bytes.fromhex(addr)[::-1]+b"\x00"+fc.to_bytes(2,"little")+b"\x01\x02"+b"\xaa\xbb\xcc\xdd"
c=m.Client(m.CallbackAPIVersion.VERSION2,"pub"+sys.argv[1]); c.connect("mosquitto",1883); c.loop_start()
start,count,rep=int(sys.argv[2]),int(sys.argv[3]),int(sys.argv[4])
for i in range(count):
    for r in range(rep):                                         # byte-identical repeats, each its own reception
        c.publish("gateway/0102030405060708/event/up", ld(1,phy("26011234",start+i))+rx((start+i)*10+r+1), qos=0)
time.sleep(1); c.loop_stop()'
# fake ChirpStack: consumes the pacer output, accepts a frame only if its FCnt is above the last accepted (as ChirpStack
# does), and publishes the integration uplink event naming the reception it used (QoS 1: queued for the pacer's session)
docker exec -d $N-tool python3 -c '
import paho.mqtt.client as m, json
from chirpstack_api import gw
c=m.Client(m.CallbackAPIVersion.VERSION2,"fake-cs"); c.connect("mosquitto",1883)
last=[-1]; acc=open("/tmp/accepted.jsonl","a")
def on(cl,u,msg):
    x=gw.UplinkFrame(); x.ParseFromString(msg.payload); p=x.phy_payload; fc=int.from_bytes(p[6:8],"little")
    if fc<=last[0]: return
    last[0]=fc; acc.write(json.dumps({"fcnt":fc})+"\n"); acc.flush()
    fport=p[8+(p[5]&0x0f)]                                       # as ChirpStack reports it (fCnt, fPort, rxInfo)
    ev={"devAddr":"26011234","fCnt":fc,"fPort":fport,"rxInfo":[{"gatewayId":x.rx_info.gateway_id,"uplinkId":x.rx_info.uplink_id}]}
    cl.publish("application/1/device/0000000000000001/event/up",json.dumps(ev),qos=1)
c.on_message=on; c.subscribe("pacer/gateway/+/event/up",qos=1); c.loop_forever()'
sleep 1
echo "== ChirpStack down; 20 frames of one device, each sent $REPEAT times, are spooled by the pacer"
docker stop -t 1 $N-cs >/dev/null
sleep 3                                   # the pacer notices (health every 1 s) before the backlog: none released early
docker exec $N-tool python3 -c "$PUB" k 400 20 $REPEAT
sleep 3
echo "== ChirpStack back; kill -9 the pacer before its RESUME_S lets it release"
docker start $N-cs >/dev/null
sleep 1
docker kill -s KILL $N-pacer >/dev/null
echo "== wait for the bypass to deliver (stale heartbeat) and the fake ChirpStack to accept, then restart the pacer"
sleep 30
docker start $N-pacer >/dev/null
sleep 30                                  # the queued events drain first (SYNC), then RESUME_S
docker logs $N-bypass 2>&1 | grep -E "BYPASS ACTIVE|stood down" | sed -E "s/^[0-9-]+ [0-9:,]+ //" | head -3 || true
METRICS=$(docker exec $N-pacer python3 -c "import urllib.request;print(urllib.request.urlopen(\"http://127.0.0.1:9110/metrics\").read().decode())")
echo "$METRICS" | grep -E "received|released|cancelled|pending|integration" || true
PENDING=$(echo "$METRICS" | awk '$1=="cs_burst_pacer_pending"{print $2}')
echo "== CANCEL_COPIES=$CANCEL_COPIES REPEAT=$REPEAT"
docker exec -e PENDING="$PENDING" -e WANT_DUPS=$(( CANCEL_COPIES == 1 ? 0 : 20 * (REPEAT - 1) )) $N-tool python3 -c '
import json, os, sys
from collections import Counter
want = {(400 + i).to_bytes(2, "little").hex() for i in range(20)}
out = Counter(json.loads(l)["fcnt"] for l in open("/tmp/out.jsonl"))
acc = [json.loads(l)["fcnt"] for l in open("/tmp/accepted.jsonl")]
acc = {f.to_bytes(2, "little").hex() for f in acc} if len(acc) == len(set(acc)) else None
dups = sum(v - 1 for v in out.values())
wd = int(os.environ["WANT_DUPS"])
checks = [("delivered frame set == 20 sent", set(out) == want),
          ("duplicate deliveries == %d (%s)" % (wd, "no duplicates" if wd == 0 else "only named receptions cancelled; repeats rejected by ChirpStack"), dups == wd),
          ("fake ChirpStack accepted exactly the 20 sent, once each", acc == want),
          ("pacer pending == 0", os.environ.get("PENDING") in ("0", "0.0"))]
print("total deliveries", sum(out.values()), "distinct", len(out), "duplicates", dups)
for name, ok in checks:
    print(("PASS " if ok else "FAIL ") + name)
sys.exit(0 if all(ok for _, ok in checks) else 1)'
echo "kill -9 hand-off: PASS"
