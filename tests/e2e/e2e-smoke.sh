#!/usr/bin/env bash
# Throwaway end-to-end smoke for cs-burst-pacer + bypass: own network, own broker, fake ChirpStack health. Cleans up.
# Exits nonzero on any failed step or failed check.
set -euo pipefail
FAILS=0
check() { if eval "$2"; then echo "PASS $1"; else echo "FAIL $1"; FAILS=$((FAILS + 1)); fi; }
N=pacer-e2e-$$; IMG=chirpstack-pacer:e2e
cleanup() { docker rm -f $N-mq $N-cs $N-pacer $N-bypass $N-tool >/dev/null 2>&1; docker network rm $N >/dev/null 2>&1; docker rmi -f $IMG >/dev/null 2>&1; }
trap cleanup EXIT
cd "$(dirname "$0")/../.." && docker build -q -t $IMG . >/dev/null || { echo "BUILD FAIL"; exit 1; }
docker network create $N >/dev/null
printf 'listener 1883\nallow_anonymous true\npersistence false\nqueue_qos0_messages true\nmax_queued_messages 0\n' > /tmp/$N.conf
docker run -d --name $N-mq --network $N --network-alias mosquitto -v /tmp/$N.conf:/mosquitto/config/mosquitto.conf:ro eclipse-mosquitto:2 >/dev/null
docker run -d --name $N-cs --network $N --network-alias chirpstack $IMG python3 -m http.server 8080 >/dev/null
sleep 2
E="-e MQTT_SERVER=mosquitto:1883 -e MQTT_PASSWORD=x"
docker run -d --name $N-pacer --network $N $E -e CANCEL_COPIES=${CANCEL_COPIES:-0} -e HEALTH=http://chirpstack:8080/ -e RESUME_S=1 -e PACE_MS=400 -e STAMP_GW_TIME=1 -e STAMP_MIN_DELAY_S=2 $IMG >/dev/null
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
def rx(): return ld(5, ld(1, b"0102030405060708"))
def phy(addr,fc): return bytes([0x40])+bytes.fromhex(addr)[::-1]+b"\x00"+fc.to_bytes(2,"little")+b"\x01\x02"+b"\xaa\xbb\xcc\xdd"
c=m.Client(m.CallbackAPIVersion.VERSION2,"pub"+sys.argv[1]); c.connect("mosquitto",1883); c.loop_start()
start,count=int(sys.argv[2]),int(sys.argv[3])
for i in range(count):
    c.publish("gateway/0102030405060708/event/up", ld(1,phy("26011234",start+i))+rx(), qos=0)
time.sleep(1); c.loop_stop()'
# out(): python over the pacer-output log in the tool container; its exit status is the check
out() { docker exec $N-tool python3 -c "import json,sys; r=[json.loads(l) for l in open('/tmp/out.jsonl')]
$1"; }
echo "== burst: 6 frames of one device published back to back"
docker exec $N-tool python3 -c "$PUB" a 100 6
sleep 4
out "t=[x['t'] for x in r]; g=[b-a for a,b in zip(t,t[1:])]; f=[x['fcnt'] for x in r]
print('delivered',len(r),'min gap s',round(min(g),3) if g else None)"
check "burst: 6 delivered, in order" "out \"f=[x['fcnt'] for x in r]; sys.exit(0 if len(r)==6 and f==sorted(f) else 1)\""
check "burst: min gap >= 0.35 s (PACE_MS 400)" "out \"t=[x['t'] for x in r]; sys.exit(0 if min(b-a for a,b in zip(t,t[1:]))>=0.35 else 1)\""
echo "== D4 stamp regression: ChirpStack down 6 s while 3 frames arrive; late releases stamped; the bypass must NOT activate"
docker stop -t 1 $N-cs >/dev/null
docker exec $N-tool python3 -c "$PUB" s 300 3
sleep 6
docker start $N-cs >/dev/null
sleep 6
check "outage: 3 late frames delivered and stamped" "out \"l=[x for x in r if x['fcnt'] in ('2c01','2d01','2e01')]; sys.exit(0 if len({x['fcnt'] for x in l})==3 and all(x['stamped'] for x in l) else 1)\""
check "outage: bypass did not activate" "[ \"\$(docker logs $N-bypass 2>&1 | grep -c 'BYPASS ACTIVE' || true)\" = 0 ]"
echo "== freeze the pacer (docker pause: alive but not forwarding), then publish 3 frames"
docker pause $N-pacer >/dev/null
T0=$(date +%s)
docker exec $N-tool python3 -c "$PUB" b 200 3
n=0
for i in $(seq 1 30); do sleep 1; n=$(docker exec $N-tool sh -c 'grep -c "\"c800\"\|\"c900\"\|\"ca00\"" /tmp/out.jsonl' 2>/dev/null || true); [ "${n:-0}" -ge 3 ] && break; done
echo "frames delivered by the bypass while the pacer was frozen: ${n:-0}/3 after $(( $(date +%s) - T0 ))s"
check "freeze: bypass delivered 3/3 within 15 s" "[ \"${n:-0}\" -ge 3 ] && [ $(( $(date +%s) - T0 )) -le 15 ]"
docker unpause $N-pacer >/dev/null; sleep 8
check "freeze: bypass stood down after unpause" "[ \"\$(docker logs $N-bypass 2>&1 | grep -c 'stood down' || true)\" -ge 1 ]"
out "from collections import Counter; c=Counter(x['fcnt'] for x in r)
print('total deliveries',len(r),'distinct frames',len(c),'duplicates',sum(v-1 for v in c.values()))"
check "all 12 frames delivered" "out \"sys.exit(0 if len({x['fcnt'] for x in r})==12 else 1)\""
check "duplicates bounded (<= 6: 3 RESEND_S re-queue + 3 pause)" "out \"from collections import Counter; c=Counter(x['fcnt'] for x in r); sys.exit(0 if sum(v-1 for v in c.values())<=6 else 1)\""
METRICS=$(docker exec $N-pacer python3 -c "import urllib.request;print(urllib.request.urlopen(\"http://127.0.0.1:9110/metrics\").read().decode())")
echo "$METRICS" | grep -E "received|released|passthrough|refused|pending" || true
check "startup check: broker queues QoS 0 for offline sessions" "[ \"\$(echo \"\$METRICS\" | awk '\$1==\"cs_burst_pacer_broker_queues_qos0\"{print \$2}')\" = 1 ]"
check "pacer pending == 0" "[ \"\$(echo \"\$METRICS\" | awk '\$1==\"cs_burst_pacer_pending\"{print \$2}')\" = 0 ]"
[ "$FAILS" -eq 0 ] && echo "smoke: PASS" || { echo "smoke: $FAILS check(s) FAILED"; exit 1; }
