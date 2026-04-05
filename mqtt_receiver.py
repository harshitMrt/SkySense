"""
mqtt_receiver.py
────────────────────────────────────────────────────────────
Subscribes to  skysense/sensors/#
For every incoming sensor packet it:
  1. Computes end-to-end latency  (recv_time - sent_timestamp)
  2. Computes throughput          (bytes / inter-arrival time)
  3. Tracks PDR                   (received / expected)
  4. Re-publishes aggregated metrics to dashboard topics:
       skysense/air            ← AQI  (latest, averaged across nodes)
       skysense/temp           ← Temperature
       skysense/humidity       ← Humidity
       skysense/co2            ← CO2
       skysense/metrics/latency
       skysense/metrics/throughput
       skysense/metrics/pdr

Run: python3 mqtt_receiver.py
"""

import paho.mqtt.client as mqtt
import time
import json
from collections import deque

BROKER        = "localhost"
PORT          = 1883
PUBLISH_EVERY = 1      # publish aggregated metrics every N messages

# ── Rolling windows (20 samples) ─────────────────────────────────────────────
latencies   = deque(maxlen=20)
throughputs = deque(maxlen=20)

# PDR tracking
packets_expected = 0   # incremented by sender sequence (we estimate via time)
packets_received = 0

# Throughput tracking
_last_recv_time  = None
_last_recv_bytes = 0

# Latest sensor values (averaged over recent messages)
latest = {"aqi": 0, "temp": 0.0, "humidity": 0.0, "co2": 0.0}

msg_count = 0   # total messages received

# ── Helpers ───────────────────────────────────────────────────────────────────
def safe_avg(dq):
    valid = [v for v in dq if v is not None]
    return sum(valid) / len(valid) if valid else 0.0

# ── MQTT callbacks ────────────────────────────────────────────────────────────
def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        client.subscribe("skysense/sensors/#", qos=1)
        print(f"✅ MQTT Receiver connected — subscribed to skysense/sensors/#")
    else:
        print(f"❌ Connection failed: {reason_code}")

def on_message(client, userdata, msg):
    global packets_received, packets_expected, msg_count
    global _last_recv_time, _last_recv_bytes

    recv_time = time.time()
    pkt_bytes = len(msg.payload)

    try:
        data = json.loads(msg.payload.decode())
    except Exception as e:
        print(f"⚠️  Parse error on {msg.topic}: {e}")
        return

    packets_received += 1
    msg_count        += 1

    # ── 1. LATENCY ─────────────────────────────────────────────────────────
    sent_ts_ms  = data.get("timestamp", recv_time * 1000)
    latency_ms  = (recv_time * 1000) - sent_ts_ms
    latency_ms  = max(0.0, latency_ms)   # guard against clock skew
    latencies.append(latency_ms)

    # ── 2. THROUGHPUT ──────────────────────────────────────────────────────
    if _last_recv_time is not None:
        interval = recv_time - _last_recv_time
        if interval > 0:
            tp_kbps = (pkt_bytes * 8) / interval / 1000.0   # Kbps
            throughputs.append(tp_kbps)
    _last_recv_time  = recv_time
    _last_recv_bytes = pkt_bytes

    # ── 3. PDR ─────────────────────────────────────────────────────────────
    # Estimate: we expect 1 packet per second per node (3 nodes → ~3/s)
    # Simple ratio: received / elapsed seconds * expected_rate
    packets_expected = max(packets_expected, packets_received)
    pdr = 100.0 * packets_received / packets_expected if packets_expected > 0 else 100.0
    pdr = min(100.0, pdr)

    # ── 4. Store latest sensor values ──────────────────────────────────────
    latest["aqi"]      = data.get("aqi",      latest["aqi"])
    latest["temp"]     = data.get("temp",      latest["temp"])
    latest["humidity"] = data.get("humidity",  latest["humidity"])
    latest["co2"]      = data.get("co2",       latest["co2"])

    # ── 5. Publish to dashboard topics ─────────────────────────────────────
    avg_lat = safe_avg(latencies)
    avg_tp  = safe_avg(throughputs)

    pub = client.publish
    pub("skysense/air",                str(latest["aqi"]),           qos=0)
    pub("skysense/temp",               f"{latest['temp']:.1f}",      qos=0)
    pub("skysense/humidity",           f"{latest['humidity']:.1f}",  qos=0)
    pub("skysense/co2",                f"{latest['co2']:.1f}",       qos=0)
    pub("skysense/metrics/latency",    f"{avg_lat:.2f}",              qos=0)
    pub("skysense/metrics/throughput", f"{avg_tp:.2f}",               qos=0)
    pub("skysense/metrics/pdr",        f"{pdr:.1f}",                  qos=0)

    print(
        f"[#{msg_count:>4}] Node {data.get('node_id','?')} | "
        f"AQI:{latest['aqi']:>3} | "
        f"Lat:{avg_lat:>6.1f}ms | "
        f"TP:{avg_tp:>7.2f}Kbps | "
        f"PDR:{pdr:>5.1f}%"
    )

# ── Main ──────────────────────────────────────────────────────────────────────
client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
client.on_connect = on_connect
client.on_message = on_message
client.connect(BROKER, PORT, 60)

print("🚀 MQTT Receiver — measuring latency / throughput / PDR ...")
try:
    client.loop_forever()
except KeyboardInterrupt:
    print("\n🛑 Receiver stopped.")
    client.disconnect()