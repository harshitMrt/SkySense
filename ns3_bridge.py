"""
ns3_bridge.py
────────────────────────────────────────────────────────────
Runs the compiled NS-3 simulation binary in a loop and
bridges its output metrics into MQTT topics consumed by
the dashboard.

NS-3 binary prints lines like:
    DATA|<throughput_kbps>|<latency_ms>|<pdr_percent>

This bridge:
  • Parses those lines
  • Publishes to skysense/metrics/latency, throughput, pdr
  • Falls back to synthetic values if NS-3 binary is absent

Run: python3 ns3_bridge.py
"""

import paho.mqtt.client as mqtt
import subprocess
import threading
import time
import random
import os

BROKER     = "localhost"
PORT       = 1883
NS3_BINARY = "./ns3_sim"          # path to compiled NS-3 executable
LOOP_DELAY = 1.0                  # seconds between synthetic updates (fallback)

# ── MQTT setup ────────────────────────────────────────────────────────────────
def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print(f"✅ NS-3 Bridge connected to {BROKER}:{PORT}")
    else:
        print(f"❌ Connection failed: {reason_code}")

client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
client.on_connect = on_connect
client.connect(BROKER, PORT, 60)
client.loop_start()

# ── Parse & publish one DATA line ─────────────────────────────────────────────
def publish_metrics(tp_kbps: float, latency_ms: float, pdr: float):
    client.publish("skysense/metrics/throughput", f"{tp_kbps:.2f}",  qos=0)
    client.publish("skysense/metrics/latency",    f"{latency_ms:.2f}", qos=0)
    client.publish("skysense/metrics/pdr",        f"{pdr:.1f}",       qos=0)
    print(f"[NS-3] TP:{tp_kbps:.1f}Kbps | Lat:{latency_ms:.2f}ms | PDR:{pdr:.1f}%")

def parse_ns3_line(line: str) -> bool:
    """Returns True if line was a valid DATA line and was published."""
    line = line.strip()
    if not line.startswith("DATA|"):
        return False
    parts = line.split("|")
    if len(parts) < 4:
        return False
    try:
        tp      = float(parts[1])
        latency = float(parts[2])
        pdr     = float(parts[3])
        # Sanity clamp
        tp      = max(0.0, min(10000.0, tp))
        latency = max(0.0, min(5000.0,  latency))
        pdr     = max(0.0, min(100.0,   pdr))
        publish_metrics(tp, latency, pdr)
        return True
    except ValueError:
        return False

# ── Run NS-3 binary ───────────────────────────────────────────────────────────
def run_ns3():
    """Executes the NS-3 binary and streams output to MQTT."""
    print(f"▶️  Launching NS-3 binary: {NS3_BINARY}")
    try:
        proc = subprocess.Popen(
            [NS3_BINARY],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            bufsize=1
        )
        for line in proc.stdout:
            parse_ns3_line(line)
        proc.wait()
        print(f"✅ NS-3 run complete (exit {proc.returncode})")
    except FileNotFoundError:
        print(f"⚠️  NS-3 binary not found at '{NS3_BINARY}' — switching to synthetic mode.")
        return False
    except Exception as e:
        print(f"❌ NS-3 error: {e} — switching to synthetic mode.")
        return False
    return True

# ── Synthetic fallback (if NS-3 binary not available) ─────────────────────────
def synthetic_loop():
    """Generates realistic synthetic network metrics when NS-3 is absent."""
    print("🔄 Synthetic NS-3 metrics active (no binary found)")
    # Start with baseline
    tp_base      = 150.0    # Kbps
    latency_base = 3.5      # ms
    pdr_base     = 97.0     # %

    while True:
        # Realistic random walk
        tp      = max(10,    min(500,  tp_base      + random.gauss(0, 15)))
        latency = max(0.5,   min(50,   latency_base + random.gauss(0, 0.5)))
        pdr     = max(88.0,  min(100,  pdr_base     + random.gauss(0, 1.0)))

        # Occasional degradation spike
        if random.random() < 0.05:
            latency += random.uniform(10, 40)
            pdr     -= random.uniform(5, 12)

        tp_base      = tp
        latency_base = latency
        pdr_base     = pdr

        publish_metrics(round(tp, 2), round(latency, 2), round(pdr, 1))
        time.sleep(LOOP_DELAY)

# ── Entry point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("🌉 SkySense NS-3 Bridge starting ...")

    # Try to run NS-3 binary; fall back to synthetic if missing
    if os.path.isfile(NS3_BINARY) and os.access(NS3_BINARY, os.X_OK):
        # Run NS-3 in a loop (re-execute every second for continuous metrics)
        def ns3_loop():
            while True:
                run_ns3()
                time.sleep(0.5)
        threading.Thread(target=ns3_loop, daemon=True).start()
        # Keep main thread alive
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n🛑 NS-3 Bridge stopped.")
    else:
        try:
            synthetic_loop()
        except KeyboardInterrupt:
            print("\n🛑 NS-3 Bridge stopped.")

    client.loop_stop()
    client.disconnect()