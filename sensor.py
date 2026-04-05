"""
sensor_simulator.py
────────────────────────────────────────────────────────────
Generates synthetic sensor readings for:
  • PM2.5  (µg/m³)   → used to derive AQI
  • CO2    (ppm)
  • Temperature (°C)
  • Humidity    (%RH)

Publishes each reading as a JSON payload to:
  skysense/sensors/<node_id>

Run: python3 sensor_simulator.py
"""

import paho.mqtt.client as mqtt
import time
import random
import json
import math

BROKER   = "localhost"
PORT     = 1883
INTERVAL = 1.0          # seconds between readings
NODES    = [1, 2, 3]    # simulate 3 IoT sensor nodes

# ── AQI from PM2.5 (EPA breakpoints, simplified linear) ──────────────────────
def pm25_to_aqi(pm: float) -> int:
    breakpoints = [
        (0.0,  12.0,   0,  50),
        (12.1, 35.4,  51, 100),
        (35.5, 55.4, 101, 150),
        (55.5, 150.4,151, 200),
        (150.5,250.4,201, 300),
    ]
    for lo_c, hi_c, lo_i, hi_i in breakpoints:
        if lo_c <= pm <= hi_c:
            aqi = ((hi_i - lo_i) / (hi_c - lo_c)) * (pm - lo_c) + lo_i
            return round(aqi)
    return 301  # Hazardous

# ── Realistic random walk for each sensor ────────────────────────────────────
class SensorNode:
    def __init__(self, node_id: int):
        self.node_id  = node_id
        self.pm25     = random.uniform(10, 40)
        self.co2      = random.uniform(400, 600)
        self.temp     = random.uniform(24, 30)
        self.humidity = random.uniform(45, 65)

    def step(self):
        """Random walk with bounds"""
        self.pm25     = max(0,   min(200, self.pm25     + random.gauss(0, 2.0)))
        self.co2      = max(350, min(1500,self.co2      + random.gauss(0, 10)))
        self.temp     = max(15,  min(45,  self.temp     + random.gauss(0, 0.3)))
        self.humidity = max(20,  min(95,  self.humidity + random.gauss(0, 1.0)))

    def payload(self) -> dict:
        self.step()
        return {
            "node_id":   self.node_id,
            "timestamp": round(time.time() * 1000),   # ms epoch
            "pm25":      round(self.pm25, 2),
            "aqi":       pm25_to_aqi(self.pm25),
            "co2":       round(self.co2, 1),
            "temp":      round(self.temp, 1),
            "humidity":  round(self.humidity, 1),
            "size_bytes": random.randint(64, 128)      # simulated variable payload
        }

# ── MQTT setup ────────────────────────────────────────────────────────────────
def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print(f"✅ Sensor Simulator connected to broker {BROKER}:{PORT}")
    else:
        print(f"❌ Connection failed: {reason_code}")

client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
client.on_connect = on_connect
client.connect(BROKER, PORT, 60)
client.loop_start()

nodes = [SensorNode(nid) for nid in NODES]

print(f"📡 SkySense Sensor Simulator — {len(nodes)} nodes, {INTERVAL}s interval")
print("─" * 55)

try:
    while True:
        for node in nodes:
            data    = node.payload()
            topic   = f"skysense/sensors/{node.node_id}"
            payload = json.dumps(data)
            client.publish(topic, payload, qos=1)
            print(
                f"[Node {node.node_id}] AQI:{data['aqi']:>3} | "
                f"PM2.5:{data['pm25']:>6.1f} µg/m³ | "
                f"CO2:{data['co2']:>6.1f} ppm | "
                f"Temp:{data['temp']:>5.1f}°C | "
                f"Hum:{data['humidity']:>4.1f}%"
            )
        print("─" * 55)
        time.sleep(INTERVAL)

except KeyboardInterrupt:
    print("\n🛑 Sensor Simulator stopped.")
    client.loop_stop()
    client.disconnect()