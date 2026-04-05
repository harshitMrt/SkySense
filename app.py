"""
app.py
────────────────────────────────────────────────────────────
Flask dashboard that:
  • Subscribes to MQTT topics published by mqtt_receiver.py
    and ns3_bridge.py
  • Maintains a 20-sample rolling history for each metric
  • Serves a live web dashboard at http://localhost:5001
  • Exposes /api/data  (JSON) polled by the frontend every second

Run: python3 app.py
"""

from flask import Flask, render_template_string, jsonify
import paho.mqtt.client as mqtt
import threading
import math

app = Flask(__name__)

# ── Central data store ────────────────────────────────────────────────────────
NaN = float("nan")

d = {
    "aqi":  "0",
    "temp": "0",
    "hum":  "0",
    "co2":  "0",
    "tp":   "0",
    "lat":  "0",
    "pdr":  "100",
}

# 20-sample rolling history (Python lists, NOT JS arrays)
MAX_HISTORY = 20

history = {
    "aqi":  [NaN] * MAX_HISTORY,
    "temp": [NaN] * MAX_HISTORY,
    "hum":  [NaN] * MAX_HISTORY,
    "co2":  [NaN] * MAX_HISTORY,
    "tp":   [NaN] * MAX_HISTORY,
    "lat":  [NaN] * MAX_HISTORY,
    "pdr":  [NaN] * MAX_HISTORY,
}

LIMITS = {"aqi": 100, "temp": 35, "co2": 1000}

def push_history(key: str, value: float):
    """Shift left, append new value — pure Python."""
    history[key] = history[key][1:] + [value]

# ── Per-node data store ───────────────────────────────────────────────────────
# Tracks every node seen on skysense/sensors/<node_id>
# nodes_data[node_id] = { current: {...}, history: {...} }
nodes_data = {}   # populated dynamically as nodes appear

def _init_node(node_id: str):
    """Create a blank record for a new node."""
    nodes_data[node_id] = {
        "current": {
            "node_id":   node_id,
            "aqi":       "—",
            "pm25":      "—",
            "co2":       "—",
            "temp":      "—",
            "humidity":  "—",
            "last_seen": "—",
        },
        "history": {
            "aqi":      [NaN] * MAX_HISTORY,
            "pm25":     [NaN] * MAX_HISTORY,
            "co2":      [NaN] * MAX_HISTORY,
            "temp":     [NaN] * MAX_HISTORY,
            "humidity": [NaN] * MAX_HISTORY,
        },
        "alerts": [],
    }

def push_node_history(node_id: str, key: str, value: float):
    h = nodes_data[node_id]["history"]
    h[key] = h[key][1:] + [value]

# ── MQTT callbacks ────────────────────────────────────────────────────────────
def on_connect(mqtt_client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        mqtt_client.subscribe("skysense/#", qos=0)
        print("✅ Dashboard MQTT connected — subscribed to skysense/#")
    else:
        print(f"❌ Dashboard MQTT failed: {reason_code}")

def on_message(mqtt_client, userdata, msg):
    import json as _json, time as _time
    topic = msg.topic
    try:
        val = msg.payload.decode().strip()
    except Exception:
        return

    # ── Per-node messages from sensor_simulator.py ────────────────────────────
    if topic.startswith("skysense/sensors/"):
        parts = topic.split("/")
        if len(parts) == 3:
            node_id = parts[2]
            try:
                data = _json.loads(val)
            except Exception:
                return
            if node_id not in nodes_data:
                _init_node(node_id)
            cur = nodes_data[node_id]["current"]
            cur["node_id"]   = node_id
            cur["aqi"]       = str(data.get("aqi",      "—"))
            cur["pm25"]      = f"{float(data.get('pm25', 0)):.1f}"
            cur["co2"]       = f"{float(data.get('co2', 0)):.0f}"
            cur["temp"]      = f"{float(data.get('temp', 0)):.1f}"
            cur["humidity"]  = f"{float(data.get('humidity', 0)):.0f}"
            cur["last_seen"] = _time.strftime("%H:%M:%S")
            # history
            for key in ("aqi", "pm25", "co2", "temp", "humidity"):
                raw = data.get(key)
                if raw is not None:
                    try:
                        push_node_history(node_id, key, float(raw))
                    except (ValueError, TypeError):
                        pass
            # node-level alerts
            node_alerts = []
            try:
                if int(cur["aqi"])          > LIMITS["aqi"]:  node_alerts.append("🚨 Hazardous AQI")
                if float(cur["temp"])       > LIMITS["temp"]: node_alerts.append("🔥 High temperature")
                if float(cur["co2"])        > LIMITS["co2"]:  node_alerts.append("💨 Elevated CO₂")
            except (ValueError, TypeError):
                pass
            nodes_data[node_id]["alerts"] = node_alerts
        return   # don't fall through to the aggregated-topic handler

    try:
        if topic == "skysense/air":
            n = float(val)
            d["aqi"] = f"{n:.0f}"
            push_history("aqi", n)

        elif topic == "skysense/temp":
            n = float(val)
            d["temp"] = f"{n:.1f}"
            push_history("temp", n)

        elif topic == "skysense/humidity":
            n = float(val)
            d["hum"] = f"{n:.0f}"
            push_history("hum", n)

        elif topic == "skysense/co2":
            n = float(val)
            d["co2"] = f"{n:.0f}"
            push_history("co2", n)

        elif topic == "skysense/metrics/throughput":
            n = float(val)
            d["tp"] = f"{n:.1f}"
            push_history("tp", n)

        elif topic == "skysense/metrics/latency":
            n = float(val)
            d["lat"] = f"{n:.2f}"
            push_history("lat", n)

        elif topic == "skysense/metrics/pdr":
            n = float(val)
            d["pdr"] = f"{n:.1f}"
            push_history("pdr", n)

    except (ValueError, TypeError):
        pass

# ── Start MQTT client in background thread ────────────────────────────────────
mqtt_client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
mqtt_client.on_connect = on_connect
mqtt_client.on_message = on_message
try:
    mqtt_client.connect("localhost", 1883, 60)
    threading.Thread(target=mqtt_client.loop_forever, daemon=True).start()
except Exception as e:
    print(f"⚠️  MQTT broker not reachable: {e} — dashboard will show zeros until broker starts.")

# ─── SHARED CSS ───────────────────────────────────────────────────────────────
CSS_BASE = '''
@import url('https://fonts.googleapis.com/css2?family=Space+Mono:ital,wght@0,400;0,700;1,400&family=Syne:wght@400;600;700;800&family=DM+Sans:wght@300;400;500&display=swap');

*, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }

:root {
  --cyan:    #22d3ee;
  --lime:    #a3e635;
  --amber:   #fbbf24;
  --red:     #f87171;
  --purple:  #c084fc;
  --orange:  #fb923c;
  --bg:      #050810;
  --surface: #0b0f1a;
  --panel:   #0d1220;
  --panel2:  #111827;
  --border:  rgba(255,255,255,0.06);
  --border2: rgba(34,211,238,0.2);
  --text-1:  #f0f6ff;
  --text-2:  #4e6080;
  --text-3:  #263347;
}

html { background: var(--bg); height: 100%; }

body {
  background: var(--bg);
  color: var(--text-1);
  font-family: 'DM Sans', sans-serif;
  min-height: 100%;
  overflow-y: auto;
  overflow-x: hidden;
}

body::before {
  content: '';
  position: fixed; inset: 0; z-index: 0; pointer-events: none;
  background-image:
    linear-gradient(rgba(34,211,238,.025) 1px, transparent 1px),
    linear-gradient(90deg, rgba(34,211,238,.025) 1px, transparent 1px);
  background-size: 44px 44px;
}

nav {
  position: sticky; top: 0; z-index: 200;
  display: flex; align-items: center; justify-content: space-between;
  padding: 0 28px; height: 54px;
  background: rgba(5,8,16,.9);
  border-bottom: 1px solid var(--border);
  backdrop-filter: blur(20px);
}

.logo {
  font-family: 'Syne', sans-serif;
  font-weight: 800; font-size: 14px; letter-spacing: .15em;
  color: var(--cyan); text-decoration: none;
  display: flex; align-items: center; gap: 10px;
}
.logo-dot {
  width: 7px; height: 7px; border-radius: 50%;
  background: var(--cyan); box-shadow: 0 0 8px var(--cyan);
  animation: blink 2s ease-in-out infinite;
}
@keyframes blink { 0%,100%{opacity:1} 50%{opacity:.2} }

.nav-right { display: flex; align-items: center; gap: 4px; }
.nav-right a {
  font-family: 'Space Mono', monospace;
  font-size: 10px; letter-spacing: .12em;
  color: var(--text-2); text-decoration: none;
  padding: 5px 13px; border-radius: 6px;
  border: 1px solid transparent; transition: all .2s;
}
.nav-right a:hover { color: var(--text-1); background: rgba(255,255,255,.04); }
.nav-right a.active {
  color: var(--cyan); background: rgba(34,211,238,.07);
  border-color: rgba(34,211,238,.15);
}
.nav-status {
  display: flex; align-items: center; gap: 7px;
  font-family: 'Space Mono', monospace; font-size: 10px; color: var(--lime);
  margin-left: 18px; padding-left: 18px; border-left: 1px solid var(--border);
}
.status-dot {
  width: 5px; height: 5px; border-radius: 50%;
  background: var(--lime); box-shadow: 0 0 7px var(--lime);
  animation: blink 1.5s infinite;
}

.card {
  background: var(--panel); border: 1px solid var(--border);
  border-radius: 12px; position: relative; overflow: hidden;
  transition: border-color .25s;
}
.card:hover { border-color: rgba(255,255,255,0.1); }
.card::before {
  content: ''; position: absolute; inset: 0; pointer-events: none;
  background: radial-gradient(ellipse at 0% 0%, rgba(34,211,238,.03), transparent 55%);
}
'''

# ─── DASHBOARD PAGE ───────────────────────────────────────────────────────────
DASHBOARD_HTML = '''<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>SkySense OS · Live Dashboard</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<style>
''' + CSS_BASE + '''
.page { min-height: calc(100vh - 54px); position: relative; z-index: 1; }
.grid {
  display: grid;
  grid-template-columns: 260px 1fr 220px;
  gap: 14px; padding: 14px;
  min-height: calc(100vh - 82px);
}

/* ── LEFT GAUGES ── */
.sidebar-left { display: flex; flex-direction: column; gap: 10px; }
.metric-card  { padding: 20px 20px 16px; }
.metric-label {
  font-family: 'Space Mono', monospace;
  font-size: 9px; letter-spacing: .16em; color: var(--text-2);
  text-transform: uppercase; margin-bottom: 12px;
  display: flex; align-items: center; gap: 8px;
}
.metric-label::before { content:''; width:2px; height:11px; border-radius:1px; }
.aqi-card  .metric-label::before { background: var(--lime); }
.temp-card .metric-label::before { background: var(--amber); }
.hum-card  .metric-label::before { background: var(--cyan); }
.co2-card  .metric-label::before { background: var(--orange); }
.metric-val {
  font-family: 'Syne', sans-serif; font-weight: 800; font-size: 38px;
  line-height: 1; letter-spacing: -.03em;
}
.aqi-card  .metric-val { color: var(--lime);   }
.temp-card .metric-val { color: var(--amber);  }
.hum-card  .metric-val { color: var(--cyan);   }
.co2-card  .metric-val { color: var(--orange); }
.metric-unit { font-family:'Space Mono',monospace; font-size:9px; color:var(--text-3); letter-spacing:.1em; margin-top:5px; }
.metric-bar  { height:1px; border-radius:1px; background:rgba(255,255,255,.05); margin-top:16px; overflow:hidden; }
.metric-bar-fill { height:100%; border-radius:1px; transition:width .9s cubic-bezier(.4,0,.2,1); }
.aqi-bar-fill  { background: linear-gradient(90deg,#4ade8088,var(--lime));   }
.temp-bar-fill { background: linear-gradient(90deg,#f59e0b88,var(--amber));  }
.hum-bar-fill  { background: linear-gradient(90deg,#06b6d488,var(--cyan));   }
.co2-bar-fill  { background: linear-gradient(90deg,#f97316aa,var(--orange)); }

#alert-box { display:flex; flex-direction:column; gap:6px; }
.alert-pill {
  display:flex; align-items:center; gap:8px;
  background:rgba(248,113,113,.06); border:1px solid rgba(248,113,113,.22);
  border-radius:8px; padding:9px 14px;
  font-family:'Space Mono',monospace; font-size:9px; color:var(--red); letter-spacing:.1em;
  animation: pulse 2.2s ease-in-out infinite;
}
@keyframes pulse { 0%,100%{opacity:1} 50%{opacity:.35} }

/* ── CENTRE CHARTS (3×2 grid) ── */
.centre { display:flex; flex-direction:column; gap:10px; }
.charts {
  display:grid; grid-template-columns:1fr 1fr;
  gap:10px; grid-template-rows:repeat(3,auto);
}
.chart-card { padding:14px 16px 10px; display:flex; flex-direction:column; }
.chart-header { display:flex; justify-content:space-between; align-items:flex-start; margin-bottom:6px; }
.chart-title  { font-family:'Space Mono',monospace; font-size:8px; letter-spacing:.16em; color:var(--text-3); text-transform:uppercase; }
.chart-live   { font-family:'Space Mono',monospace; font-size:8px; color:var(--text-3); letter-spacing:.06em; }
.chart-current{ font-family:'Syne',sans-serif; font-weight:700; font-size:19px; letter-spacing:-.02em; margin-top:2px; }
.chart-wrap   { position:relative; height:108px; }

/* ── RIGHT SIDEBAR ── */
.sidebar-right { display:flex; flex-direction:column; gap:10px; }
.telem-card {
  padding:18px; display:flex; flex-direction:column; min-height:130px;
}
.telem-title { font-family:'Space Mono',monospace; font-size:8px; letter-spacing:.16em; color:var(--text-3); margin-bottom:12px; text-transform:uppercase; }
.telem-val   { font-family:'Syne',sans-serif; font-weight:700; font-size:28px; color:var(--text-1); letter-spacing:-.02em; line-height:1; }
.telem-sub   { font-family:'Space Mono',monospace; font-size:9px; color:var(--text-2); margin-top:5px; }
.telem-graph { margin-top:auto; padding-top:10px; }
.spark       { display:flex; align-items:flex-end; gap:2px; height:26px; }
.spark-bar   { flex:1; border-radius:1px 1px 0 0; transition:height .4s ease; }
.sys-card    { padding:18px; display:flex; flex-direction:column; }
.sys-title   { font-family:'Space Mono',monospace; font-size:8px; letter-spacing:.16em; color:var(--text-3); margin-bottom:14px; text-transform:uppercase; }
.sys-row     { display:flex; justify-content:space-between; align-items:center; font-family:'Space Mono',monospace; font-size:9px; padding:8px 0; border-bottom:1px solid var(--border); }
.sys-row:last-child { border:none; padding-bottom:0; }
.sys-key { color:var(--text-2); }
.sys-val { color:var(--text-1); }
.sys-val.ok { color:var(--lime); }
</style>
</head>
<body>
<nav>
  <a href="/" class="logo"><span class="logo-dot"></span>SKYSENSE OS</a>
  <div class="nav-right">
    <a href="/" class="active">DASHBOARD</a>
    <a href="/nodes">NODES</a>
    <a href="/research">RESEARCH</a>
    <span class="nav-status"><span class="status-dot"></span>LIVE · MQTT</span>
  </div>
</nav>

<div class="page">
<div class="grid">

  <!-- LEFT: GAUGES -->
  <div class="sidebar-left">
    <div class="card metric-card aqi-card">
      <div class="metric-label">Air Quality Index</div>
      <div id="aqi" class="metric-val">—</div>
      <div class="metric-unit">AQI · PM2.5</div>
      <div class="metric-bar"><div id="aqi-bar" class="metric-bar-fill aqi-bar-fill" style="width:0%"></div></div>
    </div>
    <div class="card metric-card temp-card">
      <div class="metric-label">Temperature</div>
      <div class="metric-val"><span id="temp">—</span>°C</div>
      <div class="metric-unit">AMBIENT THERMAL</div>
      <div class="metric-bar"><div id="temp-bar" class="metric-bar-fill temp-bar-fill" style="width:0%"></div></div>
    </div>
    <div class="card metric-card hum-card">
      <div class="metric-label">Humidity</div>
      <div class="metric-val"><span id="hum">—</span>%</div>
      <div class="metric-unit">RELATIVE · RH</div>
      <div class="metric-bar"><div id="hum-bar" class="metric-bar-fill hum-bar-fill" style="width:0%"></div></div>
    </div>
    <div class="card metric-card co2-card">
      <div class="metric-label">CO₂ Level</div>
      <div class="metric-val"><span id="co2">—</span></div>
      <div class="metric-unit">PPM · CARBON DIOXIDE</div>
      <div class="metric-bar"><div id="co2-bar" class="metric-bar-fill co2-bar-fill" style="width:0%"></div></div>
    </div>
    <div id="alert-box"></div>
  </div>

  <!-- CENTRE: 6 CHARTS -->
  <div class="centre">
    <div class="charts">
      <div class="card chart-card">
        <div class="chart-header">
          <div><div class="chart-title">AIR QUALITY</div><div class="chart-current" style="color:var(--lime)"><span id="aqi-now">—</span></div></div>
          <div class="chart-live">20s ↻</div>
        </div>
        <div class="chart-wrap"><canvas id="aqiChart"></canvas></div>
      </div>
      <div class="card chart-card">
        <div class="chart-header">
          <div><div class="chart-title">TEMPERATURE</div><div class="chart-current" style="color:var(--amber)"><span id="temp-now">—</span>°C</div></div>
          <div class="chart-live">20s ↻</div>
        </div>
        <div class="chart-wrap"><canvas id="tempChart"></canvas></div>
      </div>
      <div class="card chart-card">
        <div class="chart-header">
          <div><div class="chart-title">HUMIDITY</div><div class="chart-current" style="color:var(--cyan)"><span id="hum-now">—</span>%</div></div>
          <div class="chart-live">20s ↻</div>
        </div>
        <div class="chart-wrap"><canvas id="humChart"></canvas></div>
      </div>
      <div class="card chart-card">
        <div class="chart-header">
          <div><div class="chart-title">THROUGHPUT</div><div class="chart-current" style="color:var(--cyan)"><span id="tp-now">—</span> Kbps</div></div>
          <div class="chart-live">20s ↻</div>
        </div>
        <div class="chart-wrap"><canvas id="tpChart"></canvas></div>
      </div>
      <div class="card chart-card">
        <div class="chart-header">
          <div><div class="chart-title">LATENCY</div><div class="chart-current" style="color:var(--purple)"><span id="lat-now">—</span> ms</div></div>
          <div class="chart-live">20s ↻</div>
        </div>
        <div class="chart-wrap"><canvas id="latChart"></canvas></div>
      </div>
      <div class="card chart-card">
        <div class="chart-header">
          <div><div class="chart-title">PACKET DELIVERY RATIO</div><div class="chart-current" style="color:var(--lime)"><span id="pdr-now">—</span>%</div></div>
          <div class="chart-live">20s ↻</div>
        </div>
        <div class="chart-wrap"><canvas id="pdrChart"></canvas></div>
      </div>
    </div>
  </div>

  <!-- RIGHT: PEAKS + SYSTEM STATUS -->
  <div class="sidebar-right">
    <div class="card telem-card">
      <div class="telem-title">AQI PEAK</div>
      <div class="telem-val" style="color:var(--lime)" id="aqi-peak">—</div>
      <div class="telem-sub">last 20 samples</div>
      <div class="telem-graph"><div class="spark" id="spark-aqi"></div></div>
    </div>
    <div class="card telem-card">
      <div class="telem-title">TEMP MAX</div>
      <div class="telem-val" style="color:var(--amber)" id="temp-max">—</div>
      <div class="telem-sub">last 20 samples</div>
      <div class="telem-graph"><div class="spark" id="spark-temp"></div></div>
    </div>
    <div class="card telem-card">
      <div class="telem-title">PDR MIN</div>
      <div class="telem-val" style="color:var(--purple)" id="pdr-min">—</div>
      <div class="telem-sub">last 20 samples</div>
      <div class="telem-graph"><div class="spark" id="spark-pdr"></div></div>
    </div>
    <div class="card sys-card">
      <div class="sys-title">SYSTEM STATUS</div>
      <div class="sys-row"><span class="sys-key">SENSORS</span><span class="sys-val ok">LIVE</span></div>
      <div class="sys-row"><span class="sys-key">MQTT</span><span class="sys-val ok">v3.1.1</span></div>
      <div class="sys-row"><span class="sys-key">NS-3</span><span class="sys-val ok">ENGINE</span></div>
      <div class="sys-row"><span class="sys-key">NODES</span><span class="sys-val ok">3 ACTIVE</span></div>
      <div class="sys-row"><span class="sys-key">CHARTS</span><span class="sys-val ok">6 LIVE</span></div>
    </div>
  </div>

</div>
</div>

<script>
// ── Chart factory ──────────────────────────────────────────────────────────
function makeChart(id, color, fill) {
  return new Chart(document.getElementById(id), {
    type: 'line',
    data: {
      labels: Array.from({length:20}, (_,i) => `${20-i}s`),
      datasets: [{
        data: Array(20).fill(NaN),
        borderColor: color, backgroundColor: fill,
        fill: true, tension: 0.4, borderWidth: 2,
        pointRadius: 0, pointHoverRadius: 4
      }]
    },
    options: {
      responsive: true, maintainAspectRatio: false, animation: false,
      plugins: {
        legend: { display: false },
        tooltip: {
          enabled: true,
          backgroundColor: 'rgba(5,8,16,0.95)',
          titleColor: 'white', bodyColor: '#f0f6ff',
          borderColor: '#22d3ee', borderWidth: 1,
          cornerRadius: 8, displayColors: false
        }
      },
      elements: { point: { radius: 0 } },
      scales: {
        x: { display: false },
        y: {
          grid: { color: 'rgba(255,255,255,0.04)' },
          border: { display: false },
          ticks: {
            color: 'rgba(255,255,255,0.25)',
            font: { family: "'Space Mono'", size: 8 },
            maxTicksLimit: 4,
            callback: v => isNaN(v) ? '' : v.toFixed(0)
          },
          suggestedMin: 0
        }
      }
    }
  });
}

const aqiChart  = makeChart('aqiChart',  '#a3e635', 'rgba(163,230,53,.08)');
const tempChart = makeChart('tempChart', '#fbbf24', 'rgba(251,191,36,.08)');
const humChart  = makeChart('humChart',  '#22d3ee', 'rgba(34,211,238,.08)');
const tpChart   = makeChart('tpChart',   '#22d3ee', 'rgba(34,211,238,.05)');
const latChart  = makeChart('latChart',  '#c084fc', 'rgba(192,132,252,.05)');
const pdrChart  = makeChart('pdrChart',  '#a3e635', 'rgba(163,230,53,.05)');

const charts = { aqi:aqiChart, temp:tempChart, hum:humChart, tp:tpChart, lat:latChart, pdr:pdrChart };

// ── Sparkline builder ──────────────────────────────────────────────────────
function buildSpark(id, data, color) {
  const el = document.getElementById(id);
  if (!el) return;
  const valid = data.filter(v => v !== null && !isNaN(v));
  const max = valid.length ? Math.max(...valid) : 1;
  el.innerHTML = data.map(v => {
    const h = (v !== null && !isNaN(v)) ? Math.max(3, (v/max)*26) : 3;
    return `<div class="spark-bar" style="height:${h}px;background:${color}55"></div>`;
  }).join('');
}

// ── Poll /api/data every second ────────────────────────────────────────────
async function updateData() {
  try {
    const res  = await fetch('/api/data');
    const data = await res.json();
    const { current: c, history: h, alerts } = data;

    // Gauges
    document.getElementById('aqi').innerText      = c.aqi;
    document.getElementById('temp').innerText     = c.temp;
    document.getElementById('hum').innerText      = c.hum;
    document.getElementById('co2').innerText      = c.co2;
    document.getElementById('aqi-now').innerText  = c.aqi;
    document.getElementById('temp-now').innerText = c.temp;
    document.getElementById('hum-now').innerText  = c.hum;
    document.getElementById('tp-now').innerText   = c.tp;
    document.getElementById('lat-now').innerText  = c.lat;
    document.getElementById('pdr-now').innerText  = c.pdr;

    // Progress bars
    document.getElementById('aqi-bar').style.width  = Math.min(parseFloat(c.aqi)  / 300 * 100, 100) + '%';
    document.getElementById('temp-bar').style.width = Math.min(parseFloat(c.temp) / 50  * 100, 100) + '%';
    document.getElementById('hum-bar').style.width  = Math.min(parseFloat(c.hum),  100) + '%';
    document.getElementById('co2-bar').style.width  = Math.min(parseFloat(c.co2)  / 2000 * 100, 100) + '%';

    // Update charts with full history (replace dataset)
    Object.keys(charts).forEach(m => {
      if (h[m]) {
        charts[m].data.datasets[0].data = h[m].map(v => (v === null || isNaN(v)) ? NaN : v);
        charts[m].update('none');
      }
    });

    // Peaks & sparklines
    const aqiArr  = (h.aqi  || []).filter(v => v !== null && !isNaN(v));
    const tempArr = (h.temp || []).filter(v => v !== null && !isNaN(v));
    const pdrArr  = (h.pdr  || []).filter(v => v !== null && !isNaN(v));
    document.getElementById('aqi-peak').innerText = aqiArr.length  ? Math.max(...aqiArr).toFixed(0)       : '—';
    document.getElementById('temp-max').innerText = tempArr.length ? Math.max(...tempArr).toFixed(1)+'°C' : '—';
    document.getElementById('pdr-min').innerText  = pdrArr.length  ? Math.min(...pdrArr).toFixed(1)+'%'   : '—';
    buildSpark('spark-aqi',  h.aqi  || [], '#a3e635');
    buildSpark('spark-temp', h.temp || [], '#fbbf24');
    buildSpark('spark-pdr',  h.pdr  || [], '#c084fc');

    // Alerts
    const ab = document.getElementById('alert-box');
    ab.innerHTML = alerts.length
      ? alerts.map(m => `<div class="alert-pill">
          <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5">
            <path d="M10.29 3.86L1.82 18a2 2 0 001.71 3h16.94a2 2 0 001.71-3L13.71 3.86a2 2 0 00-3.42 0z"/>
            <line x1="12" y1="9" x2="12" y2="13"/><line x1="12" y1="17" x2="12.01" y2="17"/>
          </svg>${m}</div>`).join('') : '';

  } catch(e) { console.error('Poll error:', e); }
}

updateData();
setInterval(updateData, 1000);
</script>
</body>
</html>
'''

# ─── RESEARCH PAGE ────────────────────────────────────────────────────────────
RESEARCH_HTML = '''<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>SkySense OS · Research</title>
<style>''' + CSS_BASE + '''
body { overflow-y: auto; }
.page { position:relative; z-index:1; padding:28px 36px 60px; }
.page-header { display:flex; align-items:flex-end; justify-content:space-between; margin-bottom:32px; padding-bottom:24px; border-bottom:1px solid var(--border); }
.page-title  { font-family:'Syne',sans-serif; font-weight:800; font-size:32px; letter-spacing:-.02em; color:var(--text-1); }
.page-title span { color:var(--cyan); }
.page-sub { font-family:'Space Mono',monospace; font-size:10px; color:var(--text-2); letter-spacing:.1em; margin-top:6px; }
.badge { font-family:'Space Mono',monospace; font-size:9px; letter-spacing:.12em; padding:6px 14px; border-radius:20px; border:1px solid rgba(34,211,238,.15); color:var(--cyan); background:rgba(34,211,238,.07); }

.hero-card { background:var(--panel); border:1px solid var(--border); border-radius:14px; padding:32px 36px; margin-bottom:20px; position:relative; overflow:hidden; }
.hero-card::after { content:''; position:absolute; right:-60px; top:-60px; width:240px; height:240px; border-radius:50%; background:radial-gradient(circle,rgba(34,211,238,.05),transparent 70%); }
.hero-label { font-family:'Space Mono',monospace; font-size:9px; letter-spacing:.2em; color:var(--cyan); text-transform:uppercase; margin-bottom:12px; }
.hero-text  { font-family:'DM Sans',sans-serif; font-size:13.5px; line-height:1.85; color:#64748b; max-width:700px; }
.hero-text strong { color:#94a3b8; font-weight:500; }

.metrics-row { display:grid; grid-template-columns:repeat(5,1fr); gap:14px; margin-bottom:20px; }
.kpi { background:var(--panel); border:1px solid var(--border); border-radius:12px; padding:22px 18px; transition:border-color .25s; }
.kpi:hover { border-color:rgba(255,255,255,.1); }
.kpi-label { font-family:'Space Mono',monospace; font-size:8px; letter-spacing:.16em; color:var(--text-2); margin-bottom:10px; text-transform:uppercase; }
.kpi-val   { font-family:'Syne',sans-serif; font-weight:800; font-size:22px; letter-spacing:-.02em; }
.kpi-desc  { font-family:'DM Sans',sans-serif; font-size:11px; color:var(--text-3); margin-top:4px; }

.res-grid { display:grid; grid-template-columns:1fr 1fr 1fr; gap:16px; margin-bottom:20px; }
.res-card { background:var(--panel); border:1px solid var(--border); border-radius:12px; padding:24px; transition:border-color .25s, transform .25s; }
.res-card:hover { border-color:rgba(255,255,255,.1); transform:translateY(-2px); }
.res-icon { width:32px; height:32px; border-radius:8px; display:flex; align-items:center; justify-content:center; margin-bottom:14px; font-size:16px; }
.res-card-title { font-family:'Syne',sans-serif; font-weight:700; font-size:13px; color:var(--text-1); margin-bottom:10px; }
.res-card-body  { font-family:'DM Sans',sans-serif; font-size:12px; line-height:1.8; color:#4e6080; }
.res-card-body strong { color:#64748b; }

.flow-card { background:var(--panel); border:1px solid var(--border); border-radius:12px; padding:28px 32px; margin-bottom:20px; }
.flow-title { font-family:'Space Mono',monospace; font-size:9px; letter-spacing:.16em; color:var(--text-2); margin-bottom:18px; text-transform:uppercase; }
.flow { display:flex; align-items:center; gap:0; flex-wrap:wrap; }
.flow-node {
  background:var(--panel2); border:1px solid var(--border2);
  border-radius:10px; padding:12px 18px; text-align:center; flex:1; min-width:120px;
}
.flow-node-title { font-family:'Syne',sans-serif; font-weight:700; font-size:11px; color:var(--text-1); }
.flow-node-sub   { font-family:'Space Mono',monospace; font-size:8px; color:var(--text-2); margin-top:4px; }
.flow-arrow { color:var(--cyan); font-size:20px; padding:0 12px; opacity:.5; }
</style>
</head>
<body>
<nav>
  <a href="/" class="logo"><span class="logo-dot"></span>SKYSENSE OS</a>
  <div class="nav-right">
    <a href="/">DASHBOARD</a>
    <a href="/nodes">NODES</a>
    <a href="/research" class="active">RESEARCH</a>
    <span class="nav-status"><span class="status-dot"></span>LIVE · MQTT</span>
  </div>
</nav>
<div class="page">
  <div class="page-header">
    <div>
      <div class="page-title">SkySense <span>OS</span></div>
      <div class="page-sub">IoT SIMULATION · AIR QUALITY · NETWORK RELIABILITY</div>
    </div>
    <div class="badge">v3.0 · 4 SENSORS · 6 CHARTS</div>
  </div>

  <div class="hero-card">
    <div class="hero-label">PROJECT OVERVIEW</div>
    <div class="hero-text">
      SkySense OS is a real-time IoT monitoring system that combines a
      <strong>multi-node sensor simulator</strong> (PM2.5, CO2, Temperature, Humidity)
      with an <strong>NS-3 network simulation engine</strong> to model and analyze
      wireless IoT network behavior. All components communicate over
      <strong>MQTT</strong> — a lightweight publish/subscribe protocol ideal for
      low-power, bandwidth-constrained environments. The web dashboard visualizes
      both environmental and network metrics with a 20-sample rolling history.
    </div>
  </div>

  <div class="flow-card">
    <div class="flow-title">SYSTEM DATA FLOW</div>
    <div class="flow">
      <div class="flow-node">
        <div class="flow-node-title">Sensor Simulator</div>
        <div class="flow-node-sub">3 nodes · PM2.5/CO2/T/RH</div>
      </div>
      <div class="flow-arrow">→</div>
      <div class="flow-node">
        <div class="flow-node-title">MQTT Broker</div>
        <div class="flow-node-sub">Mosquitto · localhost:1883</div>
      </div>
      <div class="flow-arrow">→</div>
      <div class="flow-node">
        <div class="flow-node-title">MQTT Receiver</div>
        <div class="flow-node-sub">Latency · Throughput · PDR</div>
      </div>
      <div class="flow-arrow">+</div>
      <div class="flow-node">
        <div class="flow-node-title">NS-3 Bridge</div>
        <div class="flow-node-sub">Network simulation metrics</div>
      </div>
      <div class="flow-arrow">→</div>
      <div class="flow-node">
        <div class="flow-node-title">Flask Dashboard</div>
        <div class="flow-node-sub">Live web UI · /api/data</div>
      </div>
    </div>
  </div>

  <div class="metrics-row">
    <div class="kpi"><div class="kpi-label">CHARTS</div><div class="kpi-val" style="color:var(--cyan)">6 LIVE</div><div class="kpi-desc">Real-time updates</div></div>
    <div class="kpi"><div class="kpi-label">HISTORY</div><div class="kpi-val" style="color:var(--lime)">20s</div><div class="kpi-desc">Rolling buffer</div></div>
    <div class="kpi"><div class="kpi-label">SENSORS</div><div class="kpi-val" style="color:var(--amber)">4 TYPES</div><div class="kpi-desc">PM2.5 · CO2 · T · RH</div></div>
    <div class="kpi"><div class="kpi-label">NODES</div><div class="kpi-val" style="color:var(--purple)">3</div><div class="kpi-desc">Simulated IoT nodes</div></div>
    <div class="kpi"><div class="kpi-label">SIM</div><div class="kpi-val" style="color:var(--orange)">NS-3</div><div class="kpi-desc">Network queuing model</div></div>
  </div>

  <div class="res-grid">
    <div class="res-card">
      <div class="res-icon" style="background:rgba(163,230,53,.1)">🌿</div>
      <div class="res-card-title">Sensor Simulator</div>
      <div class="res-card-body">
        Generates synthetic <strong>PM2.5, CO2, Temperature, and Humidity</strong>
        readings using a random-walk model across 3 independent IoT nodes.
        PM2.5 values are converted to AQI using EPA breakpoints.
        Each packet carries a millisecond-precision timestamp for latency measurement.
      </div>
    </div>
    <div class="res-card">
      <div class="res-icon" style="background:rgba(34,211,238,.1)">📡</div>
      <div class="res-card-title">MQTT Pipeline</div>
      <div class="res-card-body">
        <strong>mqtt_receiver.py</strong> subscribes to sensor topics, measures
        end-to-end latency and inter-arrival throughput, tracks packet delivery ratio,
        and re-publishes aggregated metrics to dashboard topics.
        Uses QoS 1 for sensor data, QoS 0 for metrics.
      </div>
    </div>
    <div class="res-card">
      <div class="res-icon" style="background:rgba(192,132,252,.1)">🔬</div>
      <div class="res-card-title">NS-3 Network Model</div>
      <div class="res-card-body">
        <strong>ns3_bridge.py</strong> runs the NS-3 UDP simulation binary and
        bridges its throughput, latency, and PDR output into MQTT.
        Falls back gracefully to a realistic synthetic model when the NS-3
        binary is not compiled, enabling dashboard development without NS-3.
      </div>
    </div>
  </div>
</div>
</body>
</html>
'''

# ─── NODES PAGE ───────────────────────────────────────────────────────────────
NODES_HTML = '''<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>SkySense OS · Nodes</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<style>
''' + CSS_BASE + '''
body { overflow-y: auto; }
.page { position: relative; z-index: 1; padding: 20px 24px 60px; }

/* ── PAGE HEADER ── */
.page-header {
  display: flex; align-items: flex-end; justify-content: space-between;
  margin-bottom: 24px; padding-bottom: 20px; border-bottom: 1px solid var(--border);
}
.page-title { font-family: 'Syne', sans-serif; font-weight: 800; font-size: 28px; letter-spacing: -.02em; color: var(--text-1); }
.page-title span { color: var(--cyan); }
.page-sub { font-family: 'Space Mono', monospace; font-size: 10px; color: var(--text-2); letter-spacing: .1em; margin-top: 6px; }
.badge { font-family: 'Space Mono', monospace; font-size: 9px; letter-spacing: .12em; padding: 6px 14px; border-radius: 20px; border: 1px solid rgba(34,211,238,.15); color: var(--cyan); background: rgba(34,211,238,.07); }

/* ── NO NODES STATE ── */
#no-nodes {
  text-align: center; padding: 80px 20px;
  font-family: 'Space Mono', monospace; font-size: 11px; color: var(--text-2); letter-spacing: .1em;
}

/* ── NODES GRID ── */
#nodes-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(520px, 1fr));
  gap: 18px;
}

/* ── SINGLE NODE CARD ── */
.node-card {
  background: var(--panel);
  border: 1px solid var(--border);
  border-radius: 14px;
  overflow: hidden;
  position: relative;
  transition: border-color .25s;
}
.node-card:hover { border-color: rgba(255,255,255,.1); }
.node-card::before {
  content: ''; position: absolute; inset: 0; pointer-events: none;
  background: radial-gradient(ellipse at 0% 0%, rgba(34,211,238,.04), transparent 55%);
}

/* ── NODE HEADER BAR ── */
.node-header {
  display: flex; align-items: center; justify-content: space-between;
  padding: 14px 20px 12px;
  border-bottom: 1px solid var(--border);
}
.node-id-wrap { display: flex; align-items: center; gap: 10px; }
.node-dot {
  width: 8px; height: 8px; border-radius: 50%;
  background: var(--lime); box-shadow: 0 0 6px var(--lime);
  animation: blink 1.5s infinite;
}
.node-title { font-family: 'Syne', sans-serif; font-weight: 800; font-size: 16px; color: var(--text-1); letter-spacing: -.01em; }
.node-topic { font-family: 'Space Mono', monospace; font-size: 9px; color: var(--text-2); margin-left: 4px; }
.node-last-seen { font-family: 'Space Mono', monospace; font-size: 9px; color: var(--text-3); letter-spacing: .08em; }

/* ── METRICS ROW ── */
.node-metrics {
  display: grid;
  grid-template-columns: repeat(5, 1fr);
  border-bottom: 1px solid var(--border);
}
.node-metric {
  padding: 14px 16px 12px;
  border-right: 1px solid var(--border);
}
.node-metric:last-child { border-right: none; }
.nm-label {
  font-family: 'Space Mono', monospace; font-size: 8px; letter-spacing: .14em;
  color: var(--text-2); text-transform: uppercase; margin-bottom: 6px;
  display: flex; align-items: center; gap: 6px;
}
.nm-label::before { content: ''; width: 2px; height: 9px; border-radius: 1px; }
.nm-aqi   .nm-label::before { background: var(--lime);   }
.nm-pm25  .nm-label::before { background: var(--amber);  }
.nm-temp  .nm-label::before { background: var(--orange); }
.nm-hum   .nm-label::before { background: var(--cyan);   }
.nm-co2   .nm-label::before { background: var(--purple); }
.nm-val {
  font-family: 'Syne', sans-serif; font-weight: 800; font-size: 22px; line-height: 1;
  letter-spacing: -.02em;
}
.nm-aqi   .nm-val { color: var(--lime);   }
.nm-pm25  .nm-val { color: var(--amber);  }
.nm-temp  .nm-val { color: var(--orange); }
.nm-hum   .nm-val { color: var(--cyan);   }
.nm-co2   .nm-val { color: var(--purple); }
.nm-unit { font-family: 'Space Mono', monospace; font-size: 8px; color: var(--text-3); margin-top: 4px; letter-spacing: .08em; }

/* ── CHARTS ROW ── */
.node-charts {
  display: grid;
  grid-template-columns: repeat(5, 1fr);
  gap: 0;
  padding: 12px 16px 14px;
}
.node-chart-wrap { position: relative; }
.nc-label {
  font-family: 'Space Mono', monospace; font-size: 7px; letter-spacing: .14em;
  color: var(--text-3); text-transform: uppercase; margin-bottom: 4px; text-align: center;
}
.nc-canvas { height: 56px; }

/* ── ALERT ROW ── */
.node-alerts {
  padding: 0 20px 14px;
  display: flex; gap: 6px; flex-wrap: wrap;
}
.node-alert-pill {
  display: flex; align-items: center; gap: 6px;
  background: rgba(248,113,113,.06); border: 1px solid rgba(248,113,113,.22);
  border-radius: 6px; padding: 6px 12px;
  font-family: 'Space Mono', monospace; font-size: 8px; color: var(--red);
  letter-spacing: .08em; animation: pulse 2.2s ease-in-out infinite;
}
@keyframes pulse { 0%,100%{opacity:1} 50%{opacity:.35} }

/* ── COMPARISON TABLE ── */
.compare-section { margin-top: 28px; }
.compare-title {
  font-family: 'Space Mono', monospace; font-size: 9px; letter-spacing: .16em;
  color: var(--text-2); text-transform: uppercase; margin-bottom: 14px;
}
.compare-table {
  width: 100%; border-collapse: collapse;
  background: var(--panel); border: 1px solid var(--border); border-radius: 12px; overflow: hidden;
}
.compare-table th {
  font-family: 'Space Mono', monospace; font-size: 8px; letter-spacing: .14em;
  color: var(--text-2); text-transform: uppercase;
  padding: 10px 16px; border-bottom: 1px solid var(--border);
  text-align: left; background: var(--panel2);
}
.compare-table td {
  font-family: 'Space Mono', monospace; font-size: 11px; color: var(--text-1);
  padding: 10px 16px; border-bottom: 1px solid var(--border);
}
.compare-table tr:last-child td { border-bottom: none; }
.compare-table tr:hover td { background: rgba(255,255,255,.015); }
.td-node { color: var(--cyan); font-weight: 700; }
.td-aqi  { color: var(--lime); }
.td-temp { color: var(--orange); }
.td-hum  { color: var(--cyan); }
.td-co2  { color: var(--purple); }
.td-pm25 { color: var(--amber); }
.td-ts   { color: var(--text-2); font-size: 10px; }
.status-ok   { color: var(--lime); }
.status-warn { color: var(--red);  animation: pulse 2.2s infinite; }
</style>
</head>
<body>
<nav>
  <a href="/" class="logo"><span class="logo-dot"></span>SKYSENSE OS</a>
  <div class="nav-right">
    <a href="/">DASHBOARD</a>
    <a href="/nodes" class="active">NODES</a>
    <a href="/research">RESEARCH</a>
    <span class="nav-status"><span class="status-dot"></span>LIVE · MQTT</span>
  </div>
</nav>

<div class="page">
  <div class="page-header">
    <div>
      <div class="page-title">Sensor <span>Nodes</span></div>
      <div class="page-sub">PER-NODE LIVE TELEMETRY · 20s ROLLING HISTORY</div>
    </div>
    <div class="badge" id="node-count-badge">0 NODES ACTIVE</div>
  </div>

  <div id="no-nodes">⬤ &nbsp;Waiting for node data — make sure sensor_simulator.py is running</div>
  <div id="nodes-grid"></div>

  <div class="compare-section">
    <div class="compare-title">All-Node Comparison</div>
    <table class="compare-table">
      <thead>
        <tr>
          <th>NODE</th>
          <th>AQI</th>
          <th>PM2.5 µg/m³</th>
          <th>TEMP °C</th>
          <th>HUMIDITY %</th>
          <th>CO₂ ppm</th>
          <th>LAST SEEN</th>
          <th>STATUS</th>
        </tr>
      </thead>
      <tbody id="compare-tbody">
        <tr><td colspan="8" style="color:var(--text-3);font-size:10px;text-align:center;padding:18px">No nodes yet</td></tr>
      </tbody>
    </table>
  </div>
</div>

<script>
// Track Chart.js instances per node per metric
const nodeCharts = {};   // { nodeId: { aqi: Chart, pm25: Chart, ... } }

const METRICS = [
  { key: 'aqi',      label: 'AQI',   color: 'var(--lime)',   fill: 'rgba(163,230,53,.1)'  },
  { key: 'pm25',     label: 'PM2.5', color: 'var(--amber)',  fill: 'rgba(251,191,36,.1)'  },
  { key: 'temp',     label: 'TEMP',  color: 'var(--orange)', fill: 'rgba(251,146,60,.1)'  },
  { key: 'humidity', label: 'HUM',   color: 'var(--cyan)',   fill: 'rgba(34,211,238,.08)' },
  { key: 'co2',      label: 'CO₂',   color: 'var(--purple)', fill: 'rgba(192,132,252,.08)'},
];

function makeNodeChart(canvasId, color, fill) {
  const canvas = document.getElementById(canvasId);
  if (!canvas) return null;
  return new Chart(canvas, {
    type: 'line',
    data: {
      labels: Array.from({length: 20}, (_, i) => `${20 - i}s`),
      datasets: [{
        data: Array(20).fill(NaN),
        borderColor: color, backgroundColor: fill,
        fill: true, tension: 0.4, borderWidth: 1.5,
        pointRadius: 0, pointHoverRadius: 3,
      }]
    },
    options: {
      responsive: true, maintainAspectRatio: false, animation: false,
      plugins: { legend: { display: false }, tooltip: { enabled: false } },
      scales: {
        x: { display: false },
        y: {
          display: false, suggestedMin: 0,
          grid: { display: false }, border: { display: false }
        }
      }
    }
  });
}

function createNodeCard(node) {
  const nid = node.current.node_id;
  const card = document.createElement('div');
  card.className = 'node-card';
  card.id = `node-card-${nid}`;

  const colorMap = { aqi: 'nm-aqi', pm25: 'nm-pm25', temp: 'nm-temp', humidity: 'nm-hum', co2: 'nm-co2' };

  const metricsHTML = METRICS.map(m => `
    <div class="node-metric ${colorMap[m.key]}">
      <div class="nm-label">${m.label}</div>
      <div class="nm-val" id="nm-${nid}-${m.key}">—</div>
      <div class="nm-unit">${m.key === 'aqi' ? 'AQI' : m.key === 'pm25' ? 'µg/m³' : m.key === 'temp' ? '°C' : m.key === 'humidity' ? '%RH' : 'ppm'}</div>
    </div>`).join('');

  const chartsHTML = METRICS.map(m => `
    <div class="node-chart-wrap">
      <div class="nc-label">${m.label}</div>
      <div class="nc-canvas"><canvas id="nc-${nid}-${m.key}"></canvas></div>
    </div>`).join('');

  card.innerHTML = `
    <div class="node-header">
      <div class="node-id-wrap">
        <div class="node-dot"></div>
        <span class="node-title">Node ${nid}</span>
        <span class="node-topic">skysense/sensors/${nid}</span>
      </div>
      <span class="node-last-seen" id="nm-${nid}-ts">—</span>
    </div>
    <div class="node-metrics">${metricsHTML}</div>
    <div class="node-charts">${chartsHTML}</div>
    <div class="node-alerts" id="nalerts-${nid}"></div>`;

  document.getElementById('nodes-grid').appendChild(card);

  // Init charts for this node
  nodeCharts[nid] = {};
  METRICS.forEach(m => {
    nodeCharts[nid][m.key] = makeNodeChart(`nc-${nid}-${m.key}`, m.color, m.fill);
  });
}

function updateNodeCard(node) {
  const nid = node.current.node_id;
  const c   = node.current;
  const h   = node.history;

  // Update metric values
  const vals = { aqi: c.aqi, pm25: c.pm25, temp: c.temp, humidity: c.humidity, co2: c.co2 };
  METRICS.forEach(m => {
    const el = document.getElementById(`nm-${nid}-${m.key}`);
    if (el) el.innerText = vals[m.key] || '—';
  });

  const tsEl = document.getElementById(`nm-${nid}-ts`);
  if (tsEl) tsEl.innerText = c.last_seen ? `LAST: ${c.last_seen}` : '—';

  // Update charts
  METRICS.forEach(m => {
    const chart = nodeCharts[nid] && nodeCharts[nid][m.key];
    if (chart && h[m.key]) {
      chart.data.datasets[0].data = h[m.key].map(v => (v === null || isNaN(v)) ? NaN : v);
      chart.update('none');
    }
  });

  // Alerts
  const alertBox = document.getElementById(`nalerts-${nid}`);
  if (alertBox) {
    alertBox.innerHTML = (node.alerts || []).map(a =>
      `<div class="node-alert-pill">${a}</div>`).join('');
  }
}

function updateCompareTable(nodes) {
  const tbody = document.getElementById('compare-tbody');
  if (!nodes || nodes.length === 0) {
    tbody.innerHTML = `<tr><td colspan="8" style="color:var(--text-3);font-size:10px;text-align:center;padding:18px">No nodes yet</td></tr>`;
    return;
  }
  tbody.innerHTML = nodes.map(node => {
    const c  = node.current;
    const ok = (node.alerts || []).length === 0;
    return `<tr>
      <td class="td-node">Node ${c.node_id}</td>
      <td class="td-aqi">${c.aqi}</td>
      <td class="td-pm25">${c.pm25}</td>
      <td class="td-temp">${c.temp}</td>
      <td class="td-hum">${c.humidity}</td>
      <td class="td-co2">${c.co2}</td>
      <td class="td-ts">${c.last_seen}</td>
      <td class="${ok ? 'status-ok' : 'status-warn'}">${ok ? 'OK' : (node.alerts || []).join(', ')}</td>
    </tr>`;
  }).join('');
}

async function updateNodes() {
  try {
    const res   = await fetch('/api/nodes');
    const data  = await res.json();
    const nodes = data.nodes || [];

    const noNodesEl = document.getElementById('no-nodes');
    const badge     = document.getElementById('node-count-badge');
    noNodesEl.style.display = nodes.length === 0 ? 'block' : 'none';
    badge.innerText = `${nodes.length} NODE${nodes.length !== 1 ? 'S' : ''} ACTIVE`;

    nodes.forEach(node => {
      const nid = node.current.node_id;
      if (!document.getElementById(`node-card-${nid}`)) {
        createNodeCard(node);
      }
      updateNodeCard(node);
    });

    updateCompareTable(nodes);
  } catch (e) { console.error('Nodes poll failed:', e); }
}

updateNodes();
setInterval(updateNodes, 1000);
</script>
</body>
</html>
'''

# ─── Routes ───────────────────────────────────────────────────────────────────
@app.route('/')
def index():
    return render_template_string(DASHBOARD_HTML)

@app.route('/nodes')
def nodes_page():
    return render_template_string(NODES_HTML)

@app.route('/research')
def research():
    return render_template_string(RESEARCH_HTML)

@app.route('/api/data')
def get_data():
    alerts = []
    try:
        if float(d["aqi"])  > LIMITS["aqi"]:  alerts.append("🚨 HAZARDOUS AQI LEVEL")
        if float(d["temp"]) > LIMITS["temp"]: alerts.append("🔥 HIGH TEMPERATURE ALERT")
        if float(d["co2"])  > LIMITS["co2"]:  alerts.append("💨 ELEVATED CO₂ LEVEL")
    except (ValueError, TypeError):
        pass

    def clean(lst):
        return [None if (v is None or (isinstance(v, float) and math.isnan(v))) else v for v in lst]

    return jsonify({
        "current": d,
        "history": {k: clean(v) for k, v in history.items()},
        "alerts":  alerts,
    })

@app.route('/api/nodes')
def get_nodes():
    """Returns per-node data for the Nodes page."""
    def clean(lst):
        return [None if (v is None or (isinstance(v, float) and math.isnan(v))) else v for v in lst]

    result = []
    for nid in sorted(nodes_data.keys()):
        node = nodes_data[nid]
        result.append({
            "current": node["current"],
            "history": {k: clean(v) for k, v in node["history"].items()},
            "alerts":  node["alerts"],
        })
    return jsonify({"nodes": result})

if __name__ == '__main__':
    print("🌐 SkySense Dashboard → http://localhost:5001")
    app.run(port=5001, debug=False)