import threading
import json
import re
import queue
import time
import urllib.request
import urllib.error

import paho.mqtt.client as mqtt
import psycopg2
import psycopg2.extras
from flask import Flask, render_template, Response, jsonify

# ── MQTT config ──────────────────────────────────────────────────────────────
MQTT_SERVER = ""
MQTT_PORT   = 8883
MQTT_USER   = ""
MQTT_PASS   = ""
MQTT_TOPIC  = ""

# ── PostgreSQL config ─────────────────────────────────────────────────────────
PG_CONFIG = {
    "host":     "",
    "port":     ,
    "dbname":   "",
    "user":     "",
    "password": "",
}

# ── App setup ─────────────────────────────────────────────────────────────────
app = Flask(__name__)

# One SSE queue per connected browser tab
_sse_clients = []


def get_conn():
    return psycopg2.connect(**PG_CONFIG)


def init_db():
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS soil_data (
                id        SERIAL PRIMARY KEY,
                humidity  INTEGER NOT NULL,
                timestamp VARCHAR(30) NOT NULL
            );
        """)
        conn.commit()
    print("[DB] Table soil_data prête ✓")


# ── Parsing ───────────────────────────────────────────────────────────────────
_PATTERN = re.compile(r"Humidite du sol:\s*(\d+)%\s*\|\s*Date:\s*(.+)")

def parse_payload(raw: str):
    m = _PATTERN.match(raw.strip())
    if m:
        return {"humidity": int(m.group(1)), "timestamp": m.group(2).strip()}
    return None


# ── MQTT callbacks ────────────────────────────────────────────────────────────
def on_connect(client, _userdata, _flags, rc, _properties=None):
    if str(rc) in ("0", "Success"):
        print("[MQTT] Connected ✓", flush=True)
        client.subscribe(MQTT_TOPIC)
    else:
        print(f"[MQTT] Connection refused — code {rc}", flush=True)


def on_disconnect(_client, _userdata, _flags, rc, _properties=None):
    print(f"[MQTT] Disconnected — code {rc}", flush=True)


def on_log(_client, _userdata, level, buf):
    print(f"[MQTT-log] {buf}", flush=True)


def on_message(_client, _userdata, msg):
    raw = msg.payload.decode("utf-8", errors="replace")
    print(f"[MQTT] {raw}")

    data = parse_payload(raw)
    if not data:
        print("[MQTT] Unparseable message — skipped")
        return

    # Persist to PostgreSQL
    try:
        with get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO soil_data (humidity, timestamp) VALUES (%s, %s)",
                (data["humidity"], data["timestamp"]),
            )
            conn.commit()
    except Exception as e:
        print(f"[DB] Insert error: {e}")
        return

    # Push to every waiting SSE client
    payload_str = json.dumps(data)
    dead = []
    for q in _sse_clients:
        try:
            q.put_nowait(payload_str)
        except queue.Full:
            dead.append(q)
    for q in dead:
        _sse_clients.remove(q)


def _mqtt_thread():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.username_pw_set(MQTT_USER, MQTT_PASS)
    client.tls_set()
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_SERVER, MQTT_PORT, keepalive=60)
    client.loop_forever()


# ── Météo Casablanca (Open-Meteo) ─────────────────────────────────────────────
_WEATHER_URL = (
    "https://api.open-meteo.com/v1/forecast"
    "?latitude=33.5731&longitude=-7.5898"
    "&current=temperature_2m,apparent_temperature,relative_humidity_2m,"
    "weather_code,wind_speed_10m,precipitation"
    "&timezone=Africa%2FCasablanca"
)

_WMO_CODES = {
    0: ("Ciel dégagé", "☀️"), 1: ("Principalement dégagé", "🌤️"),
    2: ("Partiellement nuageux", "⛅"), 3: ("Couvert", "☁️"),
    45: ("Brouillard", "🌫️"), 48: ("Brouillard givrant", "🌫️"),
    51: ("Bruine légère", "🌦️"), 53: ("Bruine modérée", "🌦️"), 55: ("Bruine dense", "🌦️"),
    61: ("Pluie légère", "🌧️"), 63: ("Pluie modérée", "🌧️"), 65: ("Pluie forte", "🌧️"),
    71: ("Neige légère", "❄️"), 73: ("Neige modérée", "❄️"), 75: ("Neige forte", "❄️"),
    77: ("Grains de neige", "❄️"),
    80: ("Averses légères", "🌧️"), 81: ("Averses modérées", "🌧️"), 82: ("Averses violentes", "⛈️"),
    85: ("Averses de neige", "❄️"), 86: ("Averses de neige forte", "❄️"),
    95: ("Orage", "⛈️"), 96: ("Orage avec grêle", "⛈️"), 99: ("Orage avec grêle forte", "⛈️"),
}

_weather_cache = {"data": None, "fetched_at": 0}
_WEATHER_TTL   = 300   # 5 minutes

def fetch_weather():
    now = time.time()
    if _weather_cache["data"] and now - _weather_cache["fetched_at"] < _WEATHER_TTL:
        return _weather_cache["data"]
    try:
        with urllib.request.urlopen(_WEATHER_URL, timeout=8) as resp:
            raw = json.loads(resp.read())
        c    = raw["current"]
        code = c.get("weather_code", 0)
        desc, icon = _WMO_CODES.get(code, ("Inconnu", "❓"))
        data = {
            "temperature":    c.get("temperature_2m"),
            "feels_like":     c.get("apparent_temperature"),
            "humidity":       c.get("relative_humidity_2m"),
            "wind_speed":     c.get("wind_speed_10m"),
            "precipitation":  c.get("precipitation"),
            "weather_code":   code,
            "description":    desc,
            "icon":           icon,
            "updated_at":     c.get("time", ""),
        }
        _weather_cache["data"]       = data
        _weather_cache["fetched_at"] = now
        return data
    except Exception as e:
        print(f"[Weather] Fetch error: {e}", flush=True)
        return _weather_cache["data"] or {}


# ── Flask routes ──────────────────────────────────────────────────────────────
@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/weather")
def api_weather():
    return jsonify(fetch_weather())


@app.route("/api/latest")
def api_latest():
    with get_conn() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT humidity, timestamp FROM soil_data ORDER BY id DESC LIMIT 1")
        row = cur.fetchone()
    return jsonify(dict(row) if row else {})


@app.route("/api/history")
def api_history():
    with get_conn() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT humidity, timestamp
            FROM soil_data
            ORDER BY id DESC
            LIMIT 50
        """)
        rows = cur.fetchall()
    rows.reverse()   # chronological order for the chart
    return jsonify([dict(r) for r in rows])


@app.route("/api/stream")
def api_stream():
    """Server-Sent Events — each connected tab gets its own queue."""
    def event_gen():
        q = queue.Queue(maxsize=64)
        _sse_clients.append(q)
        try:
            while True:
                try:
                    data = q.get(timeout=25)
                    yield f"data: {data}\n\n"
                except queue.Empty:
                    yield ": keep-alive\n\n"   # prevent proxy timeouts
        finally:
            _sse_clients.remove(q)

    return Response(
        event_gen(),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# ── Entry point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    init_db()
    t = threading.Thread(target=_mqtt_thread, daemon=True)
    t.start()
    print("[Flask] Dashboard → http://localhost:5001")
    app.run(host="0.0.0.0", port=5001, threaded=True, debug=False)
