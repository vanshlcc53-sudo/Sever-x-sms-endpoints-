"""
SMS Forwarder server: Render par deploy, data Supabase (Postgres) me.
"""

import html
import json
import os
import secrets
import time

from flask import Flask, request, jsonify, session, redirect, url_for, Response
from sqlalchemy import create_engine, text

app = Flask(__name__)
app.secret_key = "vansh_super_secret_key_2024"

# ================= DATABASE (Hardcoded) =================
DATABASE_URL = "postgresql://postgres.kickgoxoithdppjkmwgm:Vanshx6942x@aws-1-eu-central-1.pooler.supabase.com:5432/postgres"

if DATABASE_URL.startswith("postgres://"):
    DATABASE_URL = "postgresql://" + DATABASE_URL[len("postgres://"):]

engine = create_engine(DATABASE_URL, pool_pre_ping=True, pool_size=5, max_overflow=10)

# ================= CONFIG =================
OWNER_PASSWORD = "vanshx6942"


# ================= DB INIT =================
def init_db():
    with engine.begin() as c:
        c.execute(text("""
            CREATE TABLE IF NOT EXISTS devices (
                id SERIAL PRIMARY KEY,
                name TEXT,
                token TEXT UNIQUE,
                last_seen INTEGER DEFAULT 0
            )
        """))
        c.execute(text("""
            CREATE TABLE IF NOT EXISTS messages (
                id SERIAL PRIMARY KEY,
                device TEXT,
                sender TEXT,
                body TEXT,
                received_at INTEGER
            )
        """))
        c.execute(text("""
            CREATE TABLE IF NOT EXISTS config (
                key TEXT PRIMARY KEY,
                value TEXT
            )
        """))
        for i in range(1, 7):
            name = f"Device {i}"
            row = c.execute(text("SELECT id FROM devices WHERE name = :n"), {"n": name}).first()
            if not row:
                c.execute(text(
                    "INSERT INTO devices (name, token, last_seen) VALUES (:n, :t, 0)"
                ), {"n": name, "t": secrets.token_hex(16)})
        row = c.execute(text("SELECT value FROM config WHERE key = 'api_key'")).first()
        if not row:
            c.execute(text("INSERT INTO config (key, value) VALUES ('api_key', :v)"),
                      {"v": secrets.token_hex(16)})

init_db()


def cfg(key):
    with engine.connect() as c:
        row = c.execute(text("SELECT value FROM config WHERE key = :k"), {"k": key}).first()
        return row[0] if row else None


def set_cfg(key, value):
    with engine.begin() as c:
        c.execute(text(
            "INSERT INTO config (key, value) VALUES (:k, :v) "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"
        ), {"k": key, "v": value})


def device_by_token(token):
    if not token:
        return None
    with engine.connect() as c:
        row = c.execute(text(
            "SELECT id, name, last_seen FROM devices WHERE token = :t"
        ), {"t": token}).first()
        return {"id": row[0], "name": row[1], "last_seen": row[2]} if row else None


def touch_device(dev_id):
    with engine.begin() as c:
        c.execute(text("UPDATE devices SET last_seen = :ts WHERE id = :id"),
                  {"ts": int(time.time()), "id": dev_id})


def load_devices():
    with engine.connect() as c:
        rows = c.execute(text("SELECT id, name, token, last_seen FROM devices ORDER BY id")).fetchall()
        return [{"id": r[0], "name": r[1], "token": r[2], "last_seen": r[3]} for r in rows]


# ================= CORS =================
@app.after_request
def add_cors_headers(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type, X-Device-Token"
    return resp


# ================= PHONE -> SERVER =================
@app.route("/")
def home():
    return "SMS Forwarder server is running."


@app.route("/sms/heartbeat", methods=["POST"])
def heartbeat():
    dev = device_by_token(request.headers.get("X-Device-Token", ""))
    if dev is None:
        return jsonify({"error": "invalid device token"}), 403
    touch_device(dev["id"])
    return jsonify({"status": "ok", "device": dev["name"]})


@app.route("/sms/ingest", methods=["POST"])
def ingest_sms():
    dev = device_by_token(request.headers.get("X-Device-Token", ""))
    if dev is None:
        return jsonify({"error": "invalid device token"}), 403

    data = request.get_json(force=True, silent=True) or {}
    with engine.begin() as c:
        c.execute(text(
            "INSERT INTO messages (device, sender, body, received_at) VALUES (:d, :s, :b, :ts)"
        ), {"d": dev["name"], "s": data.get("sender", "unknown"),
            "b": data.get("body", ""), "ts": int(time.time())})
    touch_device(dev["id"])
    return jsonify({"status": "stored", "device": dev["name"]}), 201


# ================= BOT / DASHBOARD API =================
@app.route("/sms", methods=["GET"])
def get_sms():
    if request.args.get("key") != cfg("api_key"):
        return jsonify({"error": "invalid api key"}), 403
    device = request.args.get("device")
    since_id = request.args.get("since_id")

    with engine.connect() as c:
        if device and since_id:
            rows = c.execute(text(
                "SELECT id, device, sender, body, received_at FROM messages "
                "WHERE device = :d AND id > :sid ORDER BY id ASC"
            ), {"d": device, "sid": int(since_id)}).fetchall()
        elif device:
            rows = c.execute(text(
                "SELECT id, device, sender, body, received_at FROM messages "
                "WHERE device = :d ORDER BY id DESC LIMIT :lim"
            ), {"d": device, "lim": int(request.args.get("limit", 50))}).fetchall()
        elif since_id:
            rows = c.execute(text(
                "SELECT id, device, sender, body, received_at FROM messages "
                "WHERE id > :sid ORDER BY id ASC"
            ), {"sid": int(since_id)}).fetchall()
        else:
            rows = c.execute(text(
                "SELECT id, device, sender, body, received_at FROM messages "
                "ORDER BY id DESC LIMIT :lim"
            ), {"lim": int(request.args.get("limit", 50))}).fetchall()

    return jsonify([{
        "id": r[0], "device": r[1], "sender": r[2], "body": r[3], "received_at": r[4]
    } for r in rows])


@app.route("/sms/live", methods=["GET"])
def live_sms():
    if request.args.get("key") != cfg("api_key"):
        return jsonify({"error": "invalid api key"}), 403
    device = request.args.get("device") or None

    def stream():
        with engine.connect() as c:
            row = c.execute(text("SELECT MAX(id) FROM messages")).first()
            last_id = row[0] if row and row[0] else 0
        yield "event: connected\ndata: ok\n\n"

        while True:
            with engine.connect() as c:
                if device:
                    rows = c.execute(text(
                        "SELECT id, device, sender, body, received_at FROM messages "
                        "WHERE device = :d AND id > :sid ORDER BY id ASC"
                    ), {"d": device, "sid": last_id}).fetchall()
                else:
                    rows = c.execute(text(
                        "SELECT id, device, sender, body, received_at FROM messages "
                        "WHERE id > :sid ORDER BY id ASC"
                    ), {"sid": last_id}).fetchall()
            for r in rows:
                last_id = r[0]
                yield f"data: {json.dumps({'id': r[0], 'device': r[1], 'sender': r[2], 'body': r[3], 'received_at': r[4]})}\n\n"
            yield ": ping\n\n"
            time.sleep(1)

    return Response(stream(), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# ================= NEW: ALL DEVICES =================
@app.route("/api/all/sms", methods=["GET"])
def api_all_sms():
    if request.args.get("key") != cfg("api_key"):
        return jsonify({"error": "invalid api key"}), 403
    limit = int(request.args.get("limit", 200))
    since_id = request.args.get("since_id")
    device = request.args.get("device")

    with engine.connect() as c:
        if since_id:
            rows = c.execute(text(
                "SELECT id, device, sender, body, received_at FROM messages "
                "WHERE id > :sid ORDER BY id ASC LIMIT :lim"
            ), {"sid": int(since_id), "lim": limit}).fetchall()
        elif device:
            rows = c.execute(text(
                "SELECT id, device, sender, body, received_at FROM messages "
                "WHERE device = :d ORDER BY id DESC LIMIT :lim"
            ), {"d": device, "lim": limit}).fetchall()
        else:
            rows = c.execute(text(
                "SELECT id, device, sender, body, received_at FROM messages "
                "ORDER BY id DESC LIMIT :lim"
            ), {"lim": limit}).fetchall()

    return jsonify([{
        "id": r[0], "device": r[1], "sender": r[2], "body": r[3], "received_at": r[4]
    } for r in rows])


@app.route("/api/all/live", methods=["GET"])
def api_all_live():
    if request.args.get("key") != cfg("api_key"):
        return jsonify({"error": "invalid api key"}), 403
    device = request.args.get("device") or None

    def stream():
        with engine.connect() as c:
            row = c.execute(text("SELECT MAX(id) FROM messages")).first()
            last_id = row[0] if row and row[0] else 0
        yield "event: connected\ndata: ok\n\n"

        while True:
            with engine.connect() as c:
                if device:
                    rows = c.execute(text(
                        "SELECT id, device, sender, body, received_at FROM messages "
                        "WHERE device = :d AND id > :sid ORDER BY id ASC"
                    ), {"d": device, "sid": last_id}).fetchall()
                else:
                    rows = c.execute(text(
                        "SELECT id, device, sender, body, received_at FROM messages "
                        "WHERE id > :sid ORDER BY id ASC"
                    ), {"sid": last_id}).fetchall()
            for r in rows:
                last_id = r[0]
                yield f"data: {json.dumps({'id': r[0], 'device': r[1], 'sender': r[2], 'body': r[3], 'received_at': r[4]})}\n\n"
            yield ": ping\n\n"
            time.sleep(1)

    return Response(stream(), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# ================= OWNER PANEL =================
CSS = """
*{box-sizing:border-box;font-family:'Share Tech Mono',monospace}
body{background:#000;color:#00ff00;margin:0;padding:32px 16px}
.wrap{max-width:900px;margin:0 auto}
h1{font-size:26px;margin:0 0 4px;color:#00ff00;text-shadow:0 0 12px #00ff00;letter-spacing:2px}
.sub{color:#008800;font-size:13px;margin-bottom:22px;letter-spacing:1px}
.section{font-weight:600;margin:26px 0 10px;font-size:15px;color:#00ff00;text-transform:uppercase;letter-spacing:2px}
.card{border:1px solid #004d00;background:rgba(0,20,0,0.6);border-radius:10px;padding:16px;margin-bottom:14px}
.name{font-weight:600;font-size:16px;color:#00ff00;letter-spacing:1px}
.label{color:#008800;font-size:12px;margin-top:6px;text-transform:uppercase}
code{display:block;background:#000;color:#39ff7a;padding:10px 12px;border-radius:6px;font-size:12px;word-break:break-all;margin:8px 0;border:1px solid #004d00}
button{background:transparent;color:#00ff00;border:1px solid #00ff00;border-radius:6px;padding:8px 14px;cursor:pointer;font-size:12px;font-family:inherit;text-transform:uppercase;letter-spacing:1px}
button:hover{background:#00ff00;color:#000}
select{padding:8px 10px;border:1px solid #00ff00;border-radius:6px;font-size:13px;background:#000;color:#00ff00;font-family:inherit}
.row{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin-bottom:12px}
.api-card{border:1px solid #004d00;background:rgba(0,20,0,0.6);border-radius:10px;padding:16px;margin-bottom:12px}
.api-card .endpoint{color:#fff;font-weight:bold;font-size:13px;margin-bottom:6px}
.api-card pre{background:#000;color:#39ff7a;padding:10px;border-radius:6px;font-size:11px;overflow-x:auto;border:1px solid #004d00;margin:6px 0 0}
#otp-modal{display:none;position:fixed;inset:0;background:rgba(0,0,0,0.9);z-index:1000;padding:20px}
#otp-modal.active{display:flex;align-items:center;justify-content:center}
.otp-box{width:100%;max-width:700px;background:#000;border:1px solid #00ff00;border-radius:12px;padding:20px}
.otp-header{display:flex;justify-content:space-between;align-items:center;margin-bottom:15px;border-bottom:1px solid #003300;padding-bottom:10px}
.otp-terminal{background:#000;height:300px;overflow-y:auto;border:1px solid #003300;padding:10px;font-size:13px}
.ping-line{color:#008800;font-size:11px;margin-bottom:4px}
.ping-line.err{color:#ff3333}
.otp-item{background:rgba(0,30,0,0.8);border-left:3px solid #00ff00;padding:10px;margin-bottom:10px}
.otp-item .meta{color:#888;font-size:11px}
.otp-item .body{color:#00ff00;font-size:14px;margin-top:4px;white-space:pre-wrap}
.close-btn{border-color:#ff3333;color:#ff3333}
"""

OWNER_PAGE = """<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>OWNER PANEL</title><style>__CSS__</style></head><body><div class="wrap">
<h1>OWNER PANEL</h1>
<div class="sub" id="summary">__SUMMARY__</div>

<div class="section">Quick Actions</div>
<div class="card">
  <button onclick="openOtpModal()">GET OTPs (Live)</button>
</div>

<div class="section">Devices</div>
__CARDS__

<div class="section">API Key</div>
<div class="card">
  <div class="label">Bot aur dashboard ke liye</div>
  <code>__API_KEY__</code>
  <form method="post" action="/owner/regenerate/api_key">
    <button type="submit">Generate New API Key</button>
  </form>
</div>

<div class="section">API Endpoints</div>
__ENDPOINTS__

<form method="post" action="/owner/logout">
  <button type="submit">Logout</button>
</form>
</div>

<div id="otp-modal">
  <div class="otp-box">
    <div class="otp-header">
      <h2 style="margin:0;color:#00ff00;font-size:16px;">LIVE OTP STREAM</h2>
      <button class="close-btn" onclick="closeOtpModal()">CLOSE</button>
    </div>
    <div class="row">
      <select id="otp-device-select">
        <option value="">-- Select Device --</option>
        <option value="__ALL__">📡 ALL DEVICES (Live)</option>
        __DEVICE_OPTIONS__
      </select>
      <button onclick="startStream()">START STREAM</button>
    </div>
    <div class="otp-terminal" id="otp-terminal">
      <div class="ping-line">Device select karke START STREAM dabao...</div>
    </div>
  </div>
</div>

<script>
const API_KEY = "__API_KEY__";
let es = null;

function openOtpModal() {
  document.getElementById('otp-modal').classList.add('active');
}
function closeOtpModal() {
  document.getElementById('otp-modal').classList.remove('active');
  if (es) { es.close(); es = null; }
}
function addLine(terminal, cls, text) {
  const d = document.createElement('div');
  d.className = cls;
  d.textContent = text;
  terminal.appendChild(d);
  terminal.scrollTop = terminal.scrollHeight;
}
function startStream() {
  const device = document.getElementById('otp-device-select').value;
  if (!device) { alert('Pehle device select karo'); return; }
  const terminal = document.getElementById('otp-terminal');
  terminal.innerHTML = '';
  addLine(terminal, 'ping-line', 'Connecting...');
  if (es) es.close();

  let url;
  if (device === '__ALL__') {
    url = '/sms/live?key=' + encodeURIComponent(API_KEY);
    addLine(terminal, 'ping-line', '● CONNECTED to ALL DEVICES. OTP ka wait...');
  } else {
    url = '/sms/live?key=' + encodeURIComponent(API_KEY) + '&device=' + encodeURIComponent(device);
    addLine(terminal, 'ping-line', '● CONNECTED to ' + device + '. OTP ka wait...');
  }

  es = new EventSource(url);

  es.onmessage = (e) => {
    const d = JSON.parse(e.data);
    const box = document.createElement('div');
    box.className = 'otp-item';
    const meta = document.createElement('div');
    meta.className = 'meta';
    meta.textContent = d.device + ' | ' + d.sender + ' | ' + new Date(d.received_at * 1000).toLocaleTimeString();
    const body = document.createElement('div');
    body.className = 'body';
    body.textContent = d.body;
    box.append(meta, body);
    terminal.appendChild(box);
    terminal.scrollTop = terminal.scrollHeight;
  };
  es.onerror = () => addLine(terminal, 'ping-line err', 'Connection lost. Reconnect ho raha hai...');
}
</script>
</body></html>"""

LOGIN_PAGE = """<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>OWNER LOGIN</title><style>__CSS__</style></head><body><div class="wrap" style="max-width:340px;margin-top:80px">
<h1>OWNER LOGIN</h1>
<form method="post" action="/owner/login">
<input type="password" name="password" placeholder="Owner password"
 style="width:100%;padding:10px;border:1px solid #00ff00;border-radius:6px;box-sizing:border-box;background:#000;color:#00ff00;font-family:inherit">
<button type="submit" style="margin-top:10px;width:100%">LOGIN</button>
</form></div></body></html>"""


def owner_logged_in():
    return session.get("owner_ok") is True


@app.route("/owner", methods=["GET"])
def owner_page():
    if not owner_logged_in():
        return LOGIN_PAGE.replace("__CSS__", CSS)

    devices = load_devices()
    api_key = cfg("api_key")
    base_url = request.host_url.rstrip("/")

    cards = ""
    options = ""
    for d in devices:
        name = html.escape(d["name"])
        dev_id = d["id"]
        token = d["token"]
        dev_enc = name.replace(" ", "%20")
        past_url = f"{base_url}/sms?key={api_key}&device={dev_enc}"
        live_url = f"{base_url}/sms/live?key={api_key}&device={dev_enc}"

        cards += (
            '<div class="card">'
            f'<div class="name">{name}</div>'
            f'<div class="label">Device Token</div>'
            f'<code>{token}</code>'
            f'<form method="post" action="/owner/device/{dev_id}/regen">'
            '<button type="submit">Generate New Token</button></form>'
            '<div class="label" style="margin-top:12px">Past SMS Endpoint (Termux/Browser)</div>'
            f'<code>{past_url}</code>'
            '<div class="label" style="margin-top:8px">Live SMS Endpoint (Termux)</div>'
            f'<code>{live_url}</code>'
            '</div>'
        )
        options += f'<option value="{name}">{name}</option>'

    endpoints = [
        ("GET /api/all/sms?key=API_KEY", {"description": "All devices past SMS"}),
        ("GET /api/all/live?key=API_KEY", {"description": "All devices live SSE stream"}),
        ("POST /sms/heartbeat", {"headers": {"X-Device-Token": "DEVICE_TOKEN"}}),
        ("POST /sms/ingest", {"headers": {"X-Device-Token": "DEVICE_TOKEN"},
                              "body": {"sender": "+91...", "body": "SMS text"}}),
    ]
    endpoints_html = "".join(
        f'<div class="api-card"><div class="endpoint">{html.escape(ep)}</div>'
        f'<pre>{html.escape(json.dumps(ex, indent=2))}</pre></div>'
        for ep, ex in endpoints
    )

    return (OWNER_PAGE
            .replace("__CSS__", CSS)
            .replace("__SUMMARY__", f"{len(devices)} DEVICES")
            .replace("__CARDS__", cards)
            .replace("__API_KEY__", api_key)
            .replace("__DEVICE_OPTIONS__", options)
            .replace("__ENDPOINTS__", endpoints_html))


@app.route("/owner/login", methods=["POST"])
def owner_login():
    if request.form.get("password") == OWNER_PASSWORD:
        session["owner_ok"] = True
    return redirect(url_for("owner_page"))


@app.route("/owner/logout", methods=["POST"])
def owner_logout():
    session.clear()
    return redirect(url_for("owner_page"))


@app.route("/owner/regenerate/api_key", methods=["POST"])
def regen_api_key():
    if owner_logged_in():
        set_cfg("api_key", secrets.token_hex(16))
    return redirect(url_for("owner_page"))


@app.route("/owner/device/<int:dev_id>/regen", methods=["POST"])
def regen_device(dev_id):
    if owner_logged_in():
        with engine.begin() as c:
            c.execute(text("UPDATE devices SET token = :t, last_seen = 0 WHERE id = :id"),
                      {"t": secrets.token_hex(16), "id": dev_id})
    return redirect(url_for("owner_page"))


# ================= STARTUP =================
if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)))
