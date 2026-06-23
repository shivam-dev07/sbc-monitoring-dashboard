#!/usr/bin/env python3
"""Pi Zero Sensor Dashboard Server v3 — Robust with caching, timeouts, stale fallback. Threaded for concurrent stream + API."""
import os, sys, json, time, threading, socket
from http.server import HTTPServer, SimpleHTTPRequestHandler
from socketserver import ThreadingMixIn
from datetime import datetime
from urllib.request import Request, urlopen
from urllib.error import URLError

# ─── Load .env if present (no dependency on python-dotenv) ──────────────────
_env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
if os.path.isfile(_env_path):
    with open(_env_path) as _f:
        for _line in _f:
            _line = _line.strip()
            if _line and not _line.startswith("#") and "=" in _line:
                _k, _v = _line.split("=", 1)
                os.environ.setdefault(_k.strip(), _v.strip())

# ─── Configuration ───────────────────────────────────────────────────────────
# All sensitive/network-specific config via env vars.
# Copy .env.example to .env and fill in your network details.
PORT = int(os.getenv("DASHBOARD_PORT", sys.argv[1] if len(sys.argv) > 1 else "9090"))
EDGEX_CORE = os.getenv("EDGEX_CORE", "http://localhost:59880")
EDGEX_META = os.getenv("EDGEX_META", "http://localhost:59881")
CAM1_HOST = os.getenv("CAM1_HOST", "cam1.local")
CAM1_PORT = int(os.getenv("CAM1_PORT", "80"))
CAM2_HOST = os.getenv("CAM2_HOST", "cam2.local")
CAM2_PORT = int(os.getenv("CAM2_PORT", "80"))
DEVICES = [d.strip() for d in os.getenv("DEVICES", "pi5,radxa,pizero1,pizero2").split(",")]
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
CACHE = {"data": None, "ts": 0}
CACHE_TTL = 10  # seconds

def load_html():
    p = os.path.join(SCRIPT_DIR, "dashboard.html")
    with open(p) as f:
        return f.read()

def fetch(url, timeout=4):
    try:
        r = urlopen(Request(url), timeout=timeout)
        return json.loads(r.read())
    except Exception:
        return None

def fetch_device_readings(dev):
    """Fetch latest readings for ONE device. Returns (latest, history) or (None, None)."""
    try:
        now_ns = time.time_ns()
        start = now_ns - 7200 * 1_000_000_000  # last 2 hours
        
        # Latest: simple API returns most recent readings
        url = f"{EDGEX_CORE}/api/v3/reading/device/name/{dev}?limit=50"
        data = fetch(url, timeout=5)
        if not data or "readings" not in data or not data["readings"]:
            return None, None
        
        meta = fetch(f"{EDGEX_META}/api/v3/device/name/{dev}", timeout=3)
        
        readings = data["readings"]
        latest, history = {}, {}
        for rd in readings:
            res = rd["resourceName"]
            origin = rd.get("origin", 0)
            try:
                val = float(rd.get("value", 0))
            except (ValueError, TypeError):
                continue
            if res not in latest or origin > latest[res].get("origin", 0):
                latest[res] = {"value": val, "time": origin // 1_000_000_000}
            history.setdefault(res, []).append({"t": origin // 1_000_000_000, "v": val})
        
        # Also fetch older history for chart context
        try:
            hist_url = f"{EDGEX_CORE}/api/v3/reading/device/name/{dev}/start/{start}/end/{now_ns}?limit=200"
            hist_data = fetch(hist_url, timeout=3)
            if hist_data and "readings" in hist_data:
                for rd in hist_data["readings"]:
                    res = rd["resourceName"]
                    t = rd.get("origin", 0) // 1_000_000_000
                    try:
                        v = float(rd.get("value", 0))
                    except (ValueError, TypeError):
                        continue
                    history.setdefault(res, []).append({"t": t, "v": v})
        except:
            pass  # History is best-effort
        
        for res in history:
            history[res].sort(key=lambda x: x["t"])
            history[res] = list({x["t"]: x for x in history[res]}.values())  # dedupe
            # Keep 60 most spread-out points for charts (don't overflow)
            if len(history[res]) > 60:
                step = len(history[res]) / 60
                history[res] = [history[res][int(i*step)] for i in range(60)]
        
        return latest, history
    except Exception as e:
        return None, None

def build_readings():
    """Fetch all devices in parallel threads, with per-device timeout & fallback."""
    result = {"devices": {}, "timestamp": datetime.now().isoformat(), "totalReadings": 0}
    
    # Total count (best-effort)
    try:
        r = urlopen(f"{EDGEX_CORE}/api/v3/reading/count", timeout=3)
        result["totalReadings"] = json.loads(r.read()).get("count", 0)
    except:
        pass
    
    # Per-device fallback: if a device fails, return stale data from cache
    stale = CACHE.get("data", {})
    
    def fetch_one(dev, out):
        latest, history = fetch_device_readings(dev)
        if latest is not None:
            # Staleness check: 30s threshold
            now = time.time()
            most_recent = max((r.get("time", 0) for r in latest.values()), default=0)
            status = "DOWN" if (most_recent and now - most_recent > 30) else "UP"
            out[dev] = {"status": status, "latest": latest, "history": history or {}}
        else:
            # Fallback to stale/cached data
            cached = stale.get("devices", {}).get(dev, {})
            out[dev] = {
                "status": cached.get("status", "DOWN"),
                "latest": cached.get("latest", {}),
                "history": cached.get("history", {})
            }
            if not cached.get("latest"):
                out[dev]["latest"] = {"error": 1, "value": "offline"}
    
    threads, outputs = [], {}
    for dev in DEVICES:
        outputs[dev] = {}
        t = threading.Thread(target=fetch_one, args=(dev, outputs))
        t.start()
        threads.append(t)
    
    for t in threads:
        t.join(timeout=8)
    
    for dev in DEVICES:
        result["devices"][dev] = outputs.get(dev, {})
        if not result["devices"][dev].get("latest"):
            result["devices"][dev] = {"status": "DOWN", "latest": {}, "history": {}}
    
    CACHE["data"] = result
    CACHE["ts"] = time.time()
    return result


def fetch_cam_status(host, port):
    """Fetch ESP32-CAM status from its web server. Returns dict or None."""
    try:
        req = Request(f"http://{host}:{port}/status", headers={"User-Agent": "Mozilla/4.0"})
        resp = urlopen(req, timeout=3)
        data = json.loads(resp.read())
        data["status"] = "UP"
        data["ip"] = host
        return data
    except Exception as e:
        return {"status": "DOWN", "error": str(e), "ip": host}


class Handler(SimpleHTTPRequestHandler):
    def do_GET(self):
        try:
            path = self.path
            if path in ("/", "/index.html"):
                self._serve_html()
            elif path.startswith("/api/history?"):
                self._serve_history()
            elif path == "/api/readings":
                self._serve_readings()
            elif path == "/api/health":
                self._json({"status": "ok", "time": datetime.now().isoformat()})
            elif path.startswith("/cam1/"):
                self._proxy_cam(path, CAM1_HOST, CAM1_PORT, "cam1")
            elif path.startswith("/cam2/"):
                self._proxy_cam(path, CAM2_HOST, CAM2_PORT, "cam2")
            elif path.startswith("/cam/"):
                self._proxy_cam(path, self.CAM_HOST, self.CAM_PORT, "cam")
            else:
                self._serve_static(path)
        except Exception as e:
            self._error(500, str(e))
    
    def _serve_html(self):
        html = load_html()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(html.encode("utf-8"))
    
    def _serve_readings(self):
        data = build_readings()
        data["cam1"] = fetch_cam_status(CAM1_HOST, CAM1_PORT)
        data["cam2"] = fetch_cam_status(CAM2_HOST, CAM2_PORT)
        data["nodesOnline"] = sum(1 for d in data.get("devices", {}).values() if d.get("status") == "UP")
        self._json(data)
    
    def _serve_history(self):
        from urllib.parse import urlparse, parse_qs
        params = parse_qs(urlparse(self.path).query)
        device = params.get("device", [None])[0]
        resource = params.get("resource", [None])[0]
        hours = float(params.get("range", ["1"])[0])
        
        if not device or not resource:
            self._error(400, "device and resource required")
            return
        
        now_ns = time.time_ns()
        start_ns = now_ns - int(hours * 3600 * 1_000_000_000)
        limit = min(int(hours * 200), 5000)
        url = f"{EDGEX_CORE}/api/v3/reading/device/name/{device}/start/{start_ns}/end/{now_ns}?limit={limit}"
        
        try:
            r = urlopen(url, timeout=8)
            edgex = json.loads(r.read())
            readings = edgex.get("readings", [])
            filtered = [
                {"t": rd["origin"] / 1_000_000_000, "v": float(rd["value"].replace("e+", "e"))}
                for rd in readings if rd["resourceName"] == resource
            ]
            filtered.sort(key=lambda x: x["t"])
            self._json({
                "device": device, "resource": resource,
                "range_hours": hours, "points": len(filtered), "data": filtered
            })
        except Exception as ex:
            self._error(500, str(ex))
    
    def _serve_static(self, path):
        """Serve static files (manifest.json, sw.js, etc.)"""
        safe = os.path.normpath(path).lstrip("/")
        fpath = os.path.join(SCRIPT_DIR, safe)
        if not fpath.startswith(SCRIPT_DIR):
            self._error(403, "Forbidden")
            return
        if os.path.isfile(fpath):
            ct = {"html": "text/html", "js": "application/javascript", "json": "application/json",
                  "css": "text/css", "png": "image/png", "ico": "image/x-icon", "svg": "image/svg+xml"}
            ext = fpath.rsplit(".", 1)[-1] if "." in fpath else ""
            self.send_response(200)
            self.send_header("Content-Type", ct.get(ext, "application/octet-stream"))
            self.send_header("Cache-Control", "max-age=60")
            self.end_headers()
            with open(fpath, "rb") as f:
                self.wfile.write(f.read())
        else:
            self._error(404, "Not Found")
    
    def _json(self, data):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(json.dumps(data).encode("utf-8"))
    
    def _error(self, code, msg):
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(json.dumps({"error": msg}).encode("utf-8"))

    CAM_HOST = CAM2_HOST
    CAM_PORT = CAM2_PORT

    def _proxy_cam(self, path, cam_host, cam_port, prefix):
        """Proxy to ESP32-CAM (cam_host:cam_port). prefix is URL prefix like 'cam1'."""
        if path == f"/{prefix}/" or path == f"/{prefix}":
            self._serve_cam_page(cam_host)
            return

        target = path[len(f"/{prefix}"):]
        
        # MJPEG stream needs raw socket proxying
        if target == "/stream":
            self._proxy_stream(cam_host, cam_port)
            return

        # Everything else (snapshot, control, flash) via urllib
        cam_url = f"http://{cam_host}:{cam_port}{target}"
        try:
            req = Request(cam_url, headers={"User-Agent": "Mozilla/4.0"})
            resp = urlopen(req, timeout=8)
            ct = resp.headers.get("Content-Type", "image/jpeg")

            self.send_response(resp.status)
            self.send_header("Content-Type", ct)
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()

            while True:
                chunk = resp.read(16384)
                if not chunk:
                    break
                self.wfile.write(chunk)
                self.wfile.flush()
        except Exception as e:
            self._error(502, f"Cam error: {e}")

    def _proxy_stream(self, cam_host, cam_port):
        """Proxy MJPEG stream via raw socket — true live streaming"""
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(10)
            s.connect((cam_host, cam_port))
            s.sendall(f"GET /stream HTTP/1.1\r\nHost: {cam_host}:{cam_port}\r\nConnection: keep-alive\r\n\r\n".encode())

            # Read headers until \r\n\r\n
            headers = b""
            while True:
                c = s.recv(1)
                if not c:
                    break
                headers += c
                if headers.endswith(b"\r\n\r\n"):
                    break
                if len(headers) > 4096:
                    break

            # Parse status
            hdr_text = headers.decode("utf-8", errors="replace")
            first_line = hdr_text.split("\r\n")[0]
            status_code = int(first_line.split(" ")[1]) if " " in first_line else 200

            # Forward headers
            self.send_response(status_code)
            for h in hdr_text.split("\r\n")[1:]:
                if not h:
                    continue
                if h.lower().startswith("transfer-encoding"):
                    continue
                if ":" in h:
                    k, v = h.split(":", 1)
                    if k.lower() not in ("content-length", "connection"):
                        self.send_header(k.strip(), v.strip())
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()

            # Stream body
            while True:
                try:
                    chunk = s.recv(16384)
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    break
        except Exception as e:
            try:
                self._error(502, f"Stream error: {e}")
            except:
                pass
        finally:
            try:
                s.close()
            except:
                pass

    def _serve_cam_page(self, host):
        """Serve camera viewer HTML page — snapshot proxy + direct stream link"""
        html = f"""<!DOCTYPE html>
<html><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>ESP32-CAM</title>
<style>
*{{margin:0;padding:0;box-sizing:border-box}}
body{{font-family:system-ui,sans-serif;background:#0a0e17;color:#f1f5f9;min-height:100vh;display:flex;flex-direction:column;align-items:center;justify-content:center;padding:16px}}
.ct{{width:100%;max-width:720px;text-align:center}}
h1{{font-size:16px;font-weight:600;margin:0 0 6px 0;letter-spacing:-.2px;display:flex;align-items:center;gap:8px;justify-content:center}}
#cam{{width:100%;border-radius:14px;border:1px solid rgba(75,85,99,.3);background:#111;min-height:300px;object-fit:contain;transition:.2s}}
.info{{font-size:12px;color:#64748b;margin-top:8px}}
.info b{{color:#06b6d4}}
.badge{{display:inline-block;background:#059669;color:#fff;font-size:10px;padding:2px 10px;border-radius:20px;font-weight:600;vertical-align:middle}}
.btn{{margin-top:8px;background:#1e293b;border:1px solid #334155;color:#f1f5f9;padding:7px 16px;border-radius:10px;font-size:12px;cursor:pointer;text-decoration:none;display:inline-flex;align-items:center;gap:4px;transition:.15s}}
.btn:active{{transform:scale(.95)}}
.live{{background:#059669;border-color:#059669;color:#fff;font-weight:600}}
.snap{{background:#06b6d4;border-color:#06b6d4;color:#000;font-weight:600}}
.flash{{background:#f59e0b;border-color:#f59e0b;color:#000;font-weight:600}}
.grp{{display:flex;gap:8px;flex-wrap:wrap;justify-content:center;margin-top:6px}}
.label{{font-size:11px;color:#64748b;background:rgba(30,41,59,.6);padding:4px 8px;border-radius:8px}}
</style></head><body>
<div class="ct">
<h1>📷 ESP32-CAM <span class="badge">LIVE</span>
  <select id="res" style="font-size:11px;background:#1e293b;border:1px solid #334155;color:#f1f5f9;padding:3px 6px;border-radius:6px">
    <option value="10">UXGA (1600×1200)</option>
    <option value="8">XGA (1024×768)</option>
    <option value="5" selected>VGA (640×480)</option>
    <option value="0">QQVGA (160×120)</option>
  </select>
</h1>
<img id="cam" src="/cam/snapshot?t=" alt="Camera">
<div class="info">Refresh <span id="fps">1</span>fps · WiFi: <b>Raju</b> · IP: {host}</div>
<div class="grp">
<a class="btn live" href="http://{host}/" target="_blank">▶ LIVE STREAM <small>↗</small></a>
<a class="btn snap" href="/cam/snapshot" download="cam.jpg">📸 Capture</a>
<a class="btn flash" href="#" onclick="f()">💡 Flash</a>
</div>
<div class="label">Live Stream opens direct ESP32-CAM stream (same WiFi)</div>
</div>
<script>
let i=document.getElementById('cam'),ft=Date.now(),fc=0;
// Auto-refresh snapshot
setInterval(function(){{
  let d=document.getElementById('fps');
  i.src='/cam/snapshot?t='+Date.now();
  fc++;let n=Date.now();
  if(n-ft>3000){{d.textContent=(fc/((n-ft)/1000)).toFixed(1);fc=0;ft=n;}}
}},1000);
// Resolution control
document.getElementById('res').onchange=function(){{
  fetch('/cam/control?var=framesize&val='+this.value);
  setTimeout(()=>i.src='/cam/snapshot?t='+Date.now(),500);
}};
function f(){{fetch('/cam/flash').then(r=>r.text()).then(t=>{{}})}}
</script>
</body></html>""";
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(html.encode())
    
    def log_message(self, format, *args):
        """Quiet logs — only errors."""
        if args[0].startswith("5") or args[0].startswith("4"):
            super().log_message(format, *args)


class ThreadedServer(ThreadingMixIn, HTTPServer):
    """Handle requests in separate threads — stream + API simultaneously."""
    allow_reuse_address = True
    daemon_threads = True


if __name__ == "__main__":
    server = ThreadedServer(("0.0.0.0", PORT), Handler)
    print(f"[DASHBOARD] v3 running on port {PORT} (threaded)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()
