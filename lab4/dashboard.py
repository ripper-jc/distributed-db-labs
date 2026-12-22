import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
cluster = Cluster(["127.0.0.1"])
db = cluster.connect("lab4_charging")
db.default_consistency_level = ConsistencyLevel.ONE
state_query = db.prepare("SELECT payload FROM station_utilization_state WHERE station_id = ?")
window_query = db.prepare("SELECT payload FROM station_window_metrics WHERE station_id = ? LIMIT 100")
event_query = db.prepare("SELECT payload FROM charging_event_log WHERE session_id = ? LIMIT 500")
class Handler(BaseHTTPRequestHandler):
    def respond(self, status, content, content_type):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(content)
    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == "/":
            return self.respond(200, Path("lab4/dashboard.html").read_bytes(), "text/html; charset=utf-8")
        if url.path not in ("/api/station", "/api/events"):
            return self.respond(404, b"Not found", "text/plain")
        identifier = parse_qs(url.query).get("id", [""])[0]
        if not identifier or len(identifier) > 200:
            return self.respond(400, b'{"error":"id required, max 200 characters"}', "application/json")
        try:
            if url.path == "/api/station":
                row = db.execute(state_query, [identifier]).one()
                windows = [json.loads(r.payload) for r in db.execute(window_query, [identifier])]
                data = {"state": json.loads(row.payload) if row else None, "windows": windows}
            else:
                data = {"events": [json.loads(r.payload) for r in db.execute(event_query, [identifier])]}
            body = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.respond(200, body, "application/json; charset=utf-8")
        except Exception as exc:
            print("query error:", repr(exc), flush=True)
            self.respond(500, b'{"error":"database query failed"}', "application/json")
if __name__ == "__main__":
    server = HTTPServer(("127.0.0.1", 8088), Handler)
    print("Dashboard: http://127.0.0.1:8088", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        cluster.shutdown()
