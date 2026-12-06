"""Local-only control panel for synthetic runs. No account/proxy input exists."""
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import secrets
import threading
import time

from .engine import Config, Engine, prepare_limits
from .mock_server import MockServer
from .transport import LoopbackBackend


def serve(root, port=18089):
    root = Path(root)
    prepare_limits(1000)
    with MockServer(latency=1) as remote:
        token = secrets.token_urlsafe(24)
        control_lock = threading.Lock()
        current = [None]

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def send(self, status, value, content_type="application/json"):
                raw = value.encode() if isinstance(value, str) else json.dumps(value).encode()
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.send_header("X-Frame-Options", "DENY")
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self):
                if self.path == "/":
                    html = (root / "ownedlab/dashboard.html").read_text()
                    self.send(200, html.replace("__TOKEN__", token), "text/html; charset=utf-8")
                elif self.path == "/api/status":
                    self.send(200, current[0].snapshot() if current[0] else
                              {"phase": "idle", "backend": "loopback demo; NOT account validation"})
                else:
                    self.send(404, {"error": "not_found"})

            def do_POST(self):
                if not hmac.compare_digest(self.headers.get("X-Lab-Token", ""), token):
                    self.send(403, {"error": "Refresh the local page"})
                    return
                origin = self.headers.get("Origin")
                if origin and origin not in (f"http://127.0.0.1:{port}", f"http://localhost:{port}"):
                    self.send(403, {"error": "origin_rejected"})
                    return
                try:
                    length = int(self.headers.get("Content-Length", "0"))
                    if not 0 <= length <= 4096:
                        raise ValueError("Request too large")
                    data = json.loads(self.rfile.read(length) or b"{}")
                    with control_lock:
                        if self.path == "/api/run":
                            if current[0] and not current[0].finished.is_set():
                                self.send(409, {"error": "A lab run is already active"})
                                return
                            workers, tasks = int(data.get("workers", 1000)), int(data.get("tasks", 4000))
                            config = Config(workers, tasks, min(32, workers), 10)
                            directory = root / "data" / f"run-{time.time_ns()}"
                            current[0] = Engine(config, root / "data/devices", directory,
                                lambda owner: LoopbackBackend(remote.endpoint, owner, 10)).start()
                            self.send(202, {"phase": "starting"})
                        elif self.path == "/api/stop":
                            if current[0]:
                                current[0].stop()
                            self.send(200, {"stop_requested": True})
                        else:
                            self.send(404, {"error": "not_found"})
                except (ValueError, TypeError, OSError) as error:
                    self.send(400, {"error_type": type(error).__name__})

        server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
        server.daemon_threads = True
        print(f"Worker ownership lab: http://127.0.0.1:{port}/ (loopback demo only)", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            if current[0] and not current[0].finished.is_set():
                current[0].stop()
                current[0].wait(30)
            server.server_close()

