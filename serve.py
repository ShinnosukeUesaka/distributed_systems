"""Run the same UI and Python handler as Vercel, using the standard library."""

import argparse
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from api.simulate import handler

ROOT = Path(__file__).parent


class Local(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(ROOT / "public"), **kwargs)

    def do_POST(self):
        if self.path == "/api/simulate":
            handler.do_POST(self)
        else:
            self.send_error(404)

    def do_GET(self):
        if self.path.split("?")[0] == "/report":
            path = ROOT / "report.html"
            if path.exists():
                body = path.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
        super().do_GET()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8765)
    port = parser.parse_args().port
    with ThreadingHTTPServer(("127.0.0.1", port), Local) as server:
        print(f"Replica Lab at http://127.0.0.1:{port}", flush=True)
        server.serve_forever()
