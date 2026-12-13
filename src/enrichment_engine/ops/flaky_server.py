"""Local HTTP fault-injection server for testing Range resume & corruption handling.

Routes:
- ``/flaky.bz2``: drops the first connection mid-body, then supports HTTP ``Range`` resume.
- ``/norange.bz2``: drops the first connection mid-body and ignores ``Range`` headers.
- ``/ok.bz2``: normal complete transfer.
- ``/corrupt.bz2``: full Content-Length with invalid compressed payload.
"""
from __future__ import annotations

import bz2
import http.server
import os
import socketserver
import sys
from typing import ClassVar

PAYLOAD = bz2.compress(os.urandom(300_000) * 4)


class FlakyHandler(http.server.BaseHTTPRequestHandler):
    seen_requests: ClassVar[dict[str, int]] = {}

    def log_message(self, *args: object) -> None:
        return

    def do_GET(self) -> None:
        name = self.path.strip("/")
        body = b"X" * len(PAYLOAD) if name == "corrupt.bz2" else PAYLOAD
        first_call = name not in self.seen_requests
        self.seen_requests[name] = self.seen_requests.get(name, 0) + 1

        rng = self.headers.get("Range")
        if name == "norange.bz2":
            rng = None
        start = int(rng.split("=")[1].split("-")[0]) if rng else 0

        self.send_response(206 if rng else 200)
        if rng:
            self.send_header("Content-Range", f"bytes {start}-{len(body) - 1}/{len(body)}")
        self.send_header("Content-Length", str(len(body) - start))
        self.end_headers()

        chunk = body[start:]
        if name in ("flaky.bz2", "norange.bz2") and first_call:
            self.wfile.write(chunk[: len(chunk) // 2])
            self.wfile.flush()
            self.connection.close()
            return
        self.wfile.write(chunk)


def serve(port: int = 18765) -> None:
    socketserver.TCPServer.allow_reuse_address = True
    socketserver.TCPServer(("127.0.0.1", port), FlakyHandler).serve_forever()


if __name__ == "__main__":
    serve(int(sys.argv[1]) if len(sys.argv) > 1 else 18765)
