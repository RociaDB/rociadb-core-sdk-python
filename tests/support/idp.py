"""A mock OAuth2 client-credentials identity provider on 127.0.0.1, in a thread.
Each successful request mints ``token-<n>``; failures and delays are scriptable."""

from __future__ import annotations

import contextlib
import json
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Optional


class MockIdp:
    def __init__(self) -> None:
        self.requests = 0
        self.expires_in: Any = 600
        self.failures = 0
        self.failure_status = 500
        self.delay = 0.0
        self.last_form: Optional[dict[str, list[str]]] = None
        self.on_token: Optional[Callable[[str], None]] = None
        self._lock = threading.Lock()
        idp = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers.get("Content-Length", "0"))).decode()
                with idp._lock:
                    idp.requests += 1
                    number = idp.requests
                    idp.last_form = urllib.parse.parse_qs(body)
                    fail = idp.failures > 0
                    if fail:
                        idp.failures -= 1
                if idp.delay:
                    time.sleep(idp.delay)
                if fail:
                    self.send_response(idp.failure_status)
                    self.end_headers()
                    self.wfile.write(b"nope")
                    return
                token = f"token-{number}"
                if idp.on_token is not None:
                    idp.on_token(token)
                payload: dict[str, Any] = {"access_token": token, "token_type": "Bearer"}
                if idp.expires_in is not None:
                    payload["expires_in"] = idp.expires_in
                data = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def handle(self) -> None:
                # The client may give up first, e.g. in a request-timeout test.
                with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                    super().handle()

            def log_message(self, *args: Any) -> None:
                return None

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self._server.server_address[1]}/token"
        self._thread = threading.Thread(
            target=self._server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )

    def start(self) -> str:
        self._thread.start()
        return self.url

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
