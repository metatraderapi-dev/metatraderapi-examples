"""A local stand-in for https://api.telegram.org: records sendMessage calls, can answer 429 first."""

import json
import threading
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Deque, Dict, List, Tuple

TOKEN = "123456:TEST-token_not_real"


class FakeTelegram:
    def __init__(self) -> None:
        self.messages: List[Dict[str, Any]] = []
        self.paths: List[str] = []
        self.replies: Deque[Tuple[int, Dict[str, Any]]] = deque()
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args: Any) -> None:
                pass

            def do_POST(self) -> None:
                body = json.loads(self.rfile.read(int(self.headers.get("content-length") or 0)) or b"{}")
                fake.paths.append(self.path)
                if self.path != f"/bot{TOKEN}/sendMessage":
                    status, answer = 401, {"ok": False, "error_code": 401, "description": "Unauthorized"}
                elif fake.replies:
                    status, answer = fake.replies.popleft()
                else:
                    fake.messages.append(body)
                    status, answer = 200, {"ok": True, "result": {"message_id": len(fake.messages)}}
                payload = json.dumps(answer).encode()
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

    @property
    def url(self) -> str:
        host, port = self.server.server_address[:2]
        return f"http://{host}:{port}"

    @property
    def texts(self) -> List[str]:
        return [m["text"] for m in self.messages]

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
