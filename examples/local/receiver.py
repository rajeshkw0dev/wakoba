"""Disposable loopback receiver. Only records synthetic starts, never invokes a model."""

import hmac
import json
import os
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
from uuid import uuid4

receipts = {}
token = os.environ["WAKOBA_RECEIVER_TOKEN"]


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if not self.path.startswith("/wake/") or not hmac.compare_digest(
            self.headers.get("Authorization", ""), "Bearer " + token
        ):
            return self.send_error(403)
        did = self.path.removeprefix("/wake/")
        if did not in receipts:
            return self.send_error(404)
        self.reply(receipts[did])

    def do_POST(self):
        if self.path != "/wake" or not hmac.compare_digest(
            self.headers.get("Authorization", ""), "Bearer " + token
        ):
            return self.send_error(403)
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        did = body["delivery_id"]
        if did != self.headers["Idempotency-Key"]:
            return self.send_error(400)
        if did not in receipts:
            if datetime.fromisoformat(body["expires_at"]) <= datetime.now(UTC):
                return self.reply(
                    dict(delivery_id=did, state="rejected", accepted=False)
                )
            receipts[did] = dict(
                delivery_id=did,
                receipt_id=uuid4().hex,
                runtime_run_id=uuid4().hex,
                started_at=datetime.now(UTC).isoformat(),
            )
            print(f"Simulated starts: {len(receipts)}", flush=True)
        self.reply(receipts[did])

    def reply(self, payload):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(payload).encode())


if __name__ == "__main__":
    HTTPServer(("127.0.0.1", 8899), Handler).serve_forever()
