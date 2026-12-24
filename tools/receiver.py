"""A test receiver that keeps its own record of what arrived.

POST /webhook returns 200. Any other path returns 404. The query string of the webhook
URL can ask for trouble:

  ?status=500           answer with this status
  ?stall=15             wait this many seconds before answering
  ?close=1              close the connection without answering
  ?down_for=10          answer 503 for 10 seconds, starting at this URL's first request
  &times=2              misbehave for each event's first 2 requests, then return 200
  &retry_after=30       add a Retry-After header while misbehaving

One event can ask for trouble of its own, whatever its URL says, with a payload like
{"receiver": "status=500&times=2"}.

A PUT to a webhook URL, with options like "status=500" as the body, changes how that URL
behaves from then on, whatever the URL or the event asks for. An empty body undoes it.

To test a refused connection, use a port where nothing is listening.

Every POST is appended to the log file as one JSON line, so tests can compare it with
what our database claims.

Run with: python -m tools.receiver [--port 9000] [--log receiver.log]
"""

import argparse
import json
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlsplit


class Handler(BaseHTTPRequestHandler):
    def do_PUT(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.server.behavior[self.path] = body.decode()
        self.send_response(204)
        self.end_headers()

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        event_id = self.headers.get("X-Event-Id")
        url = urlsplit(self.path)

        # When an option is given more than once, the last one counts.
        behavior = self.server.behavior.get(self.path, "")
        options = dict(parse_qsl("&".join([url.query, asked_by_payload(body), behavior])))
        if self.server.count_request(event_id) > int(options.get("times", 10**9)):
            options = {}  # done misbehaving
        if "down_for" in options:
            down = self.server.age_of(self.path) < float(options["down_for"])
            options = {"status": "503"} if down else options

        if "close" in options:
            status = None
        elif url.path != "/webhook":
            status = 404
        else:
            status = int(options.get("status", 200))

        # Log before answering: once the sender sees a response, the line is there.
        self.server.record(
            {
                "time": datetime.now(timezone.utc).isoformat(),
                "event_id": event_id,
                "attempt": int(self.headers.get("X-Attempt", 0)),
                "status": status,
                "created": self.headers.get("X-Event-Created"),
                "signature": self.headers.get("X-Signature"),
                "body": body.decode(errors="replace"),
            }
        )

        time.sleep(float(options.get("stall", 0)))
        if status is None:
            self.close_connection = True
            return
        try:
            self.send_response(status)
            self.send_header("Content-Length", "0")
            if "retry_after" in options:
                self.send_header("Retry-After", options["retry_after"])
            self.end_headers()
        except ConnectionError:
            pass  # the sender gave up while we stalled

    def log_message(self, *args):
        pass  # we print our own line


def asked_by_payload(body):
    payload = json.loads(body) if body else None
    return payload.get("receiver", "") if isinstance(payload, dict) else ""


class Server(ThreadingHTTPServer):
    # The default backlog of 5 refuses connections when many workers send at once.
    request_queue_size = 128

    def __init__(self, address, log_path):
        super().__init__(address, Handler)
        self.log_path = log_path
        self.lock = threading.Lock()
        self.requests_per_event = Counter()
        self.first_request = {}  # by path
        self.behavior = {}  # by path, set with PUT

    def count_request(self, event_id):
        with self.lock:
            self.requests_per_event[event_id] += 1
            return self.requests_per_event[event_id]

    def age_of(self, path):
        """Seconds since the first request to this path."""
        with self.lock:
            return time.monotonic() - self.first_request.setdefault(path, time.monotonic())

    def record(self, entry):
        line = json.dumps(entry)
        with self.lock, open(self.log_path, "a") as log_file:
            log_file.write(line + "\n")
        print(line, flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--log", default="receiver.log")
    args = parser.parse_args()

    server = Server(("127.0.0.1", args.port), args.log)
    print(f"receiving on http://127.0.0.1:{args.port}/webhook", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
