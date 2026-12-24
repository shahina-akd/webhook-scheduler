"""A test receiver that keeps its own record of what arrived.

POST /webhook returns 200. Any other path returns 404. Every POST is appended to the
log file as one JSON line, so tests can compare it with what our database claims.

Run with: python -m tools.receiver [--port 9000] [--log receiver.log]
"""

import argparse
import json
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        status = 200 if self.path == "/webhook" else 404

        # Log before answering: once the sender sees a response, the line is there.
        line = json.dumps(
            {
                "time": datetime.now(timezone.utc).isoformat(),
                "event_id": self.headers.get("X-Event-Id"),
                "status": status,
                "body": body.decode(errors="replace"),
            }
        )
        with open(self.server.log_path, "a") as log_file:
            log_file.write(line + "\n")
        print(line, flush=True)

        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args):
        pass  # we print our own line


class Server(ThreadingHTTPServer):
    # The default backlog of 5 refuses connections when many workers send at once.
    request_queue_size = 128


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--log", default="receiver.log")
    args = parser.parse_args()

    server = Server(("127.0.0.1", args.port), Handler)
    server.log_path = args.log
    print(f"receiving on http://127.0.0.1:{args.port}/webhook", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
