import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class HeldRequest:
    def __init__(self, event_id, attempt):
        self.event_id = event_id
        self.attempt = attempt
        self.release = threading.Event()


@contextmanager
def holding_server():
    """A receiver that holds each request open until the test releases it, then says 200.

    Yields its URL and the list of requests that have arrived so far.
    """
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            request = HeldRequest(self.headers["X-Event-Id"], int(self.headers["X-Attempt"]))
            requests.append(request)
            request.release.wait(30)
            try:
                self.send_response(200)
                self.end_headers()
            except ConnectionError:
                pass  # the sender was killed

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/", requests
    finally:
        for request in requests:
            request.release.set()
        server.shutdown()
        server.server_close()
