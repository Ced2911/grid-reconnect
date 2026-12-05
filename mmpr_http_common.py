"""TLS handling and HTTP logging shared by the MMPR listeners."""

import json
import logging
import ssl
from contextlib import contextmanager
from threading import Thread


class HttpServerTLS:
    tls_context = None

    def finish_request(self, request, client_address):
        peer = "%s:%s" % client_address
        logging.info("TCP connected from %s", peer)
        if self.tls_context is None:
            super().finish_request(request, client_address)
            return
        request.settimeout(5)
        try:
            with self.tls_context.wrap_socket(request, server_side=True) as secure:
                logging.info("TLS established with %s (%s)", peer, secure.version())
                super().finish_request(secure, client_address)
        except ssl.SSLError as error:
            logging.warning("TLS error from %s: %s", peer, error.reason or type(error).__name__)
        except OSError as error:
            logging.warning("HTTPS connection ended for %s: %s", peer, type(error).__name__)


class HttpLogging:
    def log_message(self, format, *args):
        logging.info("HTTP event from %s: %r", self.client_address[0], format % args)

    def parse_request(self):
        if not super().parse_request():
            return False
        logging.info("HTTP request from %s: line=%r headers=%r",
                     self.client_address[0], self.raw_requestline, list(self.headers.raw_items()))
        return True

    def send_json(self, status, message):
        body = json.dumps(message).encode("utf-8")
        self.send_response_only(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
        logging.info("%s %r HTTP %s headers=%r body=%r", self.command, self.path,
                     status, {"Content-Type": "application/json; charset=utf-8",
                              "Content-Length": str(len(body))}, body)

@contextmanager
def serve_http(server):
    worker = Thread(target=server.serve_forever)
    worker.start()
    try:
        yield
    finally:
        server.shutdown()
        worker.join()
