"""HTTPS capture proxy for the official MMPR frontend."""

import http.client
import hmac
import json
import logging
import secrets
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from mmpr_http_common import HttpLogging, HttpServerTLS


CORRELATION_KEY = secrets.token_bytes(32)
CAPTURE_LIMIT = 65536


def describe_json(payload):
    """Return field types and process-local tags for selected identity fields."""
    try:
        message = json.loads(payload)
    except (ValueError, RecursionError):
        return {"bytes": len(payload)}
    if not isinstance(message, dict):
        return {"type": type(message).__name__}
    fields = {name: type(value).__name__ for name, value in message.items()}
    tags = {}
    for name in ("pid", "accessToken", "access_token", "loginkey", "nwayplay_login_key"):
        value = message.get(name)
        if isinstance(value, str) and value:
            tags[name] = hmac.digest(CORRELATION_KEY, value.encode("utf-8", "surrogatepass"),
                                     "sha256").hex()[:16]
    return {"fields": fields, "tags": tags}


class FrontendProxyServer(HttpServerTLS, ThreadingHTTPServer):
    def __init__(self, address, upstream, tls_context, *,
                 upstream_host="prod.prcon.nwaygames.com", upstream_port=25000):
        super().__init__(address, FrontendProxyHandler)
        self.upstream = upstream
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.tls_context = tls_context


class FrontendProxyHandler(HttpLogging, BaseHTTPRequestHandler):
    def parse_request(self):
        if self.server.upstream_port == 7080:
            return BaseHTTPRequestHandler.parse_request(self)
        return super().parse_request()

    def forward(self):
        path = self.path
        nwayplay = self.server.upstream_port == 7080
        route = urlsplit(path).path
        length = self.headers.get("Content-Length", "0")
        if (not self.path.startswith("/") or self.headers.get("Transfer-Encoding")
                or not length.isascii() or not length.isdecimal() or len(length) > 7):
            return self.send_json(400, {"result": -1})
        size = int(length)
        if size > 1 << 20:
            return self.send_json(413, {"result": -1})
        body = self.rfile.read(size)
        if nwayplay:
            logging.info("NWayPlay request %s %r %s", self.command, route, describe_json(body))
        else:
            logging.info("HTTP request %r body=%r", self.path, body)
        if len(body) != size:
            return self.send_json(400, {"result": -1})

        hop_headers = {"connection", "keep-alive", "proxy-authenticate",
                       "proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade"}
        request_hops = hop_headers | {
            name.strip().lower() for name in self.headers.get("Connection", "").split(",")
        }
        headers = {key: value for key, value in self.headers.items()
                   if key.lower() not in request_hops | {"host"}}
        if nwayplay:
            headers = {key: value for key, value in headers.items()
                       if key.lower() != "accept-encoding"}
            headers["Accept-Encoding"] = "identity"
        connection = http.client.HTTPSConnection(
            self.server.upstream_host, self.server.upstream_port, timeout=10
        )

        # Connect by IP to avoid the hosts override while retaining SNI and hostname validation.
        connection._create_connection = lambda address, *args: socket.create_connection(
            (str(self.server.upstream), address[1]), *args
        )
        try:
            connection.request(self.command, self.path, body or None, headers)
            upstream = connection.getresponse()
        except (OSError, http.client.HTTPException) as error:
            connection.close()
            logging.warning("Frontend upstream failed: %s", error)
            return self.send_json(502, {"result": -1})
        try:
            response_hops = hop_headers | {"content-length"} | {
                name.strip().lower() for name in upstream.getheader("Connection", "").split(",")
            }
            response_headers = upstream.getheaders()
            if not nwayplay:
                logging.info("Proxy %s %r HTTP %s headers=%r",
                             self.command, path, upstream.status, response_headers)
            self.send_response_only(upstream.status)
            for key, value in response_headers:
                if key.lower() not in response_hops:
                    self.send_header(key, value)
            self.send_header("Connection", "close")
            self.close_connection = True
            self.end_headers()
            summary_body = bytearray()
            while chunk := upstream.read1(CAPTURE_LIMIT):
                if nwayplay:
                    summary_body.extend(chunk[:CAPTURE_LIMIT + 1 - len(summary_body)])
                else:
                    logging.info("Proxy response %r body chunk=%r", path, chunk)
                self.wfile.write(chunk)
            if nwayplay:
                summary = (describe_json(summary_body) if len(summary_body) <= CAPTURE_LIMIT
                           else {"body": "over capture limit"})
                logging.info("NWayPlay response %r HTTP %s %s", route, upstream.status, summary)
        finally:
            connection.close()

    do_GET = forward
    do_POST = forward
