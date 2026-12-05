"""Run the HTTPS and TCP capture proxies for MMPR."""

import argparse
import asyncio
import ipaddress
import json
import logging
import ssl
import sys
from functools import partial

from mmpr_frontend_proxy import FrontendProxyServer, describe_json
from mmpr_http_common import serve_http
from mmpr_server import HEADER, read_frame

LOG = logging.getLogger("mmpr.proxy")


async def relay(reader, writer, port, direction):
    while True:
        try:
            header, payload = await read_frame(reader)
        except asyncio.IncompleteReadError as error:
            if error.partial:
                LOG.warning("TCP %s %s ended with an incomplete frame", port, direction)
            if writer.can_write_eof():
                writer.write_eof()
            return
        try:
            message = json.loads(payload)
        except (ValueError, RecursionError):
            message = None
        if isinstance(message, dict) and message.get("path") == "/authenticate":
            LOG.info("TCP %s %s /authenticate %s", port, direction, describe_json(payload))
        else:
            LOG.info("TCP %s %s bytes=%s payload=%r", port, direction,
                     len(payload) + HEADER.size,
                     payload.decode("utf-8", errors="backslashreplace"))
        writer.write(header + payload)
        await writer.drain()


async def relay_tls(reader, writer, port, direction):
    transferred = 0
    try:
        while chunk := await reader.read(65536):
            writer.write(chunk)
            await writer.drain()
            transferred += len(chunk)
            LOG.info("TCP %s TLS %s bytes=%s", port, direction, len(chunk))
        if writer.can_write_eof():
            writer.write_eof()
    finally:
        LOG.info("TCP %s TLS %s total_bytes=%s", port, direction, transferred)


async def proxy_client(reader, writer, *, upstream):
    port = writer.get_extra_info("sockname")[1]
    remote_writer = None
    try:
        remote_reader, remote_writer = await asyncio.wait_for(
            asyncio.open_connection(upstream, port), timeout=5
        )
        LOG.info("TCP %s proxy connected to %s", port, upstream)
        forward = relay_tls if port == 7080 else relay
        async with asyncio.TaskGroup() as group:
            group.create_task(forward(reader, remote_writer, port, "client -> remote"))
            group.create_task(forward(remote_reader, writer, port, "remote -> client"))
    except (OSError, TimeoutError) as error:
        LOG.warning("TCP %s upstream connection failed: %s", port, error)
    except ExceptionGroup as errors:
        LOG.warning("TCP %s relay stopped: %s", port,
                    ", ".join(type(error).__name__ for error in errors.exceptions))
    finally:
        for connection in (writer, remote_writer):
            if connection is not None:
                connection.close()
                try:
                    await connection.wait_closed()
                except ConnectionError:
                    pass
        LOG.info("TCP %s proxy disconnected", port)


async def main(upstream, frontend_upstream, port, tls_context):
    handler = partial(proxy_client, upstream=str(upstream))
    async with (
        await asyncio.start_server(handler, "127.0.0.1", 8090) as messaging,
        await asyncio.start_server(handler, "127.0.0.1", 8190) as lobby,
        await asyncio.start_server(handler, "127.0.0.1", 7080) as nwayplay,
    ):
        with FrontendProxyServer(("127.0.0.1", port), frontend_upstream, tls_context) as frontend:
            LOG.info("Listening on https://127.0.0.1:%s, TCP :8090/:8190 and TLS relay :7080",
                     frontend.server_port)
            with serve_http(frontend):
                await asyncio.gather(messaging.serve_forever(), lobby.serve_forever(),
                                     nwayplay.serve_forever())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--upstream", type=ipaddress.ip_address, required=True,
                        help="Upstream server IP for ports 7080, 8090 and 8190")
    parser.add_argument("--frontend-upstream", type=ipaddress.ip_address, required=True,
                        help="Official HTTPS frontend IP")
    parser.add_argument("--port", type=int, default=25000, help="Local HTTPS port")
    parser.add_argument("--cert", required=True, help="Local HTTPS certificate in PEM format")
    parser.add_argument("--key", required=True, help="Local HTTPS private key in PEM format")
    args = parser.parse_args()
    if not args.upstream.is_global:
        parser.error("--upstream requires a public IP")
    if not args.frontend_upstream.is_global:
        parser.error("--frontend-upstream requires a public IP")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(args.cert, args.key)
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(main(args.upstream, args.frontend_upstream, args.port, context))
    except KeyboardInterrupt:
        pass
