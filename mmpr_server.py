"""Run the local MMPR frontend, messaging and lobby servers."""

import argparse
import asyncio
import json
import logging
import secrets
import struct
import ssl
import sys
import time
import uuid
from functools import partial
from contextlib import AsyncExitStack, ExitStack

from mmpr_arena import serve_arena
from mmpr_frontend import FrontendHandler, FrontendServer, LOCAL_TOKEN
from mmpr_http_common import serve_http


HEADER = struct.Struct("<Q")
MAX_FRAME = 1 << 20
LOG = logging.getLogger("mmpr")
INITIAL_DATA = {
    "/ping": {},
    "/user/presence/edit": {},
    "/friend/list": {"friends": [], "maxPage": 0},
    "/friend/get/invite": {"inviteList": []},
    "/match": {"messages": []},
    "/block/list": {"users": [], "maxPage": 0},
    "/lobby/get/cqchecker": {
        "checkerList": {region: "" for region in ("NA", "SA", "AS", "OC", "AF", "EU", "AN")}
    },
    "/lobby/set/cqstatus": {},
    "/lobby/invitation/list": {"messages": []},
}


async def read_frame(reader):
    header = await reader.readexactly(HEADER.size)
    size, = HEADER.unpack(header)
    if not HEADER.size < size <= MAX_FRAME:
        raise ValueError("Invalid frame length")
    return header, await reader.readexactly(size - HEADER.size)


async def read_message(reader):
    _, payload = await read_frame(reader)
    message = json.loads(payload)
    if not isinstance(message, dict):
        raise ValueError("Expected a JSON object")
    return message


def frame(message):
    payload = json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return HEADER.pack(HEADER.size + len(payload)) + payload


def response(request, data, error=""):
    return {
        **data,
        "path": request["path"],
        "counter": request["counter"],
        "result": int(bool(error)),
        "error": {"num": int(bool(error)), "text": error},
        "maintenance": None,
    }


def create_lobby(request, account):
    now = int(time.time())
    max_players = request.get("maxPlayers", 2)
    num_matches = request.get("numOfMatches", 1)
    lobby = {
        "lobbyId": uuid.uuid4().hex,
        "hostPid": account["pid"],
        "hostDisplayName": request.get("hostDisplayName", account["displayName"]),
        "lobbyName": request.get("lobbyName", "Local lobby"),
        "maxPlayers": max_players if type(max_players) is int and max_players > 0 else 2,
        "isPrivate": bool(request.get("password")),
        "privateSlots": request.get("privateSlots", 0),
        "numOfMatches": num_matches if type(num_matches) is int and num_matches > 0 else 1,
        "created": now,
        "settings": request.get("settings", []),
        "region": "EU",
        "useAllocator": request.get("useAllocator", False),
        "minConnectionQuality": request.get("minConnectionQuality", 0),
    }
    host = {
        "pid": account["pid"],
        "slot": 0,
        "gamePid": account["pid"],
        "displayName": lobby["hostDisplayName"],
        "playerData": request.get("playerData", ""),
        "invitedBy": "",
        "joinedAt": now,
    }
    return {"lobbyData": lobby, "lobbyPlayers": {"0": host}, "matchQueues": {},
            "writers": {}, "password": request.get("password") or ""}


def lobby_payload(lobby):
    return {key: lobby[key] for key in ("lobbyData", "lobbyPlayers", "matchQueues")}


def lobby_event(lobby, code, **fields):
    return {"path": "cmd", "code": code, "lobbyId": lobby["lobbyData"]["lobbyId"], **fields}


def start_lobby_match(frontend, lobby, queue_number, queue):
    players = [entry for entry in queue["0"] if entry["spectateMode"] != 2]
    if frontend is None or len(players) < 2 or not all(p["ready"] for p in players[:2]):
        return None
    player_ids = [entry["pid"] for entry in players[:2]]
    with frontend.accounts_lock:
        code = frontend.reserve_lobby_match(lobby["lobbyData"]["lobbyId"], player_ids, queue_number)
    if code is None:
        return None
    LOG.info("Lobby queue %s starting match %s", queue_number, code)
    return lobby_event(lobby, 3052, matchId=code, matchQueueNum=queue_number,
                       matchPidList=player_ids, arenaServerInfo={})


def broadcast(lobby, message, *, exclude=None):
    payload = frame(message)
    for writer in lobby["writers"].values():
        if writer is not exclude and not writer.is_closing():
            try:
                writer.write(payload)
            except ConnectionError:
                pass


def finish_lobby_match(lobbies, location, players):
    lobby_id, number = location
    lobby = lobbies.get(lobby_id)
    if lobby is None:
        return
    queue = lobby["matchQueues"].get(str(number))
    if queue is not None:
        for entries in queue.values():
            for entry in entries:
                entry["ready"] = False
        broadcast(lobby, lobby_event(lobby, 3050, matchQueues={str(number): queue}))
    broadcast(lobby, lobby_event(lobby, 3053, matchQueueNum=number,
                                 matchPidList=list(players), matchData=None))


def remove_from_queue(lobby, queue, pid):
    if queue is not None:
        players = lobby["matchQueues"][str(queue)]["0"]
        players[:] = [player for player in players if player["pid"] != pid]


def leave_lobby(lobbies, lobby, slot, queue):
    player = lobby["lobbyPlayers"].pop(slot)
    del lobby["writers"][slot]
    data = lobby["lobbyData"]
    if not lobby["lobbyPlayers"]:
        lobbies.pop(data["lobbyId"], None)
        return
    pid = player["pid"]
    remove_from_queue(lobby, queue, pid)
    broadcast(lobby, lobby_event(lobby, 3001, pid=pid))
    if queue is not None:
        broadcast(lobby, lobby_event(lobby, 3050, matchQueues=lobby["matchQueues"]))
    if data["hostPid"] == pid:
        host = next(iter(lobby["lobbyPlayers"].values()))
        data.update(hostPid=host["pid"], hostDisplayName=host["displayName"])
        broadcast(lobby, lobby_event(lobby, 3004, hostPid=host["pid"]))


def accepts_login(pid, token, frontend):
    if secrets.compare_digest(token.encode(), LOCAL_TOKEN.encode()):
        return True
    if frontend is None:
        return False
    with frontend.accounts_lock:
        account = frontend.accounts.get(pid)
        return account is not None and secrets.compare_digest(
            token.encode(), account["token"].encode()
        )


async def handle_client(reader, writer, *, game_test=False, frontend=None, lobbies=None):
    port = writer.get_extra_info("sockname")[1]
    peer = writer.get_extra_info("peername")
    LOG.info("TCP %s connected from %s", port, peer)
    account = None
    active_lobby = None
    active_slot = None
    active_queue = None
    if lobbies is None:
        lobbies = {}
        loop = asyncio.get_running_loop()
        lobby_finished = partial(finish_lobby_match, lobbies)
        frontend.on_lobby_result = partial(loop.call_soon_threadsafe, lobby_finished)
    try:
        while True:
            request = await read_message(reader)
            notification = None
            start_notification = None
            path = request.get("path")
            if not isinstance(path, str) or type(request.get("counter")) is not int:
                LOG.warning("TCP %s rejected frame: invalid path or counter", port)
                break

            if account is None:
                token = request.get("accessToken")
                pid = request.get("pid")
                if (path != "/authenticate" or not isinstance(pid, str) or not pid
                        or not isinstance(token, str)):
                    LOG.warning("TCP %s rejected login: expected /authenticate with pid and token", port)
                    break
                if not game_test and not accepts_login(pid, token, frontend):
                    LOG.warning("TCP %s received /authenticate, but token is not accepted by local prototype", port)
                    break
                account = {
                    "pid": pid, "presence": 0, "ban": 0, "verified": True,
                    "displayName": "Local player", "created": int(time.time()), "intro": "",
                }
                reply = {"path": "cmd", "code": 1020, "connected": True, "account": account}
            elif port == 8190 and path == "/lobby/create":
                if active_lobby is not None:
                    leave_lobby(lobbies, active_lobby, active_slot, active_queue)
                active_lobby = create_lobby(request, account)
                active_queue = None
                active_slot = "0"
                active_lobby["writers"][active_slot] = writer
                lobbies[active_lobby["lobbyData"]["lobbyId"]] = active_lobby
                reply = response(request, lobby_payload(active_lobby))
            elif port == 8190 and path == "/lobby/join":
                lobby_id = request.get("lobbyId")
                lobby = lobbies.get(lobby_id) if isinstance(lobby_id, str) else None
                if lobby is not None and lobby is active_lobby:
                    reply = response(request, lobby_payload(lobby))
                elif lobby is None:
                    reply = response(request, {}, "Lobby not found")
                elif lobby["password"] != (request.get("password") or ""):
                    reply = response(request, {}, "Invalid lobby password")
                elif len(lobby["lobbyPlayers"]) >= lobby["lobbyData"]["maxPlayers"]:
                    reply = response(request, {}, "Lobby is full")
                elif any(player["pid"] == account["pid"] for player in lobby["lobbyPlayers"].values()):
                    reply = response(request, {}, "Player already in lobby")
                else:
                    if active_lobby is not None:
                        leave_lobby(lobbies, active_lobby, active_slot, active_queue)
                    players = lobby["lobbyPlayers"]
                    slot = next(i for i in range(len(players) + 1) if str(i) not in players)
                    active_lobby, active_slot, active_queue = lobby, str(slot), None
                    player = {
                        "pid": account["pid"], "gamePid": account["pid"], "slot": slot,
                        "displayName": request.get("playerDisplayName", account["displayName"]),
                        "playerData": request.get("playerData", ""), "invitedBy": "",
                        "joinedAt": int(time.time()),
                    }
                    players[active_slot] = player
                    lobby["writers"][active_slot] = writer
                    reply = response(request, lobby_payload(lobby))
                    broadcast(lobby, lobby_event(lobby, 3000, lobbyPlayer=player), exclude=writer)
            elif port == 8190 and path in {"/lobby/match/join", "/lobby/match/leave"}:
                if active_lobby is None:
                    reply = response(request, {}, "No active lobby")
                else:
                    queues = active_lobby["matchQueues"]
                    if path == "/lobby/match/join":
                        number = request.get("matchQueueNum")
                        mode = request.get("spectateMode")
                        if (type(number) is not int
                                or not 0 <= number < active_lobby["lobbyData"]["numOfMatches"]
                                or type(mode) is not int):
                            writer.write(frame(response(request, {}, "Invalid match queue")))
                            await writer.drain()
                            continue
                        remove_from_queue(active_lobby, active_queue, account["pid"])
                        queue = queues.setdefault(str(number), {"0": [], "1": []})
                        queue["0"].append(
                            {"pid": account["pid"], "ready": False, "spectateMode": mode}
                        )
                    else:
                        remove_from_queue(active_lobby, active_queue, account["pid"])
                        number = None
                    active_queue = number
                    reply = response(request, {})
                    notification = lobby_event(active_lobby, 3050, matchQueues=queues)
            elif port == 8190 and path in {
                "/lobby/match/set/ready", "/lobby/match/cancel/ready"
            }:
                if active_lobby is None or active_queue is None:
                    reply = response(request, {}, "No active match queue")
                else:
                    pid = account["pid"]
                    queue = active_lobby["matchQueues"][str(active_queue)]
                    player = next(entry for entry in queue["0"] if entry["pid"] == pid)
                    ready = path == "/lobby/match/set/ready"
                    changed = player["ready"] != ready
                    player["ready"] = ready
                    reply = response(request, {})
                    notification = lobby_event(active_lobby, 3051, pid=pid, ready=ready)
                    if changed and ready:
                        start_notification = start_lobby_match(
                            frontend, active_lobby, active_queue, queue
                        )
            elif port == 8190 and path == "/lobby/set/playerdata" and active_lobby is not None:
                data = request.get("playerData")
                if isinstance(data, str):
                    active_lobby["lobbyPlayers"][active_slot]["playerData"] = data
                    reply = response(request, {})
                    notification = lobby_event(active_lobby, 3003, pid=account["pid"],
                                               playerData=data)
                else:
                    reply = response(request, {}, "Invalid player data")
            elif port == 8190 and path == "/lobby/message" and active_lobby is not None:
                message = request.get("msg")
                metadata = request.get("metadata", "")
                if isinstance(message, str) and isinstance(metadata, str):
                    reply = {"path": "cmd", "code": 1031, "msg": {
                        "type": 3, "groupId": "", "senderName": account["displayName"],
                        "from": account["pid"], "to": active_lobby["lobbyData"]["lobbyId"],
                        "msg": message, "metadata": metadata, "ts": time.time_ns() // 1_000_000,
                    }}
                    broadcast(active_lobby, reply, exclude=writer)
                else:
                    reply = response(request, {}, "Invalid lobby message")
            elif port == 8190 and path == "/lobby/search":
                page, size = request.get("page", 0), request.get("pageSize", 30)
                if type(page) is not int or page < 0 or type(size) is not int or size < 1:
                    reply = response(request, {}, "Invalid lobby search page")
                else:
                    rooms = [
                        {**lobby["lobbyData"], "playerCnt": len(lobby["lobbyPlayers"]),
                         "invitedPlayerCnt": 0}
                        for lobby in lobbies.values()
                    ]
                    reply = response(request, {"lobbyList": rooms[page * size:(page + 1) * size]})
            elif port == 8190 and path == "/lobby/leave":
                if active_lobby is None:
                    reply = response(request, {}, "No active lobby")
                else:
                    leave_lobby(lobbies, active_lobby, active_slot, active_queue)
                    active_lobby = None
                    active_slot = None
                    active_queue = None
                    reply = response(request, {})
            elif path in INITIAL_DATA:
                reply = response(request, INITIAL_DATA[path])
            else:
                reply = response(request, {}, "Unsupported command")

            if reply.get("result", 0):
                LOG.warning("TCP %s rejected %s counter=%s reason=%s",
                            port, path, request["counter"], reply["error"]["text"])
            else:
                LOG.info("TCP %s accepted %s counter=%s", port, path, request["counter"])
            writer.write(frame(reply))
            if notification is not None:
                broadcast(active_lobby, notification)
            if start_notification is not None:
                broadcast(active_lobby, start_notification)
            await writer.drain()
    except asyncio.IncompleteReadError as error:
        if error.partial:
            LOG.warning("TCP %s incomplete frame: received %s of %s bytes",
                        port, len(error.partial), error.expected)
    except ConnectionError as error:
        LOG.info("TCP %s connection ended: %s", port, type(error).__name__)
    except ValueError as error:
        LOG.warning("TCP %s invalid frame: %s", port, type(error).__name__)
    finally:
        if active_lobby is not None:
            leave_lobby(lobbies, active_lobby, active_slot, active_queue)
        LOG.info("TCP %s disconnected from %s", port, peer)
        writer.close()
        try:
            await writer.wait_closed()
        except ConnectionError:
            pass


async def main(game_test=False, *, port=25000, tls_context=None, arena=None,
               local_arena=False, bind_host="127.0.0.1", advertise_host=None):
    if game_test:
        LOG.info("Game test mode: incoming credentials are not validated")
    with FrontendServer((bind_host, port), FrontendHandler) as frontend:
        frontend.tls_context = tls_context
        frontend.advertise_host = advertise_host
        if local_arena:
            arena = {**arena, "tcp_host": frontend.public_host, "udp_host": frontend.public_host}
        frontend.arena = arena
        lobbies = {}
        handler = partial(handle_client, game_test=game_test, frontend=frontend, lobbies=lobbies)
        async with (
            await asyncio.start_server(handler, bind_host, 8090) as messaging,
            await asyncio.start_server(handler, bind_host, 8190) as lobby,
        ):
            scheme = "https" if tls_context else "http"
            LOG.info("Listening on %s://%s:%s and TCP :8090/:8190",
                     scheme, bind_host, frontend.server_port)
            async with AsyncExitStack() as stack:
                if local_arena:
                    await stack.enter_async_context(
                        serve_arena(frontend, arena["tcp_port"], arena["udp_port"])
                    )
                with ExitStack() as listeners:
                    if local_arena and tls_context is not None:
                        nwayplay = listeners.enter_context(
                            FrontendServer((bind_host, 7080), FrontendHandler)
                        )
                        nwayplay.tls_context = tls_context
                        nwayplay.nwayplay_frontend = frontend
                        frontend.local_nwayplay = True
                        listeners.enter_context(serve_http(nwayplay))
                        LOG.info("NWayPlay HTTPS login on %s:7080", bind_host)
                    listeners.enter_context(serve_http(frontend))
                    await asyncio.gather(messaging.serve_forever(), lobby.serve_forever())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=25000)
    parser.add_argument("--bind-host", default="127.0.0.1",
                        help="IPv4 interface for the local listeners")
    parser.add_argument("--advertise-host",
                        help="IPv4 address or DNS name sent to clients")
    parser.add_argument("--cert", help="PEM certificate for the local HTTPS listener")
    parser.add_argument("--key", help="PEM private key for the local HTTPS listener")
    parser.add_argument("--arena-host", help="Host of a compatible arena server")
    parser.add_argument("--local-arena", action="store_true",
                        help="Enable the experimental local arena handshake")
    parser.add_argument("--arena-tcp-port", type=int)
    parser.add_argument("--arena-udp-port", type=int)
    parser.add_argument("--game-test", action="store_true",
                        help="Use a synthetic local account without validating the incoming token")
    args = parser.parse_args()
    if args.local_arena:
        if args.arena_host is not None:
            parser.error("--local-arena cannot be combined with --arena-host")
        if args.arena_tcp_port is None:
            args.arena_tcp_port = 26000
        if args.arena_udp_port is None:
            args.arena_udp_port = 26000
    if args.bind_host == "0.0.0.0" and not args.advertise_host:
        parser.error("--bind-host 0.0.0.0 requires --advertise-host")
    arena_ports = (args.arena_tcp_port, args.arena_udp_port)
    if args.arena_host is not None or any(port is not None for port in arena_ports):
        if not (args.arena_host or args.local_arena) or not all(port is not None and 1 <= port <= 65535
                                          for port in arena_ports):
            parser.error("--arena-host requires valid --arena-tcp-port and --arena-udp-port")
    if bool(args.cert) != bool(args.key):
        parser.error("--cert and --key must be supplied together")
    context = None
    if args.cert:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(args.cert, args.key)
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(message)s")
    arena = None
    if args.arena_host or args.local_arena:
        arena = {
            "tcp_host": args.arena_host, "tcp_port": args.arena_tcp_port,
            "udp_host": args.arena_host, "udp_port": args.arena_udp_port,
            "ws_host": "", "ws_port": 0,
        }
    try:
        asyncio.run(main(args.game_test, port=args.port, tls_context=context, arena=arena,
                         local_arena=args.local_arena, bind_host=args.bind_host,
                         advertise_host=args.advertise_host))
    except KeyboardInterrupt:
        pass
