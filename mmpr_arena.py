"""Local MMPR arena connection and loading handshake."""

import asyncio
import logging
import secrets
import struct
import time
from contextlib import asynccontextmanager
from fractions import Fraction


LOG = logging.getLogger("mmpr.arena")
HEADER = struct.Struct("<II")
PING = 0x383C3669
PONG = 0x3279A157
JOIN = 0x38419928
JOIN_REPLY = 0x5F81B0CE
NETWORK_SELECTION = 0x7F490918
START_LOADING = 0x553092AC
LOADING_PROGRESS = 0x67FE5DC2
START_ROUND = 0x25F873A2
SERVER_FRAME = 0x7F4ACD0D
PLAYER_ACTION = 0x1288C4F7
ROUND_REPORT = 0x3A0AAB67
ROUND_END = 0x37666327
FINISH_POST_MATCH = 0x51F40704
POST_MATCH_FINISHED = 0x086C8744
POST_MATCH_EXIT = 2
NATURAL_DRAW = 100
DESYNC_DRAW = 101
ACTION_HEADER = struct.Struct("<hhhqhh")
TCP_RELAY = 0
INPUT_DELAY = 4
ROUND_START_DELAY_MS = 2000
FRAME_INTERVAL_SECONDS = 0.2


def frame(command, payload):
    return HEADER.pack(HEADER.size + len(payload), command) + payload


def join_identity(payload):
    fields = []
    offset = 0
    for _ in range(2):
        if offset + 2 > len(payload):
            raise ValueError("Incomplete identity length")
        length, = struct.unpack_from("<H", payload, offset)
        offset += 2
        end = offset + length
        if not length or end > len(payload):
            raise ValueError("Incomplete identity")
        fields.append(payload[offset:end].decode("ascii"))
        offset = end
    return tuple(fields)


class ArenaSession:
    def __init__(self, players, round_format):
        self.players = players
        self.wins_needed = {2: 2, 3: 3}.get(round_format, 1)
        self.writers = {}
        self.loaded = set()
        self.round_clock = None
        self.round_id = 0
        self.round_start = 0
        self.round_reports = {}
        self.wins = [0, 0]
        self.finished = False
        self.exit_sent = False

    def send(self, payload, *, exclude=None):
        for writer in self.writers.values():
            if writer is not exclude and not writer.is_closing():
                writer.write(payload)

    async def tick_round(self, start):
        await asyncio.sleep(max(0, start - time.monotonic()))
        self.send(frame(SERVER_FRAME, struct.pack("<qi", 0, 0)))
        while True:
            await asyncio.sleep(FRAME_INTERVAL_SECONDS)
            elapsed = int((time.monotonic() - start) * 1_000_000)
            self.send(frame(SERVER_FRAME, struct.pack("<qi", elapsed, elapsed * 60 // 1_000_000)))

    def set_loaded(self, pid):
        self.loaded.add(pid)
        if len(self.loaded) == 2 and self.round_clock is None and not self.finished:
            self.start_round()

    def start_round(self):
        now_ms = time.time_ns() // 1_000_000
        self.round_start = time.monotonic() + ROUND_START_DELAY_MS / 1000
        self.send(frame(START_ROUND, struct.pack(
            "<iiqq", self.round_id, secrets.randbits(31), now_ms, now_ms + ROUND_START_DELAY_MS,
        )))
        self.round_clock = asyncio.create_task(self.tick_round(self.round_start))

    def report_round(self, pid, scores):
        if self.finished or self.round_clock is None or time.monotonic() < self.round_start:
            return None
        self.round_reports.setdefault(pid, scores)
        if len(self.round_reports) < 2:
            return None
        reports = list(self.round_reports.values())
        self.round_reports.clear()
        self.round_clock.cancel()
        self.round_clock = None
        if reports[0] != reports[1]:
            result = DESYNC_DRAW
        elif scores[0] == scores[1]:
            result = NATURAL_DRAW
        else:
            result = int(scores[1] > scores[0])
            self.wins[result] += 1
        self.finished = result >= 100 or max(self.wins) >= self.wins_needed
        return result


def round_health(payload):
    offset = 0

    def read(fmt):
        nonlocal offset
        values = struct.unpack_from(fmt, payload, offset)
        offset += struct.calcsize(fmt)
        return values[0] if len(values) == 1 else values

    def skip_stats():
        nonlocal offset
        for _ in range(read("<H")):
            length = read("<H")
            offset += length
            read("<i")

    if read("<H") != 2:
        raise ValueError("Expected two players in the round report")
    scores = []
    for _ in range(2):
        count = read("<H")
        if not 1 <= count <= 3:
            raise ValueError("Invalid team size in round report")
        health = [read("<i") for _ in range(count)]
        if read("<H") != count:
            raise ValueError("Invalid maximum health count")
        maximum = [read("<i") for _ in range(count)]
        if any(capacity <= 0 or not 0 <= hp <= capacity for hp, capacity in zip(health, maximum)):
            raise ValueError("Invalid team health in round report")
        scores.append(Fraction(sum(health), sum(maximum)))
        skip_stats()
    skip_stats()
    frame_number = read("<i")
    if offset != len(payload) or frame_number < 0:
        raise ValueError("Invalid round report length or frame")
    return tuple(scores)


def valid_player_action(payload, slot):
    if len(payload) < ACTION_HEADER.size:
        return False
    _, _, action_slot, _, _, count = ACTION_HEADER.unpack_from(payload)
    return action_slot == slot and count >= 0 and len(payload) == ACTION_HEADER.size + count * 4


async def handle_arena(reader, writer, *, frontend, udp_port, sessions=None):
    if sessions is None:
        sessions = {}
    joined = False
    session = None
    match_id = None
    observed_commands = set()
    peer = writer.get_extra_info("peername")
    try:
        while True:
            header = await asyncio.wait_for(reader.readexactly(HEADER.size), timeout=30)
            size, command = HEADER.unpack(header)
            if not HEADER.size <= size <= 65536:
                raise ValueError("Invalid arena frame length")
            payload = await asyncio.wait_for(reader.readexactly(size - HEADER.size), timeout=5)
            if command == PING and len(payload) == 8:
                timestamp = struct.pack("<Q", time.time_ns() // 1000)
                writer.write(frame(PONG, payload + timestamp))
            elif command == JOIN and not joined:
                match_id, pid = join_identity(payload)
                with frontend.accounts_lock:
                    assignment = frontend.poll_match(pid)
                if match_id == "0" or assignment["match_id"] != match_id:
                    LOG.warning("Arena join rejected for %s: no matching assignment", peer)
                    return
                players = assignment.get("match", {}).get("pid_slots", [pid])
                slot = players.index(pid)
                session = sessions.get(match_id)
                if session is None:
                    match = assignment.get("match", {})
                    session = ArenaSession(players, match.get("match_settings", {}).get("format"))
                    sessions[match_id] = session
                if pid in session.writers:
                    LOG.warning("Arena join rejected for %s: slot already connected", peer)
                    return
                session.writers[pid] = writer
                joined = True
                LOG.info("Arena join accepted for match %s slot=%s from %s", match_id, slot, peer)
                writer.write(frame(JOIN_REPLY, struct.pack("<IIII", slot, 0, 6, udp_port)))
                if len(players) == 2 and len(session.writers) == 2:
                    bootstrap = frame(NETWORK_SELECTION, struct.pack("<II", TCP_RELAY, INPUT_DELAY))
                    bootstrap += frame(START_LOADING, b"")
                    session.send(bootstrap)
                    LOG.info("Arena match %s selected TCP relay and requested loading", match_id)
            elif joined and command == LOADING_PROGRESS and len(payload) == 4:
                progress, = struct.unpack("<i", payload)
                LOG.info("Arena match %s slot=%s loading progress=%s", match_id, slot, progress)
                if progress == 100:
                    was_running = session.round_clock is not None
                    session.set_loaded(pid)
                    if not was_running and session.round_clock is not None:
                        LOG.info("Arena match %s starting round 0", match_id)
            elif joined and command == PLAYER_ACTION and session.round_clock is not None:
                if valid_player_action(payload, slot):
                    session.send(frame(command, payload), exclude=writer)
            elif joined and command == ROUND_REPORT:
                try:
                    scores = round_health(payload)
                except (ValueError, struct.error) as error:
                    LOG.warning("Arena match %s rejected round report from slot %s: %s",
                                match_id, slot, error)
                    continue
                result = session.report_round(pid, scores)
                if result is None:
                    continue
                if session.finished:
                    winner = result if result in (0, 1) else None
                    with frontend.accounts_lock:
                        frontend.finish_match(match_id, session.players, winner)
                    session.send(frame(ROUND_END, struct.pack("<?i", True, result)))
                else:
                    session.send(frame(ROUND_END, struct.pack("<?i", False, result)))
                    session.round_id += 1
                    session.start_round()
                LOG.info("Arena match %s round result=%s finished=%s",
                         match_id, result, session.finished)
            elif (joined and session.finished and command == FINISH_POST_MATCH
                  and len(payload) == 4 and not session.exit_sent):
                session.exit_sent = True
                session.send(frame(POST_MATCH_FINISHED, struct.pack("<i", POST_MATCH_EXIT)))
            else:
                if command not in observed_commands and len(observed_commands) < 64:
                    observed_commands.add(command)
                    LOG.info("Arena TCP %s command=0x%08x size=%s", peer, command, size)
                continue
            await writer.drain()
    except asyncio.IncompleteReadError:
        pass
    except (OSError, TimeoutError, ValueError) as error:
        LOG.info("Arena TCP %s ended: %s", peer, error)
    finally:
        if joined:
            session.writers.pop(pid, None)
            session.loaded.discard(pid)
            if session.round_clock is not None:
                session.round_clock.cancel()
                session.round_clock = None
                for participant in session.writers.values():
                    participant.close()
            if not session.writers:
                sessions.pop(match_id, None)
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:
            pass


class ArenaDatagrams(asyncio.DatagramProtocol):
    def __init__(self):
        self.peers = set()

    def datagram_received(self, data, addr):
        if addr not in self.peers and len(self.peers) < 128:
            self.peers.add(addr)
            LOG.info("Arena UDP first datagram from %s, %s bytes", addr, len(data))


@asynccontextmanager
async def serve_arena(frontend, tcp_port, udp_port):
    bind_host = frontend.server_address[0]
    loop = asyncio.get_running_loop()
    sessions = {}
    transport, _ = await loop.create_datagram_endpoint(
        ArenaDatagrams, local_addr=(bind_host, udp_port)
    )
    try:
        async def handler(reader, writer):
            await handle_arena(reader, writer, frontend=frontend, udp_port=udp_port,
                               sessions=sessions)

        async with await asyncio.start_server(handler, bind_host, tcp_port):
            LOG.info("Local arena handshake on TCP %s and UDP %s", tcp_port, udp_port)
            yield
    finally:
        transport.close()
