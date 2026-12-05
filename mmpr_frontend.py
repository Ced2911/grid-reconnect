"""Local MMPR HTTP frontend for startup, profiles and matchmaking requests."""

import hashlib
import json
import logging
import secrets
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from mmpr_http_common import HttpLogging, HttpServerTLS


LOCAL_TOKEN = "mmpr-local-test"
MATCH_TIMEOUT = 180
SEASON_INTERVAL = 30 * 86400
STARTUP_DATA = {
    "/data/league": {"leagues": []},
    "/data/message": {"messages": []},
    "/data/hero_level": {"hero_levels": []},
    "/platform/verify_dlc": {"owned_list": ["1110100","1117450","1120460","1120461","1136310","1136311","1136312","1136313","1147380","1147381","1147382","1147383","1331010","1331011","1331020","1331021","1605840","1605870","1605871","1605872","1605873","1711030","1711031","1711032","1711033"]},
    "/platform/get_pids": {},
    "/platform/get_platform_ids": {},
}


class FrontendServer(HttpServerTLS, ThreadingHTTPServer):
    arena = None
    nwayplay_frontend = None
    local_nwayplay = False
    on_lobby_result = None

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.advertise_host = None
        self.accounts = {}
        self.accounts_lock = threading.Lock()
        self.nwayplay_keys_changed = threading.Condition(self.accounts_lock)
        self.nwayplay_key_owners = {}
        self.searches = {}
        self.matches = {}
        self.pending_lobby_matches = {}
        self.match_lobbies = {}
        self.completed_matches = {}

    @property
    def public_host(self):
        return self.advertise_host or self.server_address[0]

    def reserve_lobby_match(self, lobby_id, players, queue_number=None):
        if self.arena is None or any(self.poll_match(pid)["match_id"] != "0" for pid in players):
            return None
        now = time.monotonic()
        self.pending_lobby_matches = {
            code: pending for code, pending in self.pending_lobby_matches.items()
            if pending[0] > now
        }
        code = str(uuid.uuid4())
        self.pending_lobby_matches[code] = (now + MATCH_TIMEOUT, lobby_id, tuple(players), queue_number)
        return code

    def cancel_match(self, pid):
        self.searches.pop(pid, None)
        match = self.matches.get(pid)
        if match:
            self.match_lobbies.pop(match[1]["match_id"], None)
            for player in match[1]["match"]["pid_slots"]:
                self.matches.pop(player, None)

    def finish_match(self, match_id, players, winner):
        now = time.monotonic()
        self.completed_matches = {
            key: value for key, value in self.completed_matches.items() if value[0] > now
        }
        lobby = self.match_lobbies.pop(match_id, None)
        self.completed_matches[match_id] = (now + 600, tuple(players), winner, lobby)
        for pid in players:
            assignment = self.matches.get(pid)
            if assignment and assignment[1]["match_id"] == match_id:
                self.matches.pop(pid)
    def publish_lobby_result(self, match_id):
        with self.accounts_lock:
            completed = self.completed_matches.get(match_id)
            if completed is None:
                return
            deadline, players, winner, lobby = completed
            if lobby is None:
                return
            self.completed_matches[match_id] = (deadline, players, winner, None)
        if self.on_lobby_result is not None:
            self.on_lobby_result(lobby, players)

    def poll_match(self, pid):
        match = self.matches.get(pid)
        if match and match[0] > time.monotonic():
            return match[1]
        if match:
            self.cancel_match(pid)
        return {"match_id": "0"}

    def find_match(self, pid, request):
        now = time.monotonic()
        for player, (deadline, _, _) in list(self.searches.items()):
            if deadline <= now:
                del self.searches[player]
        for player, (deadline, _) in list(self.matches.items()):
            if deadline <= now:
                self.cancel_match(player)
        if pid in self.matches or self.arena is None:
            return
        settings = request.get("match_settings", {})
        join_code = request.get("join_code")
        lobby_match = None
        if request["match_type"].upper() == "LOBBY":
            lobby_match = self.pending_lobby_matches.get(join_code)
            if lobby_match is None or lobby_match[0] <= now or pid not in lobby_match[2]:
                return
        key = (request["match_type"], join_code, settings)
        profile = {
            "pid": pid, "channel_id": pid, "profile": dict(self.accounts[pid]["profile"]),
            "market": request.get("market", ""), "team": request["team"],
            "match_type": request["match_type"], "match_settings": settings,
            "is_rematch": request.get("rematch") is True, "is_spectator": False,
            "join_code": request.get("join_code") or "",
        }
        self.searches[pid] = (now + MATCH_TIMEOUT, key, profile)
        opponent = next((player for player, (_, criteria, _) in self.searches.items()
                         if player != pid and criteria == key), None)
        if opponent is None:
            return
        players = list(lobby_match[2]) if lobby_match else [opponent, pid]
        match_id = str(uuid.uuid4())
        match = {
            "id": match_id, "create_type": request["match_type"],
            "match_settings": settings, "pid_slots": players,
            "arena": {"healthy": True, **self.arena},
            "code": None if lobby_match else join_code, "lobby_id": None,
            "game_result": -1,
            "rollback_limit_info": {
                "consecutive_in_row_millisec": 1000, "rollback_limit_count": 1,
                "rollback_limit_frames": 70,
            },
            "rematch": request.get("rematch") is True, "state": 0,
            "timestamp": int(time.time()),
            "profiles": {player: self.searches.pop(player)[2] for player in players},
        }
        assignment = (now + MATCH_TIMEOUT, {
            "match_id": match_id, "result": 0, "rsa_priv": None, "rsa_pub": None,
            "match": match,
        })
        for player in players:
            self.matches[player] = assignment
        if lobby_match:
            self.match_lobbies[match_id] = (lobby_match[1], lobby_match[3])
            del self.pending_lobby_matches[join_code]


class FrontendHandler(HttpLogging, BaseHTTPRequestHandler):
    def frontend_url(self):
        scheme = "https" if self.server.tls_context else "http"
        return f"{scheme}://{self.server.public_host}:{self.server.server_port}"

    def do_GET(self):
        path = urlsplit(self.path).path
        if path != "/auth/version":
            self.send_json(404, {"result": -1})
            return
        settings = {
            "countrycode": "us",
            "servercheck": "False",
            "servercheckmessage": "",
            "patchInfoURL": "",
            "developmentMode": "False",
            "Build": {"gameZone": "FUNCTION_QA"},
            "GamePlay": {},
            "Connection": {
                "frontendServer": self.frontend_url(),
                "notificationServer": "",
                "nwayplayServer": f"https://{self.server.public_host}:7080",
                "spectatorServer": "",
            },
            "Patch": {"patchInfoURL": "", "patchCheckType": "None",
                      "patchCheckSize": 0, "patchShowSize": False},
            "branch": "",
            "patch_version": "",
            "compatible_patch_version": 0,
            "ironSourceAppID": {},
        }
        self.send_json(200, {"result": 0, "blacklisted_content": [], "market_url": "",
                             "settings": json.dumps(settings)})

    def do_POST(self):
        path = urlsplit(self.path).path
        nwayplay = self.server.nwayplay_frontend
        if (nwayplay is not None and path != "/login") or (
            nwayplay is None and path not in STARTUP_DATA and path not in {
            "/auth/get_pid", "/auth/login", "/season/info", "/season/start", "/season/end",
            "/status/maintenance", "/nwayplay/login_key", "/user/sync_client_data", "/user/get_user",
            "/analytics/add", "/leaderboard/get_leaderboard", "/match/find",
            "/user/set_crossplay",
            "/match/poll", "/match/cancel", "/match/get_match_result",
        }):
            logging.info("Unhandled HTTPS POST route on port %s: %s",
                         self.server.server_port, path)
            self.send_json(404, {"result": -1})
            return
        length = self.headers.get("Content-Length", "")
        if not length.isascii() or not length.isdecimal() or len(length) > 7:
            self.send_json(400, {"result": -1})
            return
        size = int(length)
        if size > 1 << 20:
            self.send_json(413, {"result": -1})
            return
        body = self.rfile.read(size)
        if path in {"/login", "/auth/get_pid", "/nwayplay/login_key"}:
            logging.info("HTTP request %r bytes=%s", path, len(body))
        else:
            logging.info("HTTP request %r body=%r", self.path, body)
        if len(body) != size:
            self.send_json(400, {"result": -1})
            return
        try:
            request = json.loads(body)
        except (ValueError, RecursionError):
            request = None
        if not isinstance(request, dict):
            self.send_json(400, {"result": -1})
            return
        if nwayplay is not None:
            status, reply = self.nwayplay_login(nwayplay, request)
        else:
            with self.server.accounts_lock:
                status, reply = self.local_post(path, request)
        self.send_json(status, reply)
        if path == "/match/get_match_result" and reply["result"] == 0:
            self.server.publish_lobby_result(request["match_id"])

    def nwayplay_login(self, frontend, request):
        digest = self.nwayplay_key_digest(request.get("loginkey"))
        if digest is None:
            return 401, {"result": -1}
        with frontend.nwayplay_keys_changed:
            # The game starts the platform key-registration request asynchronously.
            if not frontend.nwayplay_keys_changed.wait_for(
                lambda: digest in frontend.nwayplay_key_owners, timeout=3
            ):
                return 401, {"result": -1}
            pid = frontend.nwayplay_key_owners[digest]
            token = frontend.accounts[pid]["token"]
        return 200, {
            "result": 0, "pid": pid, "accessToken": token,
            "domainList": [
                {"name": "message_tcp", "host": frontend.public_host, "port": 8090},
                {"name": "lobby_tcp", "host": frontend.public_host, "port": 8190},
            ],
        }

    @staticmethod
    def nwayplay_key_digest(key):
        if isinstance(key, str) and 0 < len(key) <= 4096:
            return hashlib.sha256(key.encode("utf-8", "surrogatepass")).digest()
        return None

    def create_account(self, pid, now):
        account = {
            "token": secrets.token_hex(24),
            "login_key": secrets.token_hex(24),
            "nwayplay_key": secrets.token_hex(24),
            "created": now,
            "profile": {"name": "Local player", "banner": 0, "icon": 0, "country": ""},
            "sync_version": 0,
        }
        self.server.accounts[pid] = account
        return account

    def local_post(self, path, request):
        now = int(time.time())
        if path == "/status/maintenance":
            return 200, {"result": 0, "server_time": now, "maintenance": None,
                         "data": {"maintenance": None}}
        pid = request.get("pid")
        if path == "/auth/get_pid":
            channel, channel_id = request.get("channel"), request.get("channel_id")
            if not all(isinstance(value, str) and 0 < len(value) <= 512
                       for value in (channel, channel_id)):
                return 400, {"result": -1}
            identity = json.dumps([channel.lower(), channel_id])
            pid = uuid.uuid5(uuid.NAMESPACE_URL, "mmpr-local:" + identity).hex
            account = self.server.accounts.get(pid)
            if account is None:
                account = self.create_account(pid, now)
                account["require_login_key"] = True
            return 200, {"result": 0, "data": {
                "pid": pid, "login_key": account["login_key"],
                "nwayplay_login_key": account["nwayplay_key"], "user_level": 1,
            }}
        if path == "/platform/verify_dlc" and not pid and not request.get("access_token"):
            return 200, {"result": 0, "server_time": now, "data": STARTUP_DATA[path]}
        if not isinstance(pid, str) or not pid:
            return 400, {"result": -1}
        account = self.server.accounts.get(pid)
        if path == "/auth/login":
            if account is None:
                account = self.create_account(pid, now)
            if account.get("require_login_key") and request.get("login_key") != account["login_key"]:
                return 401, {"result": -1}
            digest = self.nwayplay_key_digest(account["nwayplay_key"])
            self.server.nwayplay_key_owners[digest] = pid
            self.server.nwayplay_keys_changed.notify_all()
            return 200, {"result": 0, "data": {
                "pid": pid, "access_token": account["token"],
                "login_key": account["login_key"], "compatible_patch_version": -1,
                "need_update_nwayplay_login_key": self.server.local_nwayplay,
                "nwayplay_link": True,
                "nwayplay_login_key": account["nwayplay_key"], "server_time": now,
            }}
        if account is None or request.get("access_token") != account["token"]:
            return 401, {"result": -1}

        reply = {"result": 0, "access_token": account["token"], "server_time": now}
        if path == "/nwayplay/login_key":
            digest = self.nwayplay_key_digest(request.get("nwayplay_login_key"))
            if not self.server.local_nwayplay or digest is None:
                return 400, {"result": -1}
            owners = self.server.nwayplay_key_owners
            if owners.get(digest, pid) != pid:
                return 409, {"result": -1}
            previous = account.get("registered_nwayplay_key")
            issued = self.nwayplay_key_digest(account["nwayplay_key"])
            if previous is not None and previous != issued:
                owners.pop(previous, None)
            owners[digest] = pid
            account["registered_nwayplay_key"] = digest
            self.server.nwayplay_keys_changed.notify_all()
            return 200, reply
        season_id = now - now % SEASON_INTERVAL
        season_info = {
            "min_show_league": 0, "reward_banners": [], "reward_rank": 0,
            "season_interval": SEASON_INTERVAL, "season_leaderboard": 1,
            "season_now": season_id, "season_number": 1,
            "season_prev": 0, "top_shown_count": 0,
        }
        user_stats = {
            "league_id": 0, "rank": 0, "trophies": 0, "user_level": 1,
            "latest_season_id": season_id, "latest_season_played": 0,
        }
        previous_season = {
            "leaderboard_id": 0, "league_id": 0, "rank": 0, "reward_name": "",
            "season_end_claimed": True, "timestamp": 0, "trophies": 0,
        }
        if path in STARTUP_DATA:
            reply["data"] = STARTUP_DATA[path]
        elif path == "/season/info":
            reply["data"] = season_info
        elif path == "/season/start":
            reply["data"] = {"season_id": season_id, "season_info": season_info,
                             "user_stats": user_stats}
        elif path == "/season/end":
            reply["data"] = {"previous_season": previous_season, "season_info": season_info,
                             "user_stats": user_stats}
        elif path == "/user/sync_client_data":
            data = request.get("data")
            if not isinstance(data, dict):
                return 400, {"result": -1}
            versions = data.get("versions")
            version = versions.get("sync_version", 0) if isinstance(versions, dict) else 0
            if type(version) is not int or version < 0:
                return 400, {"result": -1}
            stale = version < account["sync_version"]
            if not stale:
                profile = data.get("profile_data")
                if isinstance(profile, dict):
                    for field, current in account["profile"].items():
                        value = profile.get(field)
                        if type(value) is type(current):
                            account["profile"][field] = value
                account["sync_version"] = version + 1
            reply.update(stale=stale, sync_version=account["sync_version"])
        elif path == "/user/get_user":
            reply.update(in_placement=False, popups=[], data={
                "_id": pid, "pid": pid, "profile": dict(account["profile"]),
                "continent_code": "", "country_code": "", "time_zone": "",
                "time_created": account["created"], "data_version": account["sync_version"],
                "match_version": 0, "heroes": {}, "play_stats": {},
                "previous_season": previous_season,
                "pvp_info": {"crossplay_enabled": account.get("crossplay_enabled", True),
                             "season_history": {}},
                "recent_played": [], "user_stats": user_stats,
            })
        elif path == "/user/set_crossplay":
            enabled = request.get("crossplay_enabled")
            if type(enabled) is not bool:
                return 400, {"result": -1}
            account["crossplay_enabled"] = enabled
        elif path == "/leaderboard/get_leaderboard":
            reply["data"] = {"leaderboard_items": [], "player_position": 0, "relative_items": []}
        elif path == "/match/find":
            if (not isinstance(request.get("match_type"), str)
                    or not isinstance(request.get("team"), dict)
                    or not isinstance(request.get("match_settings", {}), dict)
                    or not isinstance(request.get("join_code"), (str, type(None)))):
                return 400, {"result": -1}
            self.server.find_match(pid, request)
            reply["data"] = {"timeout": MATCH_TIMEOUT}
        elif path == "/match/poll":
            data = self.server.poll_match(pid)
            reply["data"] = data
            if data["match_id"] == "0":
                reply.update(pid=pid, url=self.frontend_url() + "/",
                             msg="Match not assigned to user")
        elif path == "/match/cancel":
            self.server.cancel_match(pid)
            reply["msg"] = "success"
        elif path == "/match/get_match_result":
            match_id = request.get("match_id")
            completed = self.server.completed_matches.get(match_id) if isinstance(match_id, str) else None
            if not completed or completed[0] <= time.monotonic() or pid not in completed[1]:
                return 200, {**reply, "result": -1}
            _, players, winner, _ = completed
            _, user = self.local_post("/user/get_user", request)
            result = dict.fromkeys((
                "bonus_bar", "bonus_save", "bonus_trophies", "league_change", "league_id",
                "league_used", "opponent_medal_change", "pid", "placement_result",
                "pvp_trophies", "selection_result", "trophies_delta",
            ))
            result.update(heroes={}, global_match_result=4 if winner is None else winner,
                          user_match_result=0 if winner is None else 1 + (players[winner] != pid))
            user_info_keys = ("heroes", "pid", "play_stats", "profile", "pvp_info",
                              "recent_played", "user_stats")
            reply["data"] = {
                "in_placement": False, "match_result": result, "opponent_league": 0,
                "opponent_rank": 0, "opponent_trophies": 0, "rematch_available": False,
                "user_info": {key: user["data"][key] for key in user_info_keys},
            }
        return 200, reply
