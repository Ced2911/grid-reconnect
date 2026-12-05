# MMPR Server

Run the commands from the `server` directory in PowerShell. Python 3.11 or newer is sufficient. Choose a mode and run its command in a single terminal. On Linux, replace `python` with `python3` if needed and use `./` instead of `.\` in paths.

## Implementation checklist

Checked items indicate functionality present in the code, including experimental features; they do not imply full compatibility with the official service.

- [x] Local HTTP/HTTPS frontend and TCP lobby/messaging listeners.
- [x] Local authentication, synthetic test account, and NWayPlay login support.
- [x] Startup data and basic profile data storage and synchronization in memory.
- [x] Lobby creation, search, join/leave, messages, player data, and ready state.
- [x] Basic match search, polling, cancellation, and assignment to a configured arena.
- [x] Experimental local arena: client loading, round start, game clock, and TCP command relay.
- [x] Round-report comparison, subsequent rounds, and local match results.
- [x] HTTPS/TCP capture proxies and port 7080 TLS relay.
- [x] Windows/Linux certificate import and hosts-file setup documentation.
- [ ] Ranked mode.
- [ ] Casual mode.
- [ ] Player profile display.
- [ ] Rematch support.
- [ ] Ranking progression and populated leaderboards (currently empty).
- [ ] Persistent account, profile, and match storage across server restarts.
- [ ] Full gameplay and protocol compatibility beyond the experimental arena and implemented routes.

## Local emulation

The [local server](mmpr_server.py) starts the [HTTP frontend](mmpr_frontend.py) on `127.0.0.1:25000`, as well as lobby and messaging TCP services on ports 8090 and 8190.

```powershell
python .\mmpr_server.py
```

Check the frontend from another terminal:

```powershell
Invoke-RestMethod http://127.0.0.1:25000/auth/version
```

If the client expects HTTPS, start the frontend with the local PEM certificate and key. The client must trust the certificate; see the instructions below.

```powershell
python .\mmpr_server.py --cert .\cert.pem --key .\key.pem
```

The `--game-test` option enables a local test with a client that presents a different token. This mode uses a synthetic account.

If you have a compatible arena server, add `--arena-host`, `--arena-tcp-port`, and `--arena-udp-port` to the server command to enable match assignments. This project provides the frontend and lobby prototype; combat requires an arena server.

## Experimental local arena

From the `server` directory, start the server with the arena on the loopback interface:

```powershell
python .\mmpr_server.py --local-arena --cert .\cert.pem --key .\key.pem
```

When both clients join the arena, the prototype selects the TCP relay and requests loading. Once both report 100%, it starts the first round, sends the game clock, and relays commands. At the end of the round, the arena compares both clients' reports, then starts the next round or publishes a local result. Rematches and ranking progression are not yet implemented. TCP and UDP ports default to 26000 and can be changed with `--arena-tcp-port` and `--arena-udp-port`.

## LAN setup

Run the local server with the LAN address of the host machine. Replace the example address with yours.

```powershell
python .\mmpr_server.py --local-arena --bind-host 192.168.1.50 --cert .\cert.pem --key .\key.pem
```

By default, the server advertises the bound IPv4 address to clients. Use `--advertise-host` to advertise a DNS name or a different address. Binding to `0.0.0.0` requires an explicit advertised host. Point the client’s hosts-file entries at the LAN server and use a trusted certificate that covers the HTTPS hostnames or IP addresses the client connects to.

## Steam DLC verification

`POST /platform/verify_dlc` returns DLC App IDs as strings in `data.owned_list`. In the inspected Steam client, `SteamPlatform.UpdateDLCState` uses that list to decide whether to ask Steam to install or uninstall a DLC. Returning an empty list can therefore make the game request removal of installed DLC.

The gameplay check follows `ContentManager.IsDLCOwned` through `PlatformManager` to `SteamPlatform.IsDLCOwned`, which calls `SteamApps.IsDlcInstalled`. Adding IDs to the HTTP response can trigger an installation request for DLC available to the Steam account. Steam still controls the license and installation state, so the response alone cannot unlock an unlicensed DLC.

## Certificate trust

The supplied `cert.pem` is a self-signed certificate for `localhost`, `127.0.0.1`, and `prod.prcon.nwaygames.com`. It expires on January 3, 2027 at 23:50:44 UTC. Replace it and its matching `key.pem` when it expires, and import the replacement certificate. Keep `key.pem` private; only import `cert.pem`. A client using its own trust store or certificate pinning may require additional configuration.

### Windows

Open PowerShell as administrator in the `server` directory and import the certificate into the local machine's trusted root store:

```powershell
Import-Certificate -FilePath .\cert.pem -CertStoreLocation Cert:\LocalMachine\Root
```

### Linux

On Debian or Ubuntu, install the certificate in the system trust store:

```sh
sudo cp ./cert.pem /usr/local/share/ca-certificates/mmpr-server.crt
sudo update-ca-certificates
```

Other distributions may use a different trust-store location and update command.

## Hosts file

On the machine running the client, add these lines to `/etc/hosts` on Linux, or to `C:\Windows\System32\drivers\etc\hosts` on Windows (edit it as administrator):

```text
127.0.0.1 lobby.nwayplay.io
127.0.0.1 message.nwayplay.io
127.0.0.1 prod.prcon.nwaygames.com
127.0.0.1 api.nwayplay.io
```

This redirects these hostnames to the local server or proxy. The services listen on loopback, so the client and server or proxy must run on the same machine. Remove these lines to restore normal DNS resolution.

## Capture proxy

Stop the emulator before starting the [proxy](mmpr_proxy.py). It starts the [HTTPS proxy](mmpr_frontend_proxy.py) on port 25000, TCP proxies on ports 8090 and 8190, and a TLS relay on port 7080. Record the official IP addresses before applying any DNS or hosts override on the test PC.

```powershell
python .\mmpr_proxy.py --upstream 3.224.232.209 --frontend-upstream 100.29.45.108 --cert .\cert.pem --key .\key.pem
```

The services listen on loopback. Direct the test client to these listeners. Logs are written to the terminal. To save them, add `| Tee-Object -FilePath .\capture.log` to the command. HTTP logs may contain tokens and account data in plaintext.
