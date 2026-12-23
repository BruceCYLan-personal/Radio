# Radio Trunking Server (Go)

A simple, zero-external-dependency Go implementation of the Radio **Trunking Server** without login verification, based on the architecture and voice protocol documents on `origin/document`.

## Features

- **No Login Verification**: Clients do not authenticate with tokens or credentials. Speakers are auto-bound to their UDP source address on `ANNOUNCE`, and passive listeners bind via config or the unauthenticated HTTP control API.
- **Full Topology & Patch Rules (`group_rules.md`, `data_structures.d2`)**:
  - Shared global call-number namespace across endpoints, static groups, dynamic endpoint groups, and patches (string numbers preserving leading zeros).
  - `DIGITAL` and `ANALOG` endpoints, `STATIC` groups, `DYNAMIC/ENDPOINT` temporary groups, and `DYNAMIC/GROUP` patches (`>= 2` distinct static groups; each static group in at most one active patch).
  - Automatic dynamic group/patch TTL expiration and manager-only dissolution rules.
- **Floor Control & Direct Voice Forwarding (`voice_protocol.md`, `voice_packet.md`)**:
  - Top-level floor arbitration (unpatched static group, dynamic endpoint group, or patch).
  - Idempotent floor request retries via `requestId`.
  - Direct raw `AUDIO` forwarding (no decoding or mixing), deduplicated per receiver across patched groups.
  - Per-target `ANNOUNCE` rewriting (`source` preserved, `target.groupId` rewritten per matching static group, never exposing `patchId`).
  - Late-entry support via periodic `ANNOUNCE` forwarding (without echoing back to speaker).
  - Floor inactivity timeout (default `2000 ms`) refreshed by valid `ANNOUNCE` or `AUDIO` from the active speaker.

## Wire Format Decisions (Protocol §7 Defaults)

All multi-byte integers use **big-endian** (network byte order) with unpadded binary layouts matching `Document/voice_packet.md`:

| Constant | Value | Notes |
| --- | ---: | --- |
| `version` | `1` | Protocol version 1 |
| `PacketType.ANNOUNCE` | `1` | Fixed `83` bytes |
| `PacketType.AUDIO` | `2` | Fixed `172` bytes (G.711 A-law, 160-byte payload) |
| `PacketType.END` | `3` | Fixed `8` bytes |
| `CodecType.G711_ALAW` | `1` | 8 kHz mono, 20 ms / 160 samples |
| Unused UUID | `00000000-0000-0000-0000-000000000000` | 16 zero bytes |
| Unused `radioId` | `0` | `uint32(0)` |
| Floor timeout | `2000 ms` | Configurable via `floorTimeoutMs` or `-floor-timeout-ms` |

## Running

```bash
cd TrunkingServer
go run ./cmd/trunking-server -config ./configs/sample.json
```

CLI flags:
- `-config`: Path to JSON config file (optional; see [configs/sample.json](configs/sample.json))
- `-udp`: Override UDP listen address (default `:5000`)
- `-http`: Override HTTP control API address (default `:8080`)
- `-floor-timeout-ms`: Override floor inactivity timeout in ms (default `2000`)
- `-log-level`: `debug`, `info`, `warn`, `error` (default `info`)

## HTTP Control API (Unauthenticated)

| Method & Path | Purpose |
| --- | --- |
| `GET /health` | Server health, UDP address, active stream count |
| `GET /api/v1/topology` | Full snapshot of endpoints, groups, patches, peers, and active streams |
| `GET /api/v1/nodes/lookup?number=001` | Resolve call number in the shared namespace to a `Node` |
| `GET/POST /api/v1/endpoints` | List or create endpoints |
| `PATCH/DELETE /api/v1/endpoints/{id}` | Update endpoint number/name or delete endpoint |
| `GET/POST /api/v1/groups` | List non-patch groups or create static/dynamic endpoint groups |
| `PATCH/DELETE /api/v1/groups/{id}` | Update group info or delete/dissolve group |
| `PUT /api/v1/groups/{id}/members` | Replace group member UUID list |
| `GET/POST /api/v1/patches` | List or create patches (`>= 2` distinct static groups, optional `ttlMs`) |
| `DELETE /api/v1/patches/{id}` | Dissolve a patch (pass `X-Radio-Actor: ENDPOINT` to test endpoint rejection) |
| `GET /api/v1/peers` | List registered endpoint UDP bindings |
| `PUT/DELETE /api/v1/peers/{nodeId}` | Bind (`{"udpAddr":"127.0.0.1:6002"}`) or unbind a listener's UDP endpoint |
| `GET /api/v1/streams` | List active voice streams and floor holders |

## Running Tests

```bash
cd TrunkingServer
go test -v ./...
```
