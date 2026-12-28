# Native Chromium SFU smoke

The runner tests the **custom SFU binary**, real reliable browser DataChannels,
real WebRTC and decoded Opus. Only API admission is supplied by a small NATS Core
fixture; control commands, room authority, permissions, hands and snapshots are
not mocked. Do not point it at a shared/user deployment: the fixture subscribes
`roomctl.api.admit.*` on its private, unauthenticated NATS server.

## Private runtime

Use Node.js 22+, installed `agent-browser`, Chromium, and `services/web`
dependencies (`livekit-client` exactly 2.26.3). Build the custom binary separately:

```sh
services/livekit/livekit-go.sh build -o /tmp/livekit-room-smoke ./cmd/server
```

Start a dedicated NATS server, not the application's running NATS:

```sh
nats-server -a 127.0.0.1 -p 14222
# Or a dedicated container on that unused loopback port:
# docker run --rm --name room-smoke-nats -p 127.0.0.1:14222:4222 nats:2.11-alpine
```

Start two separate SFU processes in separate terminals. Nonempty `NATS_PASSWORD`
is required by the custom binary even with an unauthenticated test NATS. Each SFU
uses its own signaling and RTC TCP ports and a private ICE UDP range separate
from the local Compose stack. Short room timeouts are required
for the bounded real room-deletion check; they apply only to these private servers.

```sh
NODE_ID=origin-1 NATS_URL=nats://127.0.0.1:14222 NATS_PASSWORD=smoke \
  /tmp/livekit-room-smoke --dev --config-body 'port: 17880
bind_addresses: [127.0.0.1]
rtc: {node_ip: 127.0.0.1, enable_loopback_candidate: true, tcp_port: 17881, port_range_start: 20000, port_range_end: 20255}
audio: {update_interval: 100}
room: {empty_timeout: 1, departure_timeout: 1, enabled_codecs: [{mime: audio/opus}, {mime: video/vp9}]}'
```

```sh
NODE_ID=edge-1 NATS_URL=nats://127.0.0.1:14222 NATS_PASSWORD=smoke \
  /tmp/livekit-room-smoke --dev --config-body 'port: 18880
bind_addresses: [127.0.0.1]
rtc: {node_ip: 127.0.0.1, enable_loopback_candidate: true, tcp_port: 18881, port_range_start: 21000, port_range_end: 21255}
audio: {update_interval: 100}
room: {empty_timeout: 1, departure_timeout: 1, enabled_codecs: [{mime: audio/opus}, {mime: video/vp9}]}'
```

No API server, database, Redis or media bridge is needed. The two SFUs share
**control authority**, not media transport; decoded Top-5 audio runs on Origin.
Stop only these dedicated processes/container afterwards.

## Narrow commands

From the repository root:

```sh
SMOKE_MODE=audio node services/livekit/smoke/run.mjs   # Origin only, real decoded Opus
SMOKE_MODE=control node services/livekit/smoke/run.mjs # Origin + Edge room authority
node services/livekit/smoke/run.mjs                  # Both, default mode
```

Overrides: `LIVEKIT_URL` (default `ws://127.0.0.1:17880`),
`LIVEKIT_EDGE_URL` (`ws://127.0.0.1:18880`), `NATS_URL`
(`nats://127.0.0.1:14222`), `LIVEKIT_NODE_ID` (`origin-1`),
`LIVEKIT_EDGE_NODE_ID` (`edge-1`), `LIVEKIT_API_KEY` (`devkey`),
`LIVEKIT_API_SECRET` (`secret`), `CHROMIUM` (absolute executable path),
`AGENT_BROWSER_BIN` (CLI executable path, not a command with arguments).

## Assertions

### Native Top-5 audio

* Actual browser WebAudio 440/880 Hz sources are encoded as microphone Opus.
  A → B → A switching is checked against decoded receiver RMS/frequency, not
  merely a source map. Audio never plays through the speakers.
* Exactly five personal `slot:0`…`slot:4` publications, SDP/MSID, negotiated SSRC,
  Opus/48000 and five actual receivers exist before source RTP. Empty slots do
  not need to emit `TrackSubscribed`.
* Switching preserves slot index, Track SID, SSRC, receiver, audio element,
  offer count and subscriptions; exactly one slot is audible.
* Reliable `audio.slots` maps have the expected sender, five string sources,
  no self/duplicates, decoded-source agreement and periodic refresh.
* Foreign personal track SIDs are requested through raw SDK signaling and must
  never enter the attacker's SDP/receiver set. Explicit original-microphone
  subscriptions are denied server-side; self-exclusion is checked.
* Explicit unsubscribe stops RTP/decoded sound and resubscribe restores the same
  SSRC. Signaling resume preserves SID/receivers. SDK full reconnect restores
  exactly five slots without grant refresh.
* There is no `/grant` endpoint, expiring media lease or renewal timer.

### Room control

* Real reliable `vks.control.request.v1` commands resolve correlated
  `vks.control.state.v1` snapshots, with monotonic revisions per authority epoch.
* Origin/Edge share epoch, participant count and raised hands. Explicit repeated
  hand assignment does not duplicate hands; guests do not receive host lists or
  permission authority.
* Origin permission commands actually enable an Edge microphone publication;
  revocation removes that actual publication. All three permission sources are
  checked after settled application, not only command acknowledgement.
* Signaling resume preserves SID, hand and permissions. SDK full reconnect
  preserves authority state and retires the replaced SID. A fresh manual admission
  creates a new SID, clears the hand, resets true overrides to defaults and
  preserves explicit false overrides. An old target SID is rejected. An old
  admission JWT cannot replace the current live participant.
* With only an Edge participant remaining, actual Origin `ListRooms` and control
  snapshots remain live across a 12-second upstream idle sweep window.
* After everyone leaves, the runner polls the real Origin room-list API until
  deletion (25-second bound), then rejoins and requires a different epoch,
  default permissions, no old hands and no old presence. Short private room
  timeouts are essential; there is no lease-expiry wait.

## Isolation and output

JSON stage records include decoded audio statistics, SID/SSRC, concise SDP or
control epoch. Success ends with `PASS native SFU <mode> browser smoke` (exit 0);
errors include the failing stage and recent real snapshots (exit 1). The global
watchdog is 240 seconds; normal stages use narrow bounded waits.

Each run uses one random room, a capability-scoped loopback HTTP server, its own
headless browser session and temporary profile. Inherited browser provider,
CDP/profile/state/proxy settings are ignored. No user tab, global runtime,
existing server configuration, OS network setting or application data is changed.
SIGINT/SIGTERM and completion close only owned connections/browser/profile.
