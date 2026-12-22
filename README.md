# BR_exploreHD_DVR

BlueOS extension for a **Raspberry Pi 5** used as a **multi-camera cloud uplink** (e.g. four [exploreHD](https://bluerobotics.com/store/sensors-cameras/cameras/deepwater-exploration-explorehd-usb-camera/) USB cameras). Reads **MAVLink Camera Manager (MCM)** **H.264 RTSP** endpoints and pushes each one to a hardcoded RTMP cloud endpoint via `ffmpeg -c:v copy` (no re-encode). Also serves an in-browser **Live** view via MCM's WebRTC page.

**Cloud-only build.** Disk recording, USB storage, and downloads have been removed; the extension is a thin RTMP relay + Live viewer.

This extension **does not configure MCM**. You must define streams in BlueOS (Video Streams / MCM UI, port **6020**). If **no** H264 RTSP streams are present after boot, the UI shows an error (and **Retry**); streams that appear later are picked up automatically. If **fewer than four** streams exist, the relay runs for **all** streams returned by MCM and a warning is shown.

## Features

- **Fast boot**: waits only for MCM to publish streams, then spawns one `ffmpeg -c:v copy -an -f flv` per RTSP source. No CPU-calm gate, no disk zip, no USB mount.
- **Cloud RTMP relay** (on by default, toggle in the **Cloud** tab): forwards each MCM RTSP stream to `rtmp://35.83.28.160/live/bom_cam0N`. Never re-encodes.
- **Live WebRTC view**: embeds MCM's WebRTC page for local monitoring (Quad + single).
- **Web UI** on port **4444**, next to MCM (which uses **6020**). Port **5777** is used by BlueOS `mavlink-server`; this extension avoids it by default.

## BlueOS install

### Option A — Manual install via the BlueOS UI (recommended)

In BlueOS, open **Extensions → Installed → +** (the plus icon, bottom right) to open the **Create Extension** dialog, then fill it in exactly as below:

| Field | Value |
|-------|-------|
| Extension Identifier | `br.dvr` |
| Extension Name | `BR_exploreHD_DVR` |
| Docker image | `vshie/blueos-br_explorehd_dvr` |
| Docker tag | `main` |

Paste this into the **Custom settings / Permissions** JSON editor:

```json
{
  "ExposedPorts": {
    "4444/tcp": {}
  },
  "HostConfig": {
    "Binds": [
      "/usr/blueos/extensions/br_explorehd_dvr:/app/recordings"
    ],
    "ExtraHosts": [
      "host.docker.internal:host-gateway"
    ],
    "PortBindings": {
      "4444/tcp": [
        {
          "HostPort": ""
        }
      ]
    },
    "NetworkMode": "host"
  }
}
```

Click **Create**. BlueOS will pull the image from Docker Hub and start the container. Web UI: **http://\<vehicle\>:4444/**.

What each piece does:
- `Binds` — persists the settings file (`.br_explorehd_dvr_settings.json`) to `/usr/blueos/extensions/br_explorehd_dvr` on the host so the cloud-relay toggle survives extension reinstalls.
- `NetworkMode: host` — required so the extension can reach MCM at `127.0.0.1:6020` and RTSP at `127.0.0.1:8554`.
- `ExtraHosts: host.docker.internal:host-gateway` — lets the frontend iframe MCM's WebRTC UI via a stable hostname.

## MCM prerequisites

1. Open **http://&lt;vehicle&gt;:6020/** and create one **H.264** stream per camera (RTSP endpoint will appear in MCM's stream list).
2. Ensure the extension can `GET http://127.0.0.1:6020/streams` (default `MCM_BASE`).

## Environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `MCM_BASE` | `http://127.0.0.1:6020` | MCM REST base URL |
| `DVR_RTSP_HOST` | `127.0.0.1` | Hostname substituted into MCM RTSP URLs for local ingest. MCM often advertises a stale LAN IP; loopback is correct under `NetworkMode: host`. |
| `PORT` | `4444` | Flask listen port (override if needed) |
| `MCM_POLL_INTERVAL_S` | `1` | MCM `/streams` poll interval during boot |
| `MCM_MAX_WAIT_S` | `60` | Max wait polling `/streams` at boot |
| `MCM_STREAM_POLL_S` | `5` | How often the stream list is re-read from MCM after boot |
| `STREAM_GONE_GRACE_S` | `600` | How long a stream missing from MCM keeps its relay (retrying) before it is dropped |
| `RELAY_STALL_TIMEOUT_S` | `20` | Restart a relay whose ffmpeg shows no upload progress for this long (see [Reconnect strategy](#reconnect-strategy)) |
| `RELAY_MODE` | `buffered` | `buffered`: drop whole GOPs when the upload falls behind (see [Dropping video instead of filling MCM's memory](#dropping-video-instead-of-filling-mcms-memory)). `direct`: the old single-ffmpeg relay |
| `RELAY_MAX_BACKLOG_S` | `3` | Most video a relay holds before dropping GOPs. Keep it above one GOP (about 1.5 s at GOP 29, 20 fps) |
| `DWEOS_BASE` | *(auto)* | DWE OS REST base URL (used to set camera bitrate). Leave unset: DWE OS's port changes between boots, so it is discovered from the BlueOS helper. Set only to pin a fixed URL. |
| `BLUEOS_HELPER_BASE` | `http://127.0.0.1:81` | BlueOS helper, whose `/v1.0/web_services` list is used to find DWE OS's current port |
| `BLUEOS_COMMANDER_BASE` | `http://127.0.0.1/commander` | BlueOS commander, used by the MCM supervisor to read MCM's memory and restart it |
| `STREAM_KEEPER_ENABLED` | `1` | `0` turns off re-creating streams MCM drops (see [Stream keeper](#stream-keeper)) |
| `STREAM_KEEPER_GRACE_S` | `180` | How long a wanted stream must be missing from MCM, or on another camera's port, before the keeper re-creates or moves it |
| `STREAM_KEEPER_MOVE` | `1` | `0` turns off moving streams MCM attached to the wrong camera back to their own port (they are then only logged) |
| `MCM_SUPERVISOR_ENABLED` | `1` | `0` turns off restarting MCM (see [MCM supervisor](#mcm-supervisor)) |
| `MCM_SUPERVISE_INTERVAL_S` | `30` | How often MCM's health is checked |
| `MCM_HUNG_S` | `120` | Restart MCM when `/streams` has failed for this long |
| `MCM_NO_VIDEO_S` | `180` | Restart MCM when no stream has delivered video for this long |
| `MCM_MEMORY_LIMIT_MB` | `600` | Restart MCM when it uses more memory than this |
| `MCM_STARTUP_GRACE_S` | `180` | No restart within this long of the extension or MCM starting |
| `MCM_RESTART_MIN_GAP_S` | `300` | Minimum gap between restarts; doubles after each one, up to 1 h |

## API

- `GET /status` — boot stage, streams count, telemetry, cloud summary.
- `GET /streams` — normalized MCM stream list.
- `POST /live/ensure_streams` — idempotent kick to start MCM pipelines for WebRTC.
- `GET /settings` / `POST /settings` — read / update `cloud_relay_enabled`.
- `GET /cloud/status` — per-cam RTMP relay state, restart counts, errors.
- `POST /cloud/toggle` — body `{"enabled": true|false}` — flip the persisted toggle and start/stop the relay.
- `POST /boot/retry` — re-run MCM discovery + relay start (e.g. after fixing MCM).
- `GET /api/wanted_streams` — the streams the keeper maintains, with their hub port and current state.
- `DELETE /api/wanted_streams/<name>` — stop re-creating a stream. Do this **before** deleting a stream in MCM on purpose, or the keeper puts it back.
- `POST /api/wanted_streams/relearn` — replace the wanted streams with MCM's current ones, after a deliberate change in MCM such as moving a stream to another camera.

## Remote control API

For a cloud server process on the same ZeroTier/Tailscale network. There is
**no authentication**: anything that can reach port 4444 can use it. Streams
are addressed by their RTMP stream key (`bom_camNN`, see below).

| Method | Path | Body | Effect |
|---|---|---|---|
| GET | `/api/streams` | — | All streams |
| GET | `/api/streams/<key>` | — | One stream (404 if unknown) |
| POST | `/api/streams/<key>/start` | — | Resume cloud upload for this stream |
| POST | `/api/streams/<key>/stop` | — | Stop cloud upload for this stream |
| POST | `/api/streams/<key>/bitrate` | `{"mbps": 1-10}` | Set the camera's H.264 bitrate |

- **Start/stop is sticky.** By default every stream uploads. A stop is saved
  in the settings file and survives extension restarts and Pi reboots until a
  start. It only stops this extension's RTMP push; the camera, MCM and the
  local Live view keep running. The global Cloud toggle still applies: a
  stream uploads only when both are on.
- **Bitrate goes through DWE OS**, which owns the exploreHD camera controls
  and re-applies them when a camera reconnects. DWE OS gets a different port
  on each boot, so the extension looks it up in the BlueOS helper's service
  list, caches it, and looks again if a request fails. The change is
  applied live and saved here too; at startup the extension re-applies the
  saved value if DWE OS reports something else. The read-back after a set
  checks DWE OS's stored value, which DWE OS doesn't re-read from the camera,
  so measure the stream to know what the encoder actually sends.
  Returns 400 outside 1–10 Mbps and 502 if DWE OS can't be reached or doesn't
  confirm the value (the value is then not saved).
- **1 Mbps is the floor.** Measured on exploreHD at 1280×720, 15 fps, with
  DWE OS v0.9.1: the encoder follows the setting live (set to 2, it sent
  2.07–2.15 Mbps; set to 1, 0.95–0.98 Mbps; set to 3, 2.5–2.75 Mbps,
  depending on the scene). Earlier tests with DWE OS before v0.9.1, at 20 fps,
  seemed to show no change below 3 Mbps, so versions up to v1.0.51 refused
  values below 3. A saved value outside 1–10 is moved to the nearest end of
  that range at startup.
- **Cameras are matched by USB hub port** (`bus_info`, from MCM), never by
  `/dev/videoN`, which changes on every re-enumeration. exploreHD cameras all
  share one serial number, so the port is their only stable identity: don't
  swap cameras between hub ports. If DWE OS has no camera on a stream's port,
  the bitrate call fails (502) rather than touching another camera.

Each stream object:

```json
{
  "stream_key": "bom_cam05", "name": "exploreHD 5", "stream_id": "…",
  "enabled": true, "relay_state": "running",
  "relay_restarts": 0, "relay_error": "",
  "bitrate_mbps_desired": 5.0, "bitrate_mbps_camera": 5.0,
  "in_mcm": true, "bus_info": "usb-0000:01:00.0-1.2", "device_path": "/dev/video2",
  "dweos_ok": true, "last_error": ""
}
```

`in_mcm` is `false` while MCM no longer lists the stream (see
[Stream tracking](#stream-tracking)).

`relay_state` is one of `running`, `restarting`, `waiting_for_rtmp_release`,
`error`, `skipped`, `disabled` (stopped via this API), or `off` (global Cloud
toggle off).

```bash
PI=http://<vehicle-vpn-ip>:4444
curl $PI/api/streams
curl -X POST $PI/api/streams/bom_cam05/stop
curl -X POST $PI/api/streams/bom_cam05/start
curl -X POST -H 'Content-Type: application/json' -d '{"mbps": 4}' $PI/api/streams/bom_cam05/bitrate
```

## Stream tracking

The stream list is re-read from MCM every `MCM_STREAM_POLL_S` (5 s), not just at boot. A failing camera can reset the whole USB hub, which renumbers every `/dev/video*` node, and MCM restarts or recreates streams while it recovers. On each poll:

- **Listed streams** get their device path and hub port refreshed in place. ffmpeg is restarted only if a stream's RTSP URL changed, so a re-enumeration doesn't interrupt healthy relays.
- **New streams** (a repaired camera, a stream added in MCM) get a relay straight away.
- **Streams MCM stops listing** keep their relay, which keeps retrying on its normal backoff, for `STREAM_GONE_GRACE_S` (10 min). They're shown as `in_mcm: false` and "missing from MCM" in the Cloud tab, and listed in `/status` → `streams_missing`. After that the relay is dropped; it comes back automatically if the stream reappears.
- **If MCM's API doesn't answer** (MCM restarting), the last known list is kept and `/status` → `mcm_poll_error` says why.

## Stream keeper

MCM deletes a stream it can't restart for 300 s, and when it starts (after a boot or a restart) it can attach saved streams to the wrong camera: every exploreHD camera reports the same name and serial number, so only the USB hub port tells them apart. On one boot MCM put C6Cam1 on camera 3's port, then refused C6Cam3 ("Streams have same source") and dropped it, so cam01 showed camera 3's view and cam03 was gone. The keeper re-creates streams MCM has dropped and moves streams MCM has put on the wrong camera back to their own.

- **It learns** every local USB H.264 stream it sees in MCM: the name, the hub port it was on when first seen, and its settings (endpoints, resolution, frame rate, options). They're saved in the settings file as `wanted_streams`. **It learns from MCM as it is when the extension starts**, so set the streams up correctly in MCM before installing, or use `relearn` after fixing them.
- **A learned port is never changed automatically.** If MCM later shows a stream on another port, that's logged, not learned, and the stream is moved back (below).
- **When a wanted stream has been missing from MCM for `STREAM_KEEPER_GRACE_S`** (3 min), the keeper re-creates it with its saved settings on that port's current H.264 node. The node comes from DWE OS (the camera's device paths, by port) and MCM's source list (which of those offers H.264).
- **When MCM has shown a wanted stream on another port for `STREAM_KEEPER_GRACE_S`** (3 min), the keeper moves it back: it deletes the stream in MCM and, 5 s later, re-creates it with its saved settings on its own port's H.264 node. Moves come before re-creates, because a misplaced stream usually holds the node of the stream that went missing.
  - If its own port's node is held by another stream that is itself misplaced (a swap), that stream is deleted too and re-created on its own port at the next action.
  - If its own camera is absent, the stream is left where it is, unless it sits on another wanted stream's port: then it's deleted so that stream can come back.
  - A stream that disappears and reappears within the grace period is left alone. `STREAM_KEEPER_MOVE=0` turns moving off.
  - **To move a stream to another camera on purpose** (re-cabling, swapping a camera's role), change it in MCM and then `POST /api/wanted_streams/relearn`, or the keeper moves it back after 3 min.
- **Guardrails:** one action (re-create or move) at a time, at least 60 s apart. A stream that can't be re-created or moved, or that MCM drops again, waits 5 min, doubling up to 1 h. Nothing is done if the port's camera is absent, if a stream that belongs on that port (or one the keeper doesn't know) already uses its node (reported as a conflict), or while MCM's memory is above 80% of `MCM_MEMORY_LIMIT_MB`.

`/status` → `stream_keeper.missing` lists wanted streams MCM doesn't have, and `stream_keeper.misplaced` those MCM has on another camera's port; `GET /api/wanted_streams` gives details (`mcm_port`, `missing_for_s`, `misplaced_for_s`) and the last action.

## MCM supervisor

MCM has hung with `/streams` not answering and no video from any stream, and has grown to over 1 GB until the kernel killed it, after which it came back with a stream missing and others moved. Every `MCM_SUPERVISE_INTERVAL_S` (30 s) the supervisor checks that `/streams` answers, that some stream delivers video (a relay receiving frames, otherwise a 2 s local RTSP pull of one stream), and MCM's memory. It restarts MCM when:

- `/streams` has failed for `MCM_HUNG_S` (2 min),
- no stream has delivered video for `MCM_NO_VIDEO_S` (3 min), or
- MCM uses more than `MCM_MEMORY_LIMIT_MB` (600 MB): a planned restart, well before the kernel would kill it (about 1.1 GB on a 2 GB Pi).

The restart force-kills MCM through BlueOS commander (`docker exec blueos-core pkill -9 -f '^mavlink-camera-manager'`); BlueOS's `run-service` then relaunches MCM with its usual command, as it does after any non-zero exit. This needs no extra extension permissions. `blueos-core` itself is never restarted, since that also restarts its network services. No restart happens within `MCM_STARTUP_GRACE_S` (3 min) of the extension or MCM starting, and restarts are at least `MCM_RESTART_MIN_GAP_S` (5 min) apart, doubling after each one up to an hour and resetting after an hour without one.

An MCM restart briefly stops every stream, and MCM may attach streams to different cameras when it comes back; the keeper re-creates any it drops and moves back any it misplaces. `/status` → `mcm_supervisor` shows MCM's pid and memory, any pending restart reason, and the restart count and last reason.

## Cloud RTMP relay

Per cam, the extension runs `relay_bridge.py`, which connects two ffmpegs through a small buffer:

```
ffmpeg -rtsp_transport tcp -stimeout 5000000 -i <rtsp_url_from_mcm> \
       -c:v copy -an -f flv pipe:1                     # input: reads MCM
   → relay_bridge buffer (at most RELAY_MAX_BACKLOG_S of video)
ffmpeg -f flv -i pipe:0 -c:v copy -an -f flv \
       rtmp://35.83.28.160/live/bom_cam0N              # output: uploads
```

### Dropping video instead of filling MCM's memory

The bridge reads the input ffmpeg **continuously**, whatever the upload is doing, and keeps at most `RELAY_MAX_BACKLOG_S` (3 s) of video. When the uplink can't carry the stream, it **drops the oldest whole GOPs** (from one keyframe up to the next); if none is left, it discards incoming frames until the next keyframe. Viewers see a skip or freeze, never a corrupted frame, and the bridge holds about 1–2 MB per stream.

Why: with a single ffmpeg reading RTSP and uploading, a slow uplink made it read RTSP only as fast as it could upload, and MCM's RTSP server buffers the difference **without limit** (its per-stream `appsrc` has `max-bytes=0`, `block=false`). At sea, with four 3 Mbps streams on a 3.5–10 Mbps link, MCM grew past 1 GB and was killed by the kernel twice in one day.

`/cloud/status` shows each relay's `bridge` counters: `in_frames` (read from MCM), `dropped_frames`, `dropped_gops` and `backlog_ms`. The stall check watches the upload side. Frames read from MCM, not frames uploaded, tell the MCM supervisor that MCM is delivering video, so a stuck upload never causes an MCM restart. `RELAY_MODE=direct` restores the single-ffmpeg relay.

`-c:v copy` means **no re-encoding** — the relay is essentially free CPU-wise and just remuxes the existing H.264 elementary stream into FLV/RTMP. `-an` drops audio. `-stimeout 5000000` is a 5 s socket I/O timeout on the RTSP input, so a dead uplink causes ffmpeg to exit promptly instead of hanging on kernel timeouts. The destination RTMP server URL is intentionally hardcoded; on/off is the only operator-facing knob. The toggle persists in `.br_explorehd_dvr_settings.json` under the bind mount so it survives container/image rebuilds.

### Stream-key mapping (name-driven)

The per-camera RTMP **stream key** is derived from the **stream name you configure in BlueOS/MCM**: the number in the name selects the `bom_camNN` bucket (zero-padded to two digits). So a stream named `... 5` publishes to `bom_cam05`. This means a vessel whose cameras are named/numbered **5–8** publishes to `bom_cam05..bom_cam08`, while a vessel numbered **1–4** publishes to `bom_cam01..bom_cam04` — no per-deployment configuration, and no key collisions on a shared receiver.

- The **last** run of digits in the name is used (`exploreHD 5`, `cam5`, `1080p Front 5` all → `05`).
- A stream whose name has **no number** falls back to its list position (`0..3 → bom_cam01..bom_cam04`).
- If two streams resolve to the **same** number, both would fight over one RTMP publisher slot; the extension logs an error naming the offending streams so you can rename them in BlueOS.

**RTSP transport is TCP** (RTP-over-RTSP-interleaved). Every cloud-relay ffmpeg reads MCM's RTSP over loopback (`rtsp://127.0.0.1:8554/...`) at the same time as the browser's WebRTC Live view is reading the same streams — up to eight concurrent RTSP consumers on `127.0.0.1`. On loopback, TCP costs effectively nothing (no physical medium, no HOL blocking of a real link, memcpy-only cost) while UDP can drop RTP packets at the kernel receive buffer under that concurrency before anything ever leaves the vessel. TCP eliminates that class of on-box loss for the price of a slightly larger per-packet framing.

### Reconnect strategy

If ffmpeg exits (RTSP source disappeared, RTMP socket dropped, container restart), a per-cam watchdog respawns it:

- **Healthy run (≥ 30 s) before the exit** → respawn after **5 s** (the "Wi-Fi blip, come back fast" case).
- **Short-lived run (< 30 s)** → exponential backoff **5 → 10 → 20 → 40 → 60 s** (capped).
- Every wait has **0 – 2 s of uniform jitter** added on top so all four cams don't reconnect on the exact same tick after a common disturbance.

A separate, longer schedule activates only when the upstream RTMP server replies `Server error: Already publishing` — i.e. it's still holding our previous publisher slot. In that case the relay backs off **5 → 10 → 20 → 40 → 80 → 90 s** (capped) and the per-cam state in the UI shows `waiting for RTMP release`. Both schedules reset the moment a pipeline runs healthily for ≥ 30 s.

**Stalled uploads are restarted too.** ffmpeg's 5 s timeout covers only the RTSP input, so an upload can hang with ffmpeg still alive: a publish that never gets the RTMP server's reply, or a write blocked on a dead uplink. One relay at sea sat like that for 64 minutes, shown as `running`, after sending only its handshake. Each relay therefore reads ffmpeg's `-progress` reports; if neither the frame count nor the bytes written advance for `RELAY_STALL_TIMEOUT_S` (20 s, counted from launch until the first report), it kills that ffmpeg and the schedule above takes over. `/cloud/status` reports `stall_restarts` per cam.

## Live view

The **Live** tab uses MCM's WebRTC page (`http://<hostname>:6020/webrtc`) via `mcm_webrtc_live.js`. Both quad and single-camera layouts are available.

## License

MIT — see [LICENSE](LICENSE).
