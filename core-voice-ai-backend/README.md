# Real-time Voice Backend (v0)

Production-oriented Node.js WebSocket server for long-lived browser voice calls.

## What it does

- One WebSocket connection = one call (assigned a `connectionId`)
- Supports:
  - **Binary frames**: opaque audio chunks (no DSP, no decoding, preserves ordering)
  - **Text frames**: JSON control messages (`start`, `stop`, `ping`)
- Tracks per-connection state:
  - start time, last audio timestamp, packet count, bytes received
- Observability:
  - periodic per-connection metrics logs (`connection_metrics`)
  - gap detection (inter-arrival delay warnings)
  - stall detection (no audio for threshold)
- Clean shutdown (SIGINT/SIGTERM): closes sockets + clears timers

## Run

```bash
npm install
npm start
```

Health endpoint: `GET /healthz`

## Docker Deployment

See `DEPLOYMENT.md` for:
- Production Dockerfile
- AWS ECR CI/CD pipeline setup
- Environment configuration

## Environment

- `HOST` (default `0.0.0.0`)
- `PORT` (default `8080`)
- `METRICS_INTERVAL_MS` (default `3000`)
- `AUDIO_GAP_WARN_MS` (default `250`)
- `AUDIO_STALL_MS` (default `2000`)
- `MAX_CONTROL_BYTES` (default `16384`)
- `MAX_WS_PAYLOAD_BYTES` (default `1048576`)

## Control messages

Client sends JSON text frames:

```json
{ "type": "start" }
```

```json
{ "type": "stop" }
```

```json
{ "type": "ping" }
```

Server replies to `ping` with:

```json
{ "type": "pong", "ts": 1730000000000 }
```

