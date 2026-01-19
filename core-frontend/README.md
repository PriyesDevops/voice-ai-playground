# Core Frontend (v0) — Voice System Debug UI

React frontend for engineering validation of a real-time voice pipeline.

## What it does

- Captures microphone audio via `navigator.mediaDevices.getUserMedia({ audio: true })`
- Encodes + chunks using browser-native `MediaRecorder` (no DSP, no sample inspection)
- Streams chunks as **binary WebSocket messages**
- Sends control messages as **JSON text**:
  - `{ "type": "start" }`, `{ "type": "stop" }`, `{ "type": "ping" }`
- Shows debug diagnostics:
  - connection status + reconnect attempts
  - chunks/sec, bytes/sec, average chunk size
  - stall detection (no audio sent for \(>\) N ms)
  - bounded event log

## Run

```bash
npm install
npm run dev
```

Then open the dev URL shown by Vite.

## Backend URL

Default WebSocket URL is `ws://localhost:3000` (editable in the UI).

