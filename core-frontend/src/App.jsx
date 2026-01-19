import React, { useEffect, useMemo, useRef, useState } from "react";

const nowMs = () => Date.now();

const clampInt = (n, { min, max, fallback }) => {
  const v = Number.parseInt(String(n), 10);
  if (!Number.isFinite(v)) return fallback;
  return Math.max(min, Math.min(max, v));
};

const pickMimeType = () => {
  if (!window.MediaRecorder || typeof window.MediaRecorder.isTypeSupported !== "function") {
    return null;
  }
  const candidates = [
    "audio/webm;codecs=opus",
    "audio/ogg;codecs=opus",
    "audio/webm",
    "audio/ogg",
  ];
  for (const t of candidates) {
    if (window.MediaRecorder.isTypeSupported(t)) return t;
  }
  return null;
};

const stringifyErr = (err) => {
  if (!err) return "unknown_error";
  if (typeof err === "string") return err;
  if (err instanceof Error) return err.message || String(err);
  return String(err);
};

const formatTs = (ms) => new Date(ms).toISOString();

const makeLogEntry = ({ level, event, detail }) => ({
  id: `${nowMs()}-${Math.random().toString(16).slice(2)}`,
  tsMs: nowMs(),
  level,
  event,
  detail,
});

const pushLogBounded = (setLog, entry, max = 500) => {
  setLog((prev) => {
    const next = prev.length >= max ? prev.slice(prev.length - (max - 1)) : prev;
    return [...next, entry];
  });
};

const clamp = (n, min, max) => Math.max(min, Math.min(max, n));

export default function App() {
  // Transport
  const [wsUrl, setWsUrl] = useState("ws://localhost:8080");
  const [wsStatus, setWsStatus] = useState("closed"); // connected | reconnecting | closed
  const [wsReadyState, setWsReadyState] = useState(null);
  const [wsAttempt, setWsAttempt] = useState(0);
  const [wsLastEventAtMs, setWsLastEventAtMs] = useState(null);

  // Audio / chunking config
  const [chunkIntervalMs, setChunkIntervalMs] = useState(100);
  const [stallWarnMs, setStallWarnMs] = useState(2000);
  const [vadEnabled, setVadEnabled] = useState(true);
  const [vadConfig, setVadConfig] = useState({
    thresholdDb: -45,
    minSpeechMs: 80,
    minSilenceMs: 400,
  });

  // Runtime state
  const [isStreaming, setIsStreaming] = useState(false);
  const [vadState, setVadState] = useState({
    isSpeaking: false,
    db: null,
    lastEventAtMs: null,
    lastStartAtMs: null,
    lastStopAtMs: null,
  });
  const [lastAudioSentAtMs, setLastAudioSentAtMs] = useState(null);
  const [stallActive, setStallActive] = useState(false);
  const [lastRxJson, setLastRxJson] = useState(null);
  const [appliedTrackSettings, setAppliedTrackSettings] = useState(null);

  // Assistant playback (PCM)
  const [assistantPlayback, setAssistantPlayback] = useState({
    active: false,
    format: null,
    sampleRateHz: null,
    channels: null,
    sampleFormat: null,
    bufferMs: 0,
    underruns: 0,
    bytesPerSec: 0,
    chunksPerSec: 0,
    lastAudioRxAtMs: null,
    stallWarn: false,
    drops: 0,
    contextSampleRateHz: null,
  });

  const [playbackVolume, setPlaybackVolume] = useState(85); // %

  // Metrics (1s window)
  const [rates, setRates] = useState({
    chunksPerSec: 0,
    bytesPerSec: 0,
    avgChunkBytes: 0,
  });
  const [totals, setTotals] = useState({
    chunks: 0,
    bytes: 0,
  });

  const [logEntries, setLogEntries] = useState([]);
  const [chatMessages, setChatMessages] = useState([]); // { id, tsMs, role: "user"|"assistant", text, meta? }

  const wsRef = useRef(null);
  const manualCloseRef = useRef(false);
  const reconnectTimerRef = useRef(null);

  const mediaStreamRef = useRef(null);
  const recorderRef = useRef(null);
  const vadNodeRef = useRef(null);
  const micSourceRef = useRef(null);
  const utteranceActiveRef = useRef(false);
  const currentMimeTypeRef = useRef(null);
  const utteranceIdRef = useRef(0);
  const utteranceBytesRef = useRef(0);
  const pendingStopRef = useRef(false);

  const lastSendAtRef = useRef(null);
  const countersRef = useRef({ chunks: 0, bytes: 0 });
  const stallLoggedRef = useRef(false);

  // PCM player (playback)
  const playbackCtxRef = useRef(null);
  const pcmNodeRef = useRef(null);
  const pcmConfigRef = useRef({ sampleRateHz: 24000, channels: 1 });
  const ttsRxCountersRef = useRef({ chunks: 0, bytes: 0 });
  const ttsLastRxAtRef = useRef(null);
  const ttsActiveRef = useRef(false);
  const ttsUnderrunsRef = useRef(0);
  const ttsQueuedSamplesRef = useRef(0);
  const ttsDropsRef = useRef(0);
  const playbackContextSampleRateRef = useRef(null);
  const pendingTtsBuffersRef = useRef([]);
  const pendingTtsBytesRef = useRef(0);
  const pendingTtsConfigRef = useRef(null); // { sampleRateHz, channels }
  // IMPORTANT: PCM chunks can arrive with odd byte lengths. If we drop a trailing byte,
  // we permanently misalign the 16-bit sample stream and create "scratchy" audio.
  // Keep a 1-byte carry and prepend it to the next chunk to preserve alignment.
  const ttsPcmCarryByteRef = useRef(null); // number 0..255 or null

  // VAD (analysis) audio context
  const vadCtxRef = useRef(null);
  const micCaptureNodeRef = useRef(null);
  const micCaptureSrcRef = useRef(null);
  const sileroVadRef = useRef(null);
  // Track whether we've sent a backend utterance start for the current Silero segment.
  const sileroSpeechActiveRef = useRef(false);

  const ensurePcmPlayer = async ({ sampleRateHz, channels }) => {
    const sr = clamp(Number(sampleRateHz) || 24000, 8000, 48000);
    const ch = clamp(Number(channels) || 1, 1, 2);
    pcmConfigRef.current = { sampleRateHz: sr, channels: ch };

    if (!playbackCtxRef.current) {
      // Let the browser pick device sample rate (often 48kHz) and resample in the worklet.
      playbackCtxRef.current = new (window.AudioContext || window.webkitAudioContext)();
    }

    const ctx = playbackCtxRef.current;
    if (ctx.state !== "running") {
      // Requires user gesture; this is invoked from Start/Stop flow and from incoming start.
      await ctx.resume().catch(() => {});
    }

    if (!pcmNodeRef.current) {
      const url = new URL("./pcm-player-worklet.js", import.meta.url);
      await ctx.audioWorklet.addModule(url);
      const node = new AudioWorkletNode(ctx, "pcm16-player", {
        numberOfOutputs: 1,
        outputChannelCount: [ch],
      });
      node.connect(ctx.destination);
      node.port.onmessage = (evt) => {
        const msg = evt.data;
        if (!msg || msg.type !== "stats") return;
        ttsQueuedSamplesRef.current = Number(msg.queuedSamples) || 0;
        ttsUnderrunsRef.current = Number(msg.underruns) || 0;
        ttsDropsRef.current = Number(msg.drops) || 0;
        playbackContextSampleRateRef.current =
          Number(msg.contextSampleRateHz) || (ctx ? ctx.sampleRate : null);
      };
      pcmNodeRef.current = node;
    }

    // Update config in worklet.
    pcmNodeRef.current.port.postMessage({
      type: "config",
      sourceSampleRateHz: sr,
      channels: ch,
      // Buffer long TTS responses without dropping early audio.
      maxBufferMs: 45000,
      // Prevent scratch at the start by waiting for a small prebuffer.
      prebufferMs: 200,
      // Reduce clipping/bursting on speakers.
      gain: clamp(playbackVolume / 100, 0, 1.5),
    });
  };

  const resetPcmPlayer = () => {
    if (pcmNodeRef.current) {
      try {
        pcmNodeRef.current.port.postMessage({ type: "reset" });
      } catch (_) {}
    }
    ttsRxCountersRef.current = { chunks: 0, bytes: 0 };
    ttsLastRxAtRef.current = null;
    ttsQueuedSamplesRef.current = 0;
    ttsUnderrunsRef.current = 0;
    ttsDropsRef.current = 0;
    ttsPcmCarryByteRef.current = null;
  };

  const pushPcm16le = (arrayBuffer) => {
    if (!pcmNodeRef.current) return;
    const len = arrayBuffer.byteLength;
    if (len <= 0) return;

    // Fast path: already aligned and no carry.
    const carry = ttsPcmCarryByteRef.current;
    if (carry === null && (len % 2 === 0)) {
      const view = new Int16Array(arrayBuffer);
      try {
        pcmNodeRef.current.port.postMessage({ type: "push", pcm16le: view }, [view.buffer]);
      } catch (_) {
        pcmNodeRef.current.port.postMessage({ type: "push", pcm16le: view });
      }
      return;
    }

    // Slow path: stitch carry / odd length to maintain 16-bit alignment.
    const inBytes = new Uint8Array(arrayBuffer);
    let stitched = null;
    if (carry !== null) {
      stitched = new Uint8Array(inBytes.length + 1);
      stitched[0] = carry;
      stitched.set(inBytes, 1);
      ttsPcmCarryByteRef.current = null;
    } else {
      stitched = inBytes;
    }

    if (stitched.length < 2) {
      // keep carry if we somehow only have 1 byte
      ttsPcmCarryByteRef.current = stitched[0];
      return;
    }

    if (stitched.length % 2 === 1) {
      ttsPcmCarryByteRef.current = stitched[stitched.length - 1];
      stitched = stitched.subarray(0, stitched.length - 1);
    }

    // Copy into a tightly-sized ArrayBuffer so we can transfer it.
    const outAb = stitched.buffer.slice(stitched.byteOffset, stitched.byteOffset + stitched.byteLength);
    const view = new Int16Array(outAb);
    // Transfer underlying buffer to avoid copy.
    try {
      pcmNodeRef.current.port.postMessage({ type: "push", pcm16le: view }, [view.buffer]);
    } catch (_) {
      // Fallback (copy) if transfer fails.
      pcmNodeRef.current.port.postMessage({ type: "push", pcm16le: view });
    }
  };

  // Fixed audio constraints (removed UI knobs). Keep WebRTC APM enabled by default.
  const effectiveConstraints = useMemo(
    () => ({
      audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: true },
    }),
    []
  );

  const logInfo = (event, detail) =>
    pushLogBounded(setLogEntries, makeLogEntry({ level: "info", event, detail }));
  const logWarn = (event, detail) =>
    pushLogBounded(setLogEntries, makeLogEntry({ level: "warn", event, detail }));
  const logError = (event, detail) =>
    pushLogBounded(setLogEntries, makeLogEntry({ level: "error", event, detail }));

  const pushChatBounded = (msg, max = 200) => {
    setChatMessages((prev) => {
      const next = prev.length >= max ? prev.slice(prev.length - (max - 1)) : prev;
      return [...next, msg];
    });
  };

  const updateUserByRecordingId = ({ recordingId, text }) => {
    if (recordingId == null) return;
    if (typeof text !== "string") return;
    setChatMessages((prev) => {
      const idx = [...prev].reverse().findIndex(
        (m) => m.role === "user" && m.meta && m.meta.recordingId === recordingId
      );
      if (idx === -1) return prev;
      const realIdx = prev.length - 1 - idx;
      const next = prev.slice();
      next[realIdx] = { ...next[realIdx], text };
      return next;
    });
  };

  const removeUserByRecordingId = ({ recordingId }) => {
    if (recordingId == null) return;
    setChatMessages((prev) =>
      prev.filter((m) => !(m.role === "user" && m.meta && m.meta.recordingId === recordingId))
    );
  };

  const upsertAssistantByRecordingId = ({ recordingId, appendDelta, fullText }) => {
    if (recordingId == null) return;
    setChatMessages((prev) => {
      // Find last assistant message for this recordingId
      const idx = [...prev].reverse().findIndex(
        (m) => m.role === "assistant" && m.meta && m.meta.recordingId === recordingId
      );
      if (idx === -1) {
        const msg = {
          id: `${nowMs()}-${Math.random().toString(16).slice(2)}`,
          tsMs: nowMs(),
          role: "assistant",
          text: fullText != null ? fullText : appendDelta || "",
          meta: { recordingId },
        };
        const next = prev.length >= 200 ? prev.slice(prev.length - 199) : prev;
        return [...next, msg];
      }
      const realIdx = prev.length - 1 - idx;
      const next = prev.slice();
      const cur = next[realIdx];
      const nextText =
        fullText != null ? fullText : String(cur.text || "") + String(appendDelta || "");
      next[realIdx] = { ...cur, text: nextText };
      return next;
    });
  };

  const clearReconnectTimer = () => {
    if (reconnectTimerRef.current) {
      clearTimeout(reconnectTimerRef.current);
      reconnectTimerRef.current = null;
    }
  };

  const setWsMeta = () => {
    const ws = wsRef.current;
    setWsReadyState(ws ? ws.readyState : null);
  };

  const sendJson = (obj) => {
    const ws = wsRef.current;
    const msg = JSON.stringify(obj);
    if (!ws || ws.readyState !== WebSocket.OPEN) {
      logWarn("tx_control_dropped", { reason: "ws_not_open", msg });
      return false;
    }
    ws.send(msg);
    logInfo("tx_control", obj);
    return true;
  };

  const sendBinary = (arrayBuffer) => {
    const ws = wsRef.current;
    if (!ws || ws.readyState !== WebSocket.OPEN) {
      // Explicitly drop instead of buffering (bounded queues only).
      return false;
    }
    ws.send(arrayBuffer);
    return true;
  };

  const computeBackoffMs = (attempt) => {
    // Exponential backoff with jitter, capped.
    const base = Math.min(10_000, 250 * Math.pow(2, Math.min(6, attempt)));
    const jitter = Math.floor(Math.random() * 250);
    return base + jitter;
  };

  const connectWs = () => {
    clearReconnectTimer();
    manualCloseRef.current = false;

    try {
      const ws = new WebSocket(wsUrl);
      ws.binaryType = "arraybuffer";
      wsRef.current = ws;
      setWsMeta();
      setWsLastEventAtMs(nowMs());

      logInfo("ws_connecting", { wsUrl });

      ws.onopen = () => {
        setWsStatus("connected");
        setWsAttempt(0);
        setWsLastEventAtMs(nowMs());
        setWsMeta();
        logInfo("ws_open", {});
      };

      ws.onclose = (ev) => {
        setWsLastEventAtMs(nowMs());
        setWsMeta();

        logWarn("ws_close", { code: ev.code, reason: ev.reason || null });
        wsRef.current = null;

        // Always stop local assistant playback on WS close.
        try {
          ttsActiveRef.current = false;
          if (pcmNodeRef.current) pcmNodeRef.current.port.postMessage({ type: "stop" });
        } catch (_) {}
        setAssistantPlayback((prev) => ({ ...prev, active: false, stallWarn: false }));

        if (manualCloseRef.current) {
          setWsStatus("closed");
          return;
        }

        setWsStatus("reconnecting");
        setWsAttempt((prev) => {
          const nextAttempt = prev + 1;
          const delayMs = computeBackoffMs(nextAttempt);
          logWarn("ws_reconnect_scheduled", { attempt: nextAttempt, delayMs });
          reconnectTimerRef.current = setTimeout(connectWs, delayMs);
          return nextAttempt;
        });
      };

      ws.onerror = () => {
        setWsLastEventAtMs(nowMs());
        setWsMeta();
        // `onclose` typically follows; keep this log for visibility.
        logWarn("ws_error", {});
      };

      ws.onmessage = async (ev) => {
        setWsLastEventAtMs(nowMs());
        if (typeof ev.data === "string") {
          try {
            const msg = JSON.parse(ev.data);
            setLastRxJson(msg);
            logInfo("rx_json", msg);

            // Chat transcript
            if (msg && msg.type === "stt_text" && typeof msg.text === "string") {
              pushChatBounded({
                id: `${nowMs()}-${Math.random().toString(16).slice(2)}`,
                tsMs: nowMs(),
                role: "user",
                text: msg.text,
                meta: { recordingId: msg.recordingId ?? null },
              });
            }
            if (msg && msg.type === "stt_text_corrected" && typeof msg.text === "string") {
              updateUserByRecordingId({ recordingId: msg.recordingId ?? null, text: msg.text });
            }
            if (msg && msg.type === "stt_text_rejected") {
              removeUserByRecordingId({ recordingId: msg.recordingId ?? null });
            }
            // NOTE: We rely on `assistant_text_delta` / `assistant_text_done` for chat.
            // `assistant_text` is legacy/debug and can cause duplicates, so ignore it here.
            if (msg && msg.type === "assistant_text_delta" && typeof msg.delta === "string") {
              upsertAssistantByRecordingId({
                recordingId: msg.recordingId ?? null,
                appendDelta: msg.delta,
              });
            }
            if (msg && msg.type === "assistant_text_done" && typeof msg.text === "string") {
              upsertAssistantByRecordingId({
                recordingId: msg.recordingId ?? null,
                fullText: msg.text,
              });
            }

            // Handle assistant playback control plane
            if (msg && msg.type === "assistant_audio_start") {
              const p = msg.payload || {};
              if (p.format === "pcm") {
                const sampleRateHz = Number(p.sampleRateHz) || 24000;
                const channels = Number(p.channels) || 1;
                pendingTtsConfigRef.current = { sampleRateHz, channels };
                await ensurePcmPlayer({ sampleRateHz, channels });
                resetPcmPlayer();
                ttsActiveRef.current = true;
                setAssistantPlayback((prev) => ({
                  ...prev,
                  active: true,
                  format: "pcm",
                  sampleRateHz,
                  channels,
                  sampleFormat: p.sampleFormat || "s16le",
                  stallWarn: false,
                }));

                // Drain any buffered audio that arrived before we saw assistant_audio_start.
                if (pendingTtsBuffersRef.current.length > 0) {
                  for (const ab of pendingTtsBuffersRef.current) pushPcm16le(ab);
                  pendingTtsBuffersRef.current = [];
                  pendingTtsBytesRef.current = 0;
                }
              } else {
                logWarn("assistant_audio_unsupported_format", { format: p.format || null });
              }
            }

            if (msg && msg.type === "assistant_audio_stop") {
              ttsActiveRef.current = false;
              resetPcmPlayer();
              pendingTtsBuffersRef.current = [];
              pendingTtsBytesRef.current = 0;
              setAssistantPlayback((prev) => ({
                ...prev,
                active: false,
                stallWarn: false,
              }));
            }

            if (msg && (msg.type === "assistant_audio_done" || msg.type === "assistant_audio_aborted")) {
              ttsActiveRef.current = false;
              // Let any queued audio drain naturally; do not hard reset.
              pendingTtsBuffersRef.current = [];
              pendingTtsBytesRef.current = 0;
              setAssistantPlayback((prev) => ({
                ...prev,
                active: false,
                stallWarn: false,
              }));
            }
          } catch (e) {
            logWarn("rx_text_non_json", { text: ev.data.slice(0, 500) });
          }
          return;
        }

        if (ev.data instanceof Blob) {
          // Could be binary or text depending on backend; treat as opaque unless it parses as JSON.
          const text = await ev.data.text().catch(() => null);
          if (typeof text === "string") {
            try {
              const msg = JSON.parse(text);
              setLastRxJson(msg);
              logInfo("rx_json", msg);
              return;
            } catch (_) {
              // Opaque payload.
            }
          }
          logInfo("rx_blob", { bytes: ev.data.size });
          return;
        }

        if (ev.data instanceof ArrayBuffer) {
          // Binary from backend is assistant TTS audio (PCM16LE when configured).
          ttsRxCountersRef.current.chunks += 1;
          ttsRxCountersRef.current.bytes += ev.data.byteLength;
          const t = nowMs();
          ttsLastRxAtRef.current = t;

          if (ttsActiveRef.current) {
            pushPcm16le(ev.data);
          } else {
            // Buffer a small amount until we receive assistant_audio_start.
            // Bounded to avoid memory growth if server misbehaves.
            const MAX_PENDING_BYTES = 256 * 1024;
            if (pendingTtsBytesRef.current + ev.data.byteLength <= MAX_PENDING_BYTES) {
              pendingTtsBuffersRef.current.push(ev.data);
              pendingTtsBytesRef.current += ev.data.byteLength;
            } else {
              // Drop if we exceed bound.
              pendingTtsBuffersRef.current = [];
              pendingTtsBytesRef.current = 0;
            }
          }
        }
      };
    } catch (err) {
      logError("ws_connect_failed", { error: stringifyErr(err) });
      setWsStatus("reconnecting");
      setWsAttempt((prev) => {
        const nextAttempt = prev + 1;
        const delayMs = computeBackoffMs(nextAttempt);
        reconnectTimerRef.current = setTimeout(connectWs, delayMs);
        return nextAttempt;
      });
    }
  };

  const disconnectWs = () => {
    clearReconnectTimer();
    manualCloseRef.current = true;
    const ws = wsRef.current;
    wsRef.current = null;

    // Local-only stop: disconnect can happen mid-playback.
    try {
      ttsActiveRef.current = false;
      if (pcmNodeRef.current) pcmNodeRef.current.port.postMessage({ type: "stop" });
    } catch (_) {}
    setAssistantPlayback((prev) => ({ ...prev, active: false, stallWarn: false }));

    if (ws) {
      try {
        ws.close(1000, "client disconnect");
      } catch (_) {}
    }
    setWsStatus("closed");
    setWsMeta();
    logInfo("ws_disconnect", {});
  };

  const stopMedia = () => {
    const rec = recorderRef.current;
    recorderRef.current = null;
    if (rec) {
      try {
        rec.ondataavailable = null;
        rec.onerror = null;
        if (rec.state !== "inactive") rec.stop();
      } catch (_) {}
    }

    const stream = mediaStreamRef.current;
    mediaStreamRef.current = null;
    if (stream) {
      for (const t of stream.getTracks()) {
        try {
          t.stop();
        } catch (_) {}
      }
    }
    if (micSourceRef.current) {
      try {
        micSourceRef.current.disconnect();
      } catch (_) {}
      micSourceRef.current = null;
    }
    if (vadNodeRef.current) {
      try {
        vadNodeRef.current.disconnect();
      } catch (_) {}
      vadNodeRef.current = null;
    }
    if (sileroVadRef.current) {
      try {
        sileroVadRef.current.destroy();
      } catch (_) {}
      sileroVadRef.current = null;
    }
    sileroSpeechActiveRef.current = false;
    if (micCaptureSrcRef.current) {
      try {
        micCaptureSrcRef.current.disconnect();
      } catch (_) {}
      micCaptureSrcRef.current = null;
    }
    if (micCaptureNodeRef.current) {
      try {
        micCaptureNodeRef.current.disconnect();
      } catch (_) {}
      micCaptureNodeRef.current = null;
    }
    utteranceActiveRef.current = false;
    currentMimeTypeRef.current = null;
    setAppliedTrackSettings(null);
  };

  const ensureSileroVad = async (stream) => {
    if (sileroVadRef.current) return;
    // Use global `vad` from bundle.min.js injected in index.html.
    const MicVAD = window && window.vad && window.vad.MicVAD ? window.vad.MicVAD : null;
    if (!MicVAD) {
      logWarn("silero_vad_missing_bundle", {});
      // Fallback: keep old simple VAD markers if desired.
      await ensureVadNode(stream);
      return;
    }
    const vad = await MicVAD.new({
      model: "v5",
      processorType: "AudioWorklet",
      baseAssetPath: "/vendor/vad-web/",
      onnxWASMBasePath: "/vendor/onnxruntime-web/",
      startOnLoad: false,
      // Tuning: be stricter to reduce false positives from noise/echo.
      // These values are intentionally higher than defaults.
      positiveSpeechThreshold: 0.7,
      negativeSpeechThreshold: 0.5,
      // Keep short utterances (like "hello") while filtering tiny blips/coughs.
      minSpeechMs: 200,
      // Faster end detection so we don't keep "speaking" during noise.
      redemptionMs: 650,
      // We already have server-side pre-roll; keep this modest.
      preSpeechPadMs: 250,
      getStream: async () => stream,
      onSpeechStart: () => {
        setVadState((p) => ({
          ...p,
          isSpeaking: true,
          db: null,
          lastEventAtMs: nowMs(),
          lastStartAtMs: nowMs(),
        }));
        logInfo("vad_start", { model: "silero-v5" });
      },
      // Fire when we are confident it's real speech (avoids starting utterances on tiny noise).
      onSpeechRealStart: () => {
        if (!vadEnabled) return;
        if (sileroSpeechActiveRef.current) return;
        utteranceIdRef.current += 1;
        sileroSpeechActiveRef.current = true;
        logInfo("vad_real_start", { model: "silero-v5", utteranceId: utteranceIdRef.current });
        sendJson({ type: "vad_start", payload: { utteranceId: utteranceIdRef.current } });
      },
      onSpeechEnd: () => {
        setVadState((p) => ({
          ...p,
          isSpeaking: false,
          db: null,
          lastEventAtMs: nowMs(),
          lastStopAtMs: nowMs(),
        }));
        logInfo("vad_stop", { model: "silero-v5" });
        if (vadEnabled && sileroSpeechActiveRef.current) {
          sendJson({ type: "vad_stop", payload: { utteranceId: utteranceIdRef.current } });
        }
        sileroSpeechActiveRef.current = false;
      },
      onVADMisfire: () => {
        // IMPORTANT: on misfire, `onSpeechEnd` is not called, so we must clear UI state here.
        setVadState((p) => ({
          ...p,
          isSpeaking: false,
          db: null,
          lastEventAtMs: nowMs(),
          lastStopAtMs: nowMs(),
        }));
        logInfo("vad_misfire", { model: "silero-v5" });
        // Just in case we ever sent a start, ensure we don't leave the backend hanging.
        if (vadEnabled && sileroSpeechActiveRef.current) {
          sendJson({ type: "vad_stop", payload: { utteranceId: utteranceIdRef.current } });
        }
        sileroSpeechActiveRef.current = false;
      },
    });
    sileroVadRef.current = vad;
    await vad.start().catch(() => {});
  };

  const ensureVadNode = async (stream) => {
    if (!vadCtxRef.current) {
      vadCtxRef.current = new (window.AudioContext || window.webkitAudioContext)();
    }
    const ctx = vadCtxRef.current;
    if (ctx.state !== "running") await ctx.resume().catch(() => {});

    const url = new URL("./vad-worklet.js", import.meta.url);
    await ctx.audioWorklet.addModule(url);

    const src = ctx.createMediaStreamSource(stream);
    const vad = new AudioWorkletNode(ctx, "simple-vad", { numberOfInputs: 1, numberOfOutputs: 0 });

    vad.port.onmessage = (evt) => {
      const msg = evt.data;
      if (!msg || typeof msg.type !== "string") return;
      if (msg.type === "vad_level") {
        setVadState((p) => ({
          ...p,
          isSpeaking: !!msg.isSpeaking,
          db: Number.isFinite(msg.db) ? Math.round(msg.db * 10) / 10 : p.db,
          lastEventAtMs: nowMs(),
        }));
        return;
      }
      if (msg.type === "vad_start") {
        setVadState((p) => ({
          ...p,
          isSpeaking: true,
          db: Number.isFinite(msg.db) ? Math.round(msg.db * 10) / 10 : p.db,
          lastEventAtMs: nowMs(),
          lastStartAtMs: nowMs(),
        }));
        logInfo("vad_start", { db: msg.db });
        if (vadEnabled) {
          // Option 3: markers only (audio is streamed continuously).
          utteranceIdRef.current += 1;
          sendJson({ type: "vad_start", payload: { db: msg.db, utteranceId: utteranceIdRef.current } });
        }
        return;
      }
      if (msg.type === "vad_stop") {
        setVadState((p) => ({
          ...p,
          isSpeaking: false,
          db: Number.isFinite(msg.db) ? Math.round(msg.db * 10) / 10 : p.db,
          lastEventAtMs: nowMs(),
          lastStopAtMs: nowMs(),
        }));
        logInfo("vad_stop", { db: msg.db });
        if (vadEnabled) {
          sendJson({ type: "vad_stop", payload: { db: msg.db, utteranceId: utteranceIdRef.current } });
        }
      }
    };

    src.connect(vad);
    micSourceRef.current = src;
    vadNodeRef.current = vad;
    vad.port.postMessage({ type: "config", ...vadConfig });
  };

  const ensureMicCaptureNode = async (stream, { chunkMs }) => {
    if (!vadCtxRef.current) {
      vadCtxRef.current = new (window.AudioContext || window.webkitAudioContext)();
    }
    const ctx = vadCtxRef.current;
    if (ctx.state !== "running") await ctx.resume().catch(() => {});

    if (!micCaptureNodeRef.current) {
      const url = new URL("./mic-capture-worklet.js", import.meta.url);
      await ctx.audioWorklet.addModule(url);
      const node = new AudioWorkletNode(ctx, "mic-capture", { numberOfInputs: 1, numberOfOutputs: 0 });
      node.port.onmessage = (evt) => {
        const msg = evt.data;
        if (!msg || msg.type !== "pcm" || !msg.pcm16le) return;
        const pcm16le = msg.pcm16le;
        if (!(pcm16le instanceof Int16Array) || pcm16le.length === 0) return;

        const ok = sendBinary(pcm16le.buffer);
        const sentAt = nowMs();
        if (ok) {
          lastSendAtRef.current = sentAt;
          setLastAudioSentAtMs(sentAt);
          countersRef.current.chunks += 1;
          countersRef.current.bytes += pcm16le.byteLength;
          setTotals((prev) => ({
            chunks: prev.chunks + 1,
            bytes: prev.bytes + pcm16le.byteLength,
          }));
        } else {
          logWarn("tx_audio_dropped", { reason: "ws_not_open", bytes: pcm16le.byteLength });
        }
      };
      micCaptureNodeRef.current = node;
    }

    if (!micCaptureSrcRef.current) {
      micCaptureSrcRef.current = ctx.createMediaStreamSource(stream);
      micCaptureSrcRef.current.connect(micCaptureNodeRef.current);
    }

    const effChunkMs = clampInt(chunkMs, { min: 5, max: 200, fallback: 20 });
    micCaptureNodeRef.current.port.postMessage({ type: "config", chunkMs: effChunkMs });

    // Tell backend what audio format we're sending (Option 3).
    sendJson({
      type: "audio_config",
      payload: { format: "pcm16le", sampleRateHz: ctx.sampleRate, channels: 1, chunkMs: effChunkMs },
    });
  };

  const startUtterance = () => {
    if (utteranceActiveRef.current) return;
    const stream = mediaStreamRef.current;
    if (!stream) return;

    utteranceIdRef.current += 1;
    utteranceBytesRef.current = 0;
    pendingStopRef.current = false;

    const mimeType = currentMimeTypeRef.current;
    const mr = mimeType ? new MediaRecorder(stream, { mimeType }) : new MediaRecorder(stream);
    recorderRef.current = mr;

    mr.ondataavailable = async (e) => {
      if (!e.data || e.data.size === 0) return;
      const buf = await e.data.arrayBuffer();

      const ok = sendBinary(buf);
      const sentAt = nowMs();
      if (ok) {
        utteranceBytesRef.current += buf.byteLength;
        lastSendAtRef.current = sentAt;
        setLastAudioSentAtMs(sentAt);
        countersRef.current.chunks += 1;
        countersRef.current.bytes += buf.byteLength;
        setTotals((prev) => ({
          chunks: prev.chunks + 1,
          bytes: prev.bytes + buf.byteLength,
        }));
      } else {
        logWarn("tx_audio_dropped", { reason: "ws_not_open", bytes: buf.byteLength });
      }
    };

    mr.onerror = (e) => {
      logError("media_recorder_error", { error: stringifyErr(e && e.error ? e.error : e) });
    };

    mr.start(clampInt(chunkIntervalMs, { min: 20, max: 1000, fallback: 100 }));
    utteranceActiveRef.current = true;
    // Avoid false "send stalled" alarms before the first chunk.
    lastSendAtRef.current = nowMs();

    sendJson({
      type: "start",
      payload: {
        chunkIntervalMs: clampInt(chunkIntervalMs, { min: 20, max: 1000, fallback: 100 }),
        mimeType: mr.mimeType || null,
        startReason: "vad",
        utteranceId: utteranceIdRef.current,
      },
    });
    logInfo("utterance_started", { mimeType: mr.mimeType || null });
  };

  const stopUtterance = () => {
    if (!utteranceActiveRef.current) return;
    utteranceActiveRef.current = false;
    pendingStopRef.current = true;

    const mr = recorderRef.current;
    recorderRef.current = null;
    if (mr) {
      const utteranceId = utteranceIdRef.current;
      const finalizeStop = () => {
        if (!pendingStopRef.current) return;
        pendingStopRef.current = false;
        sendJson({
          type: "stop",
          payload: { stopReason: "vad", utteranceId, bytesSent: utteranceBytesRef.current },
        });
        logInfo("utterance_stopped", { utteranceId, bytesSent: utteranceBytesRef.current });
      };

      // Send stop only after MR finishes flushing final chunk(s).
      const safety = setTimeout(finalizeStop, 500);
      mr.onstop = () => {
        clearTimeout(safety);
        // allow final ondataavailable to flush first
        setTimeout(finalizeStop, 0);
      };
      try {
        if (mr.state !== "inactive") mr.stop();
      } catch (_) {}
      return;
    }

    // No recorder: still send stop.
    sendJson({
      type: "stop",
      payload: { stopReason: "vad", utteranceId: utteranceIdRef.current, bytesSent: utteranceBytesRef.current },
    });
    pendingStopRef.current = false;
    logInfo("utterance_stopped", { utteranceId: utteranceIdRef.current, bytesSent: utteranceBytesRef.current });
  };

  const startStreaming = async () => {
    const timesliceMs = clampInt(chunkIntervalMs, {
      min: 20,
      max: 1000,
      fallback: 100,
    });
    const stallMs = clampInt(stallWarnMs, { min: 250, max: 60_000, fallback: 2000 });

    setChunkIntervalMs(timesliceMs);
    setStallWarnMs(stallMs);

    try {
      logInfo("mic_request", { constraints: effectiveConstraints });
      const stream = await navigator.mediaDevices.getUserMedia(effectiveConstraints);
      mediaStreamRef.current = stream;

      const audioTrack = stream.getAudioTracks()[0] || null;
      if (audioTrack && typeof audioTrack.getSettings === "function") {
        setAppliedTrackSettings(audioTrack.getSettings());
      }

      // Reset counters for this session.
      countersRef.current = { chunks: 0, bytes: 0 };
      setTotals({ chunks: 0, bytes: 0 });
      setRates({ chunksPerSec: 0, bytesPerSec: 0, avgChunkBytes: 0 });
      lastSendAtRef.current = null;
      setLastAudioSentAtMs(null);
      setStallActive(false);
      stallLoggedRef.current = false;
      setChatMessages([]);

      const mimeType = pickMimeType();
      currentMimeTypeRef.current = mimeType;

      // Production-grade Speech VAD (Silero) for markers + barge-in.
      await ensureSileroVad(stream);
      // Option 3: always send audio (PCM16LE), use VAD only for UI/markers.
      await ensureMicCaptureNode(stream, { chunkMs: 20 });

      setIsStreaming(true);
      logInfo("streaming_started", { timesliceMs, mimeType });

      // If VAD is disabled, behave like push-to-talk: start utterance immediately.
      if (!vadEnabled) startUtterance();
    } catch (err) {
      logError("streaming_start_failed", { error: stringifyErr(err) });
      // Protocol: notify backend we stopped.
      sendJson({ type: "stop", payload: { stopReason: "error" } });
      stopMedia();
      setIsStreaming(false);
    }
  };

  const stopStreaming = () => {
    // Legacy MR utterance flow (disabled in Option 3). Ensure it's stopped if running.
    try {
      stopUtterance();
    } catch (_) {}
    try {
      if (micCaptureNodeRef.current) micCaptureNodeRef.current.port.postMessage({ type: "reset" });
    } catch (_) {}
    stopMedia();
    setIsStreaming(false);
    logInfo("streaming_stopped", {});
  };

  const stopAssistantPlayback = () => {
    // Local stop (drop buffered audio immediately) and tell backend to stop TTS stream.
    ttsActiveRef.current = false;
    if (pcmNodeRef.current) {
      try {
        pcmNodeRef.current.port.postMessage({ type: "stop" });
      } catch (_) {
        resetPcmPlayer();
      }
    } else {
      resetPcmPlayer();
    }
    setAssistantPlayback((prev) => ({ ...prev, active: false, stallWarn: false }));
    sendJson({ type: "stop_playback" });
    logInfo("assistant_playback_stop", {});
  };

  // Auto-connect on mount; keep long-lived connection.
  useEffect(() => {
    connectWs();
    return () => {
      try {
        stopMedia();
      } catch (_) {}
      try {
        resetPcmPlayer();
      } catch (_) {}
      try {
        if (vadCtxRef.current) vadCtxRef.current.close();
      } catch (_) {}
      try {
        if (playbackCtxRef.current) playbackCtxRef.current.close();
      } catch (_) {}
      disconnectWs();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Reconnect if wsUrl changes (explicit, controlled).
  useEffect(() => {
    if (wsStatus === "connected" || wsStatus === "reconnecting") {
      logInfo("ws_url_changed", { wsUrl });
      disconnectWs();
      connectWs();
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [wsUrl]);

  // 1s rate ticker
  useEffect(() => {
    const t = setInterval(() => {
      const chunks = countersRef.current.chunks;
      const bytes = countersRef.current.bytes;
      countersRef.current = { chunks: 0, bytes: 0 };
      setRates({
        chunksPerSec: chunks,
        bytesPerSec: bytes,
        avgChunkBytes: chunks > 0 ? Math.round(bytes / chunks) : 0,
      });

      // Assistant playback receive rates + buffer stats
      const ttsChunks = ttsRxCountersRef.current.chunks;
      const ttsBytes = ttsRxCountersRef.current.bytes;
      ttsRxCountersRef.current = { chunks: 0, bytes: 0 };

      const { sampleRateHz } = pcmConfigRef.current;
      const queuedSamples = ttsQueuedSamplesRef.current;
      const bufferMs = sampleRateHz > 0 ? Math.round((queuedSamples / sampleRateHz) * 1000) : 0;

      const lastAudioRxAtMs = ttsLastRxAtRef.current;
      const stallWarn =
        ttsActiveRef.current && lastAudioRxAtMs != null ? nowMs() - lastAudioRxAtMs > 1000 : false;

      setAssistantPlayback((prev) => ({
        ...prev,
        bufferMs,
        underruns: ttsUnderrunsRef.current,
        drops: ttsDropsRef.current,
        contextSampleRateHz: playbackContextSampleRateRef.current,
        bytesPerSec: ttsBytes,
        chunksPerSec: ttsChunks,
        lastAudioRxAtMs,
        stallWarn,
      }));
    }, 1000);
    return () => clearInterval(t);
  }, []);

  // Stall detection ticker
  useEffect(() => {
    const t = setInterval(() => {
      // Only warn about stalls when we expect audio to be actively sent.
      // Option 3: audio is streamed continuously while `isStreaming` is true.
      const expectingAudio = isStreaming;
      if (!expectingAudio) {
        setStallActive(false);
        stallLoggedRef.current = false;
        return;
      }
      const last = lastSendAtRef.current;
      if (last == null) return;
      const delay = nowMs() - last;
      if (delay > stallWarnMs) {
        setStallActive(true);
        if (!stallLoggedRef.current) {
          stallLoggedRef.current = true;
          logWarn("audio_send_stalled", { lastSendDelayMs: delay, stallWarnMs });
        }
      } else {
        setStallActive(false);
        stallLoggedRef.current = false;
      }
    }, 250);
    return () => clearInterval(t);
  }, [isStreaming, stallWarnMs, vadEnabled]); // note: lastSendAtRef is mutable

  const canStart =
    !!navigator.mediaDevices?.getUserMedia &&
    !!window.MediaRecorder &&
    !!(window.AudioContext || window.webkitAudioContext) &&
    !!window.AudioWorkletNode;

  const wsStatusBadge = useMemo(() => {
    if (wsStatus === "connected") return { text: "connected", tone: "ok" };
    if (wsStatus === "reconnecting") return { text: "reconnecting", tone: "warn" };
    return { text: "closed", tone: "muted" };
  }, [wsStatus]);

  return (
    <div className="page">
      <header className="header">
        <div>
          <div className="title">Voice System Debug UI (v0)</div>
          <div className="subtitle">
            Streams opaque audio chunks over WebSocket; shows diagnostics for engineering validation.
          </div>
        </div>
        <div className={`badge badge-${wsStatusBadge.tone}`}>WS: {wsStatusBadge.text}</div>
      </header>

      <div className="grid">
        <section className="card">
          <div className="cardTitle">Controls</div>

          <div className="row">
            <button
              className="btn"
              onClick={() => (isStreaming ? stopStreaming() : startStreaming())}
              disabled={!canStart}
            >
              {isStreaming ? "Stop streaming" : "Start streaming"}
            </button>
            <button className="btnSecondary" onClick={() => sendJson({ type: "ping" })}>
              Send ping
            </button>
          </div>

          <div className="rowWrap">
            <label className="chk">
              <input
                type="checkbox"
                checked={vadEnabled}
                onChange={(e) => setVadEnabled(e.target.checked)}
                disabled={isStreaming}
              />
              Voice Activity Detection (VAD) (VAD) enabled
            </label>
          </div>

          <div className="kv">
            <div className="k">VAD threshold</div>
            <div className="v">
              <input
                className="inputSmall"
                type="number"
                min={-80}
                max={-10}
                value={vadConfig.thresholdDb}
                onChange={(e) =>
                  setVadConfig((p) => ({ ...p, thresholdDb: Number(e.target.value) }))
                }
                disabled={isStreaming}
              />
              <span className="unit">dB</span>
            </div>
          </div>

          <div className="kv">
            <div className="k">min speech</div>
            <div className="v">
              <input
                className="inputSmall"
                type="number"
                min={20}
                max={1000}
                value={vadConfig.minSpeechMs}
                onChange={(e) => setVadConfig((p) => ({ ...p, minSpeechMs: Number(e.target.value) }))}
                disabled={isStreaming}
              />
              <span className="unit">ms</span>
            </div>
          </div>

          <div className="kv">
            <div className="k">min silence</div>
            <div className="v">
              <input
                className="inputSmall"
                type="number"
                min={50}
                max={3000}
                value={vadConfig.minSilenceMs}
                onChange={(e) =>
                  setVadConfig((p) => ({ ...p, minSilenceMs: Number(e.target.value) }))
                }
                disabled={isStreaming}
              />
              <span className="unit">ms</span>
            </div>
          </div>

          <div className="kv">
            <div className="k">VAD state</div>
            <div className="v">
              {vadState.isSpeaking ? "speaking" : "silence"}{" "}
              {vadState.db == null ? "" : `(db=${vadState.db})`}
            </div>
          </div>

          <div className="row">
            <button className="btnSecondary" onClick={connectWs} disabled={wsStatus === "connected"}>
              Connect WS
            </button>
            <button className="btnSecondary" onClick={disconnectWs} disabled={wsStatus === "closed"}>
              Disconnect WS
            </button>
          </div>

          {!canStart && (
            <div className="warn">
              Media APIs unavailable. Requires HTTPS (or localhost) and a browser with `MediaRecorder`.
            </div>
          )}

          {stallActive && (
            <div className="warn">
              Warning: audio send appears stalled (no audio sent for &gt; {stallWarnMs}ms)
            </div>
          )}
        </section>

        <section className="card">
          <div className="cardTitle">Connection diagnostics</div>

          <div className="kv">
            <div className="k">WebSocket URL</div>
            <div className="v">
              <input
                className="input"
                value={wsUrl}
                onChange={(e) => setWsUrl(e.target.value)}
                spellCheck={false}
              />
            </div>
          </div>

          <div className="kv">
            <div className="k">readyState</div>
            <div className="v">{wsReadyState == null ? "null" : String(wsReadyState)}</div>
          </div>

          <div className="kv">
            <div className="k">reconnect attempt</div>
            <div className="v">{wsStatus === "reconnecting" ? wsAttempt : 0}</div>
          </div>

          <div className="kv">
            <div className="k">last WS event</div>
            <div className="v">{wsLastEventAtMs ? formatTs(wsLastEventAtMs) : "—"}</div>
          </div>

          <div className="kv">
            <div className="k">last RX JSON</div>
            <div className="v mono">{lastRxJson ? JSON.stringify(lastRxJson) : "—"}</div>
          </div>
        </section>

        <section className="card">
          <div className="cardTitle">Audio streaming stats</div>

          <div className="kv">
            <div className="k">chunk interval</div>
            <div className="v">
              <input
                className="inputSmall"
                type="number"
                min={20}
                max={1000}
                value={chunkIntervalMs}
                onChange={(e) => setChunkIntervalMs(e.target.value)}
              />
              <span className="unit">ms</span>
            </div>
          </div>

          <div className="kv">
            <div className="k">stall warn</div>
            <div className="v">
              <input
                className="inputSmall"
                type="number"
                min={250}
                max={60000}
                value={stallWarnMs}
                onChange={(e) => setStallWarnMs(e.target.value)}
              />
              <span className="unit">ms</span>
            </div>
          </div>

          <div className="kv">
            <div className="k">chunks/sec</div>
            <div className="v">{rates.chunksPerSec}</div>
          </div>

          <div className="kv">
            <div className="k">bytes/sec</div>
            <div className="v">{rates.bytesPerSec}</div>
          </div>

          <div className="kv">
            <div className="k">avg chunk size</div>
            <div className="v">{rates.avgChunkBytes} B</div>
          </div>

          <div className="kv">
            <div className="k">total chunks</div>
            <div className="v">{totals.chunks}</div>
          </div>

          <div className="kv">
            <div className="k">total bytes</div>
            <div className="v">{totals.bytes}</div>
          </div>

          <div className="kv">
            <div className="k">last audio sent</div>
            <div className="v">{lastAudioSentAtMs ? formatTs(lastAudioSentAtMs) : "—"}</div>
          </div>
        </section>

        <section className="card">
          <div className="cardTitle">Assistant playback (Pulse-Code Modulation (PCM) (PCM))</div>

          <div className="row">
            <button
              className="btnSecondary"
              onClick={stopAssistantPlayback}
              disabled={!assistantPlayback.active && assistantPlayback.bufferMs <= 0}
            >
              Stop assistant audio
            </button>
            {assistantPlayback.stallWarn && (
              <div className="warn" style={{ marginTop: 0 }}>
                Warning: assistant audio receive stalled
              </div>
            )}
          </div>

          <div className="kv">
            <div className="k">volume</div>
            <div className="v">
              <input
                className="inputSmall"
                type="number"
                min={0}
                max={150}
                value={playbackVolume}
                onChange={(e) => setPlaybackVolume(e.target.value)}
              />
              <span className="unit">%</span>
            </div>
          </div>

          <div className="kv">
            <div className="k">active</div>
            <div className="v">{assistantPlayback.active ? "true" : "false"}</div>
          </div>

          <div className="kv">
            <div className="k">format</div>
            <div className="v">{assistantPlayback.format || "—"}</div>
          </div>

          <div className="kv">
            <div className="k">sample rate</div>
            <div className="v">{assistantPlayback.sampleRateHz ? `${assistantPlayback.sampleRateHz} Hz` : "—"}</div>
          </div>

          <div className="kv">
            <div className="k">AudioContext (AC) sample rate</div>
            <div className="v">
              {assistantPlayback.contextSampleRateHz ? `${assistantPlayback.contextSampleRateHz} Hz` : "—"}
            </div>
          </div>

          <div className="kv">
            <div className="k">channels</div>
            <div className="v">{assistantPlayback.channels ?? "—"}</div>
          </div>

          <div className="kv">
            <div className="k">buffer</div>
            <div className="v">{assistantPlayback.bufferMs} ms</div>
          </div>

          <div className="kv">
            <div className="k">underruns</div>
            <div className="v">{assistantPlayback.underruns}</div>
          </div>

          <div className="kv">
            <div className="k">drops</div>
            <div className="v">{assistantPlayback.drops}</div>
          </div>

          <div className="kv">
            <div className="k">rx chunks/sec</div>
            <div className="v">{assistantPlayback.chunksPerSec}</div>
          </div>

          <div className="kv">
            <div className="k">rx bytes/sec</div>
            <div className="v">{assistantPlayback.bytesPerSec}</div>
          </div>

          <div className="kv">
            <div className="k">last audio rx</div>
            <div className="v">{assistantPlayback.lastAudioRxAtMs ? formatTs(assistantPlayback.lastAudioRxAtMs) : "—"}</div>
          </div>
        </section>

        <section className="card full">
          <div className="cardTitle">Chat</div>
          <div
            className="log"
            style={{
              maxHeight: 360,
              overflow: "auto",
              display: "flex",
              flexDirection: "column",
              gap: 10,
            }}
          >
            {chatMessages.length === 0 ? (
              <div className="logEmpty">No messages yet.</div>
            ) : (
              chatMessages.map((m) => (
                <div
                  key={m.id}
                  style={{
                    alignSelf: m.role === "user" ? "flex-end" : "flex-start",
                    maxWidth: "80%",
                    borderRadius: 12,
                    padding: "10px 12px",
                    background: m.role === "user" ? "rgba(59,130,246,0.15)" : "rgba(148,163,184,0.18)",
                    border: "1px solid rgba(148,163,184,0.25)",
                  }}
                >
                  <div style={{ fontSize: 12, opacity: 0.75, marginBottom: 4 }}>
                    {m.role === "user" ? "You" : "Agent"} · {formatTs(m.tsMs)}
                  </div>
                  <div style={{ whiteSpace: "pre-wrap" }}>{m.text}</div>
                </div>
              ))
            )}
          </div>
        </section>

        <section className="card full">
          <div className="cardTitle">Event log (bounded)</div>
          <div className="log">
            {logEntries.length === 0 ? (
              <div className="logEmpty">No events yet.</div>
            ) : (
              logEntries
                .slice()
                .reverse()
                .map((e) => (
                  <div key={e.id} className={`logRow log-${e.level}`}>
                    <div className="logTs">{formatTs(e.tsMs)}</div>
                    <div className="logEvt">{e.event}</div>
                    <div className="logDetail mono">
                      {e.detail == null ? "" : JSON.stringify(e.detail)}
                    </div>
                  </div>
                ))
            )}
          </div>
        </section>
      </div>
    </div>
  );
}

