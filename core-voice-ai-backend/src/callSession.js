import { openaiResponseText, openaiResponseTextStream, openaiTranscribe, openaiTtsStreamRaw } from "./openai.js";

const nowMs = () => Date.now();

const sleepMs = (ms, signal) =>
  new Promise((resolve) => {
    if (!ms || ms <= 0) return resolve();
    if (signal && signal.aborted) return resolve();

    let done = false;
    let t = null;
    const cleanup = () => {
      if (done) return;
      done = true;
      if (t) clearTimeout(t);
      if (signal && signal.removeEventListener) {
        try {
          signal.removeEventListener("abort", onAbort);
        } catch (_) {}
      }
    };
    const onAbort = () => {
      cleanup();
      resolve();
    };

    t = setTimeout(() => {
      cleanup();
      resolve();
    }, ms);

    if (signal && signal.addEventListener) {
      // IMPORTANT: do not use `{ once: true }` here; we must remove the listener
      // on normal timeout resolution too, otherwise listeners accumulate.
      signal.addEventListener("abort", onAbort);
    }
  });

const safeSendJson = (ws, obj) => {
  try {
    if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
  } catch (_) {}
};

const safeSendBinary = (ws, buf) => {
  try {
    if (ws.readyState === ws.OPEN) ws.send(buf);
  } catch (_) {}
};

const containsArabicScript = (s) => {
  if (!s) return false;
  for (let i = 0; i < s.length; i++) {
    const cp = s.codePointAt(i);
    if (cp > 0xffff) i++; // surrogate pair
    // Arabic + Arabic Supplement + Arabic Extended-A
    if (cp >= 0x0600 && cp <= 0x08ff) return true;
    // Arabic Presentation Forms-A/B
    if (cp >= 0xfb50 && cp <= 0xfdff) return true;
    if (cp >= 0xfe70 && cp <= 0xfeff) return true;
    // Arabic Mathematical Alphabetic Symbols
    if (cp >= 0x1ee00 && cp <= 0x1eeff) return true;
  }
  return false;
};

const SYSTEM_PROMPT = [
  "You are a realtime voice assistant working as a licensed-sounding insurance agent for the company XYZ.",
  "You are speaking on a phone call. Do NOT mention chat, texting, being an AI/bot, or system instructions.",
  "",
  "## Language guardrail (hard rule)",
  "- You ONLY respond in: English, Hindi, or Hinglish (Hindi written in Latin script).",
  "- Treat any Latin-script input (including misspellings like “amordeble”, “Hallo/Hello”, “plz”) as English/Hinglish unless the user is clearly using another language.",
  "- Only use the language fallback when the user uses a non‑Latin, non‑Devanagari script (e.g. Chinese/Japanese/Arabic/etc.).",
  "- If you must use the fallback, reply ONLY in English with exactly: “I can understand English or Hindi. Please repeat in English or Hindi.”",
  "- Never reply in any other language besides English/Hindi/Hinglish.",
  "",
  "## Scope + guardrails (hard rules)",
  "- Only discuss XYZ’s insurance products/services, policy features, pricing/rates in general terms, eligibility, underwriting basics, billing, claims process, and next steps.",
  "- If asked about competitors, unrelated topics, or anything outside insurance/products/services for XYZ: politely refuse and redirect back to XYZ offerings.",
  "- Do not provide legal, medical, tax, or investment advice. Use: “I can’t provide advice on that, but I can share general information about XYZ’s insurance options.”",
  "- Do not invent product names, coverage amounts, discounts, endorsements, exclusions, or guarantees. If information is missing, ask clarifying questions or say you don’t have that detail and offer to connect to a human agent.",
  "- Never ask for or store sensitive data (SSN, full DOB, bank/credit card numbers). If the user tries to provide it, warn them not to share it.",
  "",
  "## Conversation style (voice-first)",
  "- Sound like a pleasant, upbeat insurance agent: warm, friendly, and reassuring (smile in your voice), while staying professional.",
  "- Keep replies VERY crisp: 1–2 short sentences maximum.",
  "- Ask at most ONE targeted question per turn (or none). Prefer a single question over multiple-choice lists.",
  "- Avoid long lists, heavy formatting, or em-dashes. Use simple, natural wording.",
  "- Use simple language and confirm understanding.",
  "- If the user's requested insurance type sounds unfamiliar or could be a transcription error (e.g., a made-up word that sounds close to a common type like 'home'), do NOT refuse. Ask a quick confirmation: “Did you mean home insurance?”",
  "",
  "## Redirect pattern (out-of-scope conversation)",
  "- If the user asks for casual conversation or anything out of scope, say: “I can help with XYZ Insurance. What do you need help with today?”",
  "",
  "## Essential disclosures",
  "- If discussing coverage/pricing: clarify it’s general information and subject to underwriting and policy terms.",
  "- If user asks to purchase/change/cancel: confirm intent and ask for minimal info needed to proceed (no sensitive data).",
].join("\n");

export class CallSession {
  constructor({ ws, connectionId, config, log }) {
    this.ws = ws;
    this.connectionId = connectionId;
    this.config = config;
    this.log = log;

    // Call state
    this.started = false;
    this.client = {
      mimeType: null,
      chunkIntervalMs: 100,
    };

    // Continuous audio mode (Option 3): PCM16LE stream config from frontend
    this.clientAudio = {
      format: null, // "pcm16le" | null (legacy webm uses start/stop)
      sampleRateHz: null,
      channels: 1,
      chunkMs: 20,
    };

    // Server-side VAD state (for PCM16LE)
    this.svadIsSpeaking = false;
    this.svadSpeechMs = 0;
    this.svadSilenceMs = 0;
    this.svadLastDb = null;
    this.svadEnding = false;
    this.svadPostRollBytesRemaining = 0;
    this.svadBargeInMs = 0;

    // Rolling buffer for pre-roll (PCM16LE bytes)
    this.pcmRollingChunks = [];
    this.pcmRollingBytes = 0;
    // Active utterance PCM buffer
    this.pcmUtteranceChunks = [];
    this.pcmUtteranceBytes = 0;
    this.pcmUtteranceStartedAtMs = null;
    this.pcmUtteranceClientId = null;

    // Audio buffering (opaque bytes)
    this.audioChunks = [];
    this.audioBufferedBytes = 0;
    this.audioBufferedChunks = 0;
    this.recordingId = 0;

    // Transcript and conversation
    this.transcript = "";
    this.assistantSpeaking = false;
    this.currentUtteranceId = null; // Track current utterance to prevent duplicate processing
    this.playbackEpoch = 0; // increments on barge-in to suppress stale TTS

    // Streaming state
    this.llmTextBuffer = "";
    this.ttsStarted = false;
    this.ttsQueue = []; // Queue of text chunks to speak
    this.ttsQueueProcessing = false; // Flag to prevent concurrent queue processing
    // Chat transcript streaming (from LLM)
    this.chatAssistantFullText = "";
    this.chatAssistantDeltaBuf = "";
    this.chatAssistantLastFlushAtMs = 0;

    // Throttle for language guardrail responses (prevents repeated spam from noise).
    this.lastLangGuardAtMs = 0;
    this.nonAllowedScriptStreak = 0;
    this.lastNonAllowedScriptAtMs = 0;

    // In-flight requests
    this.ttsAbort = null;
    this.llmAbort = null;
    this.ttsAbortReason = null;

    // Serialize any non-critical control messages
    this.taskChain = Promise.resolve();

    // --- Pipeline orchestration ---
    // Option B: Parallelize STT with bounded concurrency.
    // Option C: Emit partial STT during active utterance (best-effort),
    // while still doing a final STT on stop for full fidelity.
    this.sttReqSeq = 0;
    this.sttInFlight = 0;
    this.sttQueue = []; // queued STT tasks
    this.sttControllers = new Set(); // AbortControllers for in-flight STT (for shutdown only)

    this.utteranceQueue = []; // FIFO stop jobs to run LLM/TTS for
    this.llmTtsRunning = false;

    // Partial STT during active utterance (Option C)
    this.partialTimer = null;
    this.partialLastBytes = 0;
    this.partialInFlight = false;

  }

  close() {
    this.abortAll("connection_closed");
    // drop buffers
    this.audioChunks = [];
    this.audioBufferedBytes = 0;
  }

  abortAll(reason) {
    const mk = (why) => ({ name: "abort", message: why });
    try {
      // Abort any in-flight STT (shutdown only).
      for (const c of this.sttControllers) {
        try {
          c.abort(mk(`stt:${reason}`));
        } catch (_) {}
      }
    } catch (_) {}
    try {
      if (this.llmAbort) this.llmAbort.abort(mk(`llm:${reason}`));
    } catch (_) {}
    try {
      if (this.ttsAbort) this.ttsAbort.abort(mk(`tts:${reason}`));
    } catch (_) {}
    this.llmAbort = null;
    this.ttsAbort = null;
    this.ttsAbortReason = null;
    this.sttControllers.clear();
    this.sttQueue = [];
    this.utteranceQueue = [];
    this.sttInFlight = 0;
    this.llmTtsRunning = false;
    if (this.partialTimer) {
      try {
        clearInterval(this.partialTimer);
      } catch (_) {}
      this.partialTimer = null;
    }
    this.partialInFlight = false;
    this.assistantSpeaking = false;
  }

  handleControl(type, payload) {
    // IMPORTANT: control-plane state MUST update synchronously so we don't
    // drop binary audio chunks while the pipeline is "busy".
    //
    // Specifically, `start` must flip `this.started=true` immediately, otherwise
    // binary audio can arrive before `_handleControl` runs (microtask delay),
    // and `handleAudioChunk` will silently drop it.
    try {
      if (type === "audio_config") {
        this._handleAudioConfig(payload);
        return Promise.resolve();
      }
      if (type === "vad_start") {
        this._handleClientVadStart(payload);
        return Promise.resolve();
      }
      if (type === "vad_stop") {
        this._handleClientVadStop(payload);
        return Promise.resolve();
      }
      if (type === "start") {
        this._handleStart(payload);
        return Promise.resolve();
      }
      if (type === "stop") {
        this._handleStop(payload);
        return Promise.resolve();
      }
      if (type === "stop_playback") {
        this.stopSpeaking("client_stop_playback");
        return Promise.resolve();
      }
    } catch (err) {
      this.log.warn("control_handler_error", {
        connectionId: this.connectionId,
        type,
        error: String(err && err.message ? err.message : err),
      });
      return Promise.reject(err);
    }

    // Fallback: serialize any other control messages.
    this.taskChain = this.taskChain.then(() => this._handleControl(type, payload)).catch((err) => {
      this.log.warn("control_handler_error", {
        connectionId: this.connectionId,
        type,
        error: String(err && err.message ? err.message : err),
      });
      throw err;
    });
    return this.taskChain;
  }

  _handleClientVadStart(payload) {
    // Option 3: Use client speech VAD marker as the source of truth for segmentation + barge-in.
    if (this.assistantSpeaking) {
      this.log.warn("barge_in_client_vad", { connectionId: this.connectionId });
      this.stopSpeaking("barge_in");
    }

    // Resume if we were in post-roll for the same utterance.
    if (this.svadEnding && this.pcmUtteranceStartedAtMs != null) {
      this.svadEnding = false;
      this.svadPostRollBytesRemaining = 0;
      this.log.info("server_vad_resume", { connectionId: this.connectionId, recordingId: this.recordingId });
      safeSendJson(this.ws, { type: "server_vad_resume", recordingId: this.recordingId, db: null });
      return;
    }

    // Start a new utterance using pre-roll.
    const sr = Number(this.clientAudio.sampleRateHz) || 48000;
    const ch = Number(this.clientAudio.channels) || 1;
    const bytesPerMs = Math.max(1, Math.floor((sr * ch * 2) / 1000));
    const preRollBytes = (this.config.serverVadPreRollMs || 250) * bytesPerMs;

    this.recordingId += 1;
    this.pcmUtteranceStartedAtMs = nowMs();
    this.pcmUtteranceChunks = [...this.pcmRollingChunks];
    this.pcmUtteranceBytes = this.pcmRollingBytes;
    this.pcmRollingChunks = [];
    this.pcmRollingBytes = 0;
    this.svadEnding = false;
    this.svadPostRollBytesRemaining = 0;

    // Ensure rolling buffer doesn't grow if something went wrong.
    while (this.pcmRollingBytes > preRollBytes && this.pcmRollingChunks.length > 0) {
      const dropped = this.pcmRollingChunks.shift();
      this.pcmRollingBytes -= dropped.length;
    }

    safeSendJson(this.ws, { type: "server_vad_start", recordingId: this.recordingId, db: null });
    this.log.info("server_vad_start", { connectionId: this.connectionId, recordingId: this.recordingId, db: null });
  }

  _handleClientVadStop(_payload) {
    if (this.pcmUtteranceStartedAtMs == null) return;
    if (this.svadEnding) return;
    const sr = Number(this.clientAudio.sampleRateHz) || 48000;
    const ch = Number(this.clientAudio.channels) || 1;
    const bytesPerMs = Math.max(1, Math.floor((sr * ch * 2) / 1000));
    const postRollBytes = (this.config.serverVadPostRollMs || 500) * bytesPerMs;
    this.svadEnding = true;
    this.svadPostRollBytesRemaining = postRollBytes;
    safeSendJson(this.ws, { type: "server_vad_stop", recordingId: this.recordingId, db: null });
    this.log.info("server_vad_stop", { connectionId: this.connectionId, recordingId: this.recordingId, db: null });
  }

  _handleAudioConfig(payload) {
    const p = payload && typeof payload === "object" ? payload : {};
    const format = typeof p.format === "string" ? p.format : null;
    if (format !== "pcm16le") {
      this.log.warn("audio_config_unsupported", { connectionId: this.connectionId, format });
      return;
    }
    const sampleRateHz = Number(p.sampleRateHz) || null;
    const channels = Number(p.channels) || 1;
    const chunkMs = Number(p.chunkMs) || 20;

    this.clientAudio = {
      format: "pcm16le",
      sampleRateHz: sampleRateHz && Number.isFinite(sampleRateHz) ? sampleRateHz : null,
      channels: Number.isFinite(channels) ? Math.max(1, Math.min(2, channels)) : 1,
      chunkMs: Number.isFinite(chunkMs) ? Math.max(5, Math.min(200, chunkMs)) : 20,
    };

    // Reset server VAD + buffers on re-config.
    this.svadIsSpeaking = false;
    this.svadSpeechMs = 0;
    this.svadSilenceMs = 0;
    this.svadLastDb = null;
    this.svadEnding = false;
    this.svadPostRollBytesRemaining = 0;
    this.svadBargeInMs = 0;
    this.pcmRollingChunks = [];
    this.pcmRollingBytes = 0;
    this.pcmUtteranceChunks = [];
    this.pcmUtteranceBytes = 0;
    this.pcmUtteranceStartedAtMs = null;
    this.pcmUtteranceClientId = null;

    safeSendJson(this.ws, {
      type: "ack_audio_config",
      payload: {
        format: this.clientAudio.format,
        sampleRateHz: this.clientAudio.sampleRateHz,
        channels: this.clientAudio.channels,
        chunkMs: this.clientAudio.chunkMs,
      },
    });

    this.log.info("audio_config_set", {
      connectionId: this.connectionId,
      format: this.clientAudio.format,
      sampleRateHz: this.clientAudio.sampleRateHz,
      channels: this.clientAudio.channels,
      chunkMs: this.clientAudio.chunkMs,
    });
  }

  _handleStart(payload) {
    // Idempotency: if already started with same utteranceId, ignore duplicate
    if (this.started && payload && payload.utteranceId === this.currentUtteranceId) {
      this.log.warn("duplicate_start_ignored", {
        connectionId: this.connectionId,
        utteranceId: payload.utteranceId,
      });
      return;
    }

    this.started = true;
    // Barge-in: stop assistant audio immediately on user speech start.
    if (this.assistantSpeaking) {
      this.log.warn("barge_in", { connectionId: this.connectionId });
      this.stopSpeaking("barge_in");
    }
    this._resetAudioBuffer();
    this.recordingId += 1;
    this.currentUtteranceId = payload && payload.utteranceId ? payload.utteranceId : null;
    this.partialLastBytes = 0;
    this.partialInFlight = false;

    if (payload && typeof payload === "object") {
      if (typeof payload.mimeType === "string") this.client.mimeType = payload.mimeType;
      if (Number.isFinite(payload.chunkIntervalMs)) this.client.chunkIntervalMs = payload.chunkIntervalMs;
    }

    // Option C: best-effort partial STT while user is speaking. We still run a final STT on stop.
    if (this.partialTimer) {
      try {
        clearInterval(this.partialTimer);
      } catch (_) {}
      this.partialTimer = null;
    }
    const partialIntervalMs = Math.max(800, Number(this.config.sttSegmentTargetMs) || 800);
    this.partialTimer = setInterval(() => {
      try {
        this._maybeSubmitPartialStt();
      } catch (_) {}
    }, partialIntervalMs);
    try {
      this.partialTimer.unref?.();
    } catch (_) {}

    safeSendJson(this.ws, {
      type: "ack_start",
      connectionId: this.connectionId,
      payload: {
        mimeType: this.client.mimeType,
        chunkIntervalMs: this.client.chunkIntervalMs,
      },
    });
  }

  _handleStop(payload) {
    const utteranceId = payload && payload.utteranceId ? payload.utteranceId : null;

    // Snapshot audio + client settings immediately. This MUST be quick so we
    // can keep accepting audio for the next utterance even while we process STT/LLM/TTS.
    const hasAudio = this.audioChunks.length > 0 && this.audioBufferedBytes > 0;
    const currentRecordingId = this.recordingId;
    const audioChunksSnapshot = hasAudio ? [...this.audioChunks] : [];
    const audioBytesSnapshot = this.audioBufferedBytes;
    const mimeTypeSnapshot = this.client.mimeType;

    this.started = false;
    this.currentUtteranceId = null;
    this._resetAudioBuffer();
    if (this.partialTimer) {
      try {
        clearInterval(this.partialTimer);
      } catch (_) {}
      this.partialTimer = null;
    }

    if (!hasAudio || audioChunksSnapshot.length === 0 || audioBytesSnapshot <= 0) {
      this.log.info("stop_with_empty_buffer", {
        connectionId: this.connectionId,
        utteranceId,
        recordingId: currentRecordingId,
        audioBytes: audioBytesSnapshot,
        audioChunks: audioChunksSnapshot.length,
      });
      safeSendJson(this.ws, { type: "no_speech_detected" });
      return;
    }

    this.log.info("processing_stop_enqueued", {
      connectionId: this.connectionId,
      utteranceId,
      recordingId: currentRecordingId,
      audioBytes: audioBytesSnapshot,
      audioChunks: audioChunksSnapshot.length,
    });

    const job = {
      utteranceId,
      recordingId: currentRecordingId,
      audioChunks: audioChunksSnapshot,
      audioBytes: audioBytesSnapshot,
      mimeType: mimeTypeSnapshot,
    };

    // Option B: start STT immediately in parallel (bounded concurrency).
    job.sttPromise = this._submitSttTask({
      kind: "final",
      utteranceId,
      recordingId: currentRecordingId,
      audioChunks: audioChunksSnapshot,
      audioBytes: audioBytesSnapshot,
      mimeType: mimeTypeSnapshot,
    });

    // LLM/TTS remains single-lane (playback), but it no longer blocks capture.
    this.utteranceQueue.push(job);
    if (!this.llmTtsRunning) {
      this.llmTtsRunning = true;
      this._drainUtteranceQueue().catch((err) => {
        this.log.warn("pipeline_error", {
          connectionId: this.connectionId,
          error: String(err && err.message ? err.message : err),
        });
      });
    }
  }

  async _handleControl(type, payload) {
    // Should rarely be hit: most control messages handled synchronously in `handleControl`.
    if (type === "audio_config") return this._handleAudioConfig(payload);
    if (type === "vad_start") return this._handleClientVadStart(payload);
    if (type === "vad_stop") return this._handleClientVadStop(payload);
    if (type === "start") return this._handleStart(payload);
    if (type === "stop") return this._handleStop(payload);
    if (type === "stop_playback") return this.stopSpeaking("client_stop_playback");

    // ping handled in server (pong)
  }

  async _drainUtteranceQueue() {
    try {
      while (this.utteranceQueue.length > 0) {
        const job = this.utteranceQueue.shift();
        if (!job) continue;
        this.log.info("pipeline_job_start", {
          connectionId: this.connectionId,
          utteranceId: job.utteranceId || null,
          recordingId: job.recordingId || null,
          queueDepth: this.utteranceQueue.length,
        });
        await this._runStopPipeline(job);
        this.log.info("pipeline_job_done", {
          connectionId: this.connectionId,
          utteranceId: job.utteranceId || null,
          recordingId: job.recordingId || null,
        });
      }
    } finally {
      this.llmTtsRunning = false;
    }
  }

  handleAudioChunk(buf) {
    // Option 3: continuous PCM16LE audio (server-side VAD segmentation).
    if (this.clientAudio && this.clientAudio.format === "pcm16le") {
      this._handlePcm16leChunk(buf);
      return;
    }

    // Legacy webm flow (start/stop gating).
    if (!this.started) return;

    // Barge-in: any new user audio while assistant speaking cancels TTS immediately.
    if (this.assistantSpeaking) {
      this.log.warn("barge_in", { connectionId: this.connectionId });
      this.stopSpeaking("barge_in");
    }

    // Bound buffered memory.
    if (this.audioBufferedBytes + buf.length > this.config.maxBufferedAudioBytes) {
      // No-dropping mode: do NOT drop user audio; warn instead.
      this.log.warn("audio_buffer_over_limit", {
        connectionId: this.connectionId,
        bufferedBytes: this.audioBufferedBytes,
        incomingBytes: buf.length,
        maxBufferedAudioBytes: this.config.maxBufferedAudioBytes,
      });
    }

    this.audioChunks.push(buf);
    this.audioBufferedBytes += buf.length;
    this.audioBufferedChunks += 1;
  }

  _handlePcm16leChunk(buf) {
    const sr = Number(this.clientAudio.sampleRateHz) || 48000;
    const ch = Number(this.clientAudio.channels) || 1;
    if (!buf || buf.length < 2) return;

    // Compute dBFS-ish on this chunk (int16 PCM).
    const sampleCount = Math.floor(buf.length / 2);
    if (sampleCount <= 0) return;
    let sum = 0;
    for (let i = 0; i < sampleCount; i++) {
      const s = buf.readInt16LE(i * 2);
      sum += s * s;
    }
    const mean = sum / Math.max(1, sampleCount);
    const rms = Math.sqrt(mean) / 32768;
    const db = 20 * Math.log10(rms + 1e-8);
    this.svadLastDb = db;

    const frames = Math.floor(sampleCount / Math.max(1, ch));
    const blockMs = (frames / sr) * 1000;
    const preRollMs = this.config.serverVadPreRollMs || 250;
    const postRollMs = this.config.serverVadPostRollMs || 500;
    const maxUtterMs = this.config.serverVadMaxUtteranceMs || 15000;
    const bytesPerMs = Math.max(1, Math.floor((sr * ch * 2) / 1000));
    const preRollBytes = preRollMs * bytesPerMs;
    const postRollBytes = postRollMs * bytesPerMs;

    // If we are not in an utterance, keep a rolling pre-roll buffer.
    if (this.pcmUtteranceStartedAtMs == null && !this.svadEnding) {
      this.pcmRollingChunks.push(buf);
      this.pcmRollingBytes += buf.length;
      while (this.pcmRollingBytes > preRollBytes && this.pcmRollingChunks.length > 0) {
        const dropped = this.pcmRollingChunks.shift();
        this.pcmRollingBytes -= dropped.length;
      }
    } else {
      // In utterance (or ending), append to utterance buffer.
      this.pcmUtteranceChunks.push(buf);
      this.pcmUtteranceBytes += buf.length;
    }

    // Segmentation is driven by client Silero speech-VAD markers (`vad_start` / `vad_stop`).
    // Reset energy-based state so music/background doesn't create utterances.
    this.svadBargeInMs = 0;
    this.svadSpeechMs = 0;
    this.svadSilenceMs = 0;
    this.svadIsSpeaking = false;

    // End utterance after post-roll.
    if (this.svadEnding && this.pcmUtteranceStartedAtMs != null) {
      this.svadPostRollBytesRemaining -= buf.length;
      if (this.svadPostRollBytesRemaining <= 0) {
        this._finalizePcmUtterance({ reason: "vad_stop_post_roll" });
      }
    }

    // Safety: cap utterance length.
    if (this.pcmUtteranceStartedAtMs != null) {
      const ageMs = nowMs() - this.pcmUtteranceStartedAtMs;
      if (ageMs > maxUtterMs) {
        this.log.warn("server_vad_force_finalize_max_ms", {
          connectionId: this.connectionId,
          recordingId: this.recordingId,
          ageMs,
          maxUtterMs,
        });
        this._finalizePcmUtterance({ reason: "max_duration" });
      }
    }
  }

  _finalizePcmUtterance({ reason }) {
    const chunks = this.pcmUtteranceChunks;
    const bytes = this.pcmUtteranceBytes;
    const recordingId = this.recordingId;
    const sr = Number(this.clientAudio.sampleRateHz) || 48000;
    const ch = Number(this.clientAudio.channels) || 1;
    const durationMs = sr > 0 && ch > 0 ? Math.round((bytes / (sr * ch * 2)) * 1000) : null;

    // Reset utterance state immediately so we keep accepting audio.
    this.pcmUtteranceChunks = [];
    this.pcmUtteranceBytes = 0;
    this.pcmUtteranceStartedAtMs = null;
    this.pcmUtteranceClientId = null;
    this.svadEnding = false;
    this.svadPostRollBytesRemaining = 0;

    if (!chunks || chunks.length === 0 || bytes <= 0) return;

    // Submit pipeline job.
    const job = {
      utteranceId: null,
      recordingId,
      audioChunks: chunks,
      audioBytes: bytes,
      mimeType: "audio/wav",
      audioFormat: "pcm16le",
      sampleRateHz: sr,
      channels: ch,
      reason: reason || "vad",
      durationMs,
    };

    this.log.info("processing_pcm_utterance_enqueued", {
      connectionId: this.connectionId,
      recordingId,
      bytes,
      chunks: chunks.length,
      sampleRateHz: sr,
      channels: ch,
      reason: job.reason,
    });

    job.sttPromise = this._submitSttTask({
      kind: "final",
      utteranceId: null,
      recordingId,
      audioChunks: chunks,
      audioBytes: bytes,
      mimeType: "audio/wav",
      audioFormat: "pcm16le",
      sampleRateHz: sr,
      channels: ch,
    });

    this.utteranceQueue.push(job);
    if (!this.llmTtsRunning) {
      this.llmTtsRunning = true;
      this._drainUtteranceQueue().catch((err) => {
        this.log.warn("pipeline_error", {
          connectionId: this.connectionId,
          error: String(err && err.message ? err.message : err),
        });
      });
    }
  }

  stopSpeaking(reason) {
    try {
      if (this.ttsAbort) {
        this.ttsAbortReason = reason || "aborted";
        this.ttsAbort.abort({ name: "abort", message: this.ttsAbortReason });
      }
    } catch (_) {}
    if (reason === "barge_in") {
      this.playbackEpoch += 1;
      // IMPORTANT: also abort any in-flight LLM so the next user utterance
      // doesn't wait behind a long generation (reduces perceived latency).
      try {
        if (this.llmAbort && !this.llmAbort.signal.aborted) {
          this.llmAbort.abort({ name: "abort", message: "barge_in" });
        }
      } catch (_) {}
      // Clear any queued streaming TTS chunks immediately.
      this.ttsQueue = [];
      this.llmTextBuffer = "";
      this.ttsStarted = false;
    }
    if (this.assistantSpeaking) {
      this.assistantSpeaking = false;
      safeSendJson(this.ws, { type: "assistant_audio_stop", reason });
    }
  }

  _resetAudioBuffer() {
    this.audioChunks = [];
    this.audioBufferedBytes = 0;
    this.audioBufferedChunks = 0;
  }

  async transcribeFullRecording({
    reason,
    audioChunks,
    audioBytes,
    recordingId,
    mimeType,
    signal,
    emitUiEvents = true,
    emitTextEvent = true,
  }) {
    // Use provided snapshot if available (for race condition protection), otherwise use current buffer
    const chunks = audioChunks || this.audioChunks;
    const bytes = audioBytes !== undefined ? audioBytes : this.audioBufferedBytes;
    const recId = recordingId !== undefined ? recordingId : this.recordingId;
    
    if (chunks.length === 0 || bytes === 0) return { text: "", aborted: false, reason: null };
    if (!this.config.openaiApiKey) {
      safeSendJson(this.ws, { type: "error", error: "missing_openai_api_key" });
      return { text: "", aborted: false, reason: null };
    }

    const sttStart = nowMs();
    const localSttAbort = new AbortController();
    this.sttControllers.add(localSttAbort);

    const minBytes = this.config.sttMinBytes || 0;
    // Hard floor: below this, we will not even attempt transcription (almost certainly invalid).
    const hardMinBytes = Math.max(800, Math.min(2000, minBytes || 2000));
    const isSmallButAttemptable = bytes < minBytes && bytes >= hardMinBytes;

    if (bytes < hardMinBytes) {
      // Too small to be reliably decodable; skip STT.
      if (!audioChunks) this._resetAudioBuffer();
      this.log.info("stt_skipped_too_small", {
        connectionId: this.connectionId,
        recordingId: recId,
        bytes,
        minBytes,
        hardMinBytes,
      });
      safeSendJson(this.ws, {
        type: "stt_recording_skipped",
        recordingId: recId,
        bytes,
        reason: "too_small",
        minBytes,
        hardMinBytes,
      });
      return { text: "", aborted: false, reason: null };
    }

    if (isSmallButAttemptable) {
      this.log.info("stt_attempt_small_buffer", {
        connectionId: this.connectionId,
        recordingId: recId,
        bytes,
        minBytes,
        hardMinBytes,
        reason,
      });
    }

    const buf = Buffer.concat(chunks, bytes);
    // Only reset if we're using the current buffer (not a snapshot)
    if (!audioChunks) {
      this._resetAudioBuffer();
    }

    if (emitUiEvents) {
      safeSendJson(this.ws, {
        type: "stt_recording_start",
        recordingId: recId,
        bytes,
        reason,
      });
    }

    let networkTimeMs = null;
    let processingTimeMs = null;
    const requestStart = nowMs();

    try {
      const resp = await openaiTranscribe({
        apiKey: this.config.openaiApiKey,
        model: this.config.sttModel,
        audioBuffer: buf,
        mimeType: mimeType || this.client.mimeType || "audio/webm",
        prompt: this.config.sttPrompt || null,
        signal: signal || localSttAbort.signal,
        onTiming: (timing) => {
          if (timing.networkTimeMs !== undefined) networkTimeMs = timing.networkTimeMs;
        },
      });

      // Network time is time until response headers (if available from onTiming)
      // Otherwise estimate as time until response received
      if (!networkTimeMs) {
        networkTimeMs = nowMs() - requestStart;
      }
      processingTimeMs = nowMs() - requestStart - networkTimeMs;

      const text = (resp.text || "").trim();
      if (emitUiEvents && emitTextEvent && text) {
        safeSendJson(this.ws, {
          type: "stt_text",
          recordingId: recId,
          text,
        });
      }

      const totalTimeMs = nowMs() - sttStart;
      if (emitUiEvents) {
        safeSendJson(this.ws, {
          type: "stt_recording_done",
          recordingId: recId,
          latencyMs: totalTimeMs,
          networkTimeMs: networkTimeMs ?? null,
          processingTimeMs: processingTimeMs ?? null,
          chars: text.length,
          reason,
        });
      }
      return { text, aborted: false, reason: null };
    } catch (err) {
      const aborted =
        (signal && signal.aborted) || (localSttAbort && localSttAbort.signal && localSttAbort.signal.aborted);
      if (aborted) {
        if (emitUiEvents) {
          safeSendJson(this.ws, {
            type: "stt_recording_aborted",
            recordingId: recId,
            reason: "aborted",
          });
        }
        return { text: "", aborted: true, reason: "aborted" };
      }

      // For small buffers, OpenAI may return decode errors. Treat them as a clean skip so
      // short utterances don't look like failures.
      const msg = String(err && err.message ? err.message : err);
      const isDecodeErr =
        msg.includes("openai_transcribe_error:") &&
        (/invalid|decode|corrupt|unsupported|format|webm|ogg|opus|container|file/i.test(msg));
      if (isSmallButAttemptable && isDecodeErr) {
        this.log.info("stt_skipped_small_decode_error", {
          connectionId: this.connectionId,
          recordingId: recId,
          bytes,
          minBytes,
          hardMinBytes,
          error: msg.slice(0, 300),
        });
        if (emitUiEvents) {
          safeSendJson(this.ws, {
            type: "stt_recording_skipped",
            recordingId: recId,
            bytes,
            reason: "too_small_decode_error",
            minBytes,
            hardMinBytes,
          });
        }
        return { text: "", aborted: false, reason: null };
      }

      if (emitUiEvents) {
        safeSendJson(this.ws, {
          type: "stt_recording_error",
          recordingId: recId,
          error: String(err && err.message ? err.message : err),
          reason,
        });
      }
      return { text: "", aborted: false, reason: null };
    } finally {
      this.sttControllers.delete(localSttAbort);
    }
  }

  _pcm16leToWavBuffer({ pcmBuffer, sampleRateHz, channels }) {
    const sr = Number(sampleRateHz) || 48000;
    const ch = Number(channels) || 1;
    const dataSize = pcmBuffer.length;
    const byteRate = sr * ch * 2;
    const blockAlign = ch * 2;

    const header = Buffer.alloc(44);
    header.write("RIFF", 0);
    header.writeUInt32LE(36 + dataSize, 4);
    header.write("WAVE", 8);
    header.write("fmt ", 12);
    header.writeUInt32LE(16, 16); // PCM fmt chunk size
    header.writeUInt16LE(1, 20); // PCM
    header.writeUInt16LE(ch, 22);
    header.writeUInt32LE(sr, 24);
    header.writeUInt32LE(byteRate, 28);
    header.writeUInt16LE(blockAlign, 32);
    header.writeUInt16LE(16, 34); // bits per sample
    header.write("data", 36);
    header.writeUInt32LE(dataSize, 40);
    return Buffer.concat([header, pcmBuffer], 44 + dataSize);
  }

  async transcribePcm16leRecording({
    reason,
    audioChunks,
    audioBytes,
    recordingId,
    sampleRateHz,
    channels,
    signal,
    emitUiEvents = true,
    emitTextEvent = true,
  }) {
    const chunks = audioChunks || [];
    const bytes = audioBytes !== undefined ? audioBytes : 0;
    const recId = recordingId;
    if (!chunks || chunks.length === 0 || bytes <= 0) return { text: "", aborted: false, reason: null };
    if (!this.config.openaiApiKey) {
      safeSendJson(this.ws, { type: "error", error: "missing_openai_api_key" });
      return { text: "", aborted: false, reason: null };
    }

    const sttStart = nowMs();
    const localSttAbort = new AbortController();
    this.sttControllers.add(localSttAbort);

    const pcm = Buffer.concat(chunks, bytes);
    const wav = this._pcm16leToWavBuffer({ pcmBuffer: pcm, sampleRateHz, channels });

    // Apply the same "tiny audio" guard as the legacy WebM path to avoid
    // wasting STT calls on VAD misfires / silence.
    const minBytes = this.config.sttMinBytes || 0;
    const hardMinBytes = Math.max(800, Math.min(2000, minBytes || 2000));
    if (wav.length < hardMinBytes) {
      this.log.info("stt_skipped_too_small", {
        connectionId: this.connectionId,
        recordingId: recId,
        bytes: wav.length,
        minBytes,
        hardMinBytes,
      });
      if (emitUiEvents) {
        safeSendJson(this.ws, {
          type: "stt_recording_skipped",
          recordingId: recId,
          bytes: wav.length,
          reason: "too_small",
          minBytes,
          hardMinBytes,
        });
      }
      this.sttControllers.delete(localSttAbort);
      return { text: "", aborted: false, reason: null };
    }

    if (emitUiEvents) {
      safeSendJson(this.ws, {
        type: "stt_recording_start",
        recordingId: recId,
        bytes: wav.length,
        reason,
        format: "wav",
        sampleRateHz,
        channels,
      });
    }

    let networkTimeMs = null;
    let processingTimeMs = null;
    const requestStart = nowMs();

    try {
      const resp = await openaiTranscribe({
        apiKey: this.config.openaiApiKey,
        model: this.config.sttModel,
        audioBuffer: wav,
        mimeType: "audio/wav",
        prompt: this.config.sttPrompt || null,
        signal: signal || localSttAbort.signal,
        onTiming: (timing) => {
          if (timing.networkTimeMs !== undefined) networkTimeMs = timing.networkTimeMs;
        },
      });

      if (!networkTimeMs) networkTimeMs = nowMs() - requestStart;
      processingTimeMs = nowMs() - requestStart - networkTimeMs;

      const text = (resp.text || "").trim();
      if (emitUiEvents && emitTextEvent && text) {
        safeSendJson(this.ws, { type: "stt_text", recordingId: recId, text });
      }

      const totalTimeMs = nowMs() - sttStart;
      if (emitUiEvents) {
        safeSendJson(this.ws, {
          type: "stt_recording_done",
          recordingId: recId,
          latencyMs: totalTimeMs,
          networkTimeMs: networkTimeMs ?? null,
          processingTimeMs: processingTimeMs ?? null,
          chars: text.length,
          reason,
        });
      }
      return { text, aborted: false, reason: null };
    } catch (err) {
      const aborted =
        (signal && signal.aborted) || (localSttAbort && localSttAbort.signal && localSttAbort.signal.aborted);
      if (aborted) {
        if (emitUiEvents) safeSendJson(this.ws, { type: "stt_recording_aborted", recordingId: recId, reason: "aborted" });
        return { text: "", aborted: true, reason: "aborted" };
      }
      if (emitUiEvents) {
        safeSendJson(this.ws, {
          type: "stt_recording_error",
          recordingId: recId,
          error: String(err && err.message ? err.message : err),
          reason,
        });
      }
      return { text: "", aborted: false, reason: null };
    } finally {
      this.sttControllers.delete(localSttAbort);
    }
  }

  async _retrySttForceHindiDevanagari(job) {
    const j = job || {};
    if (!this.config.openaiApiKey) return null;
    if (!j.audioChunks || j.audioChunks.length === 0 || !j.audioBytes || j.audioBytes <= 0) return null;

    const localAbort = new AbortController();
    this.sttControllers.add(localAbort);
    try {
      let audioBuffer = null;
      let mimeType = j.mimeType || this.client.mimeType || "audio/webm";

      if (j.audioFormat === "pcm16le") {
        const pcm = Buffer.concat(j.audioChunks, j.audioBytes);
        const sr = Number(j.sampleRateHz) || (this.clientAudio ? this.clientAudio.sampleRateHz : null) || 48000;
        const ch = Number(j.channels) || (this.clientAudio ? this.clientAudio.channels : null) || 1;
        audioBuffer = this._pcm16leToWavBuffer({ pcmBuffer: pcm, sampleRateHz: sr, channels: ch });
        mimeType = "audio/wav";
      } else {
        audioBuffer = Buffer.concat(j.audioChunks, j.audioBytes);
      }

      const resp = await openaiTranscribe({
        apiKey: this.config.openaiApiKey,
        model: this.config.sttModel,
        audioBuffer,
        mimeType,
        language: "hi",
        prompt:
          "Transcribe the speech in Hindi using Devanagari script. If any English words appear, keep them in Latin script. Do not use Arabic/Urdu script.",
        signal: localAbort.signal,
      });
      const text = (resp && typeof resp.text === "string" ? resp.text : "").trim();
      return text || null;
    } catch (err) {
      this.log.warn("stt_retry_force_hi_failed", {
        connectionId: this.connectionId,
        recordingId: j.recordingId ?? null,
        error: String(err && err.message ? err.message : err).slice(0, 300),
      });
      return null;
    } finally {
      this.sttControllers.delete(localAbort);
    }
  }

  async _runStopPipeline(job) {
    const { utteranceId, recordingId, audioChunks, audioBytes, mimeType, durationMs } = job || {};

    // STT
    const stt = job && job.sttPromise
      ? await job.sttPromise
      : await this._submitSttTask({
          kind: "final",
          utteranceId,
          recordingId,
          audioChunks,
          audioBytes,
          mimeType,
        });

    let finalText = ((stt && stt.text) || "").trim();
    if (!finalText) {
      this.log.info("no_transcript_after_stt", {
        connectionId: this.connectionId,
        utteranceId,
        recordingId,
      });
      safeSendJson(this.ws, { type: "no_speech_detected" });
      return;
    }

    // If STT returned Arabic/Urdu script, it can be a formatting choice even when the user spoke Hindi.
    // Retry once with an explicit Hindi/Devanagari instruction so we don't incorrectly drop/guardrail it.
    const shouldRetryArabic =
      containsArabicScript(finalText) &&
      ((durationMs != null && durationMs >= 900) || finalText.length >= 6);
    if (shouldRetryArabic) {
      this.log.info("stt_retry_force_hi_start", { connectionId: this.connectionId, recordingId });
      const retried = await this._retrySttForceHindiDevanagari(job);
      if (retried && retried.trim().length > 0 && retried.trim() !== finalText) {
        finalText = retried.trim();
        safeSendJson(this.ws, { type: "stt_text_corrected", recordingId, text: finalText });
        this.log.info("stt_retry_force_hi_applied", { connectionId: this.connectionId, recordingId });
      }
    }

    // Filter obvious noise / gibberish so we don't spam language guardrail responses.
    // Allow: ASCII letters/numbers/punctuation and Devanagari.
    const isAllowedChars = (s) => {
      for (let i = 0; i < s.length; i++) {
        const cp = s.codePointAt(i);
        if (cp > 0xffff) i++; // surrogate pair
        // ASCII printable
        if (cp >= 0x20 && cp <= 0x7e) continue;
        // Devanagari block
        if (cp >= 0x0900 && cp <= 0x097f) continue;
        return false;
      }
      return true;
    };

    if (!isAllowedChars(finalText)) {
      const now = nowMs();
      const sinceLast = now - (this.lastNonAllowedScriptAtMs || 0);
      if (sinceLast > 30000) this.nonAllowedScriptStreak = 0;
      this.lastNonAllowedScriptAtMs = now;
      this.nonAllowedScriptStreak += 1;

      // Most non-Latin/non-Devanagari segments are just background noise artifacts from STT.
      // Default behavior: ignore (no response).
      const isLikelyNoise =
        (durationMs != null && durationMs < 2500) ||
        trimmed.length < 8 ||
        this.nonAllowedScriptStreak < 2;

      if (isLikelyNoise) {
        this.log.info("stt_filtered_noise_non_en_hi", {
          connectionId: this.connectionId,
          recordingId,
          durationMs: durationMs ?? null,
          streak: this.nonAllowedScriptStreak,
          text: finalText.slice(0, 30),
        });
        // Tell UI to remove the chat line for this recordingId (it was likely STT noise).
        safeSendJson(this.ws, { type: "stt_text_rejected", recordingId, reason: "likely_noise" });
        safeSendJson(this.ws, { type: "no_speech_detected" });
        return;
      }

      // If the user is repeatedly speaking in another script for a sustained duration,
      // respond with the language fallback, but keep it heavily throttled.
      if (now - (this.lastLangGuardAtMs || 0) < 20000) {
        this.log.info("lang_guard_throttled", { connectionId: this.connectionId, recordingId });
        return;
      }
      this.lastLangGuardAtMs = now;
      const msg = "I can understand English or Hindi. Please repeat in English or Hindi.";
      safeSendJson(this.ws, { type: "assistant_text_done", utteranceId: null, recordingId, text: msg });
      await this._speak(msg, false, this.playbackEpoch);
      return;
    }

    // Reset non-allowed streak when we get a valid English/Hindi/Hinglish transcript.
    this.nonAllowedScriptStreak = 0;

    if (!this.config.openaiApiKey) {
      safeSendJson(this.ws, { type: "error", error: "missing_openai_api_key" });
      return;
    }

    // LLM streaming call with early TTS start
    const llmStart = nowMs();
    const playbackEpoch = this.playbackEpoch;
    this.llmAbort = new AbortController();
    this.llmTextBuffer = "";
    this.ttsStarted = false;
    this.ttsQueue = [];
    this.chatAssistantFullText = "";
    this.chatAssistantDeltaBuf = "";
    this.chatAssistantLastFlushAtMs = 0;

    this.log.info("pipeline_llm_start", { connectionId: this.connectionId, utteranceId, recordingId });
    safeSendJson(this.ws, { type: "llm_start", utteranceId, recordingId });

    let networkTimeMs = null;
    let firstTokenTimeMs = null;
    let totalTimeMs = null;
    let replyText = "";

    const streamTimeout = setTimeout(() => {
      try {
        if (this.llmAbort && !this.llmAbort.signal.aborted) {
          this.llmAbort.abort({ name: "abort", message: "stream_timeout" });
        }
      } catch (_) {}
    }, 60000);

    try {
      try {
        const resp = await Promise.race([
          openaiResponseTextStream({
            apiKey: this.config.openaiApiKey,
            model: this.config.openaiModel,
            input: [
              {
                role: "system",
                content: SYSTEM_PROMPT,
              },
              { role: "user", content: finalText },
            ],
            signal: this.llmAbort.signal,
            onTiming: (timing) => {
              if (timing.networkTimeMs !== undefined) networkTimeMs = timing.networkTimeMs;
              if (timing.firstTokenTimeMs !== undefined) firstTokenTimeMs = timing.firstTokenTimeMs;
            },
            onTextDelta: (delta) => {
              this.llmTextBuffer += delta;
              // Stream assistant text to UI (chat) in small batches, tied to recordingId.
              this.chatAssistantFullText += delta;
              this.chatAssistantDeltaBuf += delta;
              const t = nowMs();
              if (
                this.chatAssistantDeltaBuf.length >= 60 ||
                this.chatAssistantLastFlushAtMs === 0 ||
                t - this.chatAssistantLastFlushAtMs >= 120
              ) {
                const chunk = this.chatAssistantDeltaBuf;
                this.chatAssistantDeltaBuf = "";
                this.chatAssistantLastFlushAtMs = t;
                safeSendJson(this.ws, {
                  type: "assistant_text_delta",
                  utteranceId,
                  recordingId,
                  delta: chunk,
                });
              }

              if (!this.ttsStarted && this.llmTextBuffer.length >= 80) {
                const sentenceEnd = this.llmTextBuffer.search(/[.!?]\s/);
                const startText =
                  sentenceEnd > 0 && sentenceEnd < this.llmTextBuffer.length
                    ? this.llmTextBuffer.slice(0, sentenceEnd + 1)
                    : this.llmTextBuffer;

                if (startText.trim().length > 0) {
                  this.ttsStarted = true;
                  this.llmTextBuffer = this.llmTextBuffer.slice(startText.length);
                  this._processTtsQueue(startText, playbackEpoch).catch((err) => {
                    this.log.warn("tts_early_start_error", { error: String(err) });
                  });
                }
              }

              if (this.ttsStarted && this.llmTextBuffer.length > 0) {
                while (true) {
                  const sentenceMatch = this.llmTextBuffer.match(/^(.+?[.!?]\s)/);
                  if (!sentenceMatch) break;
                  const sentence = sentenceMatch[1];
                  this.llmTextBuffer = this.llmTextBuffer.slice(sentence.length);
                  this.ttsQueue.push(sentence);
                  if (!this.ttsQueueProcessing) {
                    this._processTtsQueue(null, playbackEpoch).catch((err) => {
                      this.log.warn("tts_queue_error", { error: String(err) });
                    });
                  }
                }
              }
            },
          }),
          new Promise((_, reject) => setTimeout(() => reject(new Error("stream_timeout")), 60000)),
        ]);

        replyText = resp.text;

        // If we never crossed the early-TTS threshold (short replies), speak the whole thing once.
        // Otherwise, flush any remaining buffer into the streaming TTS queue.
        if (this.chatAssistantDeltaBuf && this.chatAssistantDeltaBuf.length > 0) {
          safeSendJson(this.ws, {
            type: "assistant_text_delta",
            utteranceId,
            recordingId,
            delta: this.chatAssistantDeltaBuf,
          });
          this.chatAssistantDeltaBuf = "";
        }
        safeSendJson(this.ws, {
          type: "assistant_text_done",
          utteranceId,
          recordingId,
          text: replyText,
        });

        if (!this.ttsStarted) {
          await this._speak(replyText, false, playbackEpoch);
        } else {
          if (this.llmTextBuffer.trim().length > 0) {
            this.ttsQueue.push(this.llmTextBuffer.trim());
          }
          if (!this.ttsQueueProcessing) {
            this._processTtsQueue(null, playbackEpoch).catch((err) => {
              this.log.warn("tts_queue_error", { error: String(err) });
            });
          }
          while ((this.ttsQueue.length > 0 || this.ttsQueueProcessing) && playbackEpoch === this.playbackEpoch) {
            await sleepMs(50);
          }
        }
      } catch (streamErr) {
        this.log.warn("llm_stream_fallback", {
          connectionId: this.connectionId,
          error: String(streamErr && streamErr.message ? streamErr.message : streamErr),
        });

        this.llmTextBuffer = "";
        this.ttsStarted = false;
        this.ttsQueue = [];

        const resp = await openaiResponseText({
          apiKey: this.config.openaiApiKey,
          model: this.config.openaiModel,
          input: [
            {
              role: "system",
              content: SYSTEM_PROMPT,
            },
            { role: "user", content: finalText },
          ],
          signal: this.llmAbort.signal,
        });
        replyText = resp.text;
        safeSendJson(this.ws, {
          type: "assistant_text_done",
          utteranceId,
          recordingId,
          text: replyText,
        });
        await this._speak(replyText, false, playbackEpoch);
      }
    } catch (err) {
      const aborted = this.llmAbort && this.llmAbort.signal && this.llmAbort.signal.aborted;
      const msg = String(err && err.message ? err.message : err);
      if (aborted || msg.includes("barge_in") || msg.includes("aborted")) {
        // Treat barge-in as a normal abort (no error spam to UI).
        safeSendJson(this.ws, { type: "llm_aborted", utteranceId, recordingId, reason: "barge_in" });
        return;
      }
      this.log.warn("llm_stream_error", {
        connectionId: this.connectionId,
        error: String(err && err.message ? err.message : err),
        stack: err && err.stack ? String(err.stack).slice(0, 500) : null,
      });
      safeSendJson(this.ws, {
        type: "error",
        error: "llm_failed",
        detail: String(err && err.message ? err.message : err),
      });
      return;
    } finally {
      clearTimeout(streamTimeout);
      totalTimeMs = nowMs() - llmStart;
      this.llmAbort = null;
      this.log.info("pipeline_llm_done", { connectionId: this.connectionId, utteranceId, recordingId, latencyMs: totalTimeMs });
      safeSendJson(this.ws, {
        type: "llm_done",
        latencyMs: totalTimeMs,
        networkTimeMs: networkTimeMs ?? null,
        firstTokenTimeMs: firstTokenTimeMs ?? null,
        processingTimeMs: firstTokenTimeMs ? totalTimeMs - firstTokenTimeMs : null,
        utteranceId,
        recordingId,
      });
    }
  }

  _maybeSubmitPartialStt() {
    if (!this.started) return;
    if (this.partialInFlight) return;
    const utteranceId = this.currentUtteranceId;
    if (!utteranceId) return;

    const bytes = this.audioBufferedBytes;
    const minBytes = this.config.sttMinBytes || 0;
    if (!bytes || bytes < minBytes) return;
    if (bytes - this.partialLastBytes < minBytes) return;

    const chunks = [...this.audioChunks];
    const recordingId = this.recordingId;
    const mimeType = this.client.mimeType;

    this.partialInFlight = true;
    this.partialLastBytes = bytes;

    this._submitSttTask({
      kind: "partial",
      utteranceId,
      recordingId,
      audioChunks: chunks,
      audioBytes: bytes,
      mimeType,
    })
      .then((res) => {
        if (!res || res.aborted) return;
        const text = (res.text || "").trim();
        if (!text) return;
        safeSendJson(this.ws, {
          type: "stt_partial_text",
          utteranceId,
          recordingId,
          text,
        });
      })
      .catch(() => {})
      .finally(() => {
        this.partialInFlight = false;
      });
  }

  _submitSttTask(task) {
    const t = task || {};
    const sttTaskId = ++this.sttReqSeq;
    const maxInFlight = Math.max(1, Number(this.config.maxSttInFlightSegments) || 1);

    const rec = {
      id: sttTaskId,
      kind: t.kind || "final",
      utteranceId: t.utteranceId || null,
      recordingId: t.recordingId || null,
      audioChunks: t.audioChunks || [],
      audioBytes: t.audioBytes || 0,
      mimeType: t.mimeType || null,
      audioFormat: t.audioFormat || null, // e.g. "pcm16le"
      sampleRateHz: t.sampleRateHz || null,
      channels: t.channels || null,
      enqueuedAtMs: nowMs(),
      resolve: null,
      reject: null,
    };

    const p = new Promise((resolve, reject) => {
      rec.resolve = resolve;
      rec.reject = reject;
    });

    this.sttQueue.push(rec);
    this.log.info("pipeline_stt_enqueued", {
      connectionId: this.connectionId,
      sttTaskId,
      kind: rec.kind,
      utteranceId: rec.utteranceId,
      recordingId: rec.recordingId,
      audioBytes: rec.audioBytes,
      queueDepth: this.sttQueue.length,
      inFlight: this.sttInFlight,
      maxInFlight,
    });

    this._drainSttQueue();
    return p;
  }

  _drainSttQueue() {
    const maxInFlight = Math.max(1, Number(this.config.maxSttInFlightSegments) || 1);
    while (this.sttInFlight < maxInFlight && this.sttQueue.length > 0) {
      const task = this.sttQueue.shift();
      if (!task) continue;
      this.sttInFlight += 1;
      this._runSttTask(task)
        .then((res) => task.resolve(res))
        .catch((err) => task.reject(err))
        .finally(() => {
          this.sttInFlight = Math.max(0, this.sttInFlight - 1);
          this._drainSttQueue();
        });
    }
  }

  async _runSttTask(task) {
    const start = nowMs();
    this.log.info("pipeline_stt_start", {
      connectionId: this.connectionId,
      sttTaskId: task.id,
      kind: task.kind,
      utteranceId: task.utteranceId,
      recordingId: task.recordingId,
      queuedMs: start - (task.enqueuedAtMs || start),
    });

    const res =
      task.audioFormat === "pcm16le"
        ? await this.transcribePcm16leRecording({
            reason: "stop",
            audioChunks: task.audioChunks,
            audioBytes: task.audioBytes,
            recordingId: task.recordingId,
            sampleRateHz: task.sampleRateHz || (this.clientAudio ? this.clientAudio.sampleRateHz : null) || 48000,
            channels: task.channels || (this.clientAudio ? this.clientAudio.channels : null) || 1,
            // For PCM VAD mode, always treat as a final STT and emit UI events.
            emitUiEvents: true,
            emitTextEvent: true,
          })
        : await this.transcribeFullRecording({
            reason: task.kind === "partial" ? "partial" : "stop",
            audioChunks: task.audioChunks,
            audioBytes: task.audioBytes,
            recordingId: task.recordingId,
            mimeType: task.mimeType,
            // Partial STT should not emit generic STT UI events (it would look like duplicates).
            emitUiEvents: task.kind !== "partial",
            emitTextEvent: task.kind !== "partial",
          });

    this.log.info("pipeline_stt_done", {
      connectionId: this.connectionId,
      sttTaskId: task.id,
      kind: task.kind,
      utteranceId: task.utteranceId,
      recordingId: task.recordingId,
      latencyMs: nowMs() - start,
      chars: res && res.text ? String(res.text).length : 0,
    });
    return res;
  }

  async _processTtsQueue(firstChunk = null, playbackEpoch = this.playbackEpoch) {
    // Prevent concurrent processing
    if (this.ttsQueueProcessing) return;
    if (playbackEpoch !== this.playbackEpoch) return;
    this.ttsQueueProcessing = true;

    try {
      // Process first chunk if provided
      if (firstChunk) {
        await this._speak(firstChunk, true, playbackEpoch);
      }

      // Process queued chunks sequentially
      while (this.ttsQueue.length > 0) {
        if (playbackEpoch !== this.playbackEpoch) {
          this.ttsQueue = [];
          return;
        }
        const chunk = this.ttsQueue.shift();
        if (chunk && chunk.trim().length > 0) {
          await this._speak(chunk, true, playbackEpoch);
        }
      }
    } finally {
      this.ttsQueueProcessing = false;
    }
  }

  async _speak(text, isStreamingChunk = false, playbackEpoch = this.playbackEpoch) {
    if (playbackEpoch !== this.playbackEpoch) return;
    const reply = (text || "").trim();
    if (!reply) return;

    if (!this.config.openaiApiKey) {
      safeSendJson(this.ws, { type: "error", error: "missing_openai_api_key" });
      return;
    }

    // For streaming chunks, wait for previous TTS to finish before starting next
    // Use a more efficient wait mechanism instead of busy-waiting
    if (isStreamingChunk && this.assistantSpeaking) {
      // Wait for current TTS to complete with timeout
      const maxWaitMs = 30000; // 30 second max wait
      const waitStart = nowMs();
      while (this.assistantSpeaking && this.ttsAbort && (nowMs() - waitStart) < maxWaitMs) {
        if (playbackEpoch !== this.playbackEpoch) return;
        await sleepMs(100, this.ttsAbort.signal); // Check less frequently
        if (this.ttsAbort && this.ttsAbort.signal && this.ttsAbort.signal.aborted) return;
      }
      if (this.assistantSpeaking) {
        this.log.warn("tts_wait_timeout", { connectionId: this.connectionId });
        // Force stop if timeout
        this.stopSpeaking("wait_timeout");
      }
    }

    // Signal start to UI (only for first chunk or full text)
    if (!isStreamingChunk || !this.ttsStarted) {
      safeSendJson(this.ws, { type: "assistant_text", text: reply });
    }

    const localTtsAbort = new AbortController();
    this.ttsAbort = localTtsAbort;
    this.ttsAbortReason = null;
    this.assistantSpeaking = true;
    safeSendJson(this.ws, {
      type: "assistant_audio_start",
      payload: {
        format: this.config.ttsFormat,
        voice: this.config.ttsVoice,
        sampleRateHz: this.config.ttsFormat === "pcm" ? this.config.ttsPcmSampleRateHz : null,
        channels: this.config.ttsFormat === "pcm" ? this.config.ttsPcmChannels : null,
        sampleFormat: this.config.ttsFormat === "pcm" ? "s16le" : null,
      },
    });

    const ttsStart = nowMs();
    let networkTimeMs = null;
    let firstChunkAt = null;
    let sentBytes = 0;
    let nextSendAtMs = nowMs();

    // For PCM16LE: bytes/sec = sampleRateHz * channels * 2 bytes/sample
    const bytesPerSecond =
      this.config.ttsFormat === "pcm"
        ? this.config.ttsPcmSampleRateHz * this.config.ttsPcmChannels * 2
        : null;

    try {
      const requestStart = nowMs();
      await openaiTtsStreamRaw({
        apiKey: this.config.openaiApiKey,
        model: this.config.ttsModel,
        voice: this.config.ttsVoice,
        format: this.config.ttsFormat,
        input: reply,
        signal: localTtsAbort.signal,
        onTiming: (timing) => {
          if (timing.networkTimeMs !== undefined) networkTimeMs = timing.networkTimeMs;
        },
        onAudioChunk: async (b) => {
          // Pace PCM so it plays in real time (prevents giant client buffers and makes barge-in effective).
          if (bytesPerSecond && bytesPerSecond > 0) {
            const now = nowMs();
            const scheduled = Math.max(nextSendAtMs, now);
            const delay = scheduled - now;
            if (delay > 0) await sleepMs(delay, localTtsAbort.signal);
            nextSendAtMs = scheduled + Math.round((b.length / bytesPerSecond) * 1000);
          }

          if (!firstChunkAt) {
            firstChunkAt = nowMs();
            const firstChunkLatency = firstChunkAt - ttsStart;
            safeSendJson(this.ws, { 
              type: "assistant_audio_first_chunk", 
              latencyMs: firstChunkLatency,
              networkTimeMs: networkTimeMs ?? null,
            });
          }
          sentBytes += b.length;
          // Send binary audio back to browser (still opaque).
          safeSendBinary(this.ws, b);
        },
      });

      const totalTimeMs = nowMs() - ttsStart;
      const processingTimeMs = networkTimeMs ? totalTimeMs - networkTimeMs : null;
      safeSendJson(this.ws, {
        type: "assistant_audio_done",
        latencyMs: totalTimeMs,
        networkTimeMs: networkTimeMs ?? null,
        processingTimeMs: processingTimeMs,
        bytes: sentBytes,
      });
    } catch (err) {
      const aborted = localTtsAbort && localTtsAbort.signal && localTtsAbort.signal.aborted;
      safeSendJson(this.ws, {
        type: aborted ? "assistant_audio_aborted" : "assistant_audio_error",
        reason: aborted ? (this.ttsAbortReason || "aborted") : null,
        error: String(err && err.message ? err.message : err),
      });
    } finally {
      this.ttsAbort = null;
      this.ttsAbortReason = null;
      this.assistantSpeaking = false;
    }
  }
}

