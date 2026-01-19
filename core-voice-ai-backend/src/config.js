const envInt = (name, def) => {
  const raw = process.env[name];
  if (raw == null || raw === "") return def;
  const n = Number.parseInt(raw, 10);
  return Number.isFinite(n) ? n : def;
};

const envStr = (name, def) => {
  const raw = process.env[name];
  if (raw == null || raw === "") return def;
  return String(raw);
};

const envFloat = (name, def) => {
  const raw = process.env[name];
  if (raw == null || raw === "") return def;
  const n = Number.parseFloat(String(raw));
  return Number.isFinite(n) ? n : def;
};

const config = {
  host: envStr("HOST", "0.0.0.0"),
  port: envInt("PORT", 8080),

  // OpenAI (OpenAI) configuration (never log the key).
  openaiApiKey: envStr("OPENAI_API_KEY", ""),
  openaiModel: envStr("OPENAI_MODEL", "gpt-5.2"),
  sttModel: envStr("OPENAI_STT_MODEL", "gpt-4o-mini-transcribe"),
  // Nudge the transcriber to output Hindi in Devanagari (not Arabic/Urdu script).
  // This helps avoid false "other-script" classification when the user actually spoke Hindi.
  sttPrompt: envStr(
    "OPENAI_STT_PROMPT",
    [
      "Transcribe the speech accurately.",
      "If the user speaks Hindi, write it in Devanagari script. If the user speaks Hinglish or English, use Latin script. Avoid Arabic/Urdu script for Hindi.",
      "Context: this is a phone call about XYZ Insurance.",
      "Common phrases/terms: XYZ Insurance, policy, quote, coverage, premium, deductible, claim, billing.",
      "Common insurance types: auto insurance, home insurance, renters insurance, life insurance, health insurance.",
      "If you are unsure between similar-sounding words, prefer the most likely insurance term in this context (e.g., 'home insurance').",
    ].join(" ")
  ),
  ttsModel: envStr("OPENAI_TTS_MODEL", "gpt-4o-mini-tts"),
  // Pick a female-sounding voice by default. Override via OPENAI_TTS_VOICE.
  ttsVoice: envStr("OPENAI_TTS_VOICE", "nova"),
  ttsFormat: envStr("OPENAI_TTS_FORMAT", "pcm"),
  // PCM playback parameters for browser output (assumed for TTS pcm)
  // Note: keep these consistent with the OpenAI (OpenAI) TTS output format.
  ttsPcmSampleRateHz: envInt("OPENAI_TTS_PCM_SAMPLE_RATE_HZ", 24000),
  ttsPcmChannels: envInt("OPENAI_TTS_PCM_CHANNELS", 1),

  // How often to emit per-connection metrics logs.
  metricsIntervalMs: envInt("METRICS_INTERVAL_MS", 3000),
  logConnectionMetrics: envInt("LOG_CONNECTION_METRICS", 0) === 1,

  // Warn when inter-arrival time between audio packets exceeds this value.
  audioGapWarnMs: envInt("AUDIO_GAP_WARN_MS", 250),

  // Consider stream stalled when no audio arrives for this long.
  audioStallMs: envInt("AUDIO_STALL_MS", 2000),

  // Cap incoming control message size to avoid memory abuse.
  maxControlBytes: envInt("MAX_CONTROL_BYTES", 16 * 1024),

  // Hard cap on WS frame payload. This bounds memory in `ws`.
  // Note: audio is expected to be chunked; choose a sane upper bound.
  maxWsPayloadBytes: envInt("MAX_WS_PAYLOAD_BYTES", 1024 * 1024),

  // Voice pipeline bounds.
  // NOTE: backend is configured for "no dropping" audio by default; size is a soft limit (warn only).
  maxBufferedAudioBytes: envInt("MAX_BUFFERED_AUDIO_BYTES", 30 * 1024 * 1024),
  sttSegmentTargetMs: envInt("STT_SEGMENT_TARGET_MS", 800),
  maxSttInFlightSegments: envInt("MAX_STT_INFLIGHT_SEGMENTS", 1),
  // Guardrail: avoid calling STT on tiny / likely-invalid WebM fragments.
  // Lowered default to reduce false "no_speech_detected" on short utterances.
  sttMinBytes: envInt("OPENAI_STT_MIN_BYTES", 6000),

  // Server-side VAD (for Option 3 continuous audio streaming, PCM16LE)
  serverVadThresholdDb: envFloat("SERVER_VAD_THRESHOLD_DB", -45),
  serverVadMinSpeechMs: envInt("SERVER_VAD_MIN_SPEECH_MS", 60),
  // Increased default so short thinking pauses don't cut the user off.
  serverVadMinSilenceMs: envInt("SERVER_VAD_MIN_SILENCE_MS", 600),
  serverVadPreRollMs: envInt("SERVER_VAD_PRE_ROLL_MS", 250),
  serverVadPostRollMs: envInt("SERVER_VAD_POST_ROLL_MS", 500),
  serverVadMaxUtteranceMs: envInt("SERVER_VAD_MAX_UTTERANCE_MS", 15000),
  // Barge-in sensitivity (to avoid coughs/noises cancelling assistant).
  // Barge-in requires sustained "speech" energy for this long.
  serverBargeInMinSpeechMs: envInt("SERVER_BARGE_IN_MIN_SPEECH_MS", 220),
  // Optional separate threshold for barge-in (defaults to VAD threshold if unset).
  serverBargeInThresholdDb: envFloat("SERVER_BARGE_IN_THRESHOLD_DB", NaN),
};

export { config };
export default config;
