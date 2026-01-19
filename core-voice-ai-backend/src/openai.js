import log from "./logger.js";

const OPENAI_BASE_URL = "https://api.openai.com/v1";

const requireApiKey = (apiKey) => {
  if (!apiKey || typeof apiKey !== "string") throw new Error("missing_openai_api_key");
};

const headersJson = (apiKey) => ({
  authorization: `Bearer ${apiKey}`,
  "content-type": "application/json",
});

const extractOutputText = (respJson) => {
  // Responses API output shape: { output: [ {type:"message", content:[{type:"output_text",text:"..."}]} ] }
  const out = respJson && Array.isArray(respJson.output) ? respJson.output : [];
  for (const item of out) {
    if (!item || item.type !== "message" || !Array.isArray(item.content)) continue;
    for (const c of item.content) {
      if (c && c.type === "output_text" && typeof c.text === "string") return c.text;
    }
  }
  return null;
};

const openaiResponseText = async ({ apiKey, model, input, signal }) => {
  requireApiKey(apiKey);

  const res = await fetch(`${OPENAI_BASE_URL}/responses`, {
    method: "POST",
    headers: headersJson(apiKey),
    body: JSON.stringify({
      model,
      input,
      text: { verbosity: "low" },
      reasoning: { effort: "low" },
    }),
    signal,
  });

  const json = await res.json().catch(() => null);
  if (!res.ok) {
    const msg = json && json.error && json.error.message ? json.error.message : `http_${res.status}`;
    throw new Error(`openai_responses_error:${msg}`);
  }

  const text = extractOutputText(json);
  if (typeof text !== "string") throw new Error("openai_responses_no_text");
  return { text, responseId: json.id || null, raw: json };
};

const openaiResponseTextStream = async ({
  apiKey,
  model,
  input,
  signal,
  onTextDelta, // (text: string) => void | Promise<void>
  onTiming, // (timing: { networkTimeMs?: number, firstTokenTimeMs?: number }) => void
}) => {
  requireApiKey(apiKey);

  const requestStart = Date.now();
  let firstTokenAt = null;
  let networkTimeMs = null;

  log.info("openai_responses_stream_start", { model, inputLength: JSON.stringify(input).length });
  
  const res = await fetch(`${OPENAI_BASE_URL}/responses`, {
    method: "POST",
    headers: headersJson(apiKey),
    body: JSON.stringify({
      model,
      input,
      text: { verbosity: "low" },
      reasoning: { effort: "low" },
      stream: true,
    }),
    signal,
  });

  if (!res.ok) {
    const json = await res.json().catch(() => null);
    const msg = json && json.error && json.error.message ? json.error.message : `http_${res.status}`;
    log.warn("openai_responses_error", { status: res.status, error: msg });
    throw new Error(`openai_responses_error:${msg}`);
  }

  // Network time: time until we get the response headers
  networkTimeMs = Date.now() - requestStart;
  log.info("openai_responses_stream_headers", { networkTimeMs, status: res.status });
  if (onTiming) onTiming({ networkTimeMs });

  if (!res.body) {
    log.warn("openai_responses_no_body", {});
    throw new Error("openai_responses_no_body");
  }

  let fullText = "";
  let responseId = null;
  let streamCompleted = false;
  let streamError = null;

  try {
    await parseSseEvents({
      readable: res.body,
      signal,
      onEvent: (evt) => {
        if (!evt || typeof evt.type !== "string") {
          // Log unexpected event structure for debugging
          if (evt && Object.keys(evt).length > 0) {
            log.warn("sse_unexpected_event", { event: JSON.stringify(evt).slice(0, 200) });
          }
          return;
        }

        // Log all events for debugging
        log.info("sse_event", { type: evt.type, hasDelta: !!evt.delta });

        // Handle completion
        if (evt.type === "response.completed") {
          streamCompleted = true;
          return;
        }

        // Handle errors
        if (evt.type === "response.failed") {
          streamError = new Error(`openai_responses_failed:${JSON.stringify(evt)}`);
          return;
        }

        // Capture response ID when available
        if (evt.type === "response.created" && evt.response && evt.response.id) {
          responseId = evt.response.id;
        }

        // Track first token arrival
        if (!firstTokenAt && evt.type === "response.output_text.delta") {
          firstTokenAt = Date.now();
          const firstTokenTimeMs = firstTokenAt - requestStart;
          if (onTiming) onTiming({ networkTimeMs, firstTokenTimeMs });
        }

        // Accumulate text deltas
        // Handle different possible event structures: evt.delta or evt.output_text?.delta
        if (evt.type === "response.output_text.delta") {
          const delta = evt.delta || evt.output_text?.delta || "";
          if (typeof delta === "string" && delta.length > 0) {
            fullText += delta;
            if (onTextDelta) {
              // Allow async handling of deltas
              const result = onTextDelta(delta);
              if (result && typeof result.then === "function") {
                // If it returns a promise, we should await it, but we can't in this context
                // The caller should handle async operations in onTextDelta
              }
            }
          }
        }
      },
    });

    // Check for errors after stream completes
    if (streamError) {
      throw streamError;
    }

    // Warn if stream ended without completion signal
    if (!streamCompleted && fullText.length === 0) {
      log.warn("sse_stream_incomplete", { 
        hasText: fullText.length > 0,
        textLength: fullText.length,
        responseId 
      });
    }
  } catch (err) {
    // Re-throw with more context
    throw new Error(`openai_responses_stream_error:${String(err && err.message ? err.message : err)}`);
  }

  return { text: fullText, responseId, raw: null };
};

const openaiTranscribe = async ({ apiKey, model, audioBuffer, mimeType, language, prompt, signal, onTiming }) => {
  requireApiKey(apiKey);

  const requestStart = Date.now();

  const form = new FormData();
  form.append("model", model);
  if (language) form.append("language", language);
  if (prompt) form.append("prompt", prompt);
  // response_format=json keeps parsing simple
  form.append("response_format", "json");

  const blob = new Blob([audioBuffer], { type: mimeType || "audio/webm" });
  // Filename matters for some decoders; match container
  const mt = String(mimeType || "");
  const filename =
    mt.includes("wav") ? "audio.wav" :
    mt.includes("mpeg") ? "audio.mp3" :
    mt.includes("mp3") ? "audio.mp3" :
    mt.includes("ogg") ? "audio.ogg" :
    mt.includes("webm") ? "audio.webm" :
    "audio.bin";
  form.append("file", blob, filename);

  const res = await fetch(`${OPENAI_BASE_URL}/audio/transcriptions`, {
    method: "POST",
    headers: {
      authorization: `Bearer ${apiKey}`,
      // IMPORTANT: do not set content-type for FormData; fetch will add boundary
    },
    body: form,
    signal,
  });

  // Network time: time until we get the response headers
  const networkTimeMs = Date.now() - requestStart;
  if (onTiming) onTiming({ networkTimeMs });

  const json = await res.json().catch(() => null);
  if (!res.ok) {
    const msg = json && json.error && json.error.message ? json.error.message : `http_${res.status}`;
    throw new Error(`openai_transcribe_error:${msg}`);
  }

  // json: { text: "..." }
  const text = json && typeof json.text === "string" ? json.text : null;
  if (!text) return { text: "", raw: json };
  return { text, raw: json };
};

const parseSseEvents = async ({ readable, onEvent, signal }) => {
  const decoder = new TextDecoder("utf-8");
  let buf = "";
  let chunkCount = 0;
  let lastChunkAt = Date.now();

  for await (const chunk of readable) {
    if (signal && signal.aborted) {
      log.warn("sse_stream_aborted", { chunkCount });
      break;
    }
    chunkCount++;
    lastChunkAt = Date.now();
    buf += decoder.decode(chunk, { stream: true });

    // SSE messages are separated by blank line
    while (true) {
      const idx = buf.indexOf("\n\n");
      if (idx === -1) break;
      const rawEvent = buf.slice(0, idx);
      buf = buf.slice(idx + 2);

      const lines = rawEvent.split("\n");
      for (const line of lines) {
        const trimmed = line.trimEnd();
        if (!trimmed.startsWith("data:")) continue;
        const data = trimmed.slice(5).trim();
        if (!data) continue;
        // [DONE] is used by some OpenAI APIs, but Responses API uses response.completed
        if (data === "[DONE]") {
          // Signal completion but continue processing any remaining events
          return;
        }
        try {
          const parsed = JSON.parse(data);
          onEvent(parsed);
        } catch (parseErr) {
          // Log parse errors for debugging but keep stream alive
          log.warn("sse_parse_error", { 
            error: String(parseErr), 
            data: data.slice(0, 100) 
          });
        }
      }
    }
  }
  
  // If we exit the loop without [DONE], log a warning
  if (buf.length > 0) {
    log.warn("sse_remaining_buffer", { buffer: buf.slice(0, 200) });
  }
  
  log.info("sse_stream_complete", { chunkCount, lastChunkAt: Date.now() - lastChunkAt });
};

const openaiTtsStreamSse = async ({
  apiKey,
  model,
  voice,
  format, // "opus", "mp3", ...
  input,
  signal,
  onAudioChunk, // (Buffer) => void
  onEvent, // optional
}) => {
  requireApiKey(apiKey);

  const res = await fetch(`${OPENAI_BASE_URL}/audio/speech`, {
    method: "POST",
    headers: headersJson(apiKey),
    body: JSON.stringify({
      model,
      voice,
      input,
      response_format: format,
      stream_format: "sse",
    }),
    signal,
  });

  if (!res.ok) {
    const json = await res.json().catch(() => null);
    const msg = json && json.error && json.error.message ? json.error.message : `http_${res.status}`;
    throw new Error(`openai_tts_error:${msg}`);
  }

  if (!res.body) throw new Error("openai_tts_no_body");

  await parseSseEvents({
    readable: res.body,
    signal,
    onEvent: (evt) => {
      if (onEvent) onEvent(evt);
      if (!evt || typeof evt.type !== "string") return;
      if (evt.type === "speech.audio.delta" && typeof evt.audio === "string") {
        const b = Buffer.from(evt.audio, "base64");
        onAudioChunk(b);
      }
    },
  });
};

const openaiTtsStreamRaw = async ({
  apiKey,
  model,
  voice,
  format, // "pcm", "mp3", "opus", ...
  input,
  signal,
  onAudioChunk, // (Buffer) => void | Promise<void>
  onTiming, // (timing: { networkTimeMs?: number }) => void
}) => {
  requireApiKey(apiKey);

  const requestStart = Date.now();

  const res = await fetch(`${OPENAI_BASE_URL}/audio/speech`, {
    method: "POST",
    headers: headersJson(apiKey),
    body: JSON.stringify({
      model,
      voice,
      input,
      response_format: format,
      // stream_format defaults to raw audio; keep it explicit for clarity.
      stream_format: "audio",
    }),
    signal,
  });

  // Network time: time until we get the response headers
  const networkTimeMs = Date.now() - requestStart;
  if (onTiming) onTiming({ networkTimeMs });

  if (!res.ok) {
    const json = await res.json().catch(() => null);
    const msg = json && json.error && json.error.message ? json.error.message : `http_${res.status}`;
    throw new Error(`openai_tts_error:${msg}`);
  }

  if (!res.body) throw new Error("openai_tts_no_body");

  for await (const chunk of res.body) {
    if (signal && signal.aborted) break;
    const b = Buffer.from(chunk);
    if (b.length > 0) {
      // Allow caller to apply pacing/backpressure by returning a Promise.
      await onAudioChunk(b);
    }
  }
};

export { openaiResponseText, openaiResponseTextStream, openaiTranscribe, openaiTtsStreamSse, openaiTtsStreamRaw };

