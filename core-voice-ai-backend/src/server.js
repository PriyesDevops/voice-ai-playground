import http from "http";
import path from "path";
import { fileURLToPath } from "url";
import { WebSocketServer } from "ws";

import { loadDotEnv } from "./env.js";
import log from "./logger.js";
import { newConnectionId } from "./ids.js";
import { safeJsonParse, normalizeControlMessage } from "./protocol.js";
import {
  createConnectionState,
  onAudioChunk,
  onControlMessage,
  buildMetricsLog,
  checkForStall,
} from "./connection.js";
import { CallSession } from "./callSession.js";

// Load local .env (if present) for development/runtime configuration.
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
loadDotEnv({ cwd: path.join(__dirname, "..") });

// Must be loaded after .env, because ESM imports are evaluated before runtime code.
const { default: config } = await import("./config.js");

const formatClose = (code, reason) => {
  const cleanReason =
    typeof reason === "string" && reason.length > 0 ? reason : null;
  return { code, reason: cleanReason };
};

const makeHttpServer = () => {
  // No framework; provide a minimal health endpoint.
  return http.createServer((req, res) => {
    if (req.method === "GET" && req.url === "/healthz") {
      res.statusCode = 200;
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ ok: true }));
      return;
    }
    res.statusCode = 404;
    res.setHeader("content-type", "application/json");
    res.end(JSON.stringify({ ok: false, error: "not_found" }));
  });
};

const getRemoteAddress = (req, socket) => {
  // Prefer X-Forwarded-For if behind a trusted proxy (assume correct for now).
  const xff = req && req.headers ? req.headers["x-forwarded-for"] : null;
  if (typeof xff === "string" && xff.length > 0) {
    return xff.split(",")[0].trim();
  }
  const addr = socket && socket.remoteAddress ? socket.remoteAddress : null;
  return addr || "unknown";
};

const getUserAgent = (req) => {
  const ua = req && req.headers ? req.headers["user-agent"] : null;
  return typeof ua === "string" ? ua : null;
};

const start = () => {
  const server = makeHttpServer();

  const wss = new WebSocketServer({
    server,
    // Bounds untrusted payload size (audio/control). Choose a limit that
    // matches your client chunking strategy.
    maxPayload: config.maxWsPayloadBytes,
    perMessageDeflate: false, // avoid memory churn under sustained load
  });

  // Track active connections for shutdown.
  const connections = new Map(); // connectionId -> { ws, state, timers }

  const closeConnection = (connectionId, meta) => {
    const rec = connections.get(connectionId);
    if (!rec) return;
    connections.delete(connectionId);

    // Stop timers first to avoid work after close.
    if (rec.timers.metricsInterval) clearInterval(rec.timers.metricsInterval);
    if (rec.timers.stallInterval) clearInterval(rec.timers.stallInterval);
    if (rec.session) rec.session.close();

    const t = Date.now();
    rec.state.closedAtMs = rec.state.closedAtMs || t;

    log.info("connection_closed", {
      connectionId,
      remoteAddress: rec.state.remoteAddress,
      ageMs: rec.state.closedAtMs - rec.state.startedAtMs,
      audioPacketCount: rec.state.audioPacketCount,
      audioBytes: rec.state.audioBytes,
      controlMessageCount: rec.state.controlMessageCount,
      close: meta || null,
    });
  };

  wss.on("connection", (ws, req) => {
    const connectionId = newConnectionId();
    const remoteAddress = getRemoteAddress(req, req && req.socket ? req.socket : null);
    const userAgent = getUserAgent(req);

    const state = createConnectionState({ connectionId, remoteAddress, userAgent });
    const session = new CallSession({ ws, connectionId, config, log });
    connections.set(connectionId, {
      ws,
      state,
      session,
      timers: { metricsInterval: null, stallInterval: null },
    });

    log.info("connection_opened", {
      connectionId,
      remoteAddress,
      userAgent,
    });

    // Per-connection periodic metrics
    const metricsInterval = setInterval(() => {
      const rec = connections.get(connectionId);
      if (!rec) return;
      const metrics = buildMetricsLog(rec.state, config);
      if (config.logConnectionMetrics) log.info("connection_metrics", metrics);
    }, config.metricsIntervalMs);

    // Stall detection loop (separate from metrics cadence)
    const stallInterval = setInterval(() => {
      const rec = connections.get(connectionId);
      if (!rec) return;
      checkForStall(rec.state, { audioStallMs: config.audioStallMs, log });
    }, Math.min(250, config.audioStallMs));

    const rec = connections.get(connectionId);
    rec.timers.metricsInterval = metricsInterval;
    rec.timers.stallInterval = stallInterval;

    ws.on("message", (data, isBinary) => {
      const rec2 = connections.get(connectionId);
      if (!rec2) return;

      if (isBinary) {
        // Audio chunk: treat as opaque bytes. No inspection, no DSP.
        const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
        onAudioChunk(rec2.state, buf, {
          audioGapWarnMs: config.audioGapWarnMs,
          log,
        });

        // Voice AI pipeline ingest (still treats bytes as opaque at gateway boundary).
        rec2.session.handleAudioChunk(buf);
        return;
      }

      // Control message: JSON text.
      const text = typeof data === "string" ? data : data.toString("utf8");
      if (Buffer.byteLength(text, "utf8") > config.maxControlBytes) {
        log.warn("control_too_large", {
          connectionId,
          bytes: Buffer.byteLength(text, "utf8"),
          maxControlBytes: config.maxControlBytes,
        });
        ws.close(1009, "control message too large");
        return;
      }

      const parsed = safeJsonParse(text);
      if (!parsed.ok) {
        log.warn("control_parse_error", {
          connectionId,
          error: String(parsed.error && parsed.error.message ? parsed.error.message : parsed.error),
        });
        // Protocol error (bad JSON)
        ws.close(1007, "invalid JSON");
        return;
      }

      const norm = normalizeControlMessage(parsed.value);
      if (!norm.ok) {
        log.warn("control_invalid", { connectionId, error: norm.error });
        ws.close(1007, "invalid control message");
        return;
      }

      const { type } = norm.value;
      onControlMessage(rec2.state, type);
      log.info("control_received", {
        connectionId,
        type,
        payload: norm.value.payload ?? null,
      });

      if (type === "ping") {
        // App-level ping; reply with a JSON pong.
        ws.send(JSON.stringify({ type: "pong", ts: Date.now() }));
        return;
      }

      // Call session control handling (start/stop etc.)
      rec2.session.handleControl(type, norm.value.payload ?? null).catch((err) => {
        log.warn("session_control_error", {
          connectionId,
          type,
          error: String(err && err.message ? err.message : err),
        });
      });
    });

    ws.on("close", (code, reasonBuf) => {
      const rec3 = connections.get(connectionId);
      if (rec3 && rec3.session) rec3.session.close();
      closeConnection(connectionId, formatClose(code, reasonBuf && reasonBuf.toString ? reasonBuf.toString() : ""));
    });

    ws.on("error", (err) => {
      log.warn("ws_error", {
        connectionId,
        error: String(err && err.message ? err.message : err),
      });
      // Let 'close' event handle cleanup; but ensure state is not leaked if close never fires.
      // `ws` typically follows with 'close'.
    });
  });

  server.listen(config.port, config.host, () => {
    log.info("server_listening", {
      host: config.host,
      port: config.port,
      openaiConfigured: !!config.openaiApiKey,
      openaiModel: config.openaiModel,
      metricsIntervalMs: config.metricsIntervalMs,
      audioGapWarnMs: config.audioGapWarnMs,
      audioStallMs: config.audioStallMs,
      maxControlBytes: config.maxControlBytes,
      maxWsPayloadBytes: config.maxWsPayloadBytes,
    });
  });

  let shuttingDown = false;
  const shutdown = async (signal) => {
    if (shuttingDown) return;
    shuttingDown = true;

    log.info("shutdown_start", {
      signal,
      openConnections: connections.size,
    });

    // Stop accepting new connections.
    try {
      wss.close();
    } catch (_) {}

    // Close active sockets.
    for (const [connectionId, rec] of connections.entries()) {
      try {
        rec.ws.close(1001, "server shutdown");
      } catch (_) {}
      // Ensure cleanup even if close doesn't arrive.
      closeConnection(connectionId, { code: 1001, reason: "server shutdown" });
    }

    // Close HTTP server.
    await new Promise((resolve) => {
      server.close(() => resolve());
      // In case server was never listening or hangs, resolve anyway after a short delay.
      setTimeout(resolve, 2000).unref();
    });

    log.info("shutdown_complete", {});
    process.exit(0);
  };

  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));
};

start();

