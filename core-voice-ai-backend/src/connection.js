import { computeRates } from "./metrics.js";

const nowMs = () => Date.now();

const createConnectionState = ({ connectionId, remoteAddress, userAgent }) => {
  const startedAtMs = nowMs();
  return {
    connectionId,
    remoteAddress,
    userAgent,

    startedAtMs,
    closedAtMs: null,

    // Audio ingest stats
    lastAudioAtMs: null,
    lastAudioInterArrivalMs: null,
    audioPacketCount: 0,
    audioBytes: 0,

    // Control stats
    controlMessageCount: 0,
    lastControlAtMs: null,

    // For periodic logging / rate calculation
    lastMetricsAtMs: startedAtMs,
    lastMetricsSnapshot: {
      audioPacketCount: 0,
      audioBytes: 0,
    },

    // Operational flags
    stopped: false,
    // State for stall detection without spamming logs
    stallLogged: false,
  };
};

const onAudioChunk = (state, chunkBuffer, opts) => {
  const t = nowMs();
  const prev = state.lastAudioAtMs;
  state.lastAudioAtMs = t;
  state.audioPacketCount += 1;
  state.audioBytes += chunkBuffer.length;
  state.stallLogged = false;

  if (prev != null) {
    state.lastAudioInterArrivalMs = t - prev;
    if (state.lastAudioInterArrivalMs >= opts.audioGapWarnMs) {
      opts.log.warn("audio_gap", {
        connectionId: state.connectionId,
        interArrivalMs: state.lastAudioInterArrivalMs,
        gapWarnMs: opts.audioGapWarnMs,
        packetCount: state.audioPacketCount,
        bytes: state.audioBytes,
      });
    }
  }
};

const onControlMessage = (state, type) => {
  state.controlMessageCount += 1;
  state.lastControlAtMs = nowMs();
  if (type === "stop") state.stopped = true;
  if (type === "start") state.stopped = false;
};

const buildMetricsLog = (state, opts) => {
  const t = nowMs();
  const dtMs = t - state.lastMetricsAtMs;
  const rates = computeRates(state.lastMetricsSnapshot, state, dtMs);

  const lastDelayMs =
    state.lastAudioAtMs == null ? null : Math.max(0, t - state.lastAudioAtMs);

  // Update snapshot for next interval.
  state.lastMetricsAtMs = t;
  state.lastMetricsSnapshot = {
    audioPacketCount: state.audioPacketCount,
    audioBytes: state.audioBytes,
  };

  const ageMs = t - state.startedAtMs;
  return {
    connectionId: state.connectionId,
    remoteAddress: state.remoteAddress,
    ageMs,

    packetsPerSec: rates.packetsPerSec,
    bytesPerSec: rates.bytesPerSec,
    audioPacketCount: state.audioPacketCount,
    audioBytes: state.audioBytes,

    lastPacketDelayMs: lastDelayMs,
    lastInterArrivalMs: state.lastAudioInterArrivalMs,

    controlMessageCount: state.controlMessageCount,
    stopped: state.stopped,
  };
};

const checkForStall = (state, opts) => {
  const t = nowMs();
  if (state.closedAtMs != null) return;
  if (state.lastAudioAtMs == null) return;

  const delayMs = t - state.lastAudioAtMs;
  if (delayMs >= opts.audioStallMs && !state.stallLogged) {
    state.stallLogged = true;
    opts.log.warn("audio_stalled", {
      connectionId: state.connectionId,
      lastPacketDelayMs: delayMs,
      stallMs: opts.audioStallMs,
      audioPacketCount: state.audioPacketCount,
      audioBytes: state.audioBytes,
    });
  }
};

export {
  createConnectionState,
  onAudioChunk,
  onControlMessage,
  buildMetricsLog,
  checkForStall,
};

