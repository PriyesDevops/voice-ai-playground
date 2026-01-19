// AudioWorkletProcessor (AWP) implementing a simple energy-based Voice Activity Detection (VAD).
// This is Digital Signal Processing (DSP): it inspects samples to compute RMS / dBFS.
//
// Messages in:
// - { type: "config", thresholdDb, minSpeechMs, minSilenceMs }
// Messages out:
// - { type: "vad_level", rms, db, isSpeaking }
// - { type: "vad_start", db }
// - { type: "vad_stop", db }

const clamp = (n, lo, hi) => Math.max(lo, Math.min(hi, n));

class VadProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.thresholdDb = -45;
    this.minSpeechMs = 80;
    this.minSilenceMs = 400;

    this._isSpeaking = false;
    this._speechMs = 0;
    this._silenceMs = 0;
    this._frames = 0;

    this.port.onmessage = (evt) => {
      const msg = evt.data;
      if (!msg || msg.type !== "config") return;
      if (Number.isFinite(msg.thresholdDb)) this.thresholdDb = clamp(msg.thresholdDb, -80, -10);
      if (Number.isFinite(msg.minSpeechMs)) this.minSpeechMs = clamp(msg.minSpeechMs, 20, 1000);
      if (Number.isFinite(msg.minSilenceMs)) this.minSilenceMs = clamp(msg.minSilenceMs, 50, 3000);
    };
  }

  process(inputs) {
    const input = inputs[0];
    if (!input || input.length === 0) return true;

    const ch0 = input[0];
    const n = ch0.length;
    if (!n) return true;

    let sum = 0;
    for (let i = 0; i < n; i++) {
      const s = ch0[i];
      sum += s * s;
    }
    const rms = Math.sqrt(sum / n);
    const db = 20 * Math.log10(rms + 1e-8); // dBFS-ish

    const blockMs = (n / sampleRate) * 1000;

    if (db >= this.thresholdDb) {
      this._speechMs += blockMs;
      this._silenceMs = 0;
      if (!this._isSpeaking && this._speechMs >= this.minSpeechMs) {
        this._isSpeaking = true;
        this.port.postMessage({ type: "vad_start", db });
      }
    } else {
      this._silenceMs += blockMs;
      this._speechMs = 0;
      if (this._isSpeaking && this._silenceMs >= this.minSilenceMs) {
        this._isSpeaking = false;
        this.port.postMessage({ type: "vad_stop", db });
      }
    }

    this._frames += 1;
    if (this._frames % 10 === 0) {
      this.port.postMessage({ type: "vad_level", rms, db, isSpeaking: this._isSpeaking });
    }

    return true;
  }
}

registerProcessor("simple-vad", VadProcessor);

