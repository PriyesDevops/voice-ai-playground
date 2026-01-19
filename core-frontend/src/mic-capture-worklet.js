// AudioWorkletProcessor (AWP) to capture mic audio and emit PCM16LE chunks.
//
// Messages in:
// - { type: "config", chunkMs }  // desired chunk size in milliseconds (default 20ms)
// - { type: "reset" }
//
// Messages out:
// - { type: "pcm", pcm16le } where pcm16le is Int16Array (mono)
//
// Note: This worklet emits mono PCM16LE. If input has >1 channels, it downmixes to mono.

const clamp = (n, lo, hi) => Math.max(lo, Math.min(hi, n));

class MicCaptureProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.chunkMs = 20;
    this.channels = 1;
    this.targetFrames = Math.max(1, Math.floor((sampleRate * this.chunkMs) / 1000));
    this.buf = new Float32Array(this.targetFrames);
    this.write = 0;

    this.port.onmessage = (evt) => {
      const msg = evt.data;
      if (!msg || typeof msg.type !== "string") return;
      if (msg.type === "config") {
        if (Number.isFinite(msg.chunkMs)) this.chunkMs = clamp(msg.chunkMs, 5, 200);
        this.targetFrames = Math.max(1, Math.floor((sampleRate * this.chunkMs) / 1000));
        this.buf = new Float32Array(this.targetFrames);
        this.write = 0;
        return;
      }
      if (msg.type === "reset") {
        this.write = 0;
      }
    };
  }

  process(inputs) {
    const input = inputs[0];
    if (!input || input.length === 0) return true;
    const ch0 = input[0];
    if (!ch0 || ch0.length === 0) return true;

    const channels = input.length;
    const n = ch0.length;

    for (let i = 0; i < n; i++) {
      // Downmix to mono (simple average).
      let s = 0;
      for (let c = 0; c < channels; c++) {
        const ch = input[c];
        s += ch && ch[i] != null ? ch[i] : 0;
      }
      s = s / Math.max(1, channels);

      this.buf[this.write++] = s;
      if (this.write >= this.targetFrames) {
        // Convert to PCM16LE
        const out = new Int16Array(this.targetFrames);
        for (let j = 0; j < this.targetFrames; j++) {
          const x = this.buf[j];
          const clamped = x > 1 ? 1 : x < -1 ? -1 : x;
          out[j] = (clamped * 32767) | 0;
        }
        this.port.postMessage({ type: "pcm", pcm16le: out }, [out.buffer]);
        this.write = 0;
      }
    }

    return true;
  }
}

registerProcessor("mic-capture", MicCaptureProcessor);

