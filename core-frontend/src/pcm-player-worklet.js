// AudioWorkletProcessor (AWP) for PCM16LE streaming playback with:
// - **no per-block slicing allocations** (ring buffer)
// - **resampling** from source sample rate to AudioContext sampleRate (fixes speed/pitch)
//
// Messages in:
// - { type: "config", sourceSampleRateHz, channels, maxBufferMs, prebufferMs }
// - { type: "push", pcm16le } where pcm16le is Int16Array (interleaved)
// - { type: "stop" }  // fade out then clear
// - { type: "reset" } // immediate clear
//
// Posts messages:
// - { type: "stats", queuedSamples, underruns, drops, started, sourceSampleRateHz, contextSampleRateHz }

const clamp = (n, lo, hi) => Math.max(lo, Math.min(hi, n));

class Pcm16PlayerProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.channels = 1;
    this.sourceSampleRateHz = 24000;

    // Buffering policy: allow TTS to arrive faster than realtime.
    // Default to a bounded but generous buffer.
    this.maxBufferMs = 45000; // 45s
    this.prebufferMs = 120; // 120ms before starting playback

    this.capacitySamples = 0;
    this.buf = new Int16Array(1);
    this.write = 0; // sample index
    this.read = 0; // sample index
    this.availableSamples = 0;

    // Resampler state: fractional source position (frames) relative to read pointer.
    this.srcPos = 0;
    this.underruns = 0;
    this.drops = 0;
    this._frames = 0;
    this.started = false;

    // Fade-in to avoid start clicks (30ms default).
    this.rampFrames = Math.max(1, Math.floor(sampleRate * 0.03));
    this.rampPos = 0;

    // Fade-out to avoid stop pops (20ms default).
    this.fadeOutFrames = Math.max(1, Math.floor(sampleRate * 0.02));
    this.stopping = false;
    this.fadeOutPos = 0;

    // Master gain to avoid clipping/bursting.
    this.gain = 0.85;

    // DC blocker (removes DC offset that can cause pops on start/stop)
    this.dcR = 0.995;
    this.dcX1 = [0, 0];
    this.dcY1 = [0, 0];

    // Soft limiter (prevents clipping-like crackle)
    this.softClipDrive = 1.2;

    this._ensureCapacity();

    this.port.onmessage = (evt) => {
      const msg = evt.data;
      if (!msg || typeof msg.type !== "string") return;
      if (msg.type === "config") {
        if (Number.isFinite(msg.channels)) this.channels = clamp(msg.channels, 1, 2);
        if (Number.isFinite(msg.sourceSampleRateHz)) {
          this.sourceSampleRateHz = clamp(msg.sourceSampleRateHz, 8000, 48000);
        }
        if (Number.isFinite(msg.maxBufferMs)) this.maxBufferMs = clamp(msg.maxBufferMs, 500, 120000);
        if (Number.isFinite(msg.prebufferMs)) this.prebufferMs = clamp(msg.prebufferMs, 0, 2000);
        if (Number.isFinite(msg.gain)) this.gain = clamp(msg.gain, 0, 1.5);
        this._ensureCapacity();
        return;
      }
      if (msg.type === "stop") {
        // Smoothly fade out then clear buffer (handled in process loop).
        this.stopping = true;
        this.fadeOutPos = 0;
        return;
      }
      if (msg.type === "reset") {
        this.write = 0;
        this.read = 0;
        this.availableSamples = 0;
        this.srcPos = 0;
        this.underruns = 0;
        this.drops = 0;
        this.started = false;
        this.rampPos = 0;
        this.stopping = false;
        this.fadeOutPos = 0;
        this.dcX1 = [0, 0];
        this.dcY1 = [0, 0];
        return;
      }
      if (msg.type === "push" && msg.pcm16le) {
        const arr = msg.pcm16le;
        if (!(arr instanceof Int16Array)) return;
        if (arr.length === 0) return;

        // Ensure capacity. Drop oldest audio to keep latency bounded.
        const incoming = arr.length;
        if (incoming > this.capacitySamples) return;

        const needed = incoming - (this.capacitySamples - this.availableSamples);
        if (needed > 0) {
          // Drop from read pointer
          this.read = (this.read + needed) % this.capacitySamples;
          this.availableSamples -= needed;
          // If buffer was overfull, reset fractional position to avoid invalid indexing.
          this.srcPos = 0;
          this.drops += 1;
        }

        // Write into ring
        let i = 0;
        while (i < incoming) {
          const spaceToEnd = this.capacitySamples - this.write;
          const toCopy = Math.min(spaceToEnd, incoming - i);
          this.buf.set(arr.subarray(i, i + toCopy), this.write);
          this.write = (this.write + toCopy) % this.capacitySamples;
          this.availableSamples += toCopy;
          i += toCopy;
        }
      }
    };
  }

  _ensureCapacity() {
    const frames = Math.max(1, Math.floor((sampleRate * this.maxBufferMs) / 1000));
    const desiredSamples = frames * this.channels;
    // only grow; keep bounded by maxBufferMs
    if (desiredSamples <= this.capacitySamples) return;

    const next = new Int16Array(desiredSamples);
    // best-effort: copy existing buffered samples contiguously
    if (this.availableSamples > 0 && this.capacitySamples > 0) {
      const take = Math.min(this.availableSamples, desiredSamples);
      for (let i = 0; i < take; i++) {
        next[i] = this.buf[(this.read + i) % this.capacitySamples];
      }
      this.read = 0;
      this.write = take % desiredSamples;
      this.availableSamples = take;
    } else {
      this.read = 0;
      this.write = 0;
      this.availableSamples = 0;
    }

    this.capacitySamples = desiredSamples;
    this.buf = next;
  }

  _sampleAt(frameIndex, ch) {
    const channels = this.channels;
    const baseSample = (this.read + frameIndex * channels) % this.capacitySamples;
    const sampleIdx = (baseSample + Math.min(ch, channels - 1)) % this.capacitySamples;
    return this.buf[sampleIdx] || 0;
  }

  process(_inputs, outputs) {
    const output = outputs[0];
    const outChannels = output.length;
    const frames = output[0].length;

    // zero fill
    for (let ch = 0; ch < outChannels; ch++) {
      output[ch].fill(0);
    }

    let availableFrames = Math.floor(this.availableSamples / this.channels);
    const prebufferFrames = Math.floor((this.prebufferMs / 1000) * this.sourceSampleRateHz);
    if (!this.started && availableFrames >= prebufferFrames) {
      this.started = true;
      this.rampPos = 0;
      this.stopping = false;
      this.fadeOutPos = 0;
    }
    if (!this.started) {
      this._postStatsMaybe();
      return true;
    }
    if (availableFrames < 2) {
      this.underruns += 1;
      this._postStatsMaybe();
      return true;
    }

    const ratio = this.sourceSampleRateHz / sampleRate; // source frames per output frame
    let srcPos = this.srcPos;
    if (!Number.isFinite(srcPos) || srcPos < 0) srcPos = 0;

    for (let i = 0; i < frames; i++) {
      // Refresh availableFrames occasionally because we consume after the loop only.
      availableFrames = Math.floor(this.availableSamples / this.channels);
      if (availableFrames < 2) {
        this.underruns += 1;
        break;
      }

      const idx0 = Math.floor(srcPos);
      const frac = srcPos - idx0;
      const idx1 = idx0 + 1;
      if (idx1 >= availableFrames) {
        this.underruns += 1;
        break;
      }

      for (let ch = 0; ch < outChannels; ch++) {
        const s0 = this._sampleAt(idx0, ch);
        const s1 = this._sampleAt(idx1, ch);
        const s = s0 + (s1 - s0) * frac;
        let g = 1;
        if (this.rampPos < this.rampFrames) {
          g = this.rampPos / this.rampFrames;
        }
        // Optional fade-out
        if (this.stopping) {
          const fg = Math.max(0, 1 - this.fadeOutPos / this.fadeOutFrames);
          g *= fg;
        }
        // Convert to float [-1,1]
        let y = (s / 32768) * g * this.gain;

        // DC blocker: y[n] = x[n] - x[n-1] + R*y[n-1]
        const c = ch < 2 ? ch : 1;
        const x1 = this.dcX1[c];
        const y1 = this.dcY1[c];
        const x0 = y;
        const y0 = x0 - x1 + this.dcR * y1;
        this.dcX1[c] = x0;
        this.dcY1[c] = y0;
        y = y0;

        // Soft clip (cheap)
        const d = this.softClipDrive;
        const xd = y * d;
        let yc = xd - (xd * xd * xd) / 3; // cubic soft clip
        // Bound extreme values
        if (yc > 0.98) yc = 0.98;
        if (yc < -0.98) yc = -0.98;
        y = yc / d;

        output[ch][i] = y;
      }

      srcPos += ratio;
      if (this.rampPos < this.rampFrames) this.rampPos += 1;
      if (this.stopping && this.fadeOutPos < this.fadeOutFrames) this.fadeOutPos += 1;
    }

    // Consume whole source frames after rendering this block.
    const consumeFrames = Math.floor(srcPos);
    if (consumeFrames > 0) {
      const consumeSamples = consumeFrames * this.channels;
      const clampedConsume = Math.min(consumeSamples, this.availableSamples);
      this.read = (this.read + clampedConsume) % this.capacitySamples;
      this.availableSamples -= clampedConsume;
      srcPos -= consumeFrames;
      if (srcPos < 0) srcPos = 0;
    }

    this.srcPos = srcPos;

    // If we finished fading out, clear.
    if (this.stopping && this.fadeOutPos >= this.fadeOutFrames) {
      this.write = 0;
      this.read = 0;
      this.availableSamples = 0;
      this.srcPos = 0;
      this.started = false;
      this.stopping = false;
      this.rampPos = 0;
      this.fadeOutPos = 0;
    }

    this._postStatsMaybe();
    return true;
  }

  _postStatsMaybe() {
    this._frames += 1;
    if (this._frames % 20 !== 0) return;
    const queuedFrames = Math.floor(this.availableSamples / this.channels);
    this.port.postMessage({
      type: "stats",
      queuedSamples: queuedFrames, // per-channel samples (frames)
      underruns: this.underruns,
      drops: this.drops,
      started: this.started,
      sourceSampleRateHz: this.sourceSampleRateHz,
      contextSampleRateHz: sampleRate,
    });
  }
}

registerProcessor("pcm16-player", Pcm16PlayerProcessor);

