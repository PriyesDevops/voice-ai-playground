const clamp0 = (n) => {
  return n < 0 ? 0 : n;
};

const computeRates = (prev, curr, dtMs) => {
  const dt = dtMs / 1000;
  if (dt <= 0) {
    return { packetsPerSec: 0, bytesPerSec: 0 };
  }
  const dp = curr.audioPacketCount - prev.audioPacketCount;
  const db = curr.audioBytes - prev.audioBytes;
  return {
    packetsPerSec: clamp0(dp / dt),
    bytesPerSec: clamp0(db / dt),
  };
};

export { computeRates };

