import crypto from "crypto";

const newConnectionId = () => {
  // 128-bit random id, URL-safe-ish (hex) and log-friendly.
  return crypto.randomBytes(16).toString("hex");
};

export { newConnectionId };

