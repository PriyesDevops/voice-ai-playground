const safeJsonParse = (text) => {
  // Avoid throwing stack traces on garbage input.
  try {
    return { ok: true, value: JSON.parse(text) };
  } catch (err) {
    return { ok: false, error: err };
  }
};

const isPlainObject = (v) => {
  return v !== null && typeof v === "object" && !Array.isArray(v);
};

const normalizeControlMessage = (msg) => {
  // Accept {"type":"start"|"stop"|"ping"|...} and allow optional "payload".
  if (!isPlainObject(msg)) return { ok: false, error: "control_not_object" };
  const type = msg.type;
  if (typeof type !== "string" || type.length === 0) {
    return { ok: false, error: "control_missing_type" };
  }
  return { ok: true, value: { type, payload: msg.payload } };
};

export { safeJsonParse, normalizeControlMessage };

