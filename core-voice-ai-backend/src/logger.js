const isoNow = () => {
  return new Date().toISOString();
};

const logLine = (level, event, fields) => {
  const rec = {
    ts: isoNow(),
    level,
    event,
    ...fields,
  };
  // Single-line JSON logs for production pipelines.
  process.stdout.write(JSON.stringify(rec) + "\n");
};

const info = (event, fields) => logLine("info", event, fields);
const warn = (event, fields) => logLine("warn", event, fields);
const error = (event, fields) => logLine("error", event, fields);

const logger = { info, warn, error };

export { info, warn, error };
export default logger;

