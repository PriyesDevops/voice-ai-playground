import fs from "fs";
import path from "path";

const MAX_ENV_BYTES = 64 * 1024; // hard bound to avoid accidental huge reads

const parseEnvLine = (line) => {
  const trimmed = line.trim();
  if (!trimmed || trimmed.startsWith("#")) return null;

  // Support optional "export " prefix
  const noExport = trimmed.startsWith("export ") ? trimmed.slice(7).trim() : trimmed;

  const eq = noExport.indexOf("=");
  if (eq <= 0) return null;

  const key = noExport.slice(0, eq).trim();
  if (!key) return null;

  let val = noExport.slice(eq + 1).trim();

  // Strip surrounding quotes
  if (
    (val.startsWith('"') && val.endsWith('"')) ||
    (val.startsWith("'") && val.endsWith("'"))
  ) {
    val = val.slice(1, -1);
  }

  return { key, val };
};

const loadDotEnv = ({ cwd = process.cwd(), filename = ".env" } = {}) => {
  const filePath = path.join(cwd, filename);
  if (!fs.existsSync(filePath)) return { loaded: false, path: filePath };

  const stat = fs.statSync(filePath);
  if (stat.size > MAX_ENV_BYTES) {
    throw new Error(`Refusing to load ${filename}: file too large (${stat.size} bytes)`);
  }

  const raw = fs.readFileSync(filePath, "utf8");
  const lines = raw.split(/\r?\n/);

  for (const line of lines) {
    const parsed = parseEnvLine(line);
    if (!parsed) continue;
    // Do not overwrite already-set process env (shell/env-vars win).
    if (process.env[parsed.key] == null) process.env[parsed.key] = parsed.val;
  }

  return { loaded: true, path: filePath };
};

export { loadDotEnv };

