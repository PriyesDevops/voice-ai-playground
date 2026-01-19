const parseMajor = (v) => {
  const n = Number.parseInt(String(v).split(".")[0], 10);
  return Number.isFinite(n) ? n : null;
};

const major = parseMajor(process.versions.node);

if (major == null) {
  // Extremely unlikely; keep message simple.
  console.error(`Failed to parse Node version: ${process.versions.node}`);
  process.exit(1);
}

if (major < 18) {
  console.error(
    [
      `Node 18+ is required for this frontend toolchain.`,
      `Detected: ${process.versions.node}`,
      ``,
      `Fix: switch your shell to Node 18 (e.g. nvm/volta/asdf), then re-run:`,
      `  npm run dev`,
    ].join("\n"),
  );
  process.exit(1);
}

console.log(`Node OK: ${process.versions.node}`);

