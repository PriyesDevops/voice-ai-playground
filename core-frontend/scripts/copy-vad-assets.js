import fs from "fs/promises";
import path from "path";
import { fileURLToPath } from "url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const root = path.join(__dirname, "..");

const copyFile = async (src, dst) => {
  await fs.mkdir(path.dirname(dst), { recursive: true });
  await fs.copyFile(src, dst);
};

const copyVadWebAssets = async () => {
  const srcDir = path.join(root, "node_modules", "@ricky0123", "vad-web", "dist");
  const dstDir = path.join(root, "public", "vendor", "vad-web");
  const files = [
    "bundle.min.js",
    "vad.worklet.bundle.min.js",
    "silero_vad_v5.onnx",
    "silero_vad_legacy.onnx",
  ];
  for (const f of files) {
    await copyFile(path.join(srcDir, f), path.join(dstDir, f));
  }
};

const copyOnnxRuntimeAssets = async () => {
  const srcDir = path.join(root, "node_modules", "onnxruntime-web", "dist");
  const dstDir = path.join(root, "public", "vendor", "onnxruntime-web");
  const entries = await fs.readdir(srcDir);
  const toCopy = entries.filter((f) => f === "ort.wasm.min.js" || f.startsWith("ort-wasm"));
  for (const f of toCopy) {
    await copyFile(path.join(srcDir, f), path.join(dstDir, f));
  }
};

const main = async () => {
  await copyVadWebAssets();
  await copyOnnxRuntimeAssets();
  // eslint-disable-next-line no-console
  console.log("VAD assets copied to public/vendor/");
};

main().catch((err) => {
  // eslint-disable-next-line no-console
  console.error("Failed to copy VAD assets", err);
  process.exit(1);
});

