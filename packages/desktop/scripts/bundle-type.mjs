// Tauri's bundle marker must be set before OS signing. Later bundling uses
// --no-binary-patching to preserve signatures. Matches tauri-bundler's patch_binary.
import { readFile, writeFile } from "node:fs/promises";
import { resolve } from "node:path";
// Every value is the same 27 bytes, so the swap stays in place: tauri-bundler
// rewrites the marker at a fixed size, and a longer name would shift the image.
const markers = {
  unknown: "__TAURI_BUNDLE_TYPE_VAR_UNK",
  app: "__TAURI_BUNDLE_TYPE_VAR_APP", // Tauri reports an AppImage as `App`
  deb: "__TAURI_BUNDLE_TYPE_VAR_DEB",
  nsis: "__TAURI_BUNDLE_TYPE_VAR_NSS",
};
// Linux ships two formats from one executable, so the same binary has to move
// between markers; accepting a known marker as the source keeps that possible
// while still refusing a binary with none (or more than one).
export function bundleType(bytes, type) {
  const replacement = markers[type];
  if (!replacement) throw new Error("Unsupported desktop bundle type");
  const found = Object.values(markers)
    .map((marker) => ({ marker, offset: bytes.indexOf(Buffer.from(marker)) }))
    .filter(({ offset }) => offset >= 0);
  if (found.length !== 1)
    throw new Error("Expected exactly one Tauri bundle marker");
  const { marker, offset } = found[0];
  if (marker === replacement) return Buffer.from(bytes);
  if (bytes.indexOf(Buffer.from(marker), offset + 1) >= 0)
    throw new Error("Expected exactly one Tauri bundle marker");
  const output = Buffer.from(bytes);
  output.write(replacement, offset, "ascii");
  return output;
}
if (process.argv[1] && resolve(process.argv[1]) === import.meta.filename)
  await writeFile(
    process.argv[2],
    bundleType(await readFile(process.argv[2]), process.argv[3])
  );
