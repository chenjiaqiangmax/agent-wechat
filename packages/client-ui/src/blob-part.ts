/**
 * A `Uint8Array` the hub produced, whose backing store is a plain `ArrayBuffer`.
 *
 * `readBounded` builds its result by assembling fresh chunks, so the bytes never
 * sit in a `SharedArrayBuffer`. TypeScript models `Uint8Array` over
 * `ArrayBufferLike` regardless, which makes it unusable as a `BlobPart` without
 * a cast — and casting at every call site hides why it is safe.
 *
 * This returns the same bytes without copying: wrapping them in
 * `new Uint8Array(bytes)` first, as the previous code did, duplicated every
 * image and avatar once on the way to the Blob (≈1.7 ms per 5 MiB, more for a
 * photo) and bought nothing.
 */
export function blobPart(bytes: Uint8Array): BlobPart {
  // The only other possibility is SharedArrayBuffer, which the native client
  // never produces; asserting here would turn a future change into a crash.
  const buffer = bytes.buffer;
  if (!(buffer instanceof ArrayBuffer)) return bytes.slice().buffer;
  return new Uint8Array(buffer, bytes.byteOffset, bytes.byteLength);
}
