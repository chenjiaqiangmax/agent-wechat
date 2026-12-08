import type { MediaAsset } from "@agent-wechat/shared";

// Display quality is stable even when the original becomes available later.
export const standardImage = (assets: MediaAsset[]): MediaAsset | undefined =>
  assets.find((asset) => asset.variant === "standard");
/**
 * 变体的清晰度序：数值越大越清晰。
 *
 * 两段式并行取图后，两个 blob URL 可能以任意顺序到达 —— standard 先到、
 * thumbnail 后到是完全可能的。没有这个序，后到的模糊图会盖掉已经画上去的
 * 清晰图，用户看到画质回退。未知变体按 0 处理（当作最不清晰），因为它们
 * 不会出现在图片预览的两段式里。
 */
export const variantRank = (variant: MediaAsset["variant"]): number => {
  switch (variant) {
    case "original":
      return 3;
    case "standard":
    case "normal":
      return 2;
    case "thumbnail":
      return 1;
    default:
      return 0;
  }
};

export const cachedVariant = (asset: MediaAsset): boolean =>
  asset.state === "available" && asset.actualVariant === asset.variant;
export const cachedOriginal = (assets: MediaAsset[]): MediaAsset | undefined =>
  assets.find((asset) => asset.variant === "original" && cachedVariant(asset));
export const canRetrieve = (asset: MediaAsset): boolean =>
  asset.retryable &&
  !["available", "expired", "unsupported"].includes(asset.state);

// Policy comes from the hub; older hubs may only auto-fetch thumbnails and voice.
export const canAutoRetrieve = (asset: MediaAsset): boolean =>
  asset.autoDownloadAllowed === true ||
  (asset.autoDownloadAllowed === undefined &&
    (asset.variant === "thumbnail" ||
      (asset.kind === "voice" && asset.variant === "normal")));

export const imagePreview = (assets: MediaAsset[]): MediaAsset | undefined => {
  const standard = standardImage(assets);
  return standard && cachedVariant(standard)
    ? standard
    : assets.find((asset) => asset.variant === "thumbnail") ?? standard;
};

// The copy a chat bubble paints first.
//
// A stored thumbnail is 4% of the preview's bytes on median (8 KB against 138
// KB), so painting it first fills the reserved box in a few milliseconds while
// the sharper copy streams in behind it, swapped in through AssetContent's
// upgrade path.
//
// `standardInMemory` is the caller's `cache.peek(standard)`: when the sharp copy
// is already decoded — or no thumbnail was ever stored — the bubble goes straight
// to `standard`, because bouncing through the blurry copy would add a swap and a
// decode for nothing on every re-entry into a conversation.
//
// Otherwise the thumbnail leads, whether or not `standard` is still coming. When
// the sharper copy is failed and not retryable, the thumbnail is not a stand-in
// for it — it is the only picture there will ever be, and returning the dead
// `standard` would leave the bubble on "unavailable" while usable bytes sit in
// the cache. Five of the six hub image messages on that path have exactly that.
export const imageFirstPaint = (
  assets: MediaAsset[],
  standardInMemory: boolean,
): MediaAsset | undefined => {
  const standard = standardImage(assets);
  const thumbnail = assets.find(
    (asset) => asset.variant === "thumbnail" && cachedVariant(asset),
  );
  if (!thumbnail || standardInMemory) return standard;
  return thumbnail;
};

// Never silently save standard bytes when an original is advertised.
export const downloadAsset = (
  assets: MediaAsset[],
  displayed?: MediaAsset,
): MediaAsset | undefined =>
  assets.find((asset) => asset.variant === "original") ?? displayed;

// Thumbnail browsing never starts a full video transfer. Playback is admitted
// only for the selected viewer item, using normal quality when offered.
export const videoAsset = (
  assets: MediaAsset[],
  viewer: boolean,
): MediaAsset | undefined =>
  viewer
    ? cachedOriginal(assets) ??
      assets.find((asset) => asset.variant === "normal")
    : assets.find((asset) => asset.variant === "thumbnail");

// A received Channels card offers its post's video through the same viewer as a
// video message; its cover is the card's thumbnail.
export const isChannelsCard = (
  message: import("@agent-wechat/shared").NativeMessage,
): boolean =>
  message.type === 49 && message.appMessageType === 51 && !!message.link;
export const isVideoMessage = (
  message: import("@agent-wechat/shared").NativeMessage,
): boolean => message.type === 43 || isChannelsCard(message);

export const conversationMedia = (
  messages: import("@agent-wechat/shared").NativeMessage[],
  account: string,
  thread: string,
) =>
  messages.filter(
    (message) =>
      message.accountId === account &&
      message.threadId === thread &&
      (message.type === 3 || isVideoMessage(message)) &&
      !message.recall,
  );
