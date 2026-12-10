import { desktop, saveDesktopFile } from "./desktop.ts";
import {
  useCallback,
  useEffect,
  useId,
  useRef,
  useState,
  useSyncExternalStore,
} from "react";
import {
  type MediaAsset,
  type MediaJob,
  type NativeMessage,
} from "@agent-wechat/shared";
import type { Connection } from "./connection.ts";
import { t } from "./i18n.ts";
import { mediaPreviewIdentity } from "./media-preview-cache.ts";
import { readableError } from "./session.ts";
import { blobPart } from "./blob-part.ts";
import { Avatar, Button, Icon } from "./ui.tsx";
import type { PendingMedia } from "./media-outbox.ts";
import {
  standardImage,
  imagePreview,
  imageFirstPaint,
  cachedVariant,
  variantRank,
  canRetrieve,
  downloadAsset,
  cachedOriginal,
  isVideoMessage,
  videoAsset,
} from "./media-variants.ts";
import { useVisible } from "./visible.tsx";
import { useMediaViewer } from "./media-viewer-context.ts";
import type { IncomingMedia } from "./media-inbox.ts";

const ended = new Set([
  "available",
  "accepted",
  "failed",
  "cancelled",
  "needs_review",
  "partial",
  "expired",
  "unsupported",
]);
const size = (bytes: number) =>
  bytes < 1024 * 1024
    ? `${Math.ceil(bytes / 1024)} KB`
    : `${(bytes / 1024 / 1024).toFixed(1)} MB`;

export function PendingAttachments({
  connection,
  account,
  threadId,
  messages,
}: {
  connection: Connection;
  account: string;
  threadId: string | null;
  messages: NativeMessage[];
}) {
  const outbox = connection.mediaOutbox(account);
  const pending = useSyncExternalStore(outbox.subscribe, outbox.snapshot);
  return (
    <>
      {pending
        .filter(
          (item) => item.threadId === threadId && !committed(item, messages),
        )
        .map((item) => {
          const job = item.job;
          const uncertain =
            item.uncertain ||
            job?.state === "needs_review" ||
            job?.state === "partial";
          const label = uncertain
            ? t("media.checkConversationBeforeSendingAgain")
            : job?.state === "accepted"
              ? t("media.acceptedLoadingMessage")
              : item.stage === "uploading"
                ? t("media.uploading")
                : item.stage === "submitting"
                  ? t("media.submitting")
                  : item.stage === "cancelled" || job?.state === "cancelled"
                    ? t("media.cancelled")
                    : item.stage === "failed" || job?.state === "failed"
                      ? t("media.attachmentFailed")
                      : job?.phase || t("media.checkingSubmission");
          const kindLabel =
            item.kind === "image"
              ? t("media.image")
              : item.kind === "video"
                ? t("media.video")
                : item.kind === "voice"
                  ? t("media.voice")
                  : t("media.file");
          return (
            <article
              className="message own"
              key={item.key}
              data-media-state={job?.state ?? item.stage}
            >
              <Avatar name={t("media.you")} />
              <div className="message-body">
                <div className="bubble attachment-file">
                  <Icon name="file" />
                  <span>
                    <strong>{item.name}</strong>
                    <small>
                      {size(item.size)} · {kindLabel}
                    </small>
                  </span>
                </div>
                <div
                  className={`delivery ${
                    uncertain || item.error ? "warn" : ""
                  }`}
                  role="status"
                >
                  {label}
                  {job?.totalBytes && !ended.has(job.state)
                    ? ` · ${Math.min(
                        100,
                        Math.round((job.completedBytes / job.totalBytes) * 100),
                      )}%`
                    : ""}
                </div>
                {item.error && (
                  <small className="send-explanation">{item.error}</small>
                )}
                {Array.isArray(
                  (job?.result as { chunks?: unknown[] })?.chunks,
                ) && (
                  <small className="send-explanation">
                    {(
                      job!.result as {
                        chunks: {
                          index: number;
                          state: string;
                          durationMs: number;
                        }[];
                      }
                    ).chunks
                      .map((chunk) =>
                        t("media.note", { value: chunk.index + 1, state: chunk.state }),
                      )
                      .join(" · ")}
                  </small>
                )}
                <div className="attachment-job-actions">
                  {(item.sourceId || job) && (
                    <button onClick={() => void outbox.check(item.key)}>
                      {t("media.checkStatus")}
                    </button>
                  )}
                  {(item.stage === "uploading" ||
                    (job && !ended.has(job.state))) && (
                    <button
                      disabled={job?.cancelRequested}
                      onClick={() => void outbox.cancel(item.key)}
                    >
                      {job?.cancelRequested
                        ? t("media.cancelling")
                        : t("media.cancel")}
                    </button>
                  )}
                  {job?.retryable && !uncertain && (
                    <button onClick={() => void outbox.retry(item.key)}>
                      {t("media.retry")}
                    </button>
                  )}
                  {(item.stage === "failed" ||
                    item.stage === "cancelled" ||
                    (job && ended.has(job.state))) && (
                    <button onClick={() => outbox.dismiss(item.key)}>
                      {t("media.dismiss")}
                    </button>
                  )}
                </div>
              </div>
            </article>
          );
        })}
    </>
  );
}
function committed(item: PendingMedia, messages: NativeMessage[]): boolean {
  if (item.job?.state !== "accepted") return false;
  const ids = (item.job.result as { messageIds?: string[] })?.messageIds;
  return Array.isArray(ids) && ids.length > 0
    ? ids.every((id) => messages.some((message) => message.id === id))
    : !!item.job.serverMessageId &&
        messages.some(
          (message) => message.serverId === item.job!.serverMessageId,
        );
}

export function MediaCard({
  message,
  connection,
  previewOnly = false,
  viewer = false,
}: {
  message: NativeMessage;
  connection: Connection;
  previewOnly?: boolean;
  viewer?: boolean;
}) {
  const { element, visible } = useVisible<HTMLDivElement>();
  const opening = useSyncExternalStore(
    connection.session.subscribe,
    connection.session.snapshot,
  ).opening;
  const model = connection.incomingMedia.get(message.accountId, message.id);
  const state = useSyncExternalStore(model.subscribe, model.snapshot);
  const gallery = useMediaViewer();
  const image = message.type === 3;
  const video = isVideoMessage(message);
  const sticker =
    message.type === 47 ||
    (message.type === 49 && message.appMessageType === 8);
  const voice = message.type === 34;
  const visual = image || sticker || video;
  const standard = standardImage(state.assets);
  const original = viewer ? cachedOriginal(state.assets) : undefined;
  const stickerOriginal = sticker
    ? state.assets.find((asset) => asset.variant === "original")
    : undefined;
  const asset = image
    ? viewer && (!standard || !cachedVariant(standard)) && original
      ? original
      : viewer
      ? imagePreview(state.assets)
      : imageFirstPaint(
          state.assets,
          !!standard &&
            !!connection.incomingMedia.previews.peek(standard),
        )
    : sticker
    ? cachedOriginal(state.assets) ??
      state.assets.find((asset) => asset.variant === "thumbnail") ??
      stickerOriginal
    : video
    ? videoAsset(state.assets, viewer)
    : state.assets.find(
        (asset) => asset.variant === (voice ? "normal" : "standard"),
      ) ?? state.assets[0];
  const working = !!asset && model.working(asset);
  useEffect(() => {
    if (visible || viewer) void model.load();
  }, [model, visible, viewer]);
  useEffect(() => {
    if (
      (visual || voice) &&
      !opening &&
      (visible || viewer) &&
      asset &&
      (!video || asset.variant !== "original")
    ) {
      model.ensure(asset);
      if (image && standard && standard.id !== asset.id) model.ensure(standard);
      if (stickerOriginal && stickerOriginal.id !== asset.id)
        model.ensure(stickerOriginal);
    }
  }, [
    model,
    asset,
    standard,
    stickerOriginal,
    image,
    opening,
    visible,
    viewer,
    visual,
    voice,
    video,
  ]);
  // A chat bubble is showing the thumbnail; the sharper preview replaces it in
  // place through AssetContent's upgrade path. The viewer and stickers keep
  // their original-quality upgrade.
  const upgradeAsset =
    image && !viewer
      ? standard && standard.id !== asset?.id
        ? standard
        : undefined
      : original && original.id !== asset?.id
      ? original
      : undefined;
  const available = asset && cachedVariant(asset);
  return (
    <div
      ref={element}
      className={`bubble media-card${visual ? " visual-media" : ""}${
        video ? " video-card" : ""
      }${sticker ? " sticker-card" : ""}${voice ? " voice-card" : ""}${
        viewer ? " viewer-media" : ""
      }`}
    >
      {!visual && !voice && (
        <div className="attachment-file">
          <Icon name="file" />
          <strong>{asset?.filename || t("media.attachment")}</strong>
        </div>
      )}
      {video && !viewer ? (
        <VideoPoster
          asset={available ? asset : undefined}
          connection={connection}
          open={
            !previewOnly && gallery ? () => gallery.open(message) : undefined
          }
        />
      ) : available && (visual || voice) ? (
        <AssetContent
          key={`${asset.id}:${asset.sha256}`}
          asset={asset}
          upgrade={upgradeAsset}
          connection={connection}
          open={
            image && !previewOnly && !viewer && gallery
              ? () => gallery.open(message)
              : undefined
          }
        />
      ) : visual || voice ? (
        <div
          className="media-placeholder"
          role="status"
          aria-label={
            !state.loaded || working
              ? voice
                ? t("media.loadingVoiceMessage")
                : video
                ? t("media.loadingVideo")
                : t("media.loadingImage")
              : voice
              ? t("media.voiceMessageUnavailable")
              : video
              ? t("media.videoUnavailable")
              : t("media.imageUnavailable")
          }
        >
          <Icon name={voice || video ? "play" : "image-off"} />
          {!state.loaded || working ? (
            <span className="media-spinner" />
          ) : !previewOnly && asset && canRetrieve(asset) ? (
            <button onClick={() => void model.retrieve(asset)}>
              {asset.state === "pending"
                ? t("media.load")
                : t("media.retry")}
            </button>
          ) : null}
        </div>
      ) : null}
      {!previewOnly && !voice && !image && !video && state.loaded && (
        <MediaDownload
          model={model}
          connection={connection}
          asset={downloadAsset(state.assets, asset)}
        />
      )}
      {voice &&
        !available &&
        state.loaded &&
        asset &&
        !working &&
        canRetrieve(asset) && (
          <button onClick={() => void model.retrieve(asset)}>
            {t("media.retryVoiceMessage")}
          </button>
        )}
      {state.error && (
        <span
          className="media-error-indicator"
          role="status"
          title={state.error}
        >
          <Icon name="help" />
          <span className="sr-only">{state.error}</span>
        </span>
      )}
    </div>
  );
}

function VideoPoster({
  asset,
  connection,
  open,
}: {
  asset?: MediaAsset;
  connection: Connection;
  open?: () => void;
}) {
  const content = (
    <>
      {asset && <AssetContent asset={asset} connection={connection} />}
      <span className="video-play">
        <Icon name="play" />
      </span>
    </>
  );
  return open ? (
    <button
      className="video-poster"
      aria-label={t("media.openVideo")}
      onClick={open}
    >
      {content}
    </button>
  ) : (
    <div className="video-poster">{content}</div>
  );
}

/**
 * WebKit (Safari and the macOS app's web view) lays out its native audio
 * controls in script. It enables the overflow (>>) button once the media has
 * loaded, but does not always lay the controls out again, and it skips layout
 * entirely while the page is hidden. The button's container then stays at
 * x = 0 and is drawn over the play button. Any size change makes WebKit lay the
 * controls out again, so after metadata loads, and whenever the page becomes
 * visible again, narrow the player by a pixel for a few frames. Video is left
 * alone: its height follows its width, so the nudge would reflow the message
 * list.
 */
function relayoutNativeControls(media: HTMLAudioElement | null) {
  if (!media) return;
  let frame = 0;
  const after = (frames: number, run: () => void) => {
    frame = requestAnimationFrame(() =>
      frames > 1 ? after(frames - 1, run) : run(),
    );
  };
  const nudge = () => {
    // A hidden page runs no frames; the visibility listener nudges later.
    if (document.hidden) return;
    cancelAnimationFrame(frame);
    media.style.width = "";
    after(2, () => {
      media.style.width = `${media.getBoundingClientRect().width - 1}px`;
      after(2, () => {
        media.style.width = "";
      });
    });
  };
  media.addEventListener("loadedmetadata", nudge);
  document.addEventListener("visibilitychange", nudge);
  return () => {
    media.removeEventListener("loadedmetadata", nudge);
    document.removeEventListener("visibilitychange", nudge);
    cancelAnimationFrame(frame);
    media.style.width = "";
  };
}

export function AssetContent({
  asset,
  connection,
  open,
  upgrade,
}: {
  asset: MediaAsset;
  connection: Connection;
  open?: () => void;
  upgrade?: MediaAsset;
}) {
  const cache = connection.incomingMedia.previews;
  const cached = cache.peek(asset);
  const [url, setUrl] = useState(cached?.url ?? "");
  const [error, setError] = useState("");
  // Pixels that the browser can already paint. The placeholder box stays until
  // then, so a large photo decoding off the main thread does not collapse the
  // bubble and shift everything below it.
  const [painted, setPainted] = useState(!!cached);
  const [shownVariant, setShownVariant] = useState(asset.variant);
  // Rank already on screen at mount (0 = nothing painted yet). The paint handlers
  // compare against it so a cache hit never regresses to a blurrier copy; after
  // the first paint this ref is the live one, which is why it is a ref and not a
  // render-time value.
  const shownRank = useRef(cached ? variantRank(asset.variant) : 0);
  const type = asset.preview?.contentType ?? asset.contentType ?? "";
  const identity = mediaPreviewIdentity(asset);
  // `mediaPreviewIdentity` deliberately ignores `state`, so a copy that turns
  // from pending into available keeps the same identity. Fold readiness in, or
  // the upgrade effect never re-runs for exactly the transition it exists for.
  const upgradeIdentity = upgrade
    ? `${mediaPreviewIdentity(upgrade)}|${upgrade.state}|${upgrade.actualVariant}`
    : "";
  const inline =
    /^image\/(jpeg|png|gif|webp)$/.test(type) ||
    /^video\/mp4$/.test(type) ||
    /^audio\/(wav|mpeg|ogg)$/.test(type);
  // Put a variant on screen, but only if it is sharper than what is already
  // there. Both effects below race each other now, so either can land first; a
  // late thumbnail must not overwrite an early standard.
  const paint = useCallback(
    (variant: MediaAsset["variant"], url: string) => {
      const rank = variantRank(variant);
      if (rank <= shownRank.current) return;
      shownRank.current = rank;
      setUrl(url);
      setShownVariant(variant);
      setError("");
    },
    [],
  );
  useEffect(() => {
    if (!inline) return;
    let active = true;
    const lease = cache.acquire(asset);
    void lease.ready
      .then((content) => {
        if (!active) return;
        // Hand the blob URL to the <img> straight away and let the browser decode
        // it off the main thread (`decoding="async"`). This used to await a full
        // `decode()` first, which kept the spinner up for the entire cost of
        // decoding a multi-megapixel image before painting anything. The box is
        // already reserved by the placeholder, so nothing jumps when the pixels
        // land.
        paint(asset.variant, content.url);
        setError("");
      })
      .catch((error) => {
        if (active) setError(readableError(error));
      });
    return () => {
      active = false;
      lease.release();
    };
  }, [cache, identity, inline, paint, asset.variant]);
  // Deliberately no `baseReady` gate. React runs both effects in the same commit,
  // so the sharper request leaves at the same moment as the base one instead of
  // waiting for it to paint. That gate made the time to a sharp pixel the *sum*
  // of the two IPC reads; measured on the deployed build it was 177ms serial vs
  // 92ms parallel — an 86ms (48%) saving on a cold chat image, with first paint
  // still decided by whichever copy lands first.
  useEffect(() => {
    if (!upgrade) return;
    // `cachedVariant` is re-checked inside the effect rather than in the deps:
    // `upgradeIdentity` already carries `state` and `actualVariant`, so the
    // effect re-runs on exactly the pending→available transition it needs to.
    if (!cachedVariant(upgrade)) return;
    let active = true;
    const lease = cache.acquire(upgrade);
    void lease.ready
      .then((content) => {
        if (!active) return;
        // Same as the first load: swap the source and let the browser decode it.
        // Awaiting `decode()` here made the higher-quality variant appear only
        // after a second full decode, while the standard copy stayed on screen.
        paint(upgrade.variant, content.url);
      })
      .catch(() => {
        // The sharper copy never arrived; keep showing whatever did load rather
        // than a URL that may already have been released.
      });
    return () => {
      active = false;
      lease.release();
      // No fallback to the base source here. This cleanup also runs when the
      // sharper copy *arrives* (the effect re-runs on `upgradeIdentity`), and
      // restoring the blurry URL at that moment would flash it back for a frame
      // — the effect body is about to set the sharper URL anyway. On unmount the
      // element is gone, so there is nothing to restore either.
    };
  }, [cache, upgrade, upgradeIdentity, paint]);
  const image = (
    <img
      className="media-preview"
      src={url}
      // Decode off the main thread so a large photo does not block the paint that
      // replaces the placeholder.
      decoding="async"
      // No `loading="lazy"` here on purpose: the placeholder keeps the <img> at
      // `visibility: hidden` until it has decoded, and Chrome treats a hidden
      // image as out of view — it then defers the decode that would have made it
      // visible, which measured as 3.3 s of dead time on a cold 5 MB photo.
      // Off-screen reads are gated upstream: MediaCard only calls
      // model.load()/ensure() once useVisible reports the card near the viewport.
      // Keep the reserved box until the browser has pixels to show.
      onLoad={() => setPainted(true)}
      style={painted ? undefined : { visibility: "hidden" }}
      data-media-variant={shownVariant}
      alt={
        asset.kind === "sticker"
          ? t("media.sticker")
          : asset.filename || t("media.sharedImage")
      }
    />
  );
  return (
    <>
      {!inline && (
        <div
          className="media-placeholder"
          role="status"
          aria-label={t("media.previewUnavailable")}
        >
          <Icon name="image-off" />
        </div>
      )}
      {inline && (!url || !painted) && !error && (
        <div
          className="media-placeholder"
          role="status"
          aria-label={t("media.loadingMedia")}
        >
          <span className="media-spinner" />
        </div>
      )}
      {url &&
        (type.startsWith("image/") ? (
          open ? (
            <button
              // Kept mounted and laid out so the browser decodes it; hidden only
              // until the pixels are ready. `visibility` (not `display`) keeps the
              // decode going and leaves the reserved box in place.
              className="photo-open"
              style={painted ? undefined : { visibility: "hidden" }}
              onClick={open}
              aria-label={t("media.openPhoto")}
            >
              {image}
            </button>
          ) : (
            image
          )
        ) : type.startsWith("video/") ? (
          <video
            className="media-preview"
            src={url}
            controls
            preload="metadata"
          />
        ) : (
          <audio
            ref={relayoutNativeControls}
            className="media-audio"
            src={url}
            controls
            preload="metadata"
            aria-label={t("media.voiceMessage")}
          />
        ))}
      {error && (
        <div
          className="media-placeholder"
          role="status"
          aria-label={t("media.mediaUnavailable")}
          title={error}
        >
          <Icon name="image-off" />
        </div>
      )}
    </>
  );
}

export function MediaDownload({
  asset,
  model,
  connection,
}: {
  asset?: MediaAsset;
  model: IncomingMedia;
  connection: Connection;
}) {
  const state = useSyncExternalStore(model.subscribe, model.snapshot);
  if (!asset) return null;
  const standard = state.assets.find(
    (item) =>
      item.kind === asset.kind &&
      item.variant === (asset.kind === "video" ? "normal" : "standard") &&
      (cachedVariant(item) || canRetrieve(item)),
  );
  const fallback =
    asset.variant === "original" && !cachedVariant(asset)
      ? standard
      : undefined;
  return (
    <>
      {fallback && (
        <MediaDownloadAction
          key={fallback.id}
          asset={fallback}
          model={model}
          connection={connection}
        />
      )}
      {(!fallback || canRetrieve(asset) || model.working(asset)) && (
        <MediaDownloadAction
          key={asset.id}
          asset={asset}
          model={model}
          connection={connection}
        />
      )}
    </>
  );
}

function MediaDownloadAction({
  asset,
  model,
  connection,
}: {
  asset: MediaAsset;
  model: IncomingMedia;
  connection: Connection;
}) {
  const state = useSyncExternalStore(model.subscribe, model.snapshot);
  const id = useId();
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const ready = cachedVariant(asset);
  const working = model.working(asset);
  const job = state.jobs[asset.id];
  const original = asset.variant === "original";
  const downloadBytes =
    (ready && !original && asset.kind === "image"
      ? asset.preview?.byteLength
      : null) ??
    asset.byteLength ??
    asset.advertisedByteLength ??
    job?.totalBytes;
  const quality = original
    ? "original"
    : asset.kind === "image" || asset.kind === "video"
      ? "standard"
      : "";
  const label = saving
    ? t("media.saving")
    : working
      ? original
        ? t("media.gettingOriginal")
        : t("media.downloading")
      : ready
        ? t("media.download")
        : original && canRetrieve(asset)
          ? t("media.getOriginal")
          : canRetrieve(asset)
            ? t("media.download")
            : original
              ? t("media.originalUnavailable")
              : t("media.downloadUnavailable");
  const progress = job?.totalBytes
    ? Math.min(100, Math.round((job.completedBytes / job.totalBytes) * 100))
    : undefined;
  async function save() {
    if (!asset || saving || working) return;
    if (!ready) {
      void model.retrieve(asset);
      return;
    }
    setSaving(true);
    setError("");
    try {
      // Original downloads keep source bytes even when the viewer uses a preview.
      const representation =
        !original && asset.preview && asset.kind === "image"
          ? "preview"
          : "original";
      const content = await connection.session.client.mediaContent(
        asset.accountId,
        asset.id,
        { representation },
      );
      const blob = new Blob([blobPart(content.bytes)], { type: content.contentType });
      const filename = (representation === "preview" ? asset.preview?.filename : asset.filename) || "attachment";
      if (desktop) await saveDesktopFile(blob, filename);
      else {
        const href = URL.createObjectURL(blob);
        const link = document.createElement("a");
        link.href = href;
        link.download = filename;
        link.click();
        setTimeout(() => URL.revokeObjectURL(href), 30000);
      }
    } catch (error) {
      setError(readableError(error));
    } finally {
      setSaving(false);
    }
  }
  return (
    <div className="media-download">
      <button
        className="media-download-button"
        aria-describedby={id}
        disabled={saving || working || (!ready && !canRetrieve(asset))}
        onClick={() => void save()}
      >
        {working ? (
          <span className="media-spinner" aria-hidden="true" />
        ) : (
          <Icon name={original && !ready ? "cloud-download" : "download"} />
        )}
        <span>{label}</span>
      </button>
      <span className="download-disclosure" id={id} role="tooltip">
        {quality
          ? quality === "original"
            ? t("media.original")
            : t("media.compressed")
          : asset.filename || t("media.file2")}
        {downloadBytes
          ? ` · ${size(downloadBytes)}`
          : t("media.sizeUnknown")}
        {quality === "standard" &&
        !state.assets.some((item) => item.variant === "original")
          ? t("media.originalUnavailable2")
          : ""}
        {!ready && canRetrieve(asset)
          ? original
            ? t("media.makeOriginalAvailableDownload")
            : t("media.makeAvailableDownload")
          : ""}
      </span>
      {working && (
        <>
          <progress
            aria-label={
              original
                ? t("media.originalDownloadProgress")
                : t("media.downloadProgress")
            }
            value={progress}
            max={100}
          />
          {progress !== undefined && (
            <span className="download-percent">{progress}%</span>
          )}
          <button
            className="media-transfer-cancel"
            aria-label={
              original
                ? t("media.cancelOriginalDownload")
                : t("media.cancelDownload")
            }
            disabled={!job || job.cancelRequested}
            onClick={() => {
              void model
                .cancel(asset)
                .catch((error) => setError(readableError(error)));
            }}
          >
            {job?.cancelRequested
              ? t("media.cancelling")
              : t("media.cancel")}
          </button>
        </>
      )}
      {error && (
        <small className="attachment-error" role="alert">
          {error}
        </small>
      )}
    </div>
  );
}
