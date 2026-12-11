#!/usr/bin/env bash
# Builds both Linux package formats from the one executable this job built.
#
# Tauri records a single bundle type inside the binary, and the build job has
# already set it to `deb`. An AppImage needs `app`, so the marker moves before
# that bundle and moves back afterwards: the staged desktop input and the
# manifest that lists it must keep describing the same executable.
#
# $1 target triple, $2 platform name, $3 output directory, [$4 filename prefix].
# Without a prefix the files keep the names Tauri gave them.
set -euo pipefail
TARGET="${1:?target triple}"
PLATFORM="${2:?platform name}"
OUT="${3:?output directory}"
PREFIX="${4:-}"
EXE="packages/desktop/src-tauri/target/$TARGET/release/agent-wechat"
BUNDLE="packages/desktop/src-tauri/target/$TARGET/release/bundle"

mkdir -p "$OUT"

pnpm --filter @agent-wechat/desktop app:bundle --target "$TARGET" --bundles deb
node packages/desktop/test/validate-deb.mjs "$BUNDLE"/deb/*.deb

node packages/desktop/scripts/bundle-type.mjs "$EXE" appimage
pnpm --filter @agent-wechat/desktop app:bundle --target "$TARGET" --bundles appimage
node packages/desktop/scripts/bundle-type.mjs "$EXE" deb

if [ -n "$PREFIX" ]; then
  cp "$BUNDLE"/deb/*.deb "$OUT/$PREFIX.deb"
  cp "$BUNDLE"/appimage/*.AppImage "$OUT/$PREFIX.AppImage"
else
  cp "$BUNDLE"/deb/*.deb "$OUT/"
  cp "$BUNDLE"/appimage/*.AppImage "$OUT/"
fi

printf '%s\n' "$PLATFORM: deb and AppImage built from one executable" >>"${GITHUB_STEP_SUMMARY:-/dev/null}"
