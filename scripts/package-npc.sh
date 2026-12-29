#!/usr/bin/env bash
# Build this checkout's clients and prepare a standalone download directory.
set -euo pipefail
root_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export CLIENT_TARGETS="${CLIENT_TARGETS:-linux/amd64 linux/arm64 linux/386 darwin/amd64 darwin/arm64}"
export DIST_DIR="${DIST_DIR:-$root_dir/dist/npc-download}"
export RELEASE_DIR="${RELEASE_DIR:-$DIST_DIR/release}"
case "$RELEASE_DIR" in /*) ;; *) RELEASE_DIR="$root_dir/$RELEASE_DIR" ;; esac
export RELEASE_DIR
bash "$root_dir/scripts/build.sh" client
cp "$root_dir/install-npc.sh" "$RELEASE_DIR/install-npc.sh"
cp "$root_dir/uninstall-npc.sh" "$RELEASE_DIR/uninstall-npc.sh"
for archive in "$RELEASE_DIR"/*_client.tar.gz; do
  (
    cd "$RELEASE_DIR"
    if command -v sha256sum >/dev/null 2>&1; then
      sha256sum "$(basename "$archive")" > "$archive.sha256"
    else
      shasum -a 256 "$(basename "$archive")" > "$archive.sha256"
    fi
  )
done
printf '自编译发布目录：%s\n将整个目录上传到静态文件服务器即可。\n' "$RELEASE_DIR"
