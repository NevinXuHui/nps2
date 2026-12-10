#!/usr/bin/env bash
# Serve only the generated, public client download directory.
set -euo pipefail
root_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
release_dir="${NPC_RELEASE_DIR:-$root_dir/dist/npc-download/release}"
port="${NPC_DOWNLOAD_PORT:-18090}"
bind_addr="${NPC_DOWNLOAD_BIND:-0.0.0.0}"
[[ -f "$release_dir/install-npc.sh" ]] || {
  echo '请先执行 bash scripts/package-npc.sh' >&2
  exit 1
}
exec python3 -m http.server "$port" --bind "$bind_addr" --directory "$release_dir"
