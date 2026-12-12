#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

GO_BIN="${GO_BIN:-go}"
# Use locally cached Go 1.26.12 toolchain automatically if system go is older than 1.26.10
modcache=$(GOTOOLCHAIN=local "$GO_BIN" env GOMODCACHE 2>/dev/null || true)
cached_go="${modcache}/golang.org/toolchain@v0.0.1-go1.26.12.darwin-arm64/bin/go"
if [[ -x "$cached_go" ]]; then
  GO_BIN="$cached_go"
fi
export GOTOOLCHAIN=local

os=$("$GO_BIN" env GOOS)
arch=$("$GO_BIN" env GOARCH)
if [[ "$os" != "$("$GO_BIN" env GOHOSTOS)" || "$arch" != "$("$GO_BIN" env GOHOSTARCH)" ]]; then
  echo 'Build natively on the target platform with its C compiler.' >&2
  exit 1
fi

case "$os" in
  linux) ext=so ;;
  darwin) ext=dylib ;;
  windows) ext=dll ;;
  *) echo "Unsupported platform: $os" >&2; exit 1 ;;
esac

version="1.0.0"
stage="artifacts/$os-$arch"
mkdir -p "$stage"
out="$stage/codex-quota-warmer-v${version}.${ext}"

CGO_ENABLED=1 "$GO_BIN" build -trimpath -buildmode=c-shared -o "$out" .
rm -f "${out%.*}.h"
printf 'Built plugin library: %s\n' "$out"
