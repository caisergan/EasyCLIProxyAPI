#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
./build.sh
mkdir -p .build/logs
go_bin="$(go env GOROOT)/bin/go"
sdk=$("$go_bin" list -m -f '{{.Dir}}' github.com/router-for-me/CLIProxyAPI/v8)
root=$PWD
sdk_build="$sdk"
if [[ "$(go env GOOS)" == "darwin" ]]; then
  # On macOS, Go's crypto/x509 ignores SSL_CERT_FILE unless SetFallbackRoots is
  # registered with GODEBUG=x509usefallbackroots=1. Stage a local test-only copy
  # of the SDK server under .build/ with a 15-line init() helper so the test
  # core binary trusts the ephemeral test CA without modifying GOMODCACHE or
  # macOS Keychain.
  sdk_build="$root/.build/sdk-src"
  chmod -R u+w "$sdk_build" 2>/dev/null || true
  rm -rf "$sdk_build"
  if ! cp -cR "$sdk" "$sdk_build" 2>/dev/null; then
    cp -R "$sdk" "$sdk_build"
  fi
  chmod -R u+w "$sdk_build"
  cat > "$sdk_build/cmd/server/darwin_test_ca.go" <<'EOF'
package main

import (
	"crypto/x509"
	"os"
)

func init() {
	if path := os.Getenv("SSL_CERT_FILE"); path != "" {
		if pemBytes, err := os.ReadFile(path); err == nil {
			pool := x509.NewCertPool()
			if pool.AppendCertsFromPEM(pemBytes) {
				x509.SetFallbackRoots(pool)
			}
		}
	}
}
EOF
fi
(cd "$sdk_build" && CGO_ENABLED=1 "$go_bin" build -mod=readonly -o "$root/.build/cli-proxy-api" ./cmd/server)
case "$(go env GOOS)" in
  darwin) ext=dylib ;;
  windows) ext=dll ;;
  *) ext=so ;;
esac
SPREAD_LOG_DIR="$root/.build/logs" \
SPREAD_CORE="$root/.build/cli-proxy-api" \
SPREAD_PLUGIN="$root/artifacts/$(go env GOOS)-$(go env GOARCH)/codex-quota-spread/codex-quota-spread.$ext" \
  "$go_bin" test -timeout=3m -count=1 -v ./integration 2>&1 | tee .build/logs/integration.log
