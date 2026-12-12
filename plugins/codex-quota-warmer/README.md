# Codex Quota Warmer

CLIProxyAPI v8 native plugin (`codex-quota-warmer`) that monitors Codex OAuth 5-hour & 7-day quotas and proactively starts idle 5-hour quota windows using a hybrid engine:

- **Smart 5h Auto-Tracking:** Periodically inspects `/wham/usage` for targeted Codex OAuth accounts and sends a single minimal warmup request (`max_output_tokens: 16`) only to accounts whose 5h window is idle, with optional active-hours limits (default `07:00–23:00` `Europe/Istanbul`).
- **Fixed Daily Schedules:** Run at configured `HH:MM` times in your IANA timezone, optionally skipping accounts whose 5h window is already active.
- **Manual One-Click Control:** Embedded bilingual (**TR / EN**, default Turkish) dashboard accessible directly from the EasyCLIProxyAPI sidebar (`/v0/resource/plugins/codex-quota-warmer/ui`) with automatic management key injection.
- **Safety Guards:** Skips disabled, 5h-exhausted, and 7d-exhausted accounts, deduplicates rapid re-triggers via cooldown, and staggers multi-account batches.

## Build

```bash
chmod +x build.sh
./build.sh
```

## Install to EasyCLIProxyAPI (macOS arm64)

```bash
cp artifacts/darwin-arm64/codex-quota-warmer-v1.0.0.dylib \
  ~/Library/Application\ Support/com.cpa.gui/cpa-core/plugins/darwin/arm64/
```
