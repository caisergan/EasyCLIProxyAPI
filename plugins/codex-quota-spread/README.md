# Codex Quota Spread Scheduler Plugin (`codex-quota-spread`)

`codex-quota-spread` is an optional native CLIProxyAPI v8 scheduler plugin for EasyCLIProxyAPI. It spreads concurrent Codex OAuth sessions across the accounts with the highest effective remaining quota while preserving multi-turn session stickiness and manual account priority tiers.

When disabled, uninstalled, warming up on cold start, or when no healthy quota telemetry is available, the plugin delegates cleanly (`Handled: false`) to CLIProxyAPI's built-in routing.

## How It Works with `routing.session-affinity: true`

In CLIProxyAPI v8.1.20 (`sdk/cliproxy/auth/conductor_selection.go`), active scheduler plugins run **before** `SessionAffinitySelector.Pick`, and when a plugin returns `Handled: true`, core skips `SessionAffinitySelector.Pick` (and `SessionCache.Touch` on `MarkResult` only refreshes pre-existing entries). Before calling `scheduler.pick`, however, CLIProxyAPI's `cliproxysession.Enrich` normalizes explicit session headers (`Session-Id`, `Session_id`, `X-Session-Id`, `X-Conversation-Id`, `X-Thread-Id`, etc.) and body keys (`prompt_cache_key`, `session_id`, `thread_id`, `conversation_id`, etc.) into `req.Options.Metadata["canonical_session_id"]`, and signals whether session affinity is active via `req.Options.Metadata["session_affinity_model"]`.

`codex-quota-spread` coordinates directly with that contract:

1. **New session (unbound):** Scores every healthy, fresh, non-exhausted Codex OAuth account in the highest manual priority tier and selects the winner. If `session_lease_seconds > 0` and session affinity is active, the plugin binds `session_key -> auth_id` for `session_lease_seconds` (counting as **1 active lease** on that account regardless of how many turns the session runs).
2. **Concurrent new session:** Because Account #1 now holds 1 active lease (even before `/backend-api/wham/usage` quota telemetry drops), Account #1's score is halved (at default `lease_weight: 1.0`), spreading Session #2 onto the next highest-remaining-quota account while protecting low-quota accounts from overload.
3. **Follow-up turns in an active session:** Reuses the session's bound account (refreshing its sliding lease TTL without adding duplicate leases) as long as that account remains eligible in the highest priority tier and is not confirmed exhausted (`used_percent >= 100` / `limit_reached: true` / `allowed: false`) while a healthy peer exists. If the bound account is disabled, cooled down, retried/excluded by core, or exhausted, the session cleanly rebinds to the best healthy peer.
4. **Stateless requests (no session key) or `routing.session-affinity: false`:** Uses bounded anonymous pick leases (`session_lease_seconds`) so back-to-back requests still spread smoothly without forcing stickiness when core has disabled session affinity.

## Effective Quota & Scoring Formula

Quota is fetched asynchronously via host ABI callbacks only (`host.auth.list`, `host.auth.get`, `host.http.operation_open`, `host.http.do`, `host.http.cancel`) against fixed `https://chatgpt.com/backend-api/wham/usage`. No filesystem scanning, management API calls, or credential logging ever occur.

- **General rate limit only:** Reads `rate_limit` / `rateLimit` (`primary_window` / `primaryWindow` and `secondary_window` / `secondaryWindow`) and ignores `code_review_rate_limit` and `additional_rate_limits`.
- **Exhausted vs. unknown:** `limit_reached: true`, `allowed: false`, or any window with `used_percent >= 100` marks the account `Valid: true, Exhausted: true, EffectiveRemaining: 0` and excludes it without disrupting healthy peers. HTTP/network/parse failures clear stale quota (`Valid: false`) and stay rate-limited by `refresh_seconds` while healthy peers continue serving traffic.
- **Bottleneck remaining quota:** `effective_remaining = min(100 - used_percent)` across present windows (e.g., 5-hour and weekly windows). The higher window remaining is retained as `secondary_remaining`.
- **Window-reset invalidation:** If a cached snapshot's earliest window `reset_at` / `reset_after_seconds` has elapsed, the snapshot is invalidated immediately and re-fetched with a bounded retry backoff (`min(refresh_seconds, 10s)`).

### Ranking Order (Higher Wins)

For every fresh candidate with `effective_remaining > 0`:

```text
score = effective_remaining / (1.0 + lease_weight * active_leases)
```

Candidates are ranked deterministically in this exact order:

1. **Soft reserve floor:** `effective_remaining >= min_remaining_percent` beats candidates below the floor (if *all* healthy candidates are below the floor, positive accounts are still used before delegating so traffic is never needlessly stranded).
2. **Higher `score`** (within `1e-9` float epsilon).
3. **Fewer `active_leases`** (breaks exact score ties such as `50%` with 0 leases vs. `100%` with 1 lease in favor of spreading to the idle account).
4. **Higher `effective_remaining`**.
5. **Higher `secondary_remaining`** (so `(80% 5h, 100% weekly)` beats `(80% 5h, 80% weekly)`).
6. **Least recently picked** (monotonic pick sequence LRU for clean rotation across equal-quota accounts).
7. **Lexicographically smallest `candidate.ID`** (strictly deterministic, independent of map iteration order).

## Configuration

Configure under `plugins.configs.codex-quota-spread` in CLIProxyAPI's `config.yaml` or via EasyCLIProxyAPI's Plugin Configuration dialog:

```yaml
routing:
  strategy: fill-first
  session-affinity: true
  session-affinity-ttl: 1h

plugins:
  enabled: true
  dir: plugins
  configs:
    codex-quota-spread:
      enabled: true
      priority: 0
      providers: [codex]
      refresh_seconds: 60
      freshness_seconds: 180
      timeout_seconds: 10
      session_lease_seconds: 3600
      lease_weight: 1.0
      min_remaining_percent: 5.0
      refresh_workers: 4
```

| Field | Type | Default | Bounds | Description |
| :--- | :--- | :--- | :--- | :--- |
| `enabled` | `bool` | `true` | `true \| false` | Enables or pauses the plugin scheduler. |
| `priority` | `int` | `0` | any integer | Host plugin invocation order (not manual account priority). |
| `providers` | `[]string` | `["codex"]` | `[]` or `["codex"]` | Only `"codex"` is supported; `[]` pauses scheduling cleanly. |
| `refresh_seconds` | `int` | `60` | `1..=3600` | Minimum interval between background quota fetches per account. |
| `freshness_seconds` | `int` | `180` | `refresh_seconds..=7200` | Maximum cached quota snapshot age before considered stale. |
| `timeout_seconds` | `int` | `10` | `1..=30` | Per-request timeout for background quota HTTP callbacks. |
| `session_lease_seconds` | `int` | `3600` | `0..=86400` | Duration of active session bindings and spread leases (`0` disables lease spreading; match `routing.session-affinity-ttl`). |
| `lease_weight` | `number` | `1.0` | `0.0..=10.0` | Spreading divisor weight per active lease (`0.0` = pure highest-quota mode). |
| `min_remaining_percent` | `number` | `5.0` | `0.0..=99.0` | Soft reserve floor protecting low-quota accounts while healthier accounts exist. |
| `refresh_workers` | `int` | `4` | `1..=16` | Bounded background worker pool size for parallel quota warming. |

Invalid YAML types, unknown fields, duplicate keys, multi-document YAML, NaN/Inf, or out-of-bounds values are rejected on `register` and `reconfigure` without disrupting an already-running worker.

## Build, Test & Local Install

Prerequisites: Go **1.26.10+** (or `GOTOOLCHAIN=auto`, matching `CLIProxyAPI/v8 v8.1.20`), native C compiler (Xcode CLT on macOS, GCC/Clang on Linux, MinGW on Windows), Bash, and `tar`.

```bash
cd plugins/codex-quota-spread
go vet ./...
go test -race -count=1 -v .
./build.sh
./test-host.sh
```

`./build.sh` outputs the native shared library and tarball under `artifacts/`:

```text
artifacts/<os>-<arch>/codex-quota-spread/codex-quota-spread.<dylib|so|dll>
artifacts/codex-quota-spread-0.1.0-<os>-<arch>.tar.gz
artifacts/codex-quota-spread-0.1.0-<os>-<arch>.tar.gz.sha256
```

To install locally in EasyCLIProxyAPI:

1. Extract the tarball (or locate `artifacts/<os>-<arch>/codex-quota-spread/codex-quota-spread.<dylib|so|dll>`).
2. Open EasyCLIProxyAPI → **Plugins** → **Local Install** and select the shared library (`.dylib` on macOS, `.so` on Linux, `.dll` on Windows).
3. Enable global plugins and `codex-quota-spread`, ensure `routing.session-affinity: true` is configured, and save.

## Compatibility & Known Boundaries

- **Pinned SDK & ABI:** Built against `github.com/router-for-me/CLIProxyAPI/v8 v8.1.20` (matching `core-version.txt` `8.1.20`), C ABI version `1`, `scheduler_across_priorities: false`.
- **Manual priority tiers:** Core narrows candidates to the highest available priority tier, and the plugin defensively enforces the highest `candidate.Priority` tier as well. Lower-priority tiers are never accessed while a higher tier is offered.
- **Credential eligibility & weights:** Core filters disabled, unavailable, cooling, and (under weighted routing) zero-weight (`weight <= 0`) credentials before invoking `scheduler.pick`. `SchedulerAuthCandidate` does not expose a dedicated `Weight` struct field; under non-weighted strategies (`fill-first`, `round-robin`), core treats `weight` as inactive and the plugin follows core eligibility.
- **Codex OAuth physical auth files only:** Runtime-only credentials, API keys, and non-Codex providers are unsupported. If a non-Codex provider shares the highest priority tier, the plugin delegates the pick (`Handled: false`) to avoid provider bias.
- **Bounded memory & non-blocking hot path:** `pick()` never performs synchronous network I/O. Caches, pick sequences, anonymous leases, and session bindings all have hard upper bounds (`1024` accounts / `4096` active session bindings) with deterministic oldest-entry eviction.
- **Reconfigure behavior:** Reconfiguring with valid YAML stops the previous worker cleanly (canceling in-flight host HTTP operations) and starts a fresh engine instance.
