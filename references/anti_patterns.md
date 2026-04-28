# Anti-Patterns Checklist

Before claiming a WS resilience change is done, scan this list. Each item maps to a real production incident or a class of bugs that recur.

| # | Anti-pattern | Use instead | Reference |
|---|---|---|---|
| 1 | `ws_manager.ws is not None` for liveness | App-level `_last_msg_ts` heartbeat | heartbeat.md |
| 2 | `time.time()` for silence comparison | `time.monotonic()` (wall clock can jump) | heartbeat.md, watchdog.md |
| 3 | Watchdog tick == silence threshold | Tick ≪ threshold (e.g. 30s tick, 90s threshold) | watchdog.md |
| 4 | `subscribe()` again on dead WS to "reconnect" | Recreate the entire client object | reconnect.md |
| 5 | Construct new SDK client directly inside an async function | `await asyncio.to_thread(Constructor, ...)` to avoid blocking the event loop | reconnect.md |
| 6 | Reconnect without a serializing lock | `asyncio.Lock` + early-return when held | reconnect.md |
| 7 | Store wrapped callback for replay | Store original callback, re-wrap on replay | subscription_replay.md |
| 8 | Ignore partial replay failures | Emit `ws_partial` alert and continue (don't raise) | subscription_replay.md |
| 9 | `sys.exit(1)` for self-kill | `os._exit(1)` (sys.exit is caught by asyncio) | self_kill.md |
| 10 | Self-kill enabled by default | Default OFF; require explicit env var to enable | self_kill.md |
| 11 | Alert per state transition with no rate limiting | `RateLimitedAlertEmitter` with 60s gap per key | alerts.md |
| 12 | Stale `last_event` overrides live-derived state | `state` derived priority: fail > partial > silent > ok > idle | observability.md |
| 13 | Forget to reset `_reconnect_failure_count` on success | Reset to 0 inside the success branch | reconnect.md |
| 14 | Forget to reset `_last_msg_ts` on success | Reset to `time.monotonic()` after subs replayed | reconnect.md |
| 15 | Watchdog uses `time.sleep` (sync) instead of `asyncio.sleep` | `await asyncio.sleep(...)` — sync sleep blocks the loop | watchdog.md |
| 16 | Self-kill threshold == reconnect attempt count | Threshold ≥ 3 — gives transient blips room to recover | self_kill.md |
| 17 | Heartbeat bumped *after* user callback | Bump *before* — callback bugs shouldn't disable heartbeat | heartbeat.md |
| 18 | Hardcoded silence threshold without measuring | Measure 99th percentile of natural quiet periods first | watchdog.md |
| 19 | No supervisor when self-kill is enabled | run.sh / systemd / k8s — self-kill without supervisor = stays dead | self_kill.md |
| 20 | Catch `Exception` in watchdog and `pass` silently | Log it (the watchdog must keep running, but bugs need to be visible) | watchdog.md |

## How to use

When reviewing a PR or self-checking a change to WS resilience code:

1. Skim this list end to end.
2. For any item touched by the diff, open the linked reference and verify the change follows the rule.
3. Found a 21st pattern in the wild? Add a row — production incidents are the price of admission.

## Cross-references

- This skill's `SKILL.md` — failure-mode index links symptoms to references.
- Companion skill `hl-perps-primitives` — for HL-specific WS quirks (isSnapshot, query_address) layered on top of these generic patterns.
