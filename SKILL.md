---
name: ws-resilience-pattern
description: Production-tested patterns and reusable Python helpers for keeping a long-lived WebSocket client alive across silent disconnects, server-side timeouts, and event-loop hangs. Use whenever the user is building, debugging, or extending a bot/service that maintains a persistent WS connection to ANY exchange (Hyperliquid, Binance, Bybit, dYdX, OKX, Coinbase, Kraken) or any other realtime data feed (market data, fills, order updates, blockchain logs). Trigger when their code uses asyncio + WebSocket and references heartbeats, ping/pong, reconnect, ws_manager, on_message callbacks, "WS silent", "stream stuck", "code 1000 Expired", "ConnectionClosed", "no events for hours", supervisor restart, or when they describe symptoms like "bot went blind for N hours then woke up", "no fills detected after market open", "WS callback never fires after reconnect". Bundles a 3-layer mechanism — heartbeat callback wrapper, watchdog timer with silence threshold, reconnect with subscription replay + idempotent lock — plus rate-limited alert callbacks and a ws_status property for dashboards. The scope is intentionally generic across exchanges; HL-specific WS gotchas (isSnapshot filter, vault query_address) live in the sibling `hl-perps-primitives` skill. Trigger this skill the moment any of those symptoms appear, even if the user doesn't say "resilience" — silent WS death is the failure mode that has caused real production losses.
---

# WS Resilience Pattern

Generic, exchange-agnostic patterns for keeping a long-lived WebSocket client alive. Every entry maps to a real production incident — silent WS deaths cause hours-long blind windows that translate directly into PnL loss.

## How to use this skill

1. Skim the **failure-mode index** to find which layer matches the symptom.
2. Load only the relevant `references/<topic>.md` file(s).
3. For ready-to-paste Python helpers, point at `scripts/ws_resilience.py` — all functions are stdlib-only, drop into any project.
4. Before declaring a fix verified on production, run the matching `scripts/verify_*.py` (templates that adapt to the user's specific exchange client).
5. Cross-check the change against `references/anti_patterns.md`.

## Failure-mode index

| Symptom | Read first | Verify with |
|---|---|---|
| WS connection appears alive but no events arrive for hours | `references/heartbeat.md` + `references/watchdog.md` | `scripts/verify_heartbeat.py` |
| `code=1000 reason="Expired"` close, SDK doesn't auto-reconnect | `references/reconnect.md` | `scripts/verify_reconnect.py` |
| After reconnect, callbacks fire but only for some channels | `references/subscription_replay.md` | `scripts/verify_reconnect.py` |
| Two reconnect triggers fire concurrently → duplicate clients | `references/reconnect.md` § lock | — |
| Bot never recovers after N consecutive reconnect failures | `references/self_kill.md` | `scripts/verify_self_kill.py` |
| Telegram floods with alerts during a flapping session | `references/alerts.md` | — |
| Need to expose WS health to UI / dashboard / Prometheus | `references/observability.md` | — |
| `ws_manager.ws is not None` returns True on a dead socket | `references/heartbeat.md` § why-not-truthiness | — |

## The 3-layer model

```
                ┌───────────────────────────────────────────┐
                │  Layer 3:  Self-kill (last resort)        │
                │  fail_count >= K  → os._exit(1)           │
                │  supervisor (run.sh / systemd) restarts   │
                ├───────────────────────────────────────────┤
                │  Layer 2:  Watchdog + Reconnect           │
                │  silence > T  → recreate client           │
                │  replay subscriptions, fail_count++       │
                │  serialised by asyncio.Lock               │
                ├───────────────────────────────────────────┤
                │  Layer 1:  Heartbeat                      │
                │  every callback bumps _last_msg_ts        │
                │  read by watchdog to detect silence       │
                └───────────────────────────────────────────┘
```

Layers are independent — Layer 1 alone gives observability (you can see silence in logs but bot doesn't recover). Layer 1 + 2 gives self-healing in 99% of cases. Layer 3 is the safety net for the 1% where reconnect itself is broken (DNS, IP-banned, malformed payload).

Two cross-cutting concerns wrap the layers:
- **Alerts**: rate-limited callbacks for state events (`ws_silent`, `ws_ok`, `ws_partial`, `ws_fail`).
- **Observability**: `ws_status` property exposing `{state, last_msg_age_s, reconnect_failures, sub_count}` for dashboards.

## Reference modules

- `references/heartbeat.md` — wrap every WS callback to bump `_last_msg_ts`; why truthy `ws is not None` lies.
- `references/watchdog.md` — timer task, silence threshold tuning, trigger conditions.
- `references/reconnect.md` — recreate client via `to_thread`, ws_ready wait, idempotent `asyncio.Lock`.
- `references/subscription_replay.md` — store sub specs, re-register onto new instance, partial-failure handling.
- `references/self_kill.md` — failure count, threshold, `os._exit(1)`, supervisor patterns (run.sh / systemd / k8s).
- `references/alerts.md` — rate-limited per-key emitter; what events to publish and when.
- `references/observability.md` — `ws_status` property contract, badge state machine, last_event tracking.
- `references/anti_patterns.md` — checklist of mistakes that have caused real incidents.

## Reusable helpers

`scripts/ws_resilience.py` — single-file drop-in. All functions stdlib-only, adapter pattern (you supply factory callables). Helpers:

- `wrap_ws_callback(cb, on_message)` — instrument any callback for heartbeat
- `WSWatchdog(get_last_ts, on_silence, threshold_s)` — async task
- `ReconnectManager(create_client, replay_subs, max_failures)` — orchestrator with lock
- `RateLimitedAlertEmitter(send, min_gap_s)` — per-key throttle
- `WSStatusTracker` — composes the dashboard payload

## Verify scripts

`scripts/verify_*.py` — adapt to your specific client by supplying a `create_client` factory. They simulate disconnect via `os.kill -SIGUSR1`, payload corruption, or sleep-based silence injection.

## Boundaries with related skills

- HL-specific WS quirks (`isSnapshot` filter, `query_address`-aware subscribe) → `hl-perps-primitives` skill
- General trading-bot 8-step task workflow → `trading-bot-task-workflow` (separate)
- Risk register format for newly discovered failure modes → `risk-register-template` (separate)

## When NOT to trigger this skill

- The user is doing a one-shot WS request (subscribe, get one message, close). Resilience patterns assume long-lived connections.
- The user is building a WS server, not client. The mechanics are different.
- The user is using a managed library (e.g. ccxt-pro, freqtrade) that handles reconnect internally — they should verify the library's behavior matches these patterns rather than re-implementing.
