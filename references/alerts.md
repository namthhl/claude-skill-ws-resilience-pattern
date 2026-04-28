# Alert Events

## Why structured events, not raw log strings

A flapping WS connection can emit dozens of state transitions in minutes. If every transition becomes a Telegram message verbatim, the operator's phone burns and they tune out — exactly when you need them paying attention.

The fix: define a small set of **events** with stable keys, and rate-limit per key. Operators see the *first* of each kind, not the 47th.

## The four events

| Event key | When | Meaning |
|---|---|---|
| `ws_silent` | Watchdog detects silence > threshold; about to reconnect | "Heads up, something might be wrong." |
| `ws_ok` | Reconnect succeeded, all subs replayed | "Recovered, no action needed." |
| `ws_partial` | Reconnect succeeded but some subs failed to replay | "Partial recovery — check which channels are missing." |
| `ws_fail` | Reconnect itself raised (no new client) | "Critical — investigate or wait for self-kill." |

That's it. Resist the urge to add `ws_dns_failed`, `ws_tls_handshake_started`, etc. — extra events fragment the operator's attention. Keep the alphabet small.

## Rate-limiting per key

Default: **60s minimum gap** between alerts of the same key. Different keys are independent — `ws_silent` then immediately `ws_fail` is fine, both fire.

```python
class RateLimitedAlertEmitter:
    def __init__(self, send: Callable[[str], None], min_gap_s: float = 60.0):
        self._send = send
        self._min_gap_s = min_gap_s
        self._last: dict[str, float] = {}
        self._lock = threading.Lock()

    def emit(self, key: str, msg: str) -> bool:
        now = time.monotonic()
        with self._lock:
            if now - self._last.get(key, 0) < self._min_gap_s:
                return False
            self._last[key] = now
        try:
            self._send(msg)
        except Exception:
            logging.getLogger(__name__).exception("alert send failed: %s", key)
        return True
```

The lock ensures two threads racing the same key can't both pass the gap check. The lock is held only for the timestamp check — the actual send happens unlocked.

Side-effect: store the last alert per key in a tracker, so `ws_status` (see `observability.md`) can surface the most recent state for dashboards.

## Wiring into the WS client

```python
class HyperliquidClient:
    def __init__(self):
        self._alert_emitter: Optional[RateLimitedAlertEmitter] = None

    def set_alert_callback(self, send: Callable[[str], None]) -> None:
        """Wire Telegram (or any notifier). Call once after instantiation."""
        self._alert_emitter = RateLimitedAlertEmitter(send, min_gap_s=60)

    async def _emit_alert(self, key: str, msg: str) -> None:
        # Always record state, even if the emitter isn't wired (no-op send)
        self._last_event = {"key": key, "msg": msg, "ts": time.monotonic()}
        if self._alert_emitter is not None:
            self._alert_emitter.emit(key, msg)
```

Keep the **state recording outside** the emitter: even when no Telegram is configured, `ws_status` still needs `last_event` for the UI badge.

## Sync version for self-kill path

Just before `os._exit(1)`, you can't `await` anything reliably. Provide a synchronous variant:

```python
def emit_sync(self, key: str, msg: str, timeout_s: float = 2.0) -> bool:
    """Best-effort sync send before terminating. Drops on timeout."""
    # Same throttle logic as emit(), but call self._send directly with no async.
```

If your alert backend is HTTP-based (Telegram is), use `requests.post(timeout=timeout_s)` — short timeout so a hung notifier doesn't delay the death.

## What NOT to alert on

- Routine subscribe/unsubscribe (too noisy).
- Individual callback exceptions (let logging handle these; alert only if a *systemic* problem like all callbacks failing).
- Watchdog tick events (the watchdog runs hundreds of times an hour; alerting per tick = spam).

Only the four state transitions above. Anything else is debug-level logging.

## Helper

`scripts/ws_resilience.py::RateLimitedAlertEmitter(send, min_gap_s)` — drop-in. Thread-safe, dict-based throttle.

## Cross-references

- `observability.md` — what consumes `last_event` for dashboards
- `self_kill.md` — sync alert before death
- `anti_patterns.md` item #11
