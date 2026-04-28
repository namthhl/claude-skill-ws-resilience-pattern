# Heartbeat — Detecting Silent WS Death

## Why this matters

The most insidious WS failure mode is not "connection refused" or "TLS error" — it's a connection that **stays open at the socket level but stops delivering events**. Causes include:

- Server-side idle timeout that closes the stream without sending a close frame.
- Load balancer killing the TCP session after N minutes of no data.
- The client's event loop blocking long enough that the SDK's reader coroutine starves.
- Network path silently dropping packets (NAT timeout, hotel WiFi, mobile carrier).

The classic anti-pattern is to check `ws_manager.ws is not None`. **That returns True on a dead socket** — most SDKs don't null the reference on close, and TCP keepalive (when enabled) takes minutes to react. By the time `is not None` flips, you've been blind for an unknown duration.

The fix is application-level: maintain a "last message received" timestamp that **actual delivered events** bump. If nothing bumps it, the connection is dead, regardless of what the socket layer says.

## The wrapper pattern

Every WS callback gets wrapped to record activity *before* invoking the user's logic:

```python
import time

class HyperliquidClient:
    def __init__(self):
        self._last_msg_ts = time.monotonic()
        self._subscriptions = []

    def _wrap_ws_callback(self, callback):
        """Bump heartbeat, then call user callback. Survives callback raises."""
        def wrapped(payload):
            self._last_msg_ts = time.monotonic()
            try:
                return callback(payload)
            except Exception:
                # Re-raise after recording — heartbeat is observability,
                # don't let user-code raises also disable it.
                logging.getLogger(__name__).exception("WS callback raised")
                raise
        return wrapped

    def subscribe(self, channel_spec, callback):
        wrapped = self._wrap_ws_callback(callback)
        self._info.subscribe(channel_spec, wrapped)
        # Track for replay on reconnect — store the ORIGINAL callback,
        # we'll wrap again on reconnect.
        self._subscriptions.append((channel_spec, callback))
```

Two non-obvious points:

1. **Use `time.monotonic()`, not `time.time()`**. Wall-clock can jump backward (NTP adjust, manual clock change, VM resume). Monotonic only goes forward — your "silence" detector should never see negative deltas.
2. **Bump *before* the callback runs.** If the user's callback hangs or raises, the heartbeat must already record that *something* arrived. Otherwise a bug in the callback masquerades as a silent connection.

## Why not use ping/pong?

Many WS SDKs offer ping/pong frames at the protocol level. They're useful but **not sufficient**:

- Ping/pong proves the *socket* is alive. It does NOT prove the *event stream* is flowing. The server can keep ponging while its event-publishing pipeline is broken.
- Some SDKs send ping in a thread you don't see; if their reader thread is starved (event loop blocked), they don't notify you of failures.
- Ping/pong frequency is usually 30–60s, but your silence threshold for actual events should be tuned independently.

Use ping/pong as a **secondary signal** if the SDK exposes it, but treat application-level heartbeat as primary.

## Reading the heartbeat

The watchdog (see `watchdog.md`) reads `_last_msg_ts` periodically:

```python
silence_s = time.monotonic() - self._last_msg_ts
if silence_s > THRESHOLD:
    await self._reconnect()
```

Use a **monotonic comparison only**. Never compare wall clocks.

## Helper

`scripts/ws_resilience.py::wrap_ws_callback(callback, on_message)` — generic wrapper that takes any callback + an `on_message` hook (typically a function that bumps a tracker's last_ts).

## Cross-references

- `watchdog.md` — what consumes `_last_msg_ts`
- `subscription_replay.md` — why we store the *unwrapped* callback
- `anti_patterns.md` items #1, #2
