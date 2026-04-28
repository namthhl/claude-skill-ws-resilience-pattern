# Reconnect — Recreate the Client, Don't Just Re-Subscribe

## Why "just re-subscribe" doesn't work

Most SDKs expose a `subscribe()` method that *appears* to work even on a dead connection — the call returns successfully, queues onto an internal buffer, and never produces events because the underlying socket is closed. The naive "reconnect" of calling `subscribe` again is a no-op.

The fix: **recreate the entire client object.** Throw away the dead `Info()` / `WebSocket()` / `WSManager` and instantiate a fresh one. Then replay subscriptions onto the new instance.

## Don't block the event loop

SDK constructors often do blocking I/O (DNS lookup, TLS handshake, initial HTTP poll for metadata). Calling them directly from an async function freezes the event loop for hundreds of ms — long enough for the watchdog to fire again, more callbacks to queue up, and ordering to get confused.

Use `asyncio.to_thread()` (or `loop.run_in_executor`) to push the construction off the event loop:

```python
async def _reconnect_ws(self) -> None:
    new_info = await asyncio.to_thread(
        Info, self._base_url, skip_ws=False
    )
```

The thread does the blocking work; the event loop keeps spinning callbacks (heartbeat updates, watchdog ticks, user logic).

## Wait for ws_ready, with timeout

The freshly constructed client may not be ready to subscribe yet. Most SDKs expose some signal (`ws_ready` flag, `is_connected()`, an event). Wait on it with a bounded timeout:

```python
try:
    await asyncio.wait_for(
        self._wait_ws_ready(new_info),
        timeout=self.WS_RECONNECT_READY_TIMEOUT_S,  # 10s
    )
except asyncio.TimeoutError:
    raise WSReconnectError("ws_ready timeout")
```

Without a timeout, a broken DNS or routing issue makes the reconnect hang forever, and your watchdog will start firing again only to find the lock is held. Always cap the wait.

## Idempotent serialise via `asyncio.Lock`

The watchdog can fire while a reconnect is already in progress (silence detection still works on the *old* `_last_msg_ts` until the new connection delivers events). Without a lock you'd get two concurrent recreations:

```python
def __init__(self):
    self._reconnect_lock = asyncio.Lock()
    self._reconnect_failure_count = 0

async def _reconnect_ws(self) -> None:
    if self._reconnect_lock.locked():
        # Already reconnecting; this trigger is a no-op.
        return
    async with self._reconnect_lock:
        try:
            new_info = await asyncio.to_thread(Info, ...)
            await asyncio.wait_for(self._wait_ws_ready(new_info),
                                   timeout=self.WS_RECONNECT_READY_TIMEOUT_S)
            await self._replay_subscriptions(new_info)
            self._info = new_info
            self._last_msg_ts = time.monotonic()  # reset to avoid immediate retrigger
            self._reconnect_failure_count = 0
            await self._emit_alert("ws_ok", "WS reconnected")
        except Exception as exc:
            self._reconnect_failure_count += 1
            await self._emit_alert(
                "ws_fail",
                f"WS reconnect failed (#{self._reconnect_failure_count}): {exc}",
            )
            raise
```

Two key behaviors:

1. **Early return on lock-held**: don't queue up reconnects. If the first one succeeds, the queued ones are redundant. If it fails, it'll release the lock and the next watchdog tick will trigger a fresh attempt with proper backoff.
2. **Reset `_last_msg_ts` on success**: otherwise the watchdog would immediately fire again because the heartbeat was last bumped before the silence window.

## Reset failure count on success

`_reconnect_failure_count` is the trigger for the self-kill path (`self_kill.md`). Reset it to 0 on success so transient failures don't accumulate forever and eventually trip the kill threshold.

## Don't catch and swallow

Re-raise after recording. The caller (the watchdog) doesn't need to know about it (its except block logs and continues), but other code paths that call `_reconnect_ws` directly (e.g., a manual reconnect command) need the exception to surface.

## Helper

`scripts/ws_resilience.py::ReconnectManager(create_client, replay_subs, on_alert)` — orchestrator with built-in lock, failure counting, and alert wiring. You supply `create_client` (the factory) and `replay_subs` (function called with the new client).

## Cross-references

- `subscription_replay.md` — what `_replay_subscriptions` does
- `self_kill.md` — what happens when failures accumulate
- `alerts.md` — `ws_ok` / `ws_fail` event payloads
- `anti_patterns.md` items #4, #5, #6
