# Subscription Replay

## Why replay is non-trivial

When you recreate the client, every subscription registered on the old instance is gone. The new instance is a blank slate. You must replay every (channel, callback) pair onto it, otherwise after reconnect you'll have a connection but no event delivery.

Three sub-problems:

1. **What to replay**: you need the original (channel_spec, callback) pairs, kept in a list as you subscribe.
2. **Wrap freshly**: the heartbeat wrapper closes over the old client's state if you store the wrapped version. Always store the *original* callback and re-wrap on replay.
3. **Partial failure**: some channels may succeed, some may fail. Don't silently lose the failures.

## Storing subscriptions

```python
def __init__(self):
    self._subscriptions: list[tuple[dict, Callable]] = []

def subscribe(self, channel_spec: dict, callback: Callable) -> None:
    wrapped = self._wrap_ws_callback(callback)
    self._info.subscribe(channel_spec, wrapped)
    # Store the ORIGINAL callback. On replay we'll re-wrap so the new
    # closure references the new client state.
    self._subscriptions.append((channel_spec, callback))
```

If your SDK returns a subscription handle (id) you'll want to keep that too, for unsubscribe / dedup logic. Adapt the tuple shape accordingly.

## Replaying

```python
async def _replay_subscriptions(self, new_info) -> None:
    failures = []
    for spec, original_cb in self._subscriptions:
        wrapped = self._wrap_ws_callback(original_cb)
        try:
            new_info.subscribe(spec, wrapped)
        except Exception as exc:
            failures.append((spec, exc))
            logging.getLogger(__name__).warning(
                "subscription replay failed: spec=%s err=%s", spec, exc
            )
    if failures:
        await self._emit_alert(
            "ws_partial",
            f"WS reconnected but {len(failures)}/{len(self._subscriptions)} "
            f"subscriptions failed to replay",
        )
        # Don't raise — partial recovery is better than nothing. Operator
        # gets the partial alert; watchdog will retry the whole reconnect
        # if events still don't arrive.
```

## Why partial-replay is its own alert state

Three terminal states after reconnect:
- `ws_ok` — all subscriptions replayed.
- `ws_partial` — some subscriptions failed; data flow is degraded.
- `ws_fail` — reconnect itself failed (no new client).

Treating partial as a separate state matters because the operator response is different:
- `ws_ok` → no action.
- `ws_partial` → check which channels failed; may need manual intervention.
- `ws_fail` → check network / supervisor; reconnect loop is running.

## Race against the new connection

If the SDK delivers events the moment you subscribe (e.g., snapshot replay), those events will arrive *during* `_replay_subscriptions`. Make sure your callback doesn't depend on `self._info` pointing to the new instance — that swap happens after replay. Either:

- Pass the new instance into the closure: `lambda payload: cb(payload, client=new_info)`
- Or rely on the callback being independent of which client delivered it.

In practice most callbacks just process `payload` and don't care which client sent it, so this is rarely a problem. Worth knowing for debugging weird ordering issues.

## Replay order

Subscribe in the same order you originally subscribed. Some SDKs are sensitive to order (they batch the first few subscribes into a single frame), and having identical order across reconnects makes log diffing easier.

## Helper

`scripts/ws_resilience.py::replay_subscriptions(new_client, subs, wrap_cb)` — generic replay helper with structured failure return.

## Cross-references

- `heartbeat.md` — why we wrap freshly each time
- `reconnect.md` — orchestration around replay
- `alerts.md` — `ws_partial` event semantics
- `anti_patterns.md` items #7, #8
