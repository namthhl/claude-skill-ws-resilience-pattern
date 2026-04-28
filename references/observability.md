# Observability — `ws_status` for Dashboards

## Why a property, not a method

Dashboards (Web UI, Prometheus exporter, Telegram `/status` command) read this on every poll. Making it a `@property` returning a fresh dict — derived purely from primitives the resilience layer already maintains — keeps the API zero-cost and naturally always-current. No background task to push updates, no extra state to keep coherent.

## Contract

```python
@property
def ws_status(self) -> dict:
    """
    Snapshot of WS health. Cheap; safe to call on every poll.

    Returns:
        {
          "state": "ok" | "silent" | "partial" | "fail" | "idle",
          "last_msg_age_s": float,           # monotonic-derived
          "reconnect_failures": int,         # current consecutive count
          "sub_count": int,                  # number of active subscriptions
          "last_event": {                    # most recent alert event, or None
            "key": "ws_ok" | ...,
            "msg": "...",
            "ts_wall": float,                # epoch seconds, for display
            "ts_monotonic": float,           # for age calc
          } | None,
        }
    """
```

## Deriving `state`

Five values, in priority order (first match wins):

```python
def _derive_state(self) -> str:
    if not self._ws_started:
        return "idle"
    last = self._last_event or {}
    if last.get("key") == "ws_fail" and self._reconnect_failure_count > 0:
        return "fail"
    if last.get("key") == "ws_partial":
        return "partial"
    silence = time.monotonic() - self._last_msg_ts
    if silence > self.WS_SILENCE_THRESHOLD_S:
        return "silent"
    return "ok"
```

The priority matters:
- `fail` beats `partial` beats `silent` beats `ok`. We always show the worst-known state, not the most-recent.
- `idle` only before any subscribe — once we've started, even silence is "silent" not "idle".
- `silent` is computed live from the heartbeat, so it can flip back to `ok` the moment a message arrives, without needing an explicit `ws_ok` event.

## Reconciling `last_event` with derived state

`last_event` is what was *last alerted*. `state` is what's *true now*. They can disagree:

- After a successful reconnect: `last_event = ws_ok`, `state = ok` — agree.
- During recovery: `last_event = ws_silent` (alerted), but heartbeat is now bumping → `state = ok`. The dashboard shows OK with a tooltip "last event: WS silent 30s ago" so the operator has context.

Don't try to "clear" `last_event`. It's history; let it stay. The derived `state` is the source of truth for color-coding the badge.

## Frontend mapping

| state | Badge style | Label | Tooltip |
|---|---|---|---|
| `ok` | green | "WS OK" | "last msg <X>s ago, N subs" |
| `silent` | yellow | "WS SILENT 120s" | + last_event |
| `partial` | yellow | "WS PARTIAL" | + last_event |
| `fail` | red | "WS FAIL #N" | + last_event |
| `idle` | gray | "WS —" | "not connected yet" |

The label includes a number for `silent`/`fail` because operators want to see "how bad" without expanding the tooltip.

## Wiring into a dashboard SSE feed

```python
def _build_ws_payload(client) -> dict:
    if client is None:
        return {"state": "idle"}
    return client.ws_status

# In your SSE generator
def event_stream():
    while True:
        yield f"data: {json.dumps({'ws': _build_ws_payload(runner._client)})}\n\n"
        time.sleep(2)
```

Two-second poll matches typical dashboard refresh; faster is rarely useful and burns CPU.

## What this enables

- A dashboard badge that flips color the moment WS goes silent.
- A `/status` Telegram command operators can poll without ssh'ing.
- A Prometheus gauge `ws_reconnect_failures` for alert rules.
- Postmortem analysis: the `last_event` history (if you log every emit) tells you exactly when each state transition happened.

## Helper

`scripts/ws_resilience.py::WSStatusTracker` — composes the dashboard payload from primitives you maintain. Pass it your last_msg_ts, last_event, sub count, and failure count.

## Cross-references

- `alerts.md` — what populates `last_event`
- `heartbeat.md` — `last_msg_age_s` derivation
- `anti_patterns.md` item #12
