# Watchdog Timer

## Role

The watchdog is the consumer of the heartbeat. It runs as a long-lived async task in the same event loop as the WS reader, periodically comparing `time.monotonic() - last_msg_ts` against a silence threshold. When the threshold trips, it triggers reconnect.

```python
async def _ws_watchdog(self) -> None:
    while not self._shutdown.is_set():
        try:
            await asyncio.sleep(self.WATCHDOG_TICK_S)
            silence = time.monotonic() - self._last_msg_ts
            if silence > self.WS_SILENCE_THRESHOLD_S:
                logging.getLogger(__name__).warning(
                    "WS silent for %.1fs — triggering reconnect", silence
                )
                await self._emit_alert("ws_silent",
                                       f"WS silent {silence:.0f}s, reconnecting")
                await self._reconnect_ws()
        except asyncio.CancelledError:
            raise
        except Exception:
            logging.getLogger(__name__).exception("watchdog tick raised")
```

## Tuning the constants

Two numbers, both deliberate:

### `WATCHDOG_TICK_S` (default: 30)

How often the watchdog wakes up to check. Keep it small enough that detection latency is acceptable, large enough that the watchdog itself doesn't burn CPU. 30s strikes a balance: at most 30s extra latency before we notice silence, and ~120 wakeups per hour is negligible.

### `WS_SILENCE_THRESHOLD_S` (default: 90)

How long without any message before we declare silence. **Must be larger than the natural quiet period of your busiest channel during slow markets.** For HL `allMids`: ~50 ticks/s on liquid pairs in active hours, but during quiet weekends or single-symbol subscriptions, real silence of 30-60s can occur on slow tickers. 90s gives margin without being so long that you stay blind through real failures.

Tune by measurement: log heartbeat ages over a quiet period and pick a threshold above the 99th percentile.

### Relationship

`WS_SILENCE_THRESHOLD_S > WATCHDOG_TICK_S` always. If they're equal you might miss a tick due to scheduler jitter and detect later than expected. The skill's defaults (30 / 90) give 3× margin.

## Common mistakes

- **Tick equal to threshold.** Already covered.
- **Threshold too aggressive** (e.g., 30s for a market that's quiet at 4am UTC): false positives → reconnect storms → potential rate-limit burn.
- **Threshold too lax** (e.g., 600s): real silence costs you 10 minutes of blindness per occurrence. On a fill-driven bot that's expensive.
- **Sleep before check** vs **check before sleep**: the order shown above (sleep, then check) means the first iteration is delayed by `TICK_S` after process start. That's intentional — gives the WS time to deliver its first event before we declare silence. Reversing would log a false positive at startup.

## Lifecycle

Start the watchdog **after** the first WS subscribe completes. Cancel it on graceful shutdown:

```python
async def start(self):
    await self._connect_ws()
    self._subscribe_initial()
    self._watchdog_task = asyncio.create_task(self._ws_watchdog())

async def stop(self):
    self._shutdown.set()
    if self._watchdog_task:
        self._watchdog_task.cancel()
        try:
            await self._watchdog_task
        except asyncio.CancelledError:
            pass
```

## Helper

`scripts/ws_resilience.py::WSWatchdog(get_last_ts, on_silence, threshold_s, tick_s)` — async task class. Pass it a getter for the heartbeat timestamp and a coroutine to call when silence trips.

## Cross-references

- `heartbeat.md` — what bumps the timestamp the watchdog reads
- `reconnect.md` — what `_reconnect_ws` does
- `anti_patterns.md` items #2, #3
