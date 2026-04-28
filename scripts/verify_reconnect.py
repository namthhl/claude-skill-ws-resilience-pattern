"""
verify_reconnect.py — exercise ReconnectManager + WSWatchdog under simulated
silence.

Self-contained — uses a fake exchange client class to simulate connect /
ready / replay / dead-socket. No real network. Validates:

  1. Watchdog detects silence and triggers reconnect.
  2. ReconnectManager creates a fresh client, waits for ready, replays.
  3. Concurrent triggers are serialized (second is a no-op while first runs).
  4. Failure increments counter; success resets to 0.
  5. Partial replay surfaces ws_partial.

Usage:
    python verify_reconnect.py [-v]
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
import time

sys.path.insert(0, os.path.dirname(__file__))
from ws_resilience import (  # noqa: E402
    ReconnectManager,
    WSWatchdog,
    replay_subscriptions,
    wrap_ws_callback,
)

log = logging.getLogger("verify_reconnect")


class FakeClient:
    """Stand-in for an exchange client with a 'ready' event and subscribe().

    Constructor runs in a worker thread (via asyncio.to_thread), so it must
    not touch the event loop. wait_ready() runs back on the loop and is
    where we simulate the ready signal latency.
    """

    def __init__(self, fail_subs: int = 0, ready_delay_s: float = 0.02):
        # No event-loop access here — the constructor lives in a worker thread.
        self._fail_subs = fail_subs
        self._sub_count = 0
        self._ready_delay_s = ready_delay_s

    async def wait_ready(self) -> None:
        await asyncio.sleep(self._ready_delay_s)

    def subscribe(self, spec, callback) -> None:
        self._sub_count += 1
        if self._sub_count <= self._fail_subs:
            raise RuntimeError(f"simulated subscribe failure for {spec}")


async def scenario_basic() -> None:
    """Reconnect succeeds; failure_count resets; ws_ok alert fires."""
    alerts: list = []

    async def emit_alert(key, msg):
        alerts.append((key, msg))

    state = {"current": None}

    def create():
        return FakeClient()

    async def replay(new_c):
        return replay_subscriptions(
            new_c,
            [({"type": "trades"}, lambda p: None),
             ({"type": "fills"}, lambda p: None)],
            subscribe_fn=lambda c, s, cb: c.subscribe(s, cb),
        )

    rm = ReconnectManager(
        create_client=create,
        wait_ready=lambda c: c.wait_ready(),
        replay=replay,
        on_swap=lambda c: state.__setitem__("current", c),
        emit_alert=emit_alert,
        ready_timeout_s=2.0,
    )

    await rm.reconnect()
    assert rm.failure_count == 0, rm.failure_count
    assert state["current"] is not None
    assert ("ws_ok", "WS reconnected") in alerts
    log.info("scenario_basic OK — alerts=%s", alerts)


async def scenario_partial() -> None:
    """Reconnect succeeds but 1/2 subs fail → ws_partial alert."""
    alerts: list = []

    async def emit_alert(key, msg):
        alerts.append((key, msg))

    def create():
        return FakeClient(fail_subs=1)

    async def replay(new_c):
        return replay_subscriptions(
            new_c,
            [({"type": "a"}, lambda p: None),
             ({"type": "b"}, lambda p: None)],
            subscribe_fn=lambda c, s, cb: c.subscribe(s, cb),
        )

    rm = ReconnectManager(
        create_client=create,
        wait_ready=lambda c: c.wait_ready(),
        replay=replay,
        on_swap=lambda c: None,
        emit_alert=emit_alert,
        ready_timeout_s=2.0,
    )
    await rm.reconnect()
    keys = [k for k, _ in alerts]
    assert "ws_partial" in keys, alerts
    assert rm.failure_count == 0  # partial is still success
    log.info("scenario_partial OK — alerts=%s", alerts)


async def scenario_failure_then_success() -> None:
    """First reconnect raises (fail #1), second succeeds (reset to 0)."""
    alerts: list = []

    async def emit_alert(key, msg):
        alerts.append((key, msg))

    fail_first = {"flag": True}

    def create():
        if fail_first["flag"]:
            fail_first["flag"] = False
            raise RuntimeError("DNS broken (simulated)")
        return FakeClient()

    async def replay(new_c):
        return []

    rm = ReconnectManager(
        create_client=create,
        wait_ready=lambda c: c.wait_ready(),
        replay=replay,
        on_swap=lambda c: None,
        emit_alert=emit_alert,
        ready_timeout_s=2.0,
    )
    raised = False
    try:
        await rm.reconnect()
    except Exception:
        raised = True
    assert raised
    assert rm.failure_count == 1
    keys = [k for k, _ in alerts]
    assert "ws_fail" in keys, alerts

    await rm.reconnect()
    assert rm.failure_count == 0
    keys = [k for k, _ in alerts]
    assert keys.count("ws_ok") == 1
    log.info("scenario_failure_then_success OK — alerts=%s", alerts)


async def scenario_concurrent_triggers() -> None:
    """Two concurrent reconnect() calls: second is a no-op (lock held)."""
    create_calls = {"n": 0}

    def create():
        create_calls["n"] += 1
        return FakeClient()

    async def replay(new_c):
        return []

    async def emit_alert(key, msg):
        pass

    rm = ReconnectManager(
        create_client=create,
        wait_ready=lambda c: c.wait_ready(),
        replay=replay,
        on_swap=lambda c: None,
        emit_alert=emit_alert,
        ready_timeout_s=2.0,
    )
    await asyncio.gather(rm.reconnect(), rm.reconnect())
    # Only one create() should have happened — the second call returned early.
    assert create_calls["n"] == 1, create_calls
    log.info("scenario_concurrent_triggers OK — only 1 create() despite 2 triggers")


async def scenario_watchdog_triggers() -> None:
    """Watchdog observes silence and invokes on_silence callback."""
    last_ts = {"v": time.monotonic() - 200}  # 200s ago = silent
    triggered = {"n": 0}

    async def on_silence(silence: float):
        triggered["n"] += 1
        # Simulate reconnect: bump the heartbeat to break the silence.
        last_ts["v"] = time.monotonic()

    wd = WSWatchdog(
        get_last_ts=lambda: last_ts["v"],
        on_silence=on_silence,
        threshold_s=90,
        tick_s=0.1,  # fast for test
    )
    wd.start()
    await asyncio.sleep(0.3)  # allow at least one tick + handler
    await wd.stop()
    assert triggered["n"] >= 1, triggered
    log.info("scenario_watchdog_triggers OK — fired %d times", triggered["n"])


async def main_async(verbose: bool) -> int:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    await scenario_basic()
    await scenario_partial()
    await scenario_failure_then_success()
    await scenario_concurrent_triggers()
    await scenario_watchdog_triggers()
    log.info("All scenarios pass.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    return asyncio.run(main_async(args.verbose))


if __name__ == "__main__":
    sys.exit(main())
