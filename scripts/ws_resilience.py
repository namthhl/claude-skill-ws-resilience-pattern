"""
WS Resilience Pattern — drop-in helpers for long-lived WebSocket clients.

Exchange-agnostic. Copy individual classes into your project. No external
deps beyond stdlib. Helpers compose a 3-layer reliability mechanism:

  Layer 1: heartbeat (wrap_ws_callback)
  Layer 2: watchdog + reconnect (WSWatchdog, ReconnectManager,
                                 replay_subscriptions)
  Layer 3: self-kill (SelfKillGuard)

Plus cross-cutting concerns:
  - Alerts: RateLimitedAlertEmitter
  - Observability: WSStatusTracker

References:
  ../references/heartbeat.md
  ../references/watchdog.md
  ../references/reconnect.md
  ../references/subscription_replay.md
  ../references/self_kill.md
  ../references/alerts.md
  ../references/observability.md
"""
from __future__ import annotations

import asyncio
import logging
import os
import threading
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

log = logging.getLogger(__name__)


# ============================================================================
# Layer 1: heartbeat (see references/heartbeat.md)
# ============================================================================

def wrap_ws_callback(
    callback: Callable[..., Any],
    on_message: Callable[[], None],
) -> Callable[..., Any]:
    """
    Wrap a WS callback so every invocation bumps a heartbeat hook BEFORE
    the user logic runs.

    Bumping before the callback ensures user-callback bugs (raises, hangs)
    don't masquerade as "WS silent". Use time.monotonic() in your hook —
    not time.time() — so an NTP adjustment can never make the silence
    detector see negative deltas.

    Args:
        callback: the original handler to invoke.
        on_message: zero-arg callable that records "a message arrived"
                    (typically: lambda: tracker.bump_last_ts()).

    Returns:
        a new callable with the same signature as `callback`.
    """
    def wrapped(*args: Any, **kwargs: Any) -> Any:
        try:
            on_message()
        except Exception:
            # Heartbeat must never crash the WS pipeline; just log.
            log.exception("on_message hook raised")
        try:
            return callback(*args, **kwargs)
        except Exception:
            log.exception("WS callback raised")
            raise

    return wrapped


# ============================================================================
# Layer 2: watchdog (see references/watchdog.md)
# ============================================================================

class WSWatchdog:
    """
    Async watchdog task. Periodically reads a heartbeat timestamp and
    triggers a reconnect if it has been silent longer than `threshold_s`.

    Usage:
        wd = WSWatchdog(
            get_last_ts=lambda: client._last_msg_ts,
            on_silence=client._reconnect_ws,   # async callable
            threshold_s=90,
            tick_s=30,
        )
        wd.start()
        # ...
        await wd.stop()
    """

    def __init__(
        self,
        get_last_ts: Callable[[], float],
        on_silence: Callable[[float], Awaitable[None]],
        threshold_s: float = 90.0,
        tick_s: float = 30.0,
    ) -> None:
        if tick_s >= threshold_s:
            raise ValueError(
                f"tick_s ({tick_s}) must be < threshold_s ({threshold_s}); "
                "scheduler jitter would make detection unreliable"
            )
        self._get_last_ts = get_last_ts
        self._on_silence = on_silence
        self._threshold_s = threshold_s
        self._tick_s = tick_s
        self._task: Optional[asyncio.Task] = None
        self._shutdown = asyncio.Event()

    def start(self) -> None:
        if self._task is not None and not self._task.done():
            return  # idempotent
        self._shutdown.clear()
        self._task = asyncio.create_task(self._run(), name="ws_watchdog")

    async def stop(self) -> None:
        self._shutdown.set()
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _run(self) -> None:
        while not self._shutdown.is_set():
            try:
                await asyncio.sleep(self._tick_s)
                silence = time.monotonic() - self._get_last_ts()
                if silence > self._threshold_s:
                    log.warning(
                        "WS silent for %.1fs (threshold %.0fs); triggering reconnect",
                        silence,
                        self._threshold_s,
                    )
                    try:
                        await self._on_silence(silence)
                    except Exception:
                        # The reconnect path emits its own alerts; we just keep
                        # the watchdog alive so future ticks can retry.
                        log.exception("on_silence handler raised")
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("watchdog tick raised")


# ============================================================================
# Subscription replay (see references/subscription_replay.md)
# ============================================================================

def replay_subscriptions(
    new_client: Any,
    subscriptions: List[Tuple[Any, Callable[..., Any]]],
    subscribe_fn: Callable[[Any, Any, Callable[..., Any]], None],
    wrap_cb: Optional[Callable[[Callable[..., Any]], Callable[..., Any]]] = None,
) -> List[Tuple[Any, Exception]]:
    """
    Replay a list of (channel_spec, original_callback) pairs onto a freshly
    constructed client. Returns the list of failures (empty list = full success).

    Args:
        new_client: the freshly created client object (post-reconnect).
        subscriptions: list of (channel_spec, original_callback) pairs as
                       collected during initial subscribes.
        subscribe_fn: function (client, spec, wrapped_cb) -> None that performs
                      the actual subscribe on the SDK. Adapter — different SDKs
                      have different signatures.
        wrap_cb: optional wrapper to apply to each callback before subscribing
                 (typically `lambda cb: wrap_ws_callback(cb, on_message=...)`).

    Returns:
        list of (channel_spec, exception) for any subscriptions that failed.
        Caller decides whether to alert / retry based on the list.
    """
    failures: List[Tuple[Any, Exception]] = []
    for spec, original_cb in subscriptions:
        cb = wrap_cb(original_cb) if wrap_cb is not None else original_cb
        try:
            subscribe_fn(new_client, spec, cb)
        except Exception as exc:
            failures.append((spec, exc))
            log.warning("subscription replay failed: spec=%r err=%s", spec, exc)
    return failures


# ============================================================================
# Reconnect orchestrator (see references/reconnect.md)
# ============================================================================

class WSReconnectError(Exception):
    """Raised when reconnect cannot complete (timeout, factory raise, etc.)."""


class ReconnectManager:
    """
    Orchestrate WS client reconnect: serialize via lock, recreate client off
    the event loop, wait for ready with timeout, replay subscriptions, alert
    on each terminal state. Increments failure count on raise; resets on
    success.

    Usage:
        rm = ReconnectManager(
            create_client=lambda: Info(BASE_URL, skip_ws=False),  # blocking ok
            wait_ready=lambda c: c._wait_ready_event,             # awaitable
            replay=lambda new_c: my_replay(new_c),                # awaitable
            on_swap=lambda new_c: setattr(self, '_info', new_c),  # sync ok
            ready_timeout_s=10.0,
            emit_alert=async_alert_fn,
        )
        await rm.reconnect()
    """

    def __init__(
        self,
        create_client: Callable[[], Any],
        wait_ready: Callable[[Any], Awaitable[None]],
        replay: Callable[[Any], Awaitable[List[Tuple[Any, Exception]]]],
        on_swap: Callable[[Any], None],
        emit_alert: Callable[[str, str], Awaitable[None]],
        ready_timeout_s: float = 10.0,
    ) -> None:
        self._create_client = create_client
        self._wait_ready = wait_ready
        self._replay = replay
        self._on_swap = on_swap
        self._emit_alert = emit_alert
        self._ready_timeout_s = ready_timeout_s
        self._lock = asyncio.Lock()
        self._failure_count = 0

    @property
    def failure_count(self) -> int:
        return self._failure_count

    async def reconnect(self) -> None:
        """
        Run a reconnect cycle. Idempotent under concurrent triggers — the
        second concurrent call returns immediately as a no-op.
        """
        if self._lock.locked():
            log.debug("reconnect already in progress; skipping duplicate trigger")
            return
        async with self._lock:
            try:
                # Build off the event loop so blocking SDK init doesn't stall
                # callbacks / watchdog / heartbeat updates.
                new_client = await asyncio.to_thread(self._create_client)
                # Bounded wait for the client's "ready" signal.
                await asyncio.wait_for(
                    self._wait_ready(new_client),
                    timeout=self._ready_timeout_s,
                )
                # Re-register subscriptions; partial failures alert separately.
                failures = await self._replay(new_client)
                # Atomic swap (sync; the caller's setter does whatever it needs).
                self._on_swap(new_client)
                # Reset state.
                self._failure_count = 0
                if failures:
                    await self._emit_alert(
                        "ws_partial",
                        f"WS reconnected, but {len(failures)} subscription(s) "
                        f"failed to replay",
                    )
                else:
                    await self._emit_alert("ws_ok", "WS reconnected")
            except asyncio.TimeoutError as exc:
                self._failure_count += 1
                await self._emit_alert(
                    "ws_fail",
                    f"WS reconnect timed out after {self._ready_timeout_s}s "
                    f"(failure #{self._failure_count})",
                )
                raise WSReconnectError("ws_ready timeout") from exc
            except Exception as exc:
                self._failure_count += 1
                await self._emit_alert(
                    "ws_fail",
                    f"WS reconnect failed (#{self._failure_count}): {exc}",
                )
                raise


# ============================================================================
# Layer 3: self-kill (see references/self_kill.md)
# ============================================================================

class SelfKillGuard:
    """
    Trip wire: when a failure counter reaches a threshold, optionally fire a
    synchronous alert and call os._exit(1). Lets a supervisor (run.sh,
    systemd, k8s) restart the process from scratch.

    Default disabled — opt in via env var or constructor arg.
    """

    def __init__(
        self,
        max_failures: int = 3,
        enabled: bool = False,
        emit_sync: Optional[Callable[[str, str], None]] = None,
    ) -> None:
        if max_failures < 1:
            raise ValueError("max_failures must be >= 1")
        self._max_failures = max_failures
        self._enabled = enabled
        self._emit_sync = emit_sync

    def trip(self, failure_count: int) -> None:
        """
        Called inside the reconnect failure path with the current count.
        If enabled and count >= threshold, alerts (best-effort) and
        os._exit(1).
        """
        if not self._enabled:
            return
        if failure_count < self._max_failures:
            return
        log.critical(
            "WS reconnect failed %d times (threshold %d); self-killing for "
            "supervisor restart",
            failure_count,
            self._max_failures,
        )
        if self._emit_sync is not None:
            try:
                self._emit_sync(
                    "ws_fail",
                    f"Self-killing after {failure_count} reconnect failures",
                )
            except Exception:
                log.exception("sync alert before self-kill failed")
        # os._exit (not sys.exit) — bypass asyncio cleanup; we want immediate
        # termination so the supervisor takes over.
        os._exit(1)


# ============================================================================
# Alerts (see references/alerts.md)
# ============================================================================

class RateLimitedAlertEmitter:
    """
    Emit alerts via a callback, throttled per `event_key`.

    Use to wire WS state events (ws_silent, ws_ok, ws_partial, ws_fail) to
    Telegram / Slack / PagerDuty without flooding during a flapping session.
    Default 60s gap per key; different keys are independent.
    """

    def __init__(
        self,
        send: Callable[[str], None],
        min_gap_s: float = 60.0,
    ) -> None:
        self._send = send
        self._min_gap_s = min_gap_s
        self._last_sent: Dict[str, float] = {}
        self._lock = threading.Lock()

    def emit(self, event_key: str, message: str) -> bool:
        """Returns True if sent, False if throttled."""
        now = time.monotonic()
        with self._lock:
            last = self._last_sent.get(event_key, 0.0)
            if now - last < self._min_gap_s:
                return False
            self._last_sent[event_key] = now
        try:
            self._send(message)
        except Exception:
            log.exception("alert send failed: key=%s", event_key)
        return True


# ============================================================================
# Observability (see references/observability.md)
# ============================================================================

class WSStatusTracker:
    """
    Compose the ws_status dashboard payload from primitives the resilience
    layer already maintains. Cheap; safe to call on every dashboard poll.

    Usage:
        tracker = WSStatusTracker(
            get_last_msg_ts=lambda: client._last_msg_ts,
            get_failure_count=lambda: rm.failure_count,
            get_sub_count=lambda: len(client._subscriptions),
            silence_threshold_s=90,
            ws_started_check=lambda: client._ws_started,
        )
        # In the dashboard handler:
        return tracker.snapshot()
    """

    def __init__(
        self,
        get_last_msg_ts: Callable[[], float],
        get_failure_count: Callable[[], int],
        get_sub_count: Callable[[], int],
        silence_threshold_s: float = 90.0,
        ws_started_check: Optional[Callable[[], bool]] = None,
    ) -> None:
        self._get_last_msg_ts = get_last_msg_ts
        self._get_failure_count = get_failure_count
        self._get_sub_count = get_sub_count
        self._silence_threshold_s = silence_threshold_s
        self._ws_started_check = ws_started_check or (lambda: True)
        self._last_event: Optional[Dict[str, Any]] = None

    def record_event(self, key: str, msg: str) -> None:
        """Call from your alert path so ws_status surfaces last_event."""
        self._last_event = {
            "key": key,
            "msg": msg,
            "ts_wall": time.time(),
            "ts_monotonic": time.monotonic(),
        }

    def snapshot(self) -> Dict[str, Any]:
        if not self._ws_started_check():
            return {
                "state": "idle",
                "last_msg_age_s": 0.0,
                "reconnect_failures": 0,
                "sub_count": 0,
                "last_event": None,
            }

        now = time.monotonic()
        last_ts = self._get_last_msg_ts()
        failures = self._get_failure_count()
        last_event = self._last_event
        last_key = (last_event or {}).get("key")

        # State derivation: priority fail > partial > silent > ok > idle.
        if last_key == "ws_fail" and failures > 0:
            state = "fail"
        elif last_key == "ws_partial":
            state = "partial"
        elif (now - last_ts) > self._silence_threshold_s:
            state = "silent"
        else:
            state = "ok"

        return {
            "state": state,
            "last_msg_age_s": round(now - last_ts, 1),
            "reconnect_failures": failures,
            "sub_count": self._get_sub_count(),
            "last_event": last_event,
        }
