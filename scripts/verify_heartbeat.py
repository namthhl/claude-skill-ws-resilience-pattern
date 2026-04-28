"""
verify_heartbeat.py — assert wrap_ws_callback bumps the heartbeat hook.

This is a self-contained unit-style verify (no exchange needed). It exercises
the wrapper under three scenarios:
  1. Normal callback: heartbeat bumped, return value preserved.
  2. Callback raises: heartbeat STILL bumped (must run before user code).
  3. on_message hook raises: callback still runs, error logged not propagated.

Usage:
    python verify_heartbeat.py
"""
from __future__ import annotations

import logging
import os
import sys
import time

sys.path.insert(0, os.path.dirname(__file__))
from ws_resilience import wrap_ws_callback  # noqa: E402

log = logging.getLogger("verify_heartbeat")


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    # Scenario 1: normal callback
    state = {"last_ts": 0.0, "user_called": 0}

    def bump():
        state["last_ts"] = time.monotonic()

    def cb(payload):
        state["user_called"] += 1
        return ("ok", payload)

    wrapped = wrap_ws_callback(cb, on_message=bump)
    pre = state["last_ts"]
    result = wrapped({"x": 1})
    assert result == ("ok", {"x": 1}), result
    assert state["user_called"] == 1
    assert state["last_ts"] > pre
    log.info("scenario 1 OK — normal callback bumps heartbeat")

    # Scenario 2: callback raises — heartbeat bumped BEFORE the raise
    state = {"last_ts": 0.0, "user_called": 0}

    def bad_cb(payload):
        state["user_called"] += 1
        raise RuntimeError("user code bug")

    wrapped = wrap_ws_callback(bad_cb, on_message=bump)
    pre = state["last_ts"]
    raised = False
    try:
        wrapped({"x": 2})
    except RuntimeError:
        raised = True
    assert raised, "user-code raise should propagate"
    assert state["user_called"] == 1
    assert state["last_ts"] > pre, "heartbeat MUST be bumped even when callback raises"
    log.info("scenario 2 OK — callback raise still bumps heartbeat")

    # Scenario 3: on_message raises — callback still runs, no propagation
    state = {"user_called": 0}

    def bad_bump():
        raise RuntimeError("hook bug")

    def cb_ok(payload):
        state["user_called"] += 1
        return "fine"

    wrapped = wrap_ws_callback(cb_ok, on_message=bad_bump)
    result = wrapped({"x": 3})
    assert result == "fine"
    assert state["user_called"] == 1
    log.info("scenario 3 OK — on_message hook bug doesn't disable callback")

    log.info("All scenarios pass.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
