"""
verify_self_kill.py — verify SelfKillGuard threshold + opt-in behavior.

Self-contained. Validates:
  1. Disabled (default): trip() at any count is a no-op.
  2. Enabled, count < threshold: no kill.
  3. Enabled, count >= threshold: would call os._exit(1) — we patch os._exit
     to a sentinel raise so the test can assert without actually exiting.
  4. Sync alert is invoked with key='ws_fail' before exit.

Usage:
    python verify_self_kill.py
"""
from __future__ import annotations

import logging
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
import ws_resilience  # noqa: E402
from ws_resilience import SelfKillGuard  # noqa: E402

log = logging.getLogger("verify_self_kill")


class _SentinelExit(SystemExit):
    """Raised in place of os._exit so the test can observe the call."""


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    # Patch os._exit on the ws_resilience module for the duration of the test.
    real_os_exit = ws_resilience.os._exit

    def fake_exit(code):
        raise _SentinelExit(code)

    ws_resilience.os._exit = fake_exit

    try:
        # 1. Disabled — trip is a no-op
        guard = SelfKillGuard(max_failures=3, enabled=False)
        guard.trip(99)  # huge count, doesn't matter
        log.info("scenario 1 OK — disabled guard ignores trip")

        # 2. Enabled, below threshold
        alerts: list = []

        def emit_sync(k, m):
            alerts.append((k, m))

        guard = SelfKillGuard(max_failures=3, enabled=True, emit_sync=emit_sync)
        guard.trip(2)  # 2 < 3
        assert alerts == []
        log.info("scenario 2 OK — count below threshold, no kill")

        # 3. Enabled, at threshold — should call os._exit (our sentinel)
        guard = SelfKillGuard(max_failures=3, enabled=True, emit_sync=emit_sync)
        raised = False
        try:
            guard.trip(3)
        except _SentinelExit as e:
            raised = True
            assert e.code == 1, e.code
        assert raised, "trip at threshold did not call os._exit"
        assert alerts and alerts[-1][0] == "ws_fail", alerts
        log.info("scenario 3 OK — at threshold, os._exit(1) called, ws_fail alert")

        # 4. Enabled but no emit_sync provided — must not raise from missing alerter
        guard = SelfKillGuard(max_failures=2, enabled=True, emit_sync=None)
        raised = False
        try:
            guard.trip(2)
        except _SentinelExit:
            raised = True
        assert raised
        log.info("scenario 4 OK — guard works without emit_sync")

        # 5. emit_sync raises — must be swallowed; os._exit still happens
        def bad_emit(k, m):
            raise RuntimeError("alerter down")

        guard = SelfKillGuard(max_failures=1, enabled=True, emit_sync=bad_emit)
        raised = False
        try:
            guard.trip(1)
        except _SentinelExit:
            raised = True
        assert raised, "alerter raise must not block self-kill"
        log.info("scenario 5 OK — alerter raise doesn't block kill")

        log.info("All scenarios pass.")
        return 0

    finally:
        ws_resilience.os._exit = real_os_exit


if __name__ == "__main__":
    sys.exit(main())
