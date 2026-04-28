# Self-Kill — The Last-Resort Layer

## When this layer fires

After K consecutive reconnect failures, the bot calls `os._exit(1)` and lets a supervisor (run.sh, systemd, k8s, Docker restart policy) bring it back. This is the safety net for failure modes that reconnect can't fix:

- DNS resolution broken in the running process (cached failure).
- TLS / certificate state corrupted.
- Some bug in the SDK that wedges its async state.
- IP-banned and waiting won't help — a fresh process from a different IP via supervisor is faster.
- File descriptor leak from prior reconnect attempts.

A fresh process starts clean: new DNS lookup, new SSL context, new async state, new file descriptors.

## Why `os._exit` and not `sys.exit`

`sys.exit` raises `SystemExit` which the asyncio event loop catches, runs cleanup, and may even spawn more reconnect attempts before terminating. That defeats the purpose.

`os._exit(1)` is brutal: it immediately terminates the process with the given exit code, no Python cleanup, no async tasks finalised. That's what we want — leave it to the supervisor.

The non-zero exit code is the supervisor's signal that this was a failure (vs. graceful `0` for clean shutdown).

## Default disabled — opt in

Self-kill is the bluntest tool in the box. Default it OFF; require an explicit env var to enable:

```python
WS_SELF_KILL_ENABLED = os.environ.get("WS_SELF_KILL_ENABLED", "false").lower() == "true"
WS_RECONNECT_MAX_FAILURES = int(os.environ.get("WS_RECONNECT_MAX_FAILURES", "3"))
```

Why default off:
- During development, you want the bot to stay up so you can attach a debugger.
- Without a supervisor, the bot just dies and stays dead — worse than the silent-WS state it was trying to avoid.
- Premature self-kill can cascade: imagine 5 instances all hit the same upstream issue at once, all self-kill, all restart, all hit again — that's a thundering herd against an already-struggling endpoint.

## The trigger

Inside `_reconnect_ws`, after incrementing the failure count:

```python
self._reconnect_failure_count += 1

if (self._reconnect_failure_count >= self.WS_RECONNECT_MAX_FAILURES
        and self.WS_SELF_KILL_ENABLED):
    logging.getLogger(__name__).critical(
        "WS reconnect failed %d times; self-killing for supervisor restart",
        self._reconnect_failure_count,
    )
    # Give the alert a moment to flush. Don't await — we're about to die.
    try:
        self._emit_alert_sync("ws_fail",
                              f"Self-killing after {self._reconnect_failure_count} fails")
    except Exception:
        pass
    os._exit(1)
```

The `_emit_alert_sync` is a fire-and-forget version of the async alert (because we're seconds from termination and can't `await` reliably). Telegram bots usually have a sync API path or can be POSTed to with a short-lived `requests` call.

## Supervisor patterns

### Bash loop (simplest)

```bash
#!/usr/bin/env bash
# run_bot.sh
while true; do
    python -m src.main
    code=$?
    echo "$(date) bot exited with code=$code; restarting in 5s" >> bot.restart.log
    sleep 5
done
```

Add a backoff if you observe rapid restart loops:

```bash
fail_count=0
while true; do
    python -m src.main
    code=$?
    if [[ $code -ne 0 ]]; then
        fail_count=$((fail_count + 1))
        sleep $((5 * fail_count > 300 ? 300 : 5 * fail_count))
    else
        fail_count=0
        sleep 5
    fi
done
```

### systemd

```ini
# /etc/systemd/system/grid-bot.service
[Service]
ExecStart=/path/to/venv/bin/python -m src.main
Restart=on-failure
RestartSec=5s
StartLimitIntervalSec=300
StartLimitBurst=10
```

`StartLimitBurst` + `StartLimitInterval` cap restart frequency — after 10 restarts in 300s, systemd gives up. That's a useful circuit breaker.

### Docker / k8s

`restartPolicy: OnFailure` — same idea, container exits with non-zero code, orchestrator restarts.

## What to record before dying

Critical state that survives the kill:
- A log line at CRITICAL level with the failure count and last error.
- Optionally, a Telegram alert sent synchronously (fire-and-forget POST — don't block).
- Heartbeat metrics if you have a stats backend.

Don't try to checkpoint trade state on the way out — you didn't expect to be dying, the state may be inconsistent. The next process should rebuild from the exchange's source of truth (positions, open orders, fills).

## Helper

`scripts/ws_resilience.py::SelfKillGuard(max_failures, enabled, alert_sync)` — encapsulates the threshold + sync alert + os._exit logic. Call `guard.trip(failure_count)` inside the reconnect failure path.

## Cross-references

- `reconnect.md` — where `_reconnect_failure_count` comes from
- `alerts.md` — sync vs async alert API
- `anti_patterns.md` items #9, #10
