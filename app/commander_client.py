"""
Run host commands through BlueOS's commander service.

The extension has no Docker socket and can't see host processes, but it runs
with NetworkMode: host, so it can reach commander (part of BlueOS core), which
runs a command on the host and returns its output. The MCM supervisor uses it
to read MCM's memory and to restart MCM; it needs no extra extension
permissions.
"""

from __future__ import annotations

import ast
import os

import requests

COMMANDER_BASE = os.environ.get("BLUEOS_COMMANDER_BASE", "http://127.0.0.1/commander").rstrip("/")


class CommanderError(RuntimeError):
    pass


def _unwrap(value: object) -> str:
    # Commander returns output as repr() strings ("'text\\n'"); unwrap them.
    if isinstance(value, str):
        try:
            value = ast.literal_eval(value)
        except (ValueError, SyntaxError):
            pass
    if isinstance(value, bytes):
        value = value.decode(errors="replace")
    return value if isinstance(value, str) else ""


def run_host(command: str, timeout: float = 30.0) -> str:
    """Run `command` on the host and return its stdout; raise on failure."""
    try:
        r = requests.post(
            f"{COMMANDER_BASE}/v1.0/command/host",
            params={"command": command, "i_know_what_i_am_doing": "true"},
            timeout=timeout,
        )
        r.raise_for_status()
        data = r.json()
    except Exception as e:
        raise CommanderError(f"commander unreachable at {COMMANDER_BASE}: {e}") from e
    rc = data.get("return_code")
    if rc not in (0, None):
        raise CommanderError(f"exit {rc}: {_unwrap(data.get('stderr')).strip()[:200]}")
    return _unwrap(data.get("stdout"))
