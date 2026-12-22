"""
Stream keeper: keep each MCM stream on its own camera.

MCM deletes a stream it cannot restart for 300 s, and when it starts it can
attach a saved stream to the wrong camera (every exploreHD camera reports the
same name and serial number, so only the USB hub port identifies one). Seen at
sea: a camera's stream vanished after MCM was restarted; and on 2026-12-22 MCM
booted with C6Cam1 on camera 3's port, then refused C6Cam3 ("Streams have same
source") and dropped it, so the cloud's cam01 showed camera 3 and cam03 was gone.

The keeper remembers every local USB H.264 stream it sees in MCM: its name,
the hub port it was on when first seen, and its settings (persisted as
`wanted_streams`). A learned port is never changed automatically.

- Missing: when a wanted stream has been missing from MCM for
  STREAM_KEEPER_GRACE_S, the keeper re-creates it on that port's current H.264
  node: the camera's device paths come from DWE OS (by port) and MCM's source
  list says which of them offers H.264.
- Misplaced: when MCM has shown a wanted stream on another port for
  STREAM_KEEPER_GRACE_S, the keeper moves it back: it deletes the stream and
  re-creates it on its own port's node. If that node is held by another stream
  that is itself misplaced, that one is deleted too and re-created on its own
  port next. If the stream's own camera is absent, it is left where it is,
  unless it sits on another wanted stream's port: then it is deleted so that
  stream can come back. STREAM_KEEPER_MOVE=0 turns moving off (log only).

Guardrails: one action at a time, at least ACTION_GAP_S apart; a stream that
can't be re-created or moved backs off from 5 min to an hour; nothing is done
if the port's camera is absent, if a stream that belongs there (or isn't
wanted) already uses its node, or while MCM's memory is high. To retire a
stream for good, forget it here (DELETE /api/wanted_streams/<name>) before
deleting it in MCM.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from typing import Any, Callable, Dict, List, Optional

import dweos_client
from mcm_client import DEFAULT_MCM_BASE, create_stream, delete_stream, fetch_v4l, local_usb_stream
from settings_store import get_wanted_streams, set_wanted_streams

logger = logging.getLogger(__name__)

ENABLED = os.environ.get("STREAM_KEEPER_ENABLED", "1") != "0"
MOVE_ENABLED = os.environ.get("STREAM_KEEPER_MOVE", "1") != "0"
MISSING_GRACE_S = float(os.environ.get("STREAM_KEEPER_GRACE_S", "180"))
ACTION_GAP_S = 60.0
RETRY_MIN_S = 300.0
RETRY_MAX_S = 3600.0
# Pause between deleting a stream and re-creating it: back-to-back stream changes have hung MCM.
MOVE_PAUSE_S = 5.0


def _h264_node_for_port(port: str, mcm_base: str) -> str:
    """The /dev/video node of the camera on `port` that MCM offers H.264 from."""
    device = dweos_client.find_device(port, None)
    paths = (device.get("device_info") or {}).get("device_paths") or []
    h264 = {
        s.get("source") for s in fetch_v4l(base=mcm_base)
        if any(f.get("encode") == "H264" for f in s.get("formats") or [])
    }
    for p in paths:
        if p in h264:
            return p
    raise RuntimeError(f"camera on {port} has no H.264 node in MCM (paths {paths})")


def _users_of(node: str, raw_streams: List[Dict[str, Any]]) -> List[str]:
    """Names of the MCM streams capturing from `node`."""
    return [
        vas.get("name") for vas in ((item.get("video_and_stream") or {}) for item in raw_streams)
        if ((vas.get("video_source") or {}).get("Local") or {}).get("device_path") == node
    ]


class StreamKeeper:
    def __init__(
        self,
        mcm_base: str = DEFAULT_MCM_BASE,
        memory_ok: Callable[[], bool] = lambda: True,
        resolve_node: Optional[Callable[[str], str]] = None,
        create: Optional[Callable[[str, str, Dict[str, Any]], None]] = None,
        delete: Optional[Callable[[str], None]] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._mcm_base = mcm_base
        self._memory_ok = memory_ok
        self._resolve_node = resolve_node or (lambda port: _h264_node_for_port(port, mcm_base))
        self._create = create or (lambda name, src, si: create_stream(name, src, si, base=mcm_base))
        self._delete = delete or (lambda name: delete_stream(name, base=mcm_base))
        self._clock = clock
        self._lock = threading.Lock()
        self._missing_since: Dict[str, float] = {}
        self._misplaced_since: Dict[str, float] = {}
        self._mcm_ports: Dict[str, str] = {}       # name -> port MCM shows now
        self._retry_at: Dict[str, float] = {}
        self._retry_gap: Dict[str, float] = {}
        self._last_action = -ACTION_GAP_S
        self._result: Dict[str, str] = {}          # name -> last action/error
        self._logged_moves: set = set()

    def observe(self, raw_streams: List[Dict[str, Any]]) -> None:
        """Learn new streams from a fresh MCM /streams listing and, if a wanted
        stream has been missing or on the wrong port long enough, fix one."""
        if not ENABLED:
            return
        with self._lock:
            now = self._clock()
            wanted = get_wanted_streams()
            listed = {s["name"]: s for s in map(local_usb_stream, raw_streams) if s}
            self._mcm_ports = {n: s["port"] for n, s in listed.items()}
            learned = False
            misplaced = set()
            for name, s in listed.items():
                if name not in wanted:
                    wanted[name] = {"port": s["port"], "stream_information": s["stream_information"]}
                    logger.info("Stream keeper: learned %s on %s", name, s["port"])
                    learned = True
                elif wanted[name]["port"] != s["port"]:
                    misplaced.add(name)
                    if (name, s["port"]) not in self._logged_moves:
                        self._logged_moves.add((name, s["port"]))
                        logger.warning("Stream keeper: MCM has %s on %s, but it belongs on %s; %s",
                                       name, s["port"], wanted[name]["port"],
                                       "moving it back if it stays there" if MOVE_ENABLED else "not changing it")
            if learned:
                set_wanted_streams(wanted)
            for name in list(self._missing_since):
                if name in listed or name not in wanted:
                    self._missing_since.pop(name)
                    if name not in misplaced:
                        self._clear_retry(name)
            for name in list(self._misplaced_since):
                if name not in misplaced:
                    self._misplaced_since.pop(name)
                    if name in listed:
                        self._clear_retry(name)
            for name in wanted:
                if name not in listed:
                    self._missing_since.setdefault(name, now)
                elif name in misplaced:
                    self._misplaced_since.setdefault(name, now)
            self._act(now, wanted, listed, raw_streams)

    def _clear_retry(self, name: str) -> None:
        self._retry_gap.pop(name, None)
        self._retry_at.pop(name, None)

    def _due(self, since: Dict[str, float], now: float) -> List[str]:
        return [n for n, t in sorted(since.items(), key=lambda kv: kv[1])
                if now - t >= MISSING_GRACE_S and now >= self._retry_at.get(n, 0)]

    def _act(self, now: float, wanted: Dict[str, Dict[str, Any]],
             listed: Dict[str, Dict[str, Any]], raw_streams: List[Dict[str, Any]]) -> None:
        if now - self._last_action < ACTION_GAP_S:
            return
        # A misplaced stream can block a missing one (it holds that port's node), so move first.
        to_move = self._due(self._misplaced_since, now) if MOVE_ENABLED else []
        to_create = self._due(self._missing_since, now)
        if not to_move and not to_create:
            return
        if not self._memory_ok():
            return
        self._last_action = now
        if to_move:
            self._move(now, to_move[0], wanted, listed, raw_streams)
        else:
            self._recreate(now, to_create[0], wanted, raw_streams)

    def _failed(self, now: float, name: str, what: str, e: Exception) -> None:
        gap = min(self._retry_gap.get(name, RETRY_MIN_S / 2) * 2, RETRY_MAX_S)
        self._retry_gap[name] = gap
        self._retry_at[name] = now + gap
        self._result[name] = f"{what} failed: {e}; retry in {gap:.0f}s"
        logger.warning("Stream keeper: could not %s %s: %s (retry in %.0fs)", what, name, e, gap)

    def _recreate(self, now: float, name: str, wanted: Dict[str, Dict[str, Any]],
                  raw_streams: List[Dict[str, Any]]) -> None:
        entry = wanted[name]
        try:
            node = self._resolve_node(entry["port"])
            used_by = _users_of(node, raw_streams)
            if used_by:
                raise RuntimeError(f"{node} ({entry['port']}) is already used by {used_by[0]}")
            self._create(name, node, entry["stream_information"])
        except Exception as e:
            self._failed(now, name, "re-create", e)
            return
        # If MCM drops it again, don't retry for a while.
        self._retry_at[name] = now + RETRY_MIN_S
        self._result[name] = f"re-created on {node} ({entry['port']})"
        logger.warning("Stream keeper: re-created %s on %s (%s), missing for %.0fs",
                       name, node, entry["port"], now - self._missing_since[name])

    def _move(self, now: float, name: str, wanted: Dict[str, Dict[str, Any]],
              listed: Dict[str, Dict[str, Any]], raw_streams: List[Dict[str, Any]]) -> None:
        entry = wanted[name]
        here = listed[name]["port"]

        def misplaced(n: str) -> bool:
            return n in wanted and n in listed and listed[n]["port"] != wanted[n]["port"]

        def make_due_now(n: str) -> None:
            # Deleted on purpose: re-create it at the next action, without the grace period.
            self._clear_retry(n)
            self._missing_since[n] = now - MISSING_GRACE_S

        try:
            node = self._resolve_node(entry["port"])
        except Exception as e:
            # Its own camera isn't available. Leave it, unless it holds a port that
            # belongs to another wanted stream: then free that port.
            owners = [n for n, w in wanted.items() if n != name and w["port"] == here]
            if not owners:
                self._failed(now, name, "move", RuntimeError(f"{e}; leaving it on {here}"))
                return
            try:
                self._delete(name)
            except Exception as e2:
                self._failed(now, name, "move", e2)
                return
            self._misplaced_since.pop(name, None)
            self._retry_at[name] = now + RETRY_MIN_S
            for n in owners:
                make_due_now(n)
            self._result[name] = (f"deleted from {here} (that is {owners[0]}'s port); "
                                  f"its own camera on {entry['port']} isn't available: {e}")
            logger.warning("Stream keeper: deleted %s from %s so %s can come back; %s's camera on %s "
                           "isn't available: %s", name, here, owners[0], name, entry["port"], e)
            return
        evicted = [n for n in _users_of(node, raw_streams) if n != name]
        try:
            for n in evicted:
                if not misplaced(n):
                    raise RuntimeError(f"{node} ({entry['port']}) is used by {n}, which belongs there"
                                       if n in wanted else f"{node} ({entry['port']}) is used by {n}")
            for n in evicted:
                self._delete(n)
            self._delete(name)
            time.sleep(MOVE_PAUSE_S)
            self._create(name, node, entry["stream_information"])
        except Exception as e:
            self._failed(now, name, "move", e)
            return
        self._misplaced_since.pop(name, None)
        for n in evicted:
            self._misplaced_since.pop(n, None)
            make_due_now(n)
        # The port it held may belong to a stream waiting to be re-created.
        for n, w in wanted.items():
            if n != name and w["port"] == here and n not in listed:
                make_due_now(n)
        self._retry_at[name] = now + RETRY_MIN_S
        self._result[name] = f"moved from {here} back to {node} ({entry['port']})"
        logger.warning("Stream keeper: moved %s from %s back to %s (%s)%s", name, here, node, entry["port"],
                       f"; deleted {', '.join(evicted)} from that node" if evicted else "")

    def forget(self, name: str) -> bool:
        with self._lock:
            wanted = get_wanted_streams()
            if name not in wanted:
                return False
            del wanted[name]
            set_wanted_streams(wanted)
            self._missing_since.pop(name, None)
            self._misplaced_since.pop(name, None)
            self._result.pop(name, None)
            return True

    def relearn(self, raw_streams: List[Dict[str, Any]]) -> None:
        """Replace the wanted streams with what MCM has now."""
        with self._lock:
            set_wanted_streams({
                s["name"]: {"port": s["port"], "stream_information": s["stream_information"]}
                for s in map(local_usb_stream, raw_streams) if s
            })
            self._missing_since.clear()
            self._misplaced_since.clear()
            self._retry_at.clear()
            self._retry_gap.clear()
            self._logged_moves.clear()

    def status(self) -> List[Dict[str, Any]]:
        now = self._clock()
        out = []
        for name, entry in sorted(get_wanted_streams().items()):
            since = self._missing_since.get(name)
            moved = self._misplaced_since.get(name)
            out.append({
                "name": name,
                "port": entry["port"],
                "in_mcm": name in self._mcm_ports,
                "mcm_port": self._mcm_ports.get(name),
                "missing_for_s": None if since is None else round(now - since),
                "misplaced_for_s": None if moved is None else round(now - moved),
                "next_attempt_in_s": max(0, round(self._retry_at[name] - now)) if name in self._retry_at else None,
                "last_action": self._result.get(name, ""),
            })
        return out
