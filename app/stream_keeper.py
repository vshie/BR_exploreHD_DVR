"""
Stream keeper: re-create MCM streams that MCM has dropped.

MCM deletes a stream it cannot restart for 300 s, and after an MCM restart it
can attach streams to the wrong camera (every exploreHD camera reports the
same serial number, so only the USB hub port identifies one). Seen at sea: a
camera's stream vanished after MCM was restarted and its relay was dropped.

The keeper remembers every local USB H.264 stream it sees in MCM: its name,
the hub port it was on when first seen, and its settings (persisted as
`wanted_streams`). A learned port is never changed automatically; if MCM later
shows the stream on another port, that is logged, not learned. When a wanted
stream has been missing from MCM for STREAM_KEEPER_GRACE_S, the keeper
re-creates it on that port's current H.264 node: the camera's device paths come
from DWE OS (by port) and MCM's source list says which of them offers H.264.

Guardrails: one re-create at a time, at least ACTION_GAP_S apart; a stream
that can't be re-created backs off from 5 min to an hour; nothing is done if
the port's camera is absent, if another MCM stream already uses its node, or
while MCM's memory is high. To retire a stream for good, forget it here
(DELETE /api/wanted_streams/<name>) before deleting it in MCM.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from typing import Any, Callable, Dict, List, Optional

import dweos_client
from mcm_client import DEFAULT_MCM_BASE, create_stream, fetch_v4l, local_usb_stream
from settings_store import get_wanted_streams, set_wanted_streams

logger = logging.getLogger(__name__)

ENABLED = os.environ.get("STREAM_KEEPER_ENABLED", "1") != "0"
MISSING_GRACE_S = float(os.environ.get("STREAM_KEEPER_GRACE_S", "180"))
ACTION_GAP_S = 60.0
RETRY_MIN_S = 300.0
RETRY_MAX_S = 3600.0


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


class StreamKeeper:
    def __init__(
        self,
        mcm_base: str = DEFAULT_MCM_BASE,
        memory_ok: Callable[[], bool] = lambda: True,
        resolve_node: Optional[Callable[[str], str]] = None,
        create: Optional[Callable[[str, str, Dict[str, Any]], None]] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._mcm_base = mcm_base
        self._memory_ok = memory_ok
        self._resolve_node = resolve_node or (lambda port: _h264_node_for_port(port, mcm_base))
        self._create = create or (lambda name, src, si: create_stream(name, src, si, base=mcm_base))
        self._clock = clock
        self._lock = threading.Lock()
        self._missing_since: Dict[str, float] = {}
        self._mcm_ports: Dict[str, str] = {}       # name -> port MCM shows now
        self._retry_at: Dict[str, float] = {}
        self._retry_gap: Dict[str, float] = {}
        self._last_action = -ACTION_GAP_S
        self._result: Dict[str, str] = {}          # name -> last action/error
        self._logged_moves: set = set()

    def observe(self, raw_streams: List[Dict[str, Any]]) -> None:
        """Learn new streams from a fresh MCM /streams listing and, if a wanted
        stream has been missing long enough, re-create one."""
        if not ENABLED:
            return
        with self._lock:
            now = self._clock()
            wanted = get_wanted_streams()
            listed = {s["name"]: s for s in map(local_usb_stream, raw_streams) if s}
            self._mcm_ports = {n: s["port"] for n, s in listed.items()}
            learned = False
            for name, s in listed.items():
                if name not in wanted:
                    wanted[name] = {"port": s["port"], "stream_information": s["stream_information"]}
                    logger.info("Stream keeper: learned %s on %s", name, s["port"])
                    learned = True
                elif wanted[name]["port"] != s["port"] and (name, s["port"]) not in self._logged_moves:
                    self._logged_moves.add((name, s["port"]))
                    logger.warning("Stream keeper: MCM has %s on %s, but it belongs on %s; "
                                   "not changing it", name, s["port"], wanted[name]["port"])
            if learned:
                set_wanted_streams(wanted)
            for name in list(self._missing_since):
                if name in listed or name not in wanted:
                    self._missing_since.pop(name)
                    self._retry_gap.pop(name, None)
                    self._retry_at.pop(name, None)
            for name in wanted:
                if name not in listed:
                    self._missing_since.setdefault(name, now)
            self._act(now, wanted, raw_streams)

    def _act(self, now: float, wanted: Dict[str, Dict[str, Any]], raw_streams: List[Dict[str, Any]]) -> None:
        if now - self._last_action < ACTION_GAP_S:
            return
        due = [n for n, since in sorted(self._missing_since.items(), key=lambda kv: kv[1])
               if now - since >= MISSING_GRACE_S and now >= self._retry_at.get(n, 0)]
        if not due:
            return
        if not self._memory_ok():
            return
        name = due[0]
        entry = wanted[name]
        self._last_action = now
        try:
            node = self._resolve_node(entry["port"])
            used_by = [
                vas.get("name") for vas in ((item.get("video_and_stream") or {}) for item in raw_streams)
                if ((vas.get("video_source") or {}).get("Local") or {}).get("device_path") == node
            ]
            if used_by:
                raise RuntimeError(f"{node} ({entry['port']}) is already used by {used_by[0]}")
            self._create(name, node, entry["stream_information"])
        except Exception as e:
            gap = min(self._retry_gap.get(name, RETRY_MIN_S / 2) * 2, RETRY_MAX_S)
            self._retry_gap[name] = gap
            self._retry_at[name] = now + gap
            self._result[name] = f"re-create failed: {e}; retry in {gap:.0f}s"
            logger.warning("Stream keeper: could not re-create %s: %s (retry in %.0fs)", name, e, gap)
            return
        # If MCM drops it again, don't retry for a while.
        self._retry_at[name] = now + RETRY_MIN_S
        self._result[name] = f"re-created on {node} ({entry['port']})"
        logger.warning("Stream keeper: re-created %s on %s (%s), missing for %.0fs",
                       name, node, entry["port"], now - self._missing_since[name])

    def forget(self, name: str) -> bool:
        with self._lock:
            wanted = get_wanted_streams()
            if name not in wanted:
                return False
            del wanted[name]
            set_wanted_streams(wanted)
            self._missing_since.pop(name, None)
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
            self._retry_at.clear()
            self._retry_gap.clear()
            self._logged_moves.clear()

    def status(self) -> List[Dict[str, Any]]:
        now = self._clock()
        out = []
        for name, entry in sorted(get_wanted_streams().items()):
            since = self._missing_since.get(name)
            out.append({
                "name": name,
                "port": entry["port"],
                "in_mcm": name in self._mcm_ports,
                "mcm_port": self._mcm_ports.get(name),
                "missing_for_s": None if since is None else round(now - since),
                "next_attempt_in_s": max(0, round(self._retry_at[name] - now)) if name in self._retry_at else None,
                "last_action": self._result.get(name, ""),
            })
        return out
