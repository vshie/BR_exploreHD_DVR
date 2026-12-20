"""
MCM supervisor: restart MAVLink Camera Manager when it is stuck.

Seen on a unit at sea:
- MCM's /streams hung (over 30 s) while /info still answered, and its RTSP
  server delivered no video for any stream, until MCM was restarted.
- MCM grew to 1.08 GB on a 2 GB Pi and was killed by the kernel; the restart
  that followed dropped one stream and attached others to the wrong camera.

Every MCM_SUPERVISE_INTERVAL_S the supervisor checks that /streams answers,
that some stream delivers video (a relay receiving frames, else a short local
RTSP probe of one stream), and MCM's memory. It restarts MCM when /streams has
failed for MCM_HUNG_S, when no stream has delivered video for MCM_NO_VIDEO_S,
or when MCM uses more than MCM_MEMORY_LIMIT_MB (a planned restart, well before
the kernel would kill it).

A restart force-kills MCM through BlueOS commander; BlueOS's run-service
relaunches MCM with its usual command after any non-zero exit (it gives up
only after a clean exit). blueos-core itself is never restarted: that would
also restart its network services.

Damping: nothing happens within MCM_STARTUP_GRACE_S of the extension or MCM
starting; restarts are at least MCM_RESTART_MIN_GAP_S apart, the gap doubling
after each restart up to an hour and resetting after an hour without one.
"""

from __future__ import annotations

import logging
import os
import subprocess
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

import cloud_relay
from commander_client import CommanderError, run_host
from mcm_client import DEFAULT_MCM_BASE, list_h264_rtsp_streams

logger = logging.getLogger(__name__)

ENABLED = os.environ.get("MCM_SUPERVISOR_ENABLED", "1") != "0"
INTERVAL_S = float(os.environ.get("MCM_SUPERVISE_INTERVAL_S", "30"))
HUNG_S = float(os.environ.get("MCM_HUNG_S", "120"))
NO_VIDEO_S = float(os.environ.get("MCM_NO_VIDEO_S", "180"))
MEMORY_LIMIT_MB = float(os.environ.get("MCM_MEMORY_LIMIT_MB", "600"))
STARTUP_GRACE_S = float(os.environ.get("MCM_STARTUP_GRACE_S", "180"))
RESTART_MIN_GAP_S = float(os.environ.get("MCM_RESTART_MIN_GAP_S", "300"))
RESTART_MAX_GAP_S = 3600.0
RELAUNCH_WAIT_S = 60.0
RELAUNCH_POLL_S = 5.0

# `^` keeps pgrep/pkill from matching the shell that commander runs them in.
_MCM_PID_CMD = "P=$(pgrep -f '^mavlink-camera-manager' | head -1); [ -n \"$P\" ] && echo \"$P $(ps -o rss= -p $P)\"; true"
_MCM_KILL_CMD = "docker exec blueos-core pkill -9 -f '^mavlink-camera-manager'"


def _probe_rtsp(rtsp_url: str) -> bool:
    """True if a 2 s local pull of the stream yields at least one frame."""
    cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-rtsp_transport", "tcp",
           "-stimeout", "5000000", "-i", rtsp_url, "-t", "2", "-c", "copy", "-f", "null", "-",
           "-progress", "pipe:1"]
    try:
        out = subprocess.run(cmd, capture_output=True, timeout=15).stdout.decode(errors="replace")
    except Exception:
        return False
    frames = [int(v) for k, _, v in (l.partition("=") for l in out.splitlines()) if k == "frame" and v.isdigit()]
    return bool(frames) and max(frames) > 0


def _read_mcm_process() -> Tuple[Optional[int], Optional[float]]:
    """(pid, RSS in MB) of MCM on the host, or (None, None) if it isn't running."""
    out = run_host(_MCM_PID_CMD, timeout=20).split()
    if len(out) < 2 or not out[0].isdigit() or not out[1].isdigit():
        return None, None
    return int(out[0]), int(out[1]) / 1024.0


class McmSupervisor:
    def __init__(
        self,
        mcm_base: str = DEFAULT_MCM_BASE,
        list_streams: Callable[[], List[Dict[str, Any]]] = None,
        video_age: Callable[[], Optional[float]] = cloud_relay.last_video_age_s,
        probe: Callable[[str], bool] = _probe_rtsp,
        read_process: Callable[[], Tuple[Optional[int], Optional[float]]] = _read_mcm_process,
        kill_mcm: Callable[[], str] = lambda: run_host(_MCM_KILL_CMD, timeout=30),
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._list_streams = list_streams or (lambda: list_h264_rtsp_streams(base=mcm_base, timeout=10))
        self._video_age = video_age
        self._probe = probe
        self._read_process = read_process
        self._kill_mcm = kill_mcm
        self._clock = clock
        self._lock = threading.Lock()
        now = clock()
        self._settle_from = now          # start of the current grace period
        self._api_failing_since: Optional[float] = None
        self._last_video = now
        self._probe_index = 0
        self._pid: Optional[int] = None
        self.rss_mb: Optional[float] = None
        self._last_restart: Optional[float] = None
        self._gap = RESTART_MIN_GAP_S
        self.restarts = 0
        self.last_restart_reason = ""
        self.last_restart_at: Optional[float] = None   # wall clock
        self.pending_reason = ""
        self.last_error = ""

    def memory_ok(self) -> bool:
        """False when MCM is close to the restart limit; the stream keeper
        holds off adding pipelines then."""
        return self.rss_mb is None or self.rss_mb < 0.8 * MEMORY_LIMIT_MB

    def check(self) -> None:
        with self._lock:
            self._check()

    def _check(self) -> None:
        now = self._clock()
        streams: List[Dict[str, Any]] = []
        try:
            streams = self._list_streams()
            self._api_failing_since = None
        except Exception as e:
            if self._api_failing_since is None:
                self._api_failing_since = now
            self.last_error = f"MCM /streams: {e}"

        try:
            pid, rss = self._read_process()
            if pid is not None and self._pid is not None and pid != self._pid:
                logger.warning("MCM restarted outside the supervisor (pid %s -> %s)", self._pid, pid)
                self._mcm_started(now)
            self._pid, self.rss_mb = pid, rss
        except CommanderError as e:
            self.last_error = f"commander: {e}"

        age = self._video_age()
        if age is not None and age < INTERVAL_S:
            self._last_video = max(self._last_video, now - age)
        elif streams:
            s = streams[self._probe_index % len(streams)]
            self._probe_index += 1
            if self._probe(s["rtsp_url"]):
                self._last_video = now

        reason = ""
        if self._api_failing_since is not None and now - self._api_failing_since >= HUNG_S:
            reason = f"/streams not answering for {now - self._api_failing_since:.0f}s"
        elif streams and now - self._last_video >= NO_VIDEO_S:
            reason = f"no stream delivered video for {now - self._last_video:.0f}s"
        elif self.rss_mb is not None and self.rss_mb > MEMORY_LIMIT_MB:
            reason = f"using {self.rss_mb:.0f} MB (limit {MEMORY_LIMIT_MB:.0f})"
        self.pending_reason = reason
        if reason:
            self._maybe_restart(now, reason)

    def _mcm_started(self, now: float) -> None:
        self._settle_from = now
        self._api_failing_since = None
        self._last_video = now

    def _maybe_restart(self, now: float, reason: str) -> None:
        if now - self._settle_from < STARTUP_GRACE_S:
            return
        if self._last_restart is not None and now - self._last_restart < self._gap:
            return
        logger.warning("Restarting MCM: %s", reason)
        if self._last_restart is not None and now - self._last_restart < RESTART_MAX_GAP_S:
            self._gap = min(self._gap * 2, RESTART_MAX_GAP_S)
        else:
            self._gap = RESTART_MIN_GAP_S
        self._last_restart = now
        try:
            self._kill_mcm()
        except CommanderError as e:
            self.last_error = f"restart failed ({reason}): {e}"
            logger.error("MCM restart failed: %s", e)
            return
        self.restarts += 1
        self.last_restart_reason = reason
        self.last_restart_at = time.time()
        old = self._pid
        for _ in range(int(RELAUNCH_WAIT_S // RELAUNCH_POLL_S)):
            time.sleep(RELAUNCH_POLL_S)
            try:
                pid, _ = self._read_process()
            except CommanderError:
                continue
            if pid is not None and pid != old:
                self._pid = pid
                logger.info("MCM relaunched (pid %s -> %s)", old, pid)
                break
        else:
            self.last_error = "MCM not relaunched within 60 s after restart"
            logger.error(self.last_error)
        self._mcm_started(self._clock())

    def status(self) -> Dict[str, Any]:
        now = self._clock()
        return {
            "enabled": ENABLED,
            "mcm_pid": self._pid,
            "mcm_rss_mb": None if self.rss_mb is None else round(self.rss_mb),
            "memory_limit_mb": MEMORY_LIMIT_MB,
            "api_failing_for_s": None if self._api_failing_since is None else round(now - self._api_failing_since),
            "last_video_age_s": round(now - self._last_video),
            "restart_pending": self.pending_reason,
            "restarts": self.restarts,
            "last_restart_reason": self.last_restart_reason,
            "last_restart_at": self.last_restart_at,
            "last_error": self.last_error,
        }

    def run_forever(self) -> None:
        while True:
            time.sleep(INTERVAL_S)
            try:
                self.check()
            except Exception:
                logger.exception("MCM supervisor check failed")
