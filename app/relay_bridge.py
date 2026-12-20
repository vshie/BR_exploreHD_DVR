"""
relay_bridge: one cloud relay as two ffmpeg processes with a dropping buffer
between them.

The input ffmpeg reads the camera's stream from MCM (RTSP over TCP) and writes
FLV to a pipe that this bridge reads continuously, so a slow uplink never backs
up into MCM. (MCM's RTSP server buffers without limit for a client that reads
slowly; on a congested uplink that grew MCM past 1 GB until the kernel killed
it.) The bridge keeps at most --max-backlog seconds of video. When the output
ffmpeg (the RTMP upload) falls behind, it drops the oldest whole GOPs, from one
keyframe up to the next, so viewers see a skip, never a corrupted frame.

To the relay it looks like a single ffmpeg: it forwards the output ffmpeg's
-progress blocks on stdout with its own counters added (in_frames,
dropped_frames, dropped_gops, backlog_ms), reports its counters every second
even while the output is stuck, passes both ffmpegs' stderr through (prefixed
[in] / [out]), and exits when either ffmpeg exits.

Usage: relay_bridge.py --max-backlog SECONDS --in-cmd JSON --out-cmd JSON
"""

from __future__ import annotations

import argparse
import collections
import json
import signal
import subprocess
import sys
import threading
import time
from typing import IO, List, Optional, Tuple

FLV_HEADER_LEN = 9 + 4            # header + PreviousTagSize0
TAG_HEADER_LEN = 11
MAX_BACKLOG_BYTES = 16 * 1024 * 1024   # safety cap whatever the timestamps say

TAG_VIDEO = 9
TAG_SCRIPT = 18


def read_exact(stream: IO[bytes], n: int) -> Optional[bytes]:
    data = b""
    while len(data) < n:
        chunk = stream.read(n - len(data))
        if not chunk:
            return None
        data += chunk
    return data


class Tag:
    __slots__ = ("data", "ts", "kind", "key", "config")

    def __init__(self, data: bytes, ts: int, kind: int, key: bool, config: bool):
        self.data, self.ts, self.kind, self.key, self.config = data, ts, kind, key, config


def parse_tag(header: bytes, body: bytes, trailer: bytes) -> Tag:
    kind = header[0] & 0x1F
    ts = (header[4] << 16 | header[5] << 8 | header[6]) | (header[7] << 24)
    key = config = False
    if kind == TAG_VIDEO and body:
        key = (body[0] >> 4) == 1
        # AVC packet type 0 is the decoder configuration (SPS/PPS).
        config = (body[0] & 0x0F) == 7 and len(body) > 1 and body[1] == 0
    return Tag(header + body + trailer, ts, kind, key, config)


class GopBuffer:
    """FIFO of FLV tags that never blocks its writer: past the limit it drops
    the oldest whole GOP, and after dropping everything it discards incoming
    frames until the next keyframe."""

    def __init__(self, max_backlog_ms: int):
        self.max_ms = max_backlog_ms
        self.q: collections.deque = collections.deque()
        self.bytes = 0
        self.cond = threading.Condition()
        self.waiting_for_key = False
        self.in_frames = 0
        self.dropped_frames = 0
        self.dropped_gops = 0

    def backlog_ms(self) -> int:
        return self.q[-1].ts - self.q[0].ts if len(self.q) > 1 else 0

    def put(self, tag: Tag) -> None:
        with self.cond:
            if tag.kind == TAG_VIDEO and not tag.config:
                self.in_frames += 1
                if self.waiting_for_key:
                    if not tag.key:
                        self.dropped_frames += 1
                        return
                    self.waiting_for_key = False
            self.q.append(tag)
            self.bytes += len(tag.data)
            while self.q and (self.backlog_ms() > self.max_ms or self.bytes > MAX_BACKLOG_BYTES):
                self._drop_oldest_gop()
            self.cond.notify()

    def _drop_oldest_gop(self) -> None:
        self.dropped_gops += 1
        first = True
        while self.q and (first or not self.q[0].key):
            first = False
            t = self.q.popleft()
            self.bytes -= len(t.data)
            if t.kind == TAG_VIDEO and not t.config:
                self.dropped_frames += 1
        if not self.q:
            self.waiting_for_key = True

    def get(self, timeout: float) -> Optional[Tag]:
        with self.cond:
            if not self.q:
                self.cond.wait(timeout)
            if not self.q:
                return None
            t = self.q.popleft()
            self.bytes -= len(t.data)
            return t

    def stats(self) -> List[str]:
        with self.cond:
            return [f"in_frames={self.in_frames}", f"dropped_frames={self.dropped_frames}",
                    f"dropped_gops={self.dropped_gops}", f"backlog_ms={self.backlog_ms()}"]


class Bridge:
    def __init__(self, in_cmd: List[str], out_cmd: List[str], max_backlog_s: float):
        self.buf = GopBuffer(int(max_backlog_s * 1000))
        self.out_lock = threading.Lock()
        self.done = threading.Event()
        self.init: List[bytes] = []            # FLV header, metadata, decoder config
        self.init_ready = threading.Event()
        self.inp = subprocess.Popen(in_cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE)
        self.out = subprocess.Popen(out_cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE)

    def emit(self, lines: List[str]) -> None:
        with self.out_lock:
            sys.stdout.write("\n".join(lines) + "\n")
            sys.stdout.flush()

    def note(self, msg: str) -> None:
        sys.stderr.write(f"[bridge] {msg}\n")
        sys.stderr.flush()

    def pipe_stderr(self, proc: subprocess.Popen, prefix: str) -> None:
        for line in iter(proc.stderr.readline, b""):
            sys.stderr.write(f"{prefix} {line.decode(errors='replace').rstrip()}\n")
            sys.stderr.flush()

    def read_input(self) -> None:
        """Parse the input ffmpeg's FLV and feed the buffer; never blocks on output."""
        src = self.inp.stdout
        header = read_exact(src, FLV_HEADER_LEN)
        if header is None or header[:3] != b"FLV":
            self.note("input ended before an FLV header")
            return
        self.init.append(header)
        while not self.done.is_set():
            th = read_exact(src, TAG_HEADER_LEN)
            if th is None:
                return
            size = th[1] << 16 | th[2] << 8 | th[3]
            body = read_exact(src, size)
            trailer = read_exact(src, 4)
            if body is None or trailer is None:
                return
            tag = parse_tag(th, body, trailer)
            if not self.init_ready.is_set() and (tag.kind == TAG_SCRIPT or tag.config):
                # Sent first to every output ffmpeg; never queued, never dropped.
                self.init.append(tag.data)
                if tag.config:
                    self.init_ready.set()
                continue
            if tag.kind == TAG_SCRIPT:
                continue
            self.buf.put(tag)

    def write_output(self) -> None:
        sink = self.out.stdin
        try:
            self.init_ready.wait()
            sink.write(b"".join(self.init))
            while not self.done.is_set():
                tag = self.buf.get(timeout=0.5)
                if tag is not None:
                    sink.write(tag.data)
                    sink.flush()
        except (BrokenPipeError, ValueError, OSError):
            pass

    def forward_progress(self) -> None:
        block: List[str] = []
        for raw in iter(self.out.stdout.readline, b""):
            line = raw.decode(errors="replace").strip()
            if line.startswith("progress="):
                self.emit(block + self.buf.stats() + [line])
                block = []
            elif line:
                block.append(line)

    def report_stats(self) -> None:
        # Counters keep flowing while the output is stuck, so the relay can
        # tell "MCM still delivers video" apart from "upload is stuck".
        while not self.done.wait(1.0):
            self.emit(self.buf.stats() + ["progress=continue"])

    def stop(self) -> None:
        self.done.set()
        for p in (self.inp, self.out):
            if p.poll() is None:
                try:
                    p.send_signal(signal.SIGINT)
                except OSError:
                    pass
        deadline = time.time() + 3
        for p in (self.inp, self.out):
            try:
                p.wait(timeout=max(0.1, deadline - time.time()))
            except subprocess.TimeoutExpired:
                p.kill()

    def run(self) -> int:
        for target, args in ((self.pipe_stderr, (self.inp, "[in]")), (self.pipe_stderr, (self.out, "[out]")),
                             (self.read_input, ()), (self.write_output, ()),
                             (self.forward_progress, ()), (self.report_stats, ())):
            threading.Thread(target=target, args=args, daemon=True).start()
        while True:
            for name, p in (("input", self.inp), ("output", self.out)):
                code = p.poll()
                if code is not None:
                    self.note(f"{name} ffmpeg exited with code {code}; stopping the relay")
                    self.stop()
                    return code or 1
            time.sleep(0.2)


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--max-backlog", type=float, required=True)
    ap.add_argument("--in-cmd", required=True)
    ap.add_argument("--out-cmd", required=True)
    a = ap.parse_args(argv)
    bridge = Bridge(json.loads(a.in_cmd), json.loads(a.out_cmd), a.max_backlog)

    def on_signal(signum, _frame):
        bridge.stop()
        sys.exit(128 + signum)

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    try:
        return bridge.run()
    finally:
        bridge.stop()


if __name__ == "__main__":
    sys.exit(main())
