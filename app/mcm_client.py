"""
Client for MAVLink Camera Manager REST API (default http://127.0.0.1:6020).

Reads streams and video sources; the only write is `create_stream`, used by
the stream keeper to re-create a stream MCM has dropped.
"""

import logging
import os
import time
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse, urlunparse

import requests

logger = logging.getLogger(__name__)

DEFAULT_MCM_BASE = os.environ.get("MCM_BASE", "http://127.0.0.1:6020").rstrip("/")
# Host-network consumers (recorder / cloud relay) always pull RTSP locally.
# MCM often advertises a LAN IP that was current when the stream was saved
# (e.g. an old Wi-Fi lease) and never updates it — that address may not be
# on any interface anymore. Override with DVR_RTSP_HOST if needed.
DVR_RTSP_HOST = (os.environ.get("DVR_RTSP_HOST") or "127.0.0.1").strip() or "127.0.0.1"


def _first_rtsp_url(endpoints: List[Any]) -> Optional[str]:
    for ep in endpoints or []:
        if isinstance(ep, str) and ep.lower().startswith("rtsp://"):
            return ep
    return None


def rewrite_rtsp_host(rtsp_url: str, host: str = DVR_RTSP_HOST) -> str:
    """Replace the RTSP URL hostname with a local ingest host (default loopback)."""
    try:
        parsed = urlparse(rtsp_url)
        if parsed.scheme.lower() != "rtsp" or not parsed.hostname:
            return rtsp_url
        if parsed.hostname == host:
            return rtsp_url
        port = parsed.port
        netloc = f"{host}:{port}" if port else host
        rewritten = urlunparse(parsed._replace(netloc=netloc))
        # Debug: this runs on every MCM poll.
        logger.debug("Rewrote MCM RTSP %s -> %s", rtsp_url, rewritten)
        return rewritten
    except Exception as e:
        logger.warning("Failed to rewrite RTSP URL %r: %s", rtsp_url, e)
        return rtsp_url


def _is_h264_stream(stream_info: Dict[str, Any]) -> bool:
    cfg = stream_info.get("configuration") or {}
    if cfg.get("type") == "video":
        enc = (cfg.get("encode") or "").upper()
        return enc == "H264"
    return False


def _video_source_identity(vas: Dict[str, Any]) -> Dict[str, Optional[str]]:
    """Device path and USB bus info of a local (V4L2) MCM source.

    MCM reports e.g. ``{"Local": {"device_path": "/dev/video2",
    "type": {"Usb": "usb-0000:01:00.0-1.2"}}}``. The USB string is the V4L2
    ``bus_info``, which is also how DWE OS identifies a camera. It names the
    hub port, so unlike ``device_path`` it survives re-enumeration.
    (MCM 0.2.4 sends ``type``; ``typ`` is accepted too, as earlier code read it.)
    """
    src = vas.get("video_source") or {}
    local = src.get("Local") if isinstance(src, dict) else None
    if not isinstance(local, dict):
        return {"device_path": None, "bus_info": None}
    typ = local.get("type") or local.get("typ")
    bus_info = None
    if isinstance(typ, dict):
        usb = typ.get("Usb")
        if isinstance(usb, str):
            bus_info = usb
        elif isinstance(usb, dict):
            bus_info = usb.get("bus_info") or usb.get("usb_bus")
    device_path = local.get("device_path")
    return {
        "device_path": device_path if isinstance(device_path, str) else None,
        "bus_info": bus_info if isinstance(bus_info, str) else None,
    }


def parse_stream_status(item: Dict[str, Any], base: str = DEFAULT_MCM_BASE) -> Optional[Dict[str, Any]]:
    """Return normalized stream dict or None if unusable for H264 RTSP recording."""
    try:
        base = (base or DEFAULT_MCM_BASE).rstrip("/")
        sid = item.get("id")
        vas = item.get("video_and_stream") or {}
        name = vas.get("name") or "stream"
        si = vas.get("stream_information") or {}
        endpoints = si.get("endpoints") or []
        rtsp = _first_rtsp_url(endpoints)
        if not rtsp or not sid:
            return None
        if not _is_h264_stream(si):
            logger.debug(f"Skipping non-H264 stream {name!r}")
            return None
        rtsp = rewrite_rtsp_host(rtsp)
        return {
            "stream_id": str(sid),
            "name": name,
            "rtsp_url": rtsp,
            "webrtc_page": f"{base}/webrtc",
            "mcm_root": base,
            "running": bool(item.get("running")),
            "state": item.get("state"),
            "error": item.get("error"),
            **_video_source_identity(vas),
        }
    except Exception as e:
        logger.warning(f"Failed to parse stream entry: {e}")
        return None


def fetch_streams_raw(base: str = DEFAULT_MCM_BASE, timeout: float = 8.0) -> List[Dict[str, Any]]:
    url = f"{base}/streams"
    r = requests.get(url, timeout=timeout)
    r.raise_for_status()
    data = r.json()
    if not isinstance(data, list):
        raise ValueError(f"Unexpected /streams payload: {type(data)}")
    return data


def parse_streams(raw: List[Dict[str, Any]], base: str = DEFAULT_MCM_BASE) -> List[Dict[str, Any]]:
    """Normalized H264 RTSP streams from a raw /streams listing, sorted by name."""
    out: List[Dict[str, Any]] = []
    for item in raw:
        parsed = parse_stream_status(item, base=base)
        if parsed:
            out.append(parsed)
    out.sort(key=lambda s: s["name"].lower())
    return out


def list_h264_rtsp_streams(base: str = DEFAULT_MCM_BASE, timeout: float = 8.0) -> List[Dict[str, Any]]:
    return parse_streams(fetch_streams_raw(base=base, timeout=timeout), base=base)


def local_usb_stream(item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Name, USB port, device and stream settings of a raw MCM stream that
    captures H264 from a local USB camera; None for any other stream."""
    vas = item.get("video_and_stream") or {}
    si = vas.get("stream_information") or {}
    ident = _video_source_identity(vas)
    if not vas.get("name") or not ident["bus_info"] or not _is_h264_stream(si):
        return None
    return {
        "name": vas["name"],
        "port": ident["bus_info"],
        "device_path": ident["device_path"],
        "stream_information": si,
    }


def fetch_v4l(base: str = DEFAULT_MCM_BASE, timeout: float = 15.0) -> List[Dict[str, Any]]:
    """MCM's video sources: `source` (device path), `name`, `formats`, ..."""
    r = requests.get(f"{base}/v4l", timeout=timeout)
    r.raise_for_status()
    data = r.json()
    if not isinstance(data, list):
        raise ValueError(f"Unexpected /v4l payload: {type(data)}")
    return data


def create_stream(name: str, source: str, stream_information: Dict[str, Any],
                  base: str = DEFAULT_MCM_BASE, timeout: float = 30.0) -> None:
    """POST /streams. MCM starts the pipeline before answering."""
    body = {"name": name, "source": source, "stream_information": stream_information}
    r = requests.post(f"{base}/streams", json=body, timeout=timeout)
    if r.status_code >= 400:
        raise RuntimeError(f"MCM refused stream {name!r} on {source}: HTTP {r.status_code} {r.text[:200]}")


def delete_stream(name: str, base: str = DEFAULT_MCM_BASE, timeout: float = 30.0) -> None:
    """DELETE /delete_stream?name=. MCM also removes it from its saved settings."""
    r = requests.delete(f"{base}/delete_stream", params={"name": name}, timeout=timeout)
    if r.status_code >= 400:
        raise RuntimeError(f"MCM refused to delete stream {name!r}: HTTP {r.status_code} {r.text[:200]}")


def kick_streams(base: str = DEFAULT_MCM_BASE, timeout: float = 5.0) -> bool:
    """Compat shim: MCM 0.2.4 exposes `POST /restart_streams` but the endpoint
    unconditionally returns `500 "Missing argument for restart_streams"` for
    every request shape we tried (query param `?use_persistent=true`, form
    body `use_persistent=true`, JSON body `{"use_persistent": true}`, empty
    body, etc.). Worse, in the broken state we currently observe, cycling
    pipelines is precisely what keeps MCM's RTSP fanout wedged. So this
    function is intentionally a no-op on current MCM: it reports "we tried"
    so callers continue, without actually poking MCM.

    Kept as a named function so we can re-enable it if a future MCM release
    ships a working `/restart_streams` endpoint and/or documents the argument.
    Returns True so callers fall through to their normal poll-and-list path.
    """
    logger.info(
        "MCM kick_streams: no-op (MCM 0.2.4 /restart_streams always 500s and "
        "cycling pipelines destabilizes the RTSP fanout)"
    )
    return True


def wait_for_streams(
    base: str = DEFAULT_MCM_BASE,
    poll_interval_s: float = 3.0,
    max_wait_s: float = 60.0,
) -> List[Dict[str, Any]]:
    """Poll MCM until first successful fetch or timeout. Returns list (may be empty)."""
    deadline = time.monotonic() + max_wait_s
    last_err: Optional[Exception] = None
    while time.monotonic() < deadline:
        try:
            streams = list_h264_rtsp_streams(base=base)
            return streams
        except Exception as e:
            last_err = e
            logger.info(f"MCM not ready yet ({e}); retry in {poll_interval_s}s")
            time.sleep(poll_interval_s)
    if last_err:
        logger.error(f"MCM streams fetch failed after timeout: {last_err}")
    return []
