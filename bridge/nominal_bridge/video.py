"""Live video into Nominal video channels, using the Nominal SDK's video streaming
(`nominal.experimental.video`, installed with `pip install 'nominal[video]'`, which
also needs GStreamer 1.20+; the bridge container image has both).

Video is sent with WebRTC (WHIP): the bridge needs outbound HTTPS to Nominal plus
outbound UDP for the media. If a firewall blocks the UDP side the stream will not
connect; record and upload afterwards instead (see docs/INTEGRATION.md).
"""
from __future__ import annotations

from typing import Any

import numpy as np

INPUTS = ("udp_mpegts", "udp_rtp", "rtsp", "file", "test")
CODECS = ("h264", "h265", "av1")


def available() -> str | None:
    """None if live video can run here, otherwise the reason it can't."""
    try:
        import nominal.experimental.video  # noqa: F401
    except ImportError as e:
        return str(e)
    return None


def _mod():
    import nominal.experimental.video as v
    return v


def make_options(cfg: dict[str, Any]):
    v = _mod()
    kw: dict[str, Any] = {"bitrate": int(cfg.get("bitrate_kbps") or 4000)}
    codec = (cfg.get("codec") or "").lower()
    if codec:
        kw["codec"] = {"h264": v.Codec.H264, "h265": v.Codec.H265, "av1": v.Codec.AV1}[codec]
    if cfg.get("resolution"):
        kw["resolution"] = tuple(int(x) for x in cfg["resolution"])
    if cfg.get("fps"):
        kw["fps"] = int(cfg["fps"])
    if cfg.get("transcode"):
        kw["transcode"] = True
    return v.StreamOptions(**kw)


def make_src(cfg: dict[str, Any]):
    v = _mod()
    kind = cfg["input"]
    if kind == "udp_mpegts":
        return v.Src.udp_mpegts(int(cfg["port"]))
    if kind == "udp_rtp":
        return v.Src.udp_rtp(int(cfg["port"]))
    if kind == "rtsp":
        return v.Src.rtsp(cfg["url"])
    if kind == "file":
        return v.Src.file(cfg["path"])
    if kind == "test":
        return v.Src.test()
    raise ValueError(f"unknown video input {kind!r}")


def open_stream(dataset, src, options, channel: str, tags: dict[str, str] | None):
    """Create and start a live stream to `channel` on `dataset`. Returns the VideoStream."""
    v = _mod()
    vs = v.VideoStream.create(dataset, src, options, channel=channel, tags=tags or None)
    vs.open()
    return vs


def to_rgb(img: np.ndarray, pixel_format: str, full_scale: int) -> bytes:
    """A decoded frame (H x W for mono, H x W x 3 for colour) as packed RGB8 bytes,
    which is what the SDK's frame input takes. 16-bit mono is stretched to the frame's
    own 0.1-99.9 percentile range so thermal scenes stay visible."""
    if pixel_format in ("rgb8", "bgr8"):
        a = img.reshape(img.shape[0], img.shape[1], 3).astype(np.uint8)
        if pixel_format == "bgr8":
            a = a[:, :, ::-1]
        return np.ascontiguousarray(a).tobytes()
    if full_scale > 255:
        lo, hi = np.percentile(img, (0.1, 99.9))
        span = max(float(hi - lo), 1.0)
        g = ((img.astype(np.float32) - lo) * (255.0 / span)).clip(0, 255).astype(np.uint8)
    else:
        g = img.astype(np.uint8)
    return np.ascontiguousarray(np.repeat(g[:, :, None], 3, axis=2)).tobytes()
