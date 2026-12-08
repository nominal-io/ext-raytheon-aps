"""Live video from a camera, encoder or HDMI-to-Ethernet converter into a Nominal video
channel, as it happens. Point the device's stream at the bridge host:

    - name: tower-eo-video
      type: video_stream
      stream: sensor                 # dataset the video channel lives on
      input: udp_mpegts              # udp_mpegts | udp_rtp | rtsp | file | test
      port: 5600                     # udp_* inputs: the port the device sends to
      # url: rtsp://192.168.1.50/live   (rtsp input: the bridge pulls from the device)
      channel: tower.eo.video
      tags: {sensor: tower-eo}
      bitrate_kbps: 4000

Needs the Nominal SDK's video extra (in the bridge image) and outbound UDP from the
bridge to Nominal, because the video goes over WebRTC.
"""
from __future__ import annotations

import asyncio
import time

from .. import video
from ..core import Source, register_source


@register_source("video_stream")
class VideoStreamSource(Source):
    DEFAULTS = {
        "stream": "sensor",
        "input": "udp_mpegts",
        "port": None,
        "url": None,
        "path": None,
        "channel": None,
        "tags": {},
        "bitrate_kbps": 4000,
        "codec": None,               # h264 (default) | h265 | av1
        "resolution": None,          # [width, height] to rescale; null keeps the source size
        "fps": None,                 # null keeps the source rate
        "transcode": False,          # true re-encodes even when the input is already H.264
        "target": None,              # which Nominal target gets the video; null = the first
        "restart_delay_s": 5.0,
    }
    REQUIRED = ("channel",)

    @classmethod
    def validate(cls, cfg):
        problems = super().validate(cfg)
        kind = cfg.get("input", "udp_mpegts")
        if kind not in video.INPUTS:
            problems.append(f"input must be one of {', '.join(video.INPUTS)}")
        if kind in ("udp_mpegts", "udp_rtp") and not cfg.get("port"):
            problems.append(f"input {kind} needs `port` (the UDP port the device sends to)")
        if kind == "rtsp" and not cfg.get("url"):
            problems.append("input rtsp needs `url`")
        if kind == "file" and not cfg.get("path"):
            problems.append("input file needs `path`")
        if cfg.get("codec") and str(cfg["codec"]).lower() not in video.CODECS:
            problems.append(f"codec must be one of {', '.join(video.CODECS)}")
        return problems

    def describe_input(self) -> str:
        c = self.cfg
        return {"udp_mpegts": f"MPEG-TS on udp/{c['port']}", "udp_rtp": f"RTP on udp/{c['port']}",
                "rtsp": str(c["url"]), "file": str(c["path"]), "test": "test pattern"}[c["input"]]

    def _pick_dataset(self):
        found = self.ctx.video_datasets()
        if self.cfg["target"]:
            found = [f for f in found if f[0] == self.cfg["target"]]
        return found[0] if found else None

    async def run(self) -> None:
        reason = video.available()
        if reason:
            raise RuntimeError(f"live video is not available here: {reason}")
        picked = self._pick_dataset()
        ch, tags = self.cfg["channel"], {**self.ctx.tags, **(self.cfg["tags"] or {})}
        up = lambda v: self.ctx.emit("video.up", v, tags={"channel": ch})  # noqa: E731
        if picked is None:
            # dry run, or no dataset for this stream: show the input is configured, idle
            self.ctx.log(f"no Nominal dataset for stream '{self.cfg['stream']}' "
                         f"(dry run?); would stream {self.describe_input()} -> {ch}")
            while True:
                up(0.0)
                await asyncio.sleep(10)
        target, ds = picked
        restarts = 0
        while True:
            vs = None
            started = time.monotonic()
            try:
                vs = await asyncio.to_thread(video.open_stream, ds, video.make_src(self.cfg),
                                             video.make_options(self.cfg), ch, tags)
                self.ctx.log(f"streaming {self.describe_input()} -> {ds.name} / {ch} "
                             f"(target '{target}')")
                up(1.0)
                beat = asyncio.create_task(self._heartbeat(up))
                try:
                    await asyncio.to_thread(vs.run)       # returns when the input ends
                finally:
                    beat.cancel()
                self.ctx.log("video input ended", level="warning")
            except asyncio.CancelledError:
                if vs is not None:
                    await asyncio.to_thread(vs.close)
                raise
            except Exception as e:
                self.ctx.log(f"video stream error: {e!r} {getattr(e, '__cause__', '') or ''}",
                             level="warning")
            up(0.0)
            if self.cfg["input"] == "file":
                return
            restarts += 1
            self.ctx.emit("video.restarts_total", float(restarts), tags={"channel": ch})
            # back off harder if it keeps failing straight away
            quick = time.monotonic() - started < 30
            await asyncio.sleep(float(self.cfg["restart_delay_s"]) * (3 if quick else 1))

    async def _heartbeat(self, up) -> None:
        while True:
            await asyncio.sleep(10)
            up(1.0)
