"""Live video: config validation and frame conversion (no network, no GStreamer needed)."""
import numpy as np

from nominal_bridge import video
from nominal_bridge.sources.frames import UdpFrameSource as UdpFrames
from nominal_bridge.sources.video_stream import VideoStreamSource


def _vs(**kw):
    cfg = {"name": "v", "type": "video_stream", "stream": "sensor", **kw}
    return VideoStreamSource.validate(cfg)


def test_video_stream_needs_channel_and_port():
    p = _vs(input="udp_mpegts")
    assert any("channel" in x for x in p) and any("port" in x for x in p)
    assert _vs(input="udp_mpegts", port=5600, channel="tower.eo.video") == []


def test_video_stream_input_specific_keys():
    assert any("url" in x for x in _vs(input="rtsp", channel="c"))
    assert any("path" in x for x in _vs(input="file", channel="c"))
    assert any("input must be" in x for x in _vs(input="hdmi", channel="c"))
    assert any("codec" in x for x in _vs(input="test", channel="c", codec="mjpeg"))
    assert _vs(input="test", channel="c") == []


def test_frames_video_block_needs_channel_and_even_size():
    base = {"name": "f", "type": "udp_frames", "stream": "sensor", "port": 1,
            "width": 321, "height": 240, "pixel_format": "rgb8"}
    p = UdpFrames.validate({**base, "video": {}})
    assert any("channel" in x for x in p) and any("even width" in x for x in p)
    assert UdpFrames.validate({**base, "width": 320, "video": {"channel": "c"}}) == []


def test_to_rgb_formats():
    mono = np.arange(12, dtype=np.uint8).reshape(3, 4)
    out = np.frombuffer(video.to_rgb(mono, "mono8", 255), np.uint8).reshape(3, 4, 3)
    assert (out[:, :, 0] == mono).all() and (out[:, :, 2] == mono).all()

    bgr = np.zeros((2, 2, 3), np.uint8)
    bgr[:, :, 0] = 200  # blue
    out = np.frombuffer(video.to_rgb(bgr, "bgr8", 255), np.uint8).reshape(2, 2, 3)
    assert (out[:, :, 2] == 200).all() and (out[:, :, 0] == 0).all()

    m16 = np.linspace(1000, 2000, 64, dtype=np.uint16).reshape(8, 8)
    out = np.frombuffer(video.to_rgb(m16, "mono16le", 65535), np.uint8).reshape(8, 8, 3)
    assert out.min() <= 2 and out.max() >= 253  # stretched to the frame's own range
