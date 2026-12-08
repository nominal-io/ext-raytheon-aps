"""Bridge logs and container logs reaching the sinks as log lines."""
import asyncio
import json
import struct

import pytest

from nominal_bridge import Source, register_source, runner
from nominal_bridge.core import MemorySink
from nominal_bridge.sources.container_logs import demux, parse_line


# ── parsing real lines from the kit's containers ─────────────────────────────
def test_parse_squall_json():
    line = ('2026-11-19T01:43:03.165Z {"timestamp":"2026-11-19T01:43:03.165Z","level":"WARN",'
            '"fields":{"message":"send exceeded threshold","name":"squall-rf","duration_ms":1.2},'
            '"target":"squall_framework"}')
    ts, level, msg, args = parse_line(line)
    assert level == "warning" and msg == "send exceeded threshold"
    assert args["name"] == "squall-rf" and args["target"] == "squall_framework"
    assert ts and ts % 1_000_000_000 == 165_000_000


def test_parse_rust_tracing_with_colour():
    line = ("\x1b[2m2026-11-19T01:37:42.577090Z\x1b[0m \x1b[33m WARN\x1b[0m "
            "\x1b[2msupercell::sim\x1b[0m\x1b[2m:\x1b[0m sim.tick overrun")
    ts, level, msg, _ = parse_line(line)
    assert level == "warning" and "\x1b" not in msg and ts
    assert msg == "supercell::sim: sim.tick overrun"


def test_parse_spdlog_and_plain():
    ts, level, msg, _ = parse_line("2026-11-19T21:12:20.524 [info] Commanded RF MEL Operate state")
    assert (level, msg) == ("info", "Commanded RF MEL Operate state") and ts
    assert parse_line("[2026-11-19 01:43:05.647] [error] SquallGrpcClient AddDataDestination "
                      "failed: no dynamic UDP destination slots are available")[1] == "error"
    assert parse_line("2026-11-19T01:43:03.563 [warning] Publishing ServiceStatus "
                      "state=DEGRADED")[1] == "warning"
    assert parse_line("plain line with no level", "info")[1] == "info"
    assert parse_line("Information about INFORMED users")[1] == "info"


def test_demux_frames():
    frame = lambda s, b: bytes([s, 0, 0, 0]) + struct.pack(">I", len(b)) + b   # noqa: E731
    buf = bytearray(frame(1, b"one\n") + frame(2, b"two\n") + frame(1, b"par"))
    out, rest = demux(buf[:-1])               # last frame incomplete
    assert out == [b"one\n", b"two\n"] and len(rest) == 10


# ── the bridge's own logs ────────────────────────────────────────────────────
@register_source("noisy_test_source")
class Noisy(Source):
    DEFAULTS = {"stream": "sensor"}

    async def run(self):
        self.ctx.log("connected")
        self.ctx.log("couloir refused the destination; retrying")
        self.ctx.log("debug detail", level="debug")


def _run(cfg, tmp_path, duration=None):
    sink = MemorySink()
    cfg = {"plugins": [], "capture_dir": str(tmp_path), **cfg}
    asyncio.run(runner.run(cfg, sinks=[sink], duration_s=duration))
    return sink


def test_bridge_logs_reach_the_sinks(tmp_path):
    sink = _run({"sources": [{"name": "n", "type": "noisy_test_source"}],
                 "health": {"stream": "obs"}}, tmp_path)
    mine = [l for l in sink.logs if l.args.get("source") == "n"]
    assert [(l.level, l.message) for l in mine] == [
        ("info", "[n] connected"),
        ("warning", "[n] couloir refused the destination; retrying"),   # level guessed
        ("info", "[n] finished")]                                       # debug filtered out
    assert {(l.channel, l.stream) for l in sink.logs} == {("bridge.log", "obs")}
    assert all(l.printed for l in sink.logs)


def test_bridge_logs_can_be_turned_off_or_filtered(tmp_path):
    off = _run({"sources": [{"name": "n", "type": "noisy_test_source"}],
                "health": {"stream": "obs"}, "logs": {"enabled": False}}, tmp_path)
    assert off.logs == []
    warn = _run({"sources": [{"name": "n", "type": "noisy_test_source"}],
                 "logs": {"stream": "obs", "min_level": "warning"}}, tmp_path)
    assert [l.message for l in warn.logs] == ["[n] couloir refused the destination; retrying"]


# ── container logs end to end against a fake engine socket ───────────────────
async def _fake_engine(path, lines, tty=False):
    async def handle(reader, writer):
        req = (await reader.readline()).decode()
        while (await reader.readline()) not in (b"\r\n", b""):
            pass
        target = req.split()[1]
        if target.endswith("/json"):
            if "missing" in target:
                writer.write(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
            else:
                body = json.dumps({"Config": {"Tty": tty}}).encode()
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n" % len(body) + body)
        else:
            writer.write(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
            for line in lines:
                payload = line.encode() + b"\n"
                if not tty:
                    payload = b"\x01\0\0\0" + struct.pack(">I", len(payload)) + payload
                writer.write(b"%x\r\n" % len(payload) + payload + b"\r\n")
            await writer.drain()
            await asyncio.sleep(0.3)
            writer.write(b"0\r\n\r\n")
        await writer.drain()
        writer.close()
    return await asyncio.start_unix_server(handle, path)


@pytest.mark.parametrize("tty", [False, True])
def test_container_logs_end_to_end(tmp_path, tty):
    import tempfile, os
    sock = os.path.join(tempfile.mkdtemp(prefix="eng"), "s.sock")   # short path for AF_UNIX
    lines = [
        '{"level":"INFO","fields":{"message":"pipeline starting"}}',
        '{"level":"WARN","fields":{"message":"send exceeded threshold"}}',
        "[2026-11-19 01:43:05.647] [error] AddDataDestination failed: no dynamic UDP destination slots are available",
        "2026-11-19T01:43:03.563 [warning] Publishing ServiceStatus state=DEGRADED",
    ] + ["[warning] flood"] * 30

    async def main():
        server = await _fake_engine(sock, lines, tty)
        sink = MemorySink()
        cfg = {"plugins": [], "capture_dir": str(tmp_path), "sources": [{
            "name": "kit-logs", "type": "container_logs", "socket": sock,
            "containers": ["rf-fm-demod-skill", "missing"], "exclude": ["threshold"],
            "max_lines_per_s": 5}]}
        await runner.run(cfg, sinks=[sink], duration_s=1.2)
        server.close()
        return sink
    sink = asyncio.run(main())
    got = [(l.level, l.message) for l in sink.logs
           if l.channel == "containers.log" and l.args.get("container") == "rf-fm-demod-skill"]
    assert got[:2] == [
        ("error", "AddDataDestination failed: no dynamic UDP destination slots are available"),
        ("warning", "Publishing ServiceStatus state=DEGRADED")]
    assert len(got) <= 5 * 2                   # rate limit held (≤ 2 one-second windows)
    assert not any("pipeline starting" in m or "threshold" in m for _, m in got)
    bridge_lines = [l.message for l in sink.logs if l.channel == "bridge.log"]
    assert bridge_lines == []                  # no health/log stream configured
