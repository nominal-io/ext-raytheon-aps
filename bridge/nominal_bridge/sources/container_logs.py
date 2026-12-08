"""Follow other containers' logs (Sleet, Squall, skills, ...) through the Podman or Docker
API and send them to Nominal as a log channel. Off unless configured.

Reading another container's logs needs the container engine's socket mounted into the
bridge. That socket can also start, stop and change any container on the host, so only
mount it where your security policy allows. The bridge itself only reads logs.

    - name: kit-logs
      type: container_logs
      stream: obs
      socket: /run/container.sock        # where you mounted the Podman or Docker socket
      containers: [sleet, squall-rf, rf-fm-demod-skill, my-esm-skill]
      min_level: warning
"""
from __future__ import annotations

import asyncio
import json
import re
import struct
import time
from pathlib import Path
from urllib.parse import quote

from ..core import Source, register_source
from ..util import LEVELS, iso_to_ns, norm_level, now_ns

_ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
_LEVEL_WORD = re.compile(
    r"(?<![A-Za-z])\[?(TRACE|DEBUG|INFO|NOTICE|WARN(?:ING)?|ERR(?:OR)?|FATAL|CRIT(?:ICAL)?)\]?(?![A-Za-z])",
    re.I)


_PREFIX = re.compile(
    r"(?:\[?(?P<ts>\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:\.\d+)?Z?)\]?\s+)?"
    r"(?:\[?(?:TRACE|DEBUG|INFO|NOTICE|WARN(?:ING)?|ERR(?:OR)?|FATAL|CRIT(?:ICAL)?)\]?\s+)?",
    re.I)


def parse_line(line: str, default_level: str = "info") -> tuple[int | None, str, str, dict]:
    """One raw log line -> (timestamp ns or None, level, message, extra args).

    Understands JSON logs (tracing / structlog / zap style: level + message fields),
    Rust tracing text, spdlog "[info]" and plain "WARN ..." prefixes. Anything else keeps
    `default_level`."""
    text = _ANSI.sub("", line).strip()
    ts = None
    m = re.match(r"(\d{4}-\d\d-\d\dT\S+)\s+(.*)", text)   # engine timestamp prefix
    if m:
        ts, text = iso_to_ns(m.group(1)), m.group(2)
    if text.startswith("{"):
        try:
            doc = json.loads(text)
        except ValueError:
            doc = None
        if isinstance(doc, dict):
            level = norm_level(doc.get("level") or doc.get("lvl") or doc.get("severity"))
            fields = doc.get("fields") if isinstance(doc.get("fields"), dict) else {}
            msg = doc.get("message") or doc.get("msg") or fields.get("message") or text
            args = {k: str(v) for k, v in fields.items() if k != "message"
                    and isinstance(v, (str, int, float, bool))}
            if doc.get("target"):
                args["target"] = str(doc["target"])
            if not ts:
                ts = iso_to_ns(doc.get("timestamp") or doc.get("time") or doc.get("ts") or "")
            return ts, level or default_level, str(msg), dict(list(args.items())[:8])
    word = _LEVEL_WORD.search(text[:80])
    level = norm_level(word.group(1)) if word else None
    # drop the app's own timestamp and level prefix; both are kept as fields already
    m = _PREFIX.match(text)
    if m and m.end():
        if not ts and m.group("ts"):
            ts = iso_to_ns(m.group("ts").replace(" ", "T"))
        text = text[m.end():] or text
    return ts, level or default_level, text, {}


def demux(buf: bytearray) -> tuple[list[bytes], bytearray]:
    """Split the engine's multiplexed log stream (8-byte header: stream, 0, 0, 0,
    big-endian length) into payloads. Returns (payloads, unconsumed bytes)."""
    out = []
    while len(buf) >= 8 and buf[0] in (0, 1, 2) and buf[1:4] == b"\0\0\0":
        size = struct.unpack(">I", bytes(buf[4:8]))[0]
        if len(buf) < 8 + size:
            break
        out.append(bytes(buf[8:8 + size]))
        del buf[:8 + size]
    return out, buf


class _Http:
    """Just enough HTTP/1.1 over a unix socket for the engine API."""

    def __init__(self, socket_path: str):
        self.path = socket_path

    async def request(self, target: str):
        reader, writer = await asyncio.open_unix_connection(self.path)
        writer.write(f"GET {target} HTTP/1.1\r\nHost: engine\r\nAccept: */*\r\n\r\n".encode())
        await writer.drain()
        status = int((await reader.readline()).split()[1])
        headers = {}
        while (line := await reader.readline()) not in (b"\r\n", b"\n", b""):
            k, _, v = line.decode("latin-1").partition(":")
            headers[k.strip().lower()] = v.strip()
        return status, headers, reader, writer

    @staticmethod
    async def body_chunks(reader, headers):
        if "chunked" in headers.get("transfer-encoding", ""):
            while True:
                size = int((await reader.readline()).split(b";")[0].strip() or b"0", 16)
                if size == 0:
                    return
                yield await reader.readexactly(size)
                await reader.readline()
        else:
            while chunk := await reader.read(65536):
                yield chunk

    async def get_json(self, target: str):
        status, headers, reader, writer = await self.request(target)
        try:
            body = b"".join([c async for c in self.body_chunks(reader, headers)])
        finally:
            writer.close()
        return status, (json.loads(body) if body else None)


@register_source("container_logs")
class ContainerLogsSource(Source):
    DEFAULTS = {
        "stream": "obs",
        "socket": "/run/container.sock",
        "containers": [],
        "min_level": "warning",          # trace | debug | info | warning | error
        "default_level": "info",         # for lines with no recognisable level
        "channel": "containers.log",
        "exclude": [],                   # regexes; matching lines are dropped
        "max_lines_per_s": 20,           # per container; excess is counted, not sent
        "api_version": "v1.41",          # Docker API version; Podman serves it too
    }

    @classmethod
    def validate(cls, cfg):
        problems = super().validate(cfg)
        if not cfg.get("containers"):
            problems.append("list the containers to follow in `containers`")
        if not norm_level(cfg.get("min_level", "warning")):
            problems.append("min_level must be one of trace, debug, info, warning, error")
        for pat in cfg.get("exclude") or []:
            try:
                re.compile(pat)
            except re.error as e:
                problems.append(f"exclude pattern {pat!r}: {e}")
        return problems

    def __init__(self, name, cfg, ctx):
        super().__init__(name, cfg, ctx)
        self.floor = LEVELS[norm_level(self.cfg["min_level"])]
        self.default_level = norm_level(self.cfg["default_level"]) or "info"
        self.exclude = [re.compile(p) for p in self.cfg["exclude"] or []]
        self.http = _Http(self.cfg["socket"])
        self.sent: dict[str, int] = {}
        self.dropped: dict[str, int] = {}

    def handle(self, container: str, raw: str, bucket: dict) -> None:
        if not raw.strip():
            return
        ts, level, message, args = parse_line(raw, self.default_level)
        if LEVELS[level] < self.floor or any(p.search(message) for p in self.exclude):
            return
        now = time.monotonic()
        if now - bucket["t"] >= 1.0:
            bucket["t"], bucket["n"] = now, 0
        bucket["n"] += 1
        if bucket["n"] > int(self.cfg["max_lines_per_s"]):
            self.dropped[container] = self.dropped.get(container, 0) + 1
            return
        self.sent[container] = self.sent.get(container, 0) + 1
        self.ctx.log_entry(message[:4000], level=level, ts_ns=ts or now_ns(),
                           channel=self.cfg["channel"],
                           args={"container": container, "level": level, **args})

    async def follow(self, container: str) -> None:
        api = f"/{self.cfg['api_version']}/containers/{quote(container, safe='')}"
        warned = False
        while True:
            try:
                status, info = await self.http.get_json(f"{api}/json")
                if status == 404:
                    if not warned:
                        self.ctx.log(f"container '{container}' not found; will keep checking",
                                     level="warning")
                        warned = True
                    await asyncio.sleep(10)
                    continue
                tty = bool(((info or {}).get("Config") or {}).get("Tty"))
                since = int(time.time())
                status, headers, reader, writer = await self.http.request(
                    f"{api}/logs?follow=true&stdout=true&stderr=true&timestamps=true"
                    f"&since={since}")
                if status != 200:
                    writer.close()
                    raise ConnectionError(f"HTTP {status} reading logs")
                if warned:
                    self.ctx.log(f"following '{container}' again")
                warned = False
                self.ctx.log(f"following logs of '{container}'")
                buf, text = bytearray(), ""
                bucket = {"t": 0.0, "n": 0}
                try:
                    async for chunk in self.http.body_chunks(reader, headers):
                        if tty:
                            text += chunk.decode("utf-8", "replace")
                        else:
                            buf += chunk
                            frames, buf = demux(buf)
                            text += "".join(f.decode("utf-8", "replace") for f in frames)
                        *lines, text = text.split("\n")
                        for line in lines:
                            self.handle(container, line, bucket)
                finally:
                    writer.close()
                self.ctx.log(f"log stream of '{container}' ended (stopped or restarted); "
                             "reconnecting", level="warning")
            except asyncio.CancelledError:
                raise
            except (FileNotFoundError, PermissionError) as e:
                raise RuntimeError(
                    f"can't open the container socket {self.cfg['socket']} ({e.__class__.__name__})."
                    " Mount the Podman or Docker socket there; see docs/INTEGRATION.md") from e
            except Exception as e:
                self.ctx.log(f"'{container}': {e!r}; retrying in 5s", level="warning")
            await asyncio.sleep(5)

    async def _counters(self) -> None:
        while True:
            await asyncio.sleep(10)
            for c in self.cfg["containers"]:
                self.ctx.emit("containers.log_lines_total", float(self.sent.get(c, 0)),
                              tags={"container": c})
                self.ctx.emit("containers.log_lines_dropped_total",
                              float(self.dropped.get(c, 0)), tags={"container": c})

    async def run(self) -> None:
        if not Path(self.cfg["socket"]).exists():
            raise RuntimeError(f"container socket {self.cfg['socket']} not found. Mount the "
                               "Podman or Docker socket there; see docs/INTEGRATION.md")
        tasks = [asyncio.create_task(self.follow(c)) for c in self.cfg["containers"]]
        tasks.append(asyncio.create_task(self._counters()))
        try:
            await asyncio.gather(*tasks)
        finally:
            for t in tasks:
                t.cancel()
