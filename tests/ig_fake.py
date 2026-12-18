# -*- coding: utf-8 -*-
"""테스트 공용: 가짜 IG(MOXA TCP) 서버와 빠른 IG 설정.

- 'SIG 1' / 'SIG 0' → 'OK' (sig_reply=None 이면 무응답)
- 'RDI' → script 에서 하나씩 꺼낸다. 항목이
    · 문자열: 그대로 응답 (예 "1.2x10e-5", "IG OFF")
    · None: 무응답(그 회차 타임아웃)
  script 가 비면 default 응답. respond(fn) 을 주면 fn(cmd) 가 응답(None = 무응답)을 정한다.
- 받은 명령(시각 포함), 동시 접속 수 최대값, 누적 접속 수를 기록한다.
"""
from __future__ import annotations

import asyncio
import contextlib
import time
from types import SimpleNamespace
from typing import Callable, Optional

FAST_IG_CFG = dict(
    IG_TIMEOUT_MS=400, IG_GAP_MS=10, IG_FIRST_READ_DELAY_MS=50, IG_POLLING_INTERVAL_MS=50,
    IG_WAIT_TIMEOUT=10, IG_RECONNECT_BACKOFF_START_MS=50, IG_RECONNECT_BACKOFF_MAX_MS=200,
    IG_WATCHDOG_INTERVAL_MS=50, IG_CONNECT_TIMEOUT_S=1.0, IG_DRAIN_TIMEOUT_S=1.0,
    IG_INACTIVITY_REOPEN_S=0.0, IG_REIGNITE_MAX_ATTEMPTS=3, IG_REIGNITE_BACKOFF_MS=[50, 50, 50],
    IG_TX_EOL=b"\r", IG_SKIP_ECHO=True,
)


def fast_cfg(**over) -> SimpleNamespace:
    """빠른 IG 설정(테스트용). 키워드로 덮어쓴다."""
    d = dict(FAST_IG_CFG)
    d.update(over)
    return SimpleNamespace(**d)


class FakeIGServer:
    """가짜 IG TCP 서버. 명령 기록·동시 접속 수를 남긴다."""

    def __init__(self, script: Optional[list] = None, default: Optional[str] = "5.0x10e-5",
                 respond: Optional[Callable[[str], Optional[str]]] = None,
                 sig_reply: Optional[str] = "OK") -> None:
        self.script = list(script or [])
        self.default = default
        self.respond = respond
        self.sig_reply = sig_reply
        self.cmds: list[tuple[float, str]] = []   # (monotonic, 명령)
        self.open = 0
        self.max_open = 0
        self.total = 0
        self.closed = 0
        self.srv = None
        self.port = 0
        self.gauge_on = False
        self._writers: list = []

    @property
    def lines(self) -> list[str]:
        """받은 명령 문자열만."""
        return [c for _, c in self.cmds]

    def _reply(self, s: str) -> Optional[str]:
        if self.respond is not None:
            return self.respond(s)
        if s.startswith("SIG"):
            self.gauge_on = s.endswith("1")
            return self.sig_reply
        if s == "RDI":
            if self.script:
                return self.script.pop(0)
            return self.default if self.gauge_on or self.default is None else "IG OFF"
        return None

    async def _handle(self, reader, writer) -> None:
        self.open += 1
        self.total += 1
        self.max_open = max(self.max_open, self.open)
        self._writers.append(writer)
        try:
            while True:
                line = await reader.readuntil(b"\r")
                s = line.decode("ascii", "ignore").strip().upper()
                self.cmds.append((time.monotonic(), s))
                r = self._reply(s)
                if r is not None:
                    writer.write((r + "\r").encode())
                    await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError, asyncio.CancelledError):
            pass
        finally:
            self.open -= 1
            self.closed += 1
            with contextlib.suppress(Exception):
                writer.close()

    async def start(self) -> "FakeIGServer":
        self.srv = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self.srv.sockets[0].getsockname()[1]
        return self

    async def stop(self) -> None:
        for w in list(self._writers):
            with contextlib.suppress(Exception):
                w.close()
        if self.srv:
            self.srv.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self.srv.wait_closed(), 2.0)


async def drain_events(ig, into: list, stop: asyncio.Event) -> None:
    """ig.events() 를 into 에 모은다(테스트용 구독자). stop 이 켜지면 끝낸다."""
    async def _consume() -> None:
        async for ev in ig.events():
            into.append(ev)

    t = asyncio.create_task(_consume())
    try:
        await stop.wait()
        await asyncio.sleep(0.05)
    finally:
        t.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await t
        bt = getattr(ig, "_event_broadcast_task", None)
        if bt is not None and not bt.done():
            bt.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await bt
