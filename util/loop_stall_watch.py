# util/loop_stall_watch.py
# -*- coding: utf-8 -*-
"""메인 루프 멈춤 감지기 — 멈춘 순간 메인 스레드의 파이썬 스택을 로컬 파일에 남긴다.

배경 — 2026-12-16 16:09:45~16:10:19 메인 루프(Qt + asyncio 장비 제어) 약 32초 정지 → CH2 히터 워치독(D114) 갱신 끊김
  → PLC WD_ERR 래치·히터 정지. 원인(파일 창의 NAS 폴더 확인)을 로그 대조로 겨우 찾았다. 재발하면 원인이 바로 남게 한다.

동작
  - 루프가 0.5초마다 하트비트(time.monotonic)를 갱신한다(loop.call_later 사슬 — 루프가 멈추면 갱신도 멈춘다).
  - 데몬 스레드(LoopStallWatch)가 0.25초마다 확인해 LOOP_STALL_WARN_S(기본 3초) 이상 갱신이 없으면
    그 순간 sys._current_frames() 로 메인 스레드 스택을 떠서 LOG_ROOT_DIR\\CH1&2_Server\\loop_stall_YYYYMMDD.log 에
    '감시 스레드가 직접' 쓴다(루프가 멈춰 있으므로 루프를 거치지 않는다). 한 번의 멈춤에 스택은 1회만.
  - 루프가 다시 돌면 첫 하트비트에서 "메인 루프 N.N초 멈춤 (스택: 파일명)" 1줄을 log 콜백으로 남긴다
    (main.py 가 서버 로그 + 공정 로그 흐름으로 보낸다).
  - 감시는 루프나 PLC 를 막지 않는다: 루프 쪽 일은 타임스탬프 갱신뿐, 파일 쓰기는 감시 스레드에서만.
  - 한계: 메인 스레드가 GIL 을 쥔 채 C 코드에서 막히면 감시 스레드도 그동안 못 돈다(풀린 뒤 기록되며 스택은 그 시점 것).
    파이썬의 파일·소켓 호출과 PySide6 의 대부분 호출은 막히는 동안 GIL 을 놓는다.
"""
from __future__ import annotations

import asyncio
import os
import sys
import threading
import time
import traceback
from datetime import datetime
from pathlib import Path
from typing import Callable, Optional

HEARTBEAT_S = 0.5
CHECK_S = 0.25


def _cfg(key: str, default):
    try:
        from lib import config_common as cfgc
        return getattr(cfgc, key, default)
    except Exception:
        return default


def stall_log_dir() -> Path:
    return Path(str(_cfg("LOG_ROOT_DIR", r"C:\VanaM_Logs\CH1&2"))) / "CH1&2_Server"


class LoopStallWatch:
    def __init__(self, loop: asyncio.AbstractEventLoop, *, warn_s: float = 3.0,
                 log: Optional[Callable[[str], None]] = None,
                 out_dir: Optional[Path] = None,
                 main_thread_id: Optional[int] = None):
        self._loop = loop
        self._warn_s = max(0.5, float(warn_s))
        self._log = log
        self._out_dir = out_dir
        self._main_tid = main_thread_id if main_thread_id is not None else threading.main_thread().ident
        self._hb = time.monotonic()
        self._lock = threading.Lock()
        # 감시 스레드가 기록한 멈춤 — (하트비트 마지막 시각, 파일 이름). 루프가 다시 돌면 루프 쪽이 비운다.
        self._pending: Optional[tuple[float, str]] = None
        self._stop = threading.Event()
        self._handle: Optional[asyncio.TimerHandle] = None
        self._thread: Optional[threading.Thread] = None
        self.stall_count = 0          # 스택을 기록한 멈춤 수(테스트·진단용)

    # ── 루프 쪽 ──
    def _beat(self) -> None:
        now = time.monotonic()
        pending = None
        with self._lock:
            last = self._hb
            self._hb = now
            if self._pending is not None:
                pending, self._pending = self._pending, None
        if pending is not None:
            dur = now - pending[0]
            self._emit(f"메인 루프 {dur:.1f}초 멈춤 (스택: {pending[1]})")
        elif now - last >= self._warn_s + HEARTBEAT_S:
            # 감시 스레드가 못 돈 경우(GIL 을 쥔 채 멈춤 등) — 스택은 없지만 멈춤 사실은 남긴다
            self._emit(f"메인 루프 {now - last - HEARTBEAT_S:.1f}초 멈춤 (스택: 기록 못함)")
        if not self._stop.is_set():
            try:
                self._handle = self._loop.call_later(HEARTBEAT_S, self._beat)
            except Exception:
                self._handle = None

    def _emit(self, msg: str) -> None:
        try:
            if self._log:
                self._log(msg)
        except Exception:
            pass

    # ── 감시 스레드 ──
    def _watch(self) -> None:
        while not self._stop.wait(CHECK_S):
            try:
                with self._lock:
                    hb, already = self._hb, self._pending is not None
                if already:
                    continue
                gap = time.monotonic() - hb
                if gap < self._warn_s:
                    continue
                # 먼저 '이번 멈춤은 기록함' 표시(파일 이름은 날짜로 정해진다) → 그다음 기록.
                # 기록하는 사이 루프가 다시 돌아도 복구 로그가 이 파일 이름을 가리킨다.
                name = self._file_path().name
                with self._lock:
                    if self._hb != hb:          # 그사이 루프가 돌았으면 이번 멈춤은 이미 끝난 것
                        continue
                    self._pending = (hb, name)
                    self.stall_count += 1
                res = self._write_stack(gap)
                if res != name:                 # 기록 실패 — 복구 로그가 없는 파일을 가리키지 않게
                    with self._lock:
                        if self._pending is not None and self._pending[0] == hb:
                            self._pending = (hb, res)
            except Exception:
                pass

    def _file_path(self) -> Path:
        d = self._out_dir or stall_log_dir()
        return d / f"loop_stall_{datetime.now().strftime('%Y%m%d')}.log"

    def _write_stack(self, gap: float) -> str:
        try:
            frame = sys._current_frames().get(self._main_tid)
            stack = "".join(traceback.format_stack(frame)) if frame is not None else "(메인 스레드 프레임 없음)\n"
        except Exception as e:
            stack = f"(스택을 얻지 못함: {e!r})\n"
        try:
            p = self._file_path()
            p.parent.mkdir(parents=True, exist_ok=True)
            with open(p, "a", encoding="utf-8") as f:
                f.write(f"===== {datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]} "
                        f"메인 루프 {gap:.1f}초째 응답 없음 (pid {os.getpid()}) — 메인 스레드 스택 =====\n")
                f.write(stack)
                f.write("\n")
            return p.name
        except Exception as e:
            return f"(파일 기록 실패: {e!r})"

    # ── 공개 ──
    def start(self) -> None:
        self._hb = time.monotonic()
        self._handle = self._loop.call_later(HEARTBEAT_S, self._beat)
        self._thread = threading.Thread(target=self._watch, name="LoopStallWatch", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        try:
            if self._handle is not None:
                self._handle.cancel()
        except Exception:
            pass


_INSTANCE: Optional[LoopStallWatch] = None


def start_loop_stall_watch(loop: asyncio.AbstractEventLoop, *,
                           log: Optional[Callable[[str], None]] = None) -> Optional[LoopStallWatch]:
    """LOOP_STALL_WATCH_ENABLED 이 참이면 시작한다. 메인 스레드(루프 스레드)에서 불러야 한다. 예외를 내지 않는다."""
    global _INSTANCE
    import logging
    lg = logging.getLogger("loop_stall_watch")
    try:
        if not bool(_cfg("LOOP_STALL_WATCH_ENABLED", True)):
            lg.warning("메인 루프 멈춤 감지 꺼짐 (LOOP_STALL_WATCH_ENABLED=false)")
            return None
        warn_s = float(_cfg("LOOP_STALL_WARN_S", 3.0))
        w = LoopStallWatch(loop, warn_s=warn_s, log=log, main_thread_id=threading.get_ident())
        w.start()
        _INSTANCE = w
        lg.info("메인 루프 멈춤 감지 시작 (기준 %.1f초, 기록 %s)", w._warn_s, stall_log_dir())
        return w
    except Exception as e:
        lg.warning("메인 루프 멈춤 감지를 시작하지 못함: %r", e)
        return None


def stop_loop_stall_watch() -> None:
    global _INSTANCE
    try:
        if _INSTANCE:
            _INSTANCE.stop()
    except Exception:
        pass
    _INSTANCE = None
