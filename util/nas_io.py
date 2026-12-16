# util/nas_io.py
# -*- coding: utf-8 -*-
"""NAS·구글 드라이브 같은 네트워크 경로 전용 실행기(NasIO).

배경 — 2026-12-16 16:09:45~16:10:19 메인 루프 약 32초 정지 → CH2 히터 워치독(D114) 갱신 끊김 → WD_ERR 래치.
  네트워크 경로(\\\\VanaM_NAS\\..., G:\\...)는 NAS 가 응답하지 않으면 exists/open/scandir 한 번이 윈도우 네트워크
  타임아웃(수십 초)만큼 막힌다. 이런 호출이 PLC I/O 와 같은 기본 실행기(AppIO 32)를 쓰면, 막힌 스레드가 쌓일수록
  PLC I/O 가 쓸 스레드가 줄어든다. 그래서 네트워크 경로 호출은 이 전용 실행기에서만 돌린다.

규칙
  - 동시에 도는 호출은 NAS_IO_MAX_WORKERS(기본 4)개까지. 모두 일하는 중(= 네트워크에서 막혀 있을 가능성이 큼)이면
    줄 세우지 않고 즉시 NasBusyError("NAS 응답 없음 …")로 실패한다. 줄을 세우면 앞 호출이 풀릴 때까지 뒤가 모두 밀린다.
  - NasBusyError 는 TimeoutError 의 하위 클래스다. 기존 호출부의 `except asyncio.TimeoutError` 가 그대로 잡으므로
    로봇 응답(오류 코드·문구)은 타임아웃과 같게 나간다.
  - timeout 이 지나면 기다리기만 멈춘다(스레드는 강제로 끝낼 수 없다). 그 호출은 실제로 끝날 때까지 '일하는 중'으로
    센다 — 그래야 막힌 호출 수를 정확히 알고 포화 판정을 할 수 있다.
  - 한도는 묶음(pool)별로 따로 센다: "nas"(\\\\VanaM_NAS 레시피 읽기·폴더 스캔·존재 확인, 기본)와
    "gdrive"(G: 구글 드라이브 쓰기 — Calib CSV·Process_log 엑셀). G: 가 멈춰 쓰기가 몇 개 막혀 있어도
    정상인 NAS 의 로봇 START/GET_RECIPE 레시피 읽기가 "NAS 응답 없음"으로 거절되지 않게 한다.
  - 호출마다 데몬 스레드(이름 NasIO-N) 1개. ThreadPoolExecutor 워커는 프로그램 종료 때 join 되므로 네트워크에서
    막힌 워커가 종료를 수십 초 붙잡을 수 있다 — 데몬 스레드는 종료를 막지 않는다. 호출 빈도(레시피 읽기·폴더
    스캔·로그 폴더 확인)가 낮아 스레드 생성 비용은 문제가 되지 않는다.
"""
from __future__ import annotations

import asyncio
import itertools
import threading
from concurrent.futures import Future
from typing import Any, Callable, Optional, TypeVar

T = TypeVar("T")

_DEFAULT_WORKERS = 4


class NasBusyError(TimeoutError):
    """NasIO 호출이 상한만큼 모두 일하는 중 — 네트워크 경로가 응답하지 않는 것으로 보고 즉시 실패."""


_lock = threading.Lock()
_inflight: dict = {}                 # pool → 지금 돌고 있는(막혀 있는) 호출 수
_override_workers: Optional[int] = None
_seq = itertools.count(1)
POOL_NAS = "nas"
POOL_GDRIVE = "gdrive"


def max_workers() -> int:
    if _override_workers is not None:
        return _override_workers
    try:
        from lib import config_common as cfgc
        n = int(getattr(cfgc, "NAS_IO_MAX_WORKERS", _DEFAULT_WORKERS))
    except Exception:
        n = _DEFAULT_WORKERS
    return max(1, min(16, n))


def inflight(pool: str = POOL_NAS) -> int:
    """지금 그 묶음에서 돌고 있는(또는 막혀 있는) 호출 수."""
    with _lock:
        return int(_inflight.get(pool, 0))


def submit(fn: Callable[..., T], *args: Any, pool: str = POOL_NAS, **kwargs: Any) -> "Future[T]":
    """concurrent.futures.Future 를 돌려준다(루프 밖·동기 코드에서도 쓸 수 있음). 그 묶음이 포화면 즉시 NasBusyError."""
    limit = max_workers()
    with _lock:
        n = int(_inflight.get(pool, 0))
        if n >= limit:
            raise NasBusyError(f"NAS 응답 없음 (NasIO[{pool}] {limit}개 모두 대기 중)")
        _inflight[pool] = n + 1

    cf: "Future[T]" = Future()

    def _release() -> None:
        with _lock:
            _inflight[pool] = max(0, int(_inflight.get(pool, 0)) - 1)

    def _run() -> None:
        try:
            if not cf.set_running_or_notify_cancel():
                return
            try:
                res = fn(*args, **kwargs)
            except BaseException as e:  # noqa: BLE001 — 호출부로 그대로 넘긴다
                cf.set_exception(e)
            else:
                cf.set_result(res)
        finally:
            _release()

    try:
        threading.Thread(target=_run, name=f"NasIO-{pool}-{next(_seq)}", daemon=True).start()
    except Exception:
        _release()
        raise
    return cf


async def run_nas(fn: Callable[..., T], *args: Any, timeout: Optional[float] = None,
                  pool: str = POOL_NAS, **kwargs: Any) -> T:
    """fn(*args, **kwargs) 를 NasIO 스레드에서 돌리고 기다린다.

    - 포화: 즉시 NasBusyError (TimeoutError 하위)
    - timeout 초과: asyncio.TimeoutError (기다리기만 멈춤, 호출은 끝날 때까지 점유)
    - fn 의 예외는 그대로 올라온다
    """
    fut = asyncio.wrap_future(submit(fn, *args, pool=pool, **kwargs))
    if timeout is None:
        return await fut
    return await asyncio.wait_for(fut, timeout=float(timeout))


_last_fallback_warn = 0.0


def _warn_fallback(pool: str, e: BaseException) -> None:
    """포화로 기본 실행기(AppIO, PLC I/O 공유)로 넘어갈 때 — 60초에 1번 경고."""
    global _last_fallback_warn
    import time
    now = time.monotonic()
    if now - _last_fallback_warn < 60.0:
        return
    _last_fallback_warn = now
    try:
        import logging
        logging.getLogger("nas_io").warning("%s → 이번 기록은 기본 실행기로 (NasIO[%s] 사용 중 %d)",
                                             e, pool, inflight(pool))
    except Exception:
        pass


async def run_nas_or_default(fn: Callable[..., T], *args: Any, pool: str = POOL_GDRIVE) -> T:
    """버리면 안 되는 쓰기(공정 요약 행 등)용 — NasIO 에서 돌리되, 포화면 예전 경로(루프 기본 실행기)로 돌린다.
    기다림 상한 없음(예전과 같음)."""
    try:
        cf = submit(fn, *args, pool=pool)
    except NasBusyError as e:
        _warn_fallback(pool, e)
        return await asyncio.get_running_loop().run_in_executor(None, lambda: fn(*args))
    return await asyncio.wrap_future(cf)


def _set_workers_for_tests(n: Optional[int]) -> None:
    """테스트 전용: 상한을 바꾼다(None = 설정값)."""
    global _override_workers
    _override_workers = None if n is None else max(1, int(n))
