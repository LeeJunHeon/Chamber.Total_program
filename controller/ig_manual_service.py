# -*- coding: utf-8 -*-
"""IG(이온게이지) 수동 ON/OFF + 실시간 압력 — 채널당 1개.

원칙
- 공정이 항상 우선. 수동은 그 IG 를 아무도 안 쓸 때만 켠다.
- 공정·Plasma Cleaning·TSP 가 IG 를 쓰려 하면(AsyncIG.start() / 임시 TCP SIG 0) device/ig.py 의 수동 점유 관문이
  이 서비스의 release 를 부른다 → 폴링 중지 → cleanup(SIG 0 + 연결 종료) → 점유 해제. 상한을 넘기면 TCP 강제 종료.
- 수동 전용 AsyncIG 인스턴스를 세션마다 새로 만든다(공유 ig1/ig2 와 이벤트 큐가 분리 — 공정 로그·DataLogger 에 안 섞임).
- 로그는 log_side(화면 + SYSTEM 로그)로 ON / OFF / 자동 OFF 사유 / 첫 압력만. 폴링 값은 남기지 않는다.
- 내부 예외는 밖으로 올리지 않는다(수동 OFF 로 떨어뜨리고 로그).

상태(state): off / starting / on / stopping / auto_off / unconfirmed.
표시용 status() 는 그때그때 '공정 사용 중(in_use)' 여부를 함께 계산한다.
"""
from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional

from lib import config_common as cfgc
from device import ig as ig_mod
from device.ig import AsyncIG

# 상태 → 화면 문구
STATE_TEXT = {
    "off": "OFF",
    "starting": "켜는 중",
    "on": "ON",
    "stopping": "끄는 중",
    "in_use": "공정 사용 중",
    "auto_off": "자동 OFF",
    "unconfirmed": "OFF 미확인",
}

_logger = logging.getLogger(__name__)

MV_FAIL_LIMIT = 3          # Main Valve 읽기 연속 실패 허용 횟수(지시 고정값)
SIG1_ATTEMPTS = 3          # SIG 1 시도 횟수(재시도 2회)
OFF_CONFIRM_ATTEMPTS = 2   # SIG 0 뒤 RDI 로 'IG OFF' 확인 시도(1회 재시도)


def _c(key: str, default: Any) -> Any:
    """config_common 값을 매번 읽는다(설정 적용 즉시 반영)."""
    return getattr(cfgc, key, default)


def _cf(key: str, default: float) -> float:
    try:
        return float(_c(key, default))
    except (TypeError, ValueError):
        return float(default)


def parse_pressure(line: str) -> Optional[float]:
    """RDI 응답 → Torr. '1.2x10e-5' 형식. 숫자가 아니면 None."""
    s = (line or "").strip().lower().replace("x10e", "e")
    try:
        return float(s)
    except ValueError:
        return None


class IgManualService:
    """채널 1개의 IG 수동 제어. start/shutdown/status/add_listener 형태(ThicknessService 와 같음)."""

    def __init__(
        self,
        ch: int,
        *,
        shared_ig: AsyncIG,
        cfg_mod: Any,
        busy_reason: Callable[[], Optional[str]],
        read_bit: Optional[Callable[[str], Awaitable[Any]]],
        log_side: Callable[[str], None],
        log_chamber: Callable[[str], None],
        ig_factory: Optional[Callable[..., AsyncIG]] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """ch: 1/2. shared_ig: 공유 ig1/ig2(읽기만). busy_reason(): 공정/PC/TSP 사용 중이면 사유 문자열.
        read_bit(key): PLC 비트 읽기(없으면 None → Main Valve 확인 불가). log_side: 화면+SYSTEM 로그, log_chamber: 챔버 로그."""
        self.ch = int(ch)
        self.shared_ig = shared_ig
        self.cfg_mod = cfg_mod
        self._busy_reason = busy_reason
        self._read_bit = read_bit
        self._log_side = log_side
        self._log_chamber = log_chamber
        self._factory = ig_factory or (lambda **kw: AsyncIG(**kw))
        self._now = clock

        self.state: str = "off"
        self.reason: str = ""
        self.reason_red: bool = False
        self.pressure: Optional[float] = None
        self.read_at: Optional[float] = None

        self._ig: Optional[AsyncIG] = None          # 현재 세션 수동 인스턴스
        self._task: Optional[asyncio.Task] = None   # 세션(ON 폴링) 또는 OFF 작업
        self._mon_task: Optional[asyncio.Task] = None
        self._listeners: List[Callable[[dict], None]] = []
        self._last_pub: Optional[dict] = None
        self._stopping = False
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._throttle: Dict[str, float] = {}

    # ═══════════════════════ 공개 API ═══════════════════════
    def start(self, loop: Optional[asyncio.AbstractEventLoop] = None) -> None:
        """표시 갱신 태스크(1초)를 띄운다. loop 를 주면 그 루프에(MainWindow 는 루프가 돌기 전에 생성된다)."""
        lp = loop
        if lp is None:
            try:
                lp = asyncio.get_running_loop()
            except RuntimeError:
                lp = asyncio.get_event_loop()
        self._loop = lp
        if self._mon_task is None or self._mon_task.done():
            self._stopping = False
            self._mon_task = lp.create_task(self._monitor(), name=f"CH{self.ch}IgManualMonitor")

    async def shutdown(self, timeout: float = 3.0) -> None:
        """프로그램 종료: 수동 ON 이면 SIG 0 + 연결 종료(상한 timeout). 넘기면 강제 종료. 예외를 올리지 않는다."""
        self._stopping = True
        m, self._mon_task = self._mon_task, None
        if m is not None and not m.done():
            m.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await m
        ig = self._ig
        if ig is None:
            return
        try:
            sent = await asyncio.wait_for(self._shutdown_off(ig), timeout=float(timeout))
            if sent:
                self._log("프로그램 종료 — 수동 IG 에 SIG 0 보내고 연결 종료(꺼짐 확인은 안 함)")
            else:
                self._log("⚠ 프로그램 종료 — 수동 IG SIG 0 송신 실패(OFF 미확인 — 게이지 전면 확인)")
        except (asyncio.TimeoutError, Exception) as e:
            self._force_ig(ig, f"종료 정리 {type(e).__name__}", handover=False)
        finally:
            ig_mod.unregister_manual_claim(ig)
            ig_mod.silence_instance(ig)
            self._ig = None

    def status(self) -> dict:
        """화면용 상태 dict(그때그때 계산 — 공정 사용 중 여부·압력·읽은 지 n초·버튼 활성)."""
        now = self._now()
        busy = self._safe_busy_reason()
        shared_active = self._shared_active()
        st = self.state
        reason = self.reason
        red = self.reason_red
        p, at = self.pressure, self.read_at
        source = "manual" if st in ("on", "starting", "stopping") else None
        manual_active = self._ig is not None
        if not manual_active and (busy or shared_active):
            st = "in_use"
            reason = busy or "다른 곳에서 IG 사용 중"
            red = False
            sp, sat = self._shared_pressure()
            stale = _cf("IG_MANUAL_NO_REPLY_OFF_S", 30.0)
            if sp is not None and sat is not None and (now - sat) <= stale:
                p, at, source = sp, sat, "shared"
            else:
                p, at, source = None, None, "shared"
        elif not manual_active and st in ("on", "starting", "stopping"):
            st = "off"
        if source is None:
            p, at = None, None
        age = (now - at) if (at is not None) else None
        return {
            "ch": self.ch,
            "state": st,
            "state_text": STATE_TEXT.get(st, st) + (f"({reason})" if st == "auto_off" and reason else ""),
            "pressure": p,
            "age_s": age,
            "reason": reason,
            "reason_red": bool(red),
            "can_on": st in ("off", "auto_off", "unconfirmed"),
            "can_off": st not in ("in_use", "starting", "stopping"),
            "source": source,
        }

    def add_listener(self, cb: Callable[[dict], None]) -> None:
        if cb not in self._listeners:
            self._listeners.append(cb)

    def remove_listener(self, cb: Callable[[dict], None]) -> None:
        with contextlib.suppress(ValueError):
            self._listeners.remove(cb)

    def request_on(self) -> None:
        """화면 [ON] — 작업을 루프에 올린다(결과는 상태·사유로 보인다)."""
        self._spawn(self.turn_on(), "On")

    def request_off(self) -> None:
        """화면 [OFF] — 작업을 루프에 올린다."""
        self._spawn(self.turn_off(), "Off")

    async def turn_on(self) -> bool:
        """수동 ON. 조건이 안 맞으면 거부하고 사유를 상태에 남긴다. True = 세션 시작함."""
        try:
            if self._stopping:
                return False
            if self._ig is not None:
                self._set("on" if self.state == "on" else self.state, "이미 켜져 있음")
                return False
            # ① 공정·PC·TSP·공유 세션(await 없이 먼저 한 번 — PLC 읽기 전 빠른 거부)
            why = self._reject_reason()
            if why:
                return self._reject(why)
            # ② Main Valve(PLC 읽기 — await). 그 뒤 ①을 다시 보고 곧바로 점유 등록(사이에 await 없음)
            if bool(_c("IG_MANUAL_REQUIRE_MAIN_VALVE", True)):
                mv, mv_why = await self._main_valve_open()
                if not mv:
                    return self._reject(mv_why)
            why = self._reject_reason()
            if why:
                return self._reject(why)
            if self._ig is not None or self._stopping:
                return False
            ig = self._new_ig()
            if not self._register(ig):
                return self._reject("다른 수동 작업이 IG 를 쓰는 중")
            self._ig = ig
            self.pressure, self.read_at = None, None
            self._set("starting", "", red=False)
            self._task = asyncio.get_running_loop().create_task(self._session(ig), name=f"CH{self.ch}IgManualSession")
            return True
        except Exception as e:
            self._log(f"⚠ 수동 ON 처리 중 오류: {e!r}")
            self._fail_safe(f"내부 오류: {type(e).__name__}")
            return False

    async def turn_off(self) -> bool:
        """수동 OFF. 켜져 있으면 끄고 확인. OFF 상태여도 아무도 IG 를 안 쓰면 SIG 0 을 보낸다. True = OFF 확인."""
        try:
            ig = self._ig
            if ig is not None:
                if self.state in ("stopping",):
                    return False
                self._set("stopping", "")
                t = self._task
                if t is not None and not t.done() and t is not asyncio.current_task():
                    t.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await t
                if self._ig is not ig:      # 그 사이 공정에 넘겨줌
                    return False
                self._task = asyncio.current_task()   # 끄는 중 공정이 오면 양보가 이 작업을 취소하도록
                ok = await self._off_confirm_and_close(ig)
                self._finish_off(ig, ok, user=True)
                return ok
            # 꺼져 있는 상태 — 프로그램이 비정상 종료돼 게이지가 켜진 채일 수 있음 → 아무도 안 쓸 때만 SIG 0
            why = self._reject_reason()
            if why:
                return self._reject(why)
            ig = self._new_ig()
            if not self._register(ig):
                return self._reject("다른 수동 작업이 IG 를 쓰는 중")
            self._ig = ig
            self._set("stopping", "")
            self._task = asyncio.current_task()
            await ig.start()
            ok = await self._off_confirm_and_close(ig)
            self._finish_off(ig, ok, user=True)
            return ok
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self._log(f"⚠ 수동 OFF 처리 중 오류: {e!r}")
            self._fail_safe(f"내부 오류: {type(e).__name__}", red=True)
            return False

    # ═══════════════════════ 세션 ═══════════════════════
    async def _session(self, ig: AsyncIG) -> None:
        """ON 순서: 연결 → SIG 1(OK, 재시도 2회) → 첫 읽기 지연 → 주기 RDI. 값은 상태에만 반영."""
        try:
            try:
                await ig.ensure_on(attempts=SIG1_ATTEMPTS)
            except RuntimeError:
                ok = await self._off_confirm_and_close(ig)
                self._finish_off(ig, ok, auto_reason="켜기 실패(SIG 1 응답 없음)")
                return
            self._set("on", "")
            self._log("수동 IG ON (SIG 1 OK)")
            await asyncio.sleep(max(0, int(_c("IG_FIRST_READ_DELAY_MS", 5000))) / 1000.0)

            last_ok = self._now()
            first = True
            mv_fail = 0
            next_guard = self._now() + _cf("IG_MANUAL_GUARD_PERIOD_S", 5.0)
            while True:
                line = await ig.read_rdi_line()
                now = self._now()
                if line is None or line == "":
                    if now - last_ok >= _cf("IG_MANUAL_NO_REPLY_OFF_S", 30.0):
                        await self._no_reply_off(ig, now - last_ok)
                        return
                elif line.upper() == "IG OFF":
                    ok = await self._off_confirm_and_close(ig)
                    self._finish_off(ig, ok, auto_reason="게이지가 스스로 꺼짐(IG OFF 응답)")
                    return
                else:
                    p = parse_pressure(line)
                    if p is None:
                        if now - last_ok >= _cf("IG_MANUAL_NO_REPLY_OFF_S", 30.0):
                            await self._no_reply_off(ig, now - last_ok)
                            return
                    else:
                        last_ok = now
                        self.pressure, self.read_at = p, now
                        if first:
                            first = False
                            self._log(f"수동 IG 첫 압력 {p:.2e} Torr")
                        self._publish()

                if bool(_c("IG_MANUAL_REQUIRE_MAIN_VALVE", True)) and self._now() >= next_guard:
                    next_guard = self._now() + _cf("IG_MANUAL_GUARD_PERIOD_S", 5.0)
                    mv, mv_why = await self._main_valve_open()
                    if mv:
                        mv_fail = 0
                    elif mv_why.startswith("PLC"):
                        mv_fail += 1
                        if mv_fail >= MV_FAIL_LIMIT:
                            ok = await self._off_confirm_and_close(ig)
                            self._finish_off(ig, ok, auto_reason=f"PLC 읽기 {MV_FAIL_LIMIT}회 연속 실패")
                            return
                    else:
                        ok = await self._off_confirm_and_close(ig)
                        self._finish_off(ig, ok, auto_reason=mv_why)
                        return

                await asyncio.sleep(max(0, int(_c("IG_MANUAL_POLL_INTERVAL_MS", 1000))) / 1000.0)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self._log(f"⚠ 수동 IG 세션 오류: {e!r} → 끄고 닫음")
            try:
                await asyncio.wait_for(self._safe_cleanup(ig), 3.0)
            except asyncio.CancelledError:
                raise
            except Exception as e2:
                self._log(f"⚠ 수동 IG 정리 {type(e2).__name__} → 연결 강제 종료")
                ig.manual_force_close()
            self._finish_off(ig, False, auto_reason=f"내부 오류: {type(e).__name__}")

    async def _no_reply_off(self, ig: AsyncIG, dur: float) -> None:
        """무응답이 오래 이어짐 → SIG 0 최선 송신 + 연결 종료 → '통신 끊김 — OFF 미확인'."""
        try:
            await asyncio.wait_for(self._safe_cleanup(ig), 3.0)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self._log(f"⚠ 수동 IG 정리 {type(e).__name__} → 연결 강제 종료")
            ig.manual_force_close()
        ig_mod.unregister_manual_claim(ig)
        ig_mod.silence_instance(ig)
        if self._ig is ig:
            self._ig = None
            self._task = None
            self._set("unconfirmed", "통신 끊김 — OFF 미확인", red=True)
            self._log(f"⚠ 수동 IG 무응답 {dur:.0f}초 → SIG 0 보내고 닫음(OFF 미확인)")

    async def _wait_connected(self, ig: AsyncIG) -> bool:
        """워치독 연결을 IG_CONNECT_TIMEOUT_S(+0.5초)까지 기다린다."""
        limit = self._now() + _cf("IG_CONNECT_TIMEOUT_S", 3.0) + 0.5
        while not ig.is_connected():
            if self._now() >= limit:
                return False
            await asyncio.sleep(0.02)
        return True

    async def _safe_cleanup(self, ig: AsyncIG) -> None:
        """cleanup(SIG 0 + 연결 종료). 연결이 없으면 먼저 워치독을 멈춘다 — cleanup 의 임시 TCP SIG 0 과
        워치독 재연결이 겹쳐 같은 포트에 TCP 가 2개 열리지 않게."""
        if not ig.is_connected():
            await ig.pause_watchdog()
        await ig.cleanup()

    async def _off_confirm_and_close(self, ig: AsyncIG) -> bool:
        """SIG 0 → RDI 로 'IG OFF' 확인(1회 재시도) → 연결 종료. True = 꺼짐 확인."""
        ok = False
        try:
            connected = await self._wait_connected(ig)
            for _ in range(OFF_CONFIRM_ATTEMPTS if connected else 0):
                if not ig.is_connected():
                    break                  # 연결이 끊겼으면 임시 TCP 로 가지 않고 _safe_cleanup(워치독 정지 뒤)에 맡김
                await ig.ensure_off()
                line = await ig.read_rdi_line()
                if (line or "").strip().upper() == "IG OFF":
                    ok = True
                    break
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self._log(f"⚠ 수동 IG OFF 확인 중 오류: {e!r}")
        try:
            await asyncio.wait_for(self._safe_cleanup(ig), 3.0)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self._log(f"⚠ 수동 IG 연결 종료 {type(e).__name__} → 강제 종료")
            ig.manual_force_close()
        return ok

    def _finish_off(self, ig: AsyncIG, ok: bool, *, user: bool = False, auto_reason: str = "") -> None:
        """끄기 끝 — 점유 해제·이 인스턴스 재사용 금지·상태·로그."""
        ig_mod.unregister_manual_claim(ig)
        ig_mod.silence_instance(ig)
        if self._ig is not ig:
            return
        self._ig = None
        self._task = None
        if not ok:
            why = f"{auto_reason} — " if auto_reason else ""
            self._set("unconfirmed", f"{why}OFF 미확인 — 게이지 전면 확인", red=True)
            self._log(f"⚠ 수동 IG {'자동 ' if auto_reason else ''}OFF — {why}OFF 미확인(게이지 전면 확인)")
        elif auto_reason:
            self._set("auto_off", auto_reason)
            self._log(f"수동 IG 자동 OFF — {auto_reason}")
        else:
            self._set("off", "")
            self._log("수동 IG OFF (꺼짐 확인)")

    # ═══════════════════════ 양보(공정 쪽 start / 임시 TCP) ═══════════════════════
    def _register(self, ig: AsyncIG) -> bool:
        """수동 점유 등록 — release/force 는 이 인스턴스(ig)에 묶는다(나중에 self._ig 가 바뀌어도 그 인스턴스를 정리)."""
        return ig_mod.register_manual_claim(
            ig, functools.partial(self._release_ig, ig), functools.partial(self._force_ig, ig))

    async def _release_ig(self, ig: AsyncIG) -> None:
        """device/ig.py 관문이 부른다(중복 없이 1개). 작업 취소 → cleanup(SIG 0 + 연결 종료) → 점유 해제."""
        mine = self._ig is ig
        if mine:
            try:
                self._log_chamber("수동 IG 사용 중 → 끄고 공정에 넘김")
            except Exception as e:
                _logger.warning("CH%s 챔버 로그 실패: %r", self.ch, e)
            self._log("수동 IG 사용 중 → 끄고 공정에 넘김")
        try:
            if mine:
                await self._stop_session_and_cleanup(ig)
            else:
                await self._safe_cleanup(ig)
        finally:
            ig_mod.unregister_manual_claim(ig)
            ig_mod.silence_instance(ig)
            if self._ig is ig:
                self._ig = None
                self._task = None
                self._set("off", "공정에 넘김")

    async def _stop_session_and_cleanup(self, ig: AsyncIG) -> None:
        """세션·OFF 작업 취소 → cleanup(SIG 0 + 연결 종료)."""
        t = self._task
        if t is not None and not t.done() and t is not asyncio.current_task():
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t
        await self._safe_cleanup(ig)

    async def _shutdown_off(self, ig: AsyncIG) -> bool:
        """종료용: 작업 취소 → SIG 0(연결이 없으면 워치독을 멈추고 임시 TCP) → 연결 종료. True = SIG 0 보냄."""
        t = self._task
        if t is not None and not t.done() and t is not asyncio.current_task():
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t
        if not ig.is_connected():
            await ig.pause_watchdog()
        sent = await ig.send_off()
        await ig.cleanup()
        return bool(sent)

    def _force_ig(self, ig: AsyncIG, why: str, *, handover: bool = True) -> None:
        """강제 종료(동기): 그 인스턴스의 작업 취소 + TCP 즉시 끊기 + 이후 송신·연결 금지.
        handover=True(공정 쪽 관문 상한 초과) → 'OFF·공정에 넘김(강제 종료)', False(종료 정리 실패) → 'OFF 미확인'(빨강)."""
        mine = self._ig is ig
        t = self._task
        if mine and t is not None and not t.done() and t is not asyncio.current_task():
            t.cancel()
        ig.manual_force_close()
        ig_mod.unregister_manual_claim(ig)
        if mine:
            self._ig = None
            self._task = None
        if handover:
            if mine:
                self._set("off", "공정에 넘김(강제 종료)")
            self._log(f"⚠ 수동 IG 양보 {why} → 연결 강제 종료하고 공정에 넘김(SIG 0 미송신 가능)")
        else:
            self._set("unconfirmed", "종료 정리 실패 — OFF 미확인 — 게이지 전면 확인", red=True)
            self._log(f"⚠ 수동 IG {why} → 연결 강제 종료(OFF 미확인 — 게이지 전면 확인)")

    # ═══════════════════════ 판정 ═══════════════════════
    def _reject_reason(self) -> str:
        """ON(·OFF 상태의 SIG 0) 거부 사유. 빈 문자열 = 가능. await 없음."""
        why = self._safe_busy_reason()
        if why:
            return why
        if self._shared_active():
            return "다른 곳에서 IG 사용 중"
        ep = self._endpoint()
        if ig_mod.manual_claim_owner(ep) is not None:
            return "다른 수동 작업이 IG 를 쓰는 중"
        return ""

    async def _main_valve_open(self) -> tuple[bool, str]:
        """Main Valve 열림 = M_V_{ch}_SW AND M_V_{ch}_인터락 (_check_main_valve_open_before_start 와 같은 판정, 1회 읽기).
        반환 (열림?, 사유). PLC 를 못 읽으면 (False, 'PLC …')."""
        if self._read_bit is None:
            return False, "PLC 연결 없음 — Main Valve 확인 불가"
        to = _cf("CHAMBER_MAINVALVE_READ_TIMEOUT_S", 0.6)
        try:
            sw = bool(await asyncio.wait_for(self._read_bit(f"M_V_{self.ch}_SW"), to))
            itlk = bool(await asyncio.wait_for(self._read_bit(f"M_V_{self.ch}_인터락"), to))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            return False, f"PLC 읽기 실패 — Main Valve 확인 불가 ({type(e).__name__})"
        if sw and itlk:
            return True, ""
        if not itlk:
            return False, "Main Valve 인터락 불충족(벤트·터보·압력 조건)"
        return False, "Main Valve 닫힘"

    def _safe_busy_reason(self) -> str:
        try:
            return str(self._busy_reason() or "")
        except Exception as e:
            self._log_throttled(f"⚠ 공정 상태 확인 실패 → 사용 중으로 봄: {e!r}")
            return "공정 상태 확인 불가"

    def _shared_active(self) -> bool:
        """수동 인스턴스가 아닌 AsyncIG 가 이 엔드포인트를 쓰는 중인지(공유 ig·TSP 인스턴스 등)."""
        try:
            if self.shared_ig is not None and self.shared_ig.session_active():
                return True
            return ig_mod.endpoint_in_use_by_others(self._endpoint(), exclude=self._ig)
        except Exception as e:
            self._log_throttled(f"⚠ 공유 IG 상태 확인 실패 → 사용 중으로 봄: {e!r}")
            return True

    def _shared_pressure(self) -> tuple[Optional[float], Optional[float]]:
        try:
            return self.shared_ig.last_pressure_info()
        except Exception:
            return None, None

    def _endpoint(self) -> tuple[str, int]:
        return self.shared_ig.endpoint()

    def _new_ig(self) -> AsyncIG:
        host, port = self.shared_ig._resolve_endpoint()
        return self._factory(host=host, port=port, cfg=self.cfg_mod)

    # ═══════════════════════ 표시 ═══════════════════════
    async def _monitor(self) -> None:
        """1초마다 상태를 다시 계산해 바뀌었으면(또는 '읽은 지 n초' 갱신) 리스너에 알린다."""
        try:
            while not self._stopping:
                self._publish()
                await asyncio.sleep(1.0)
        except asyncio.CancelledError:
            pass

    def _publish(self) -> None:
        st = self.status()
        key = dict(st)
        if key.get("age_s") is not None:
            key["age_s"] = int(key["age_s"])
        if key == self._last_pub:
            return
        self._last_pub = key
        for cb in list(self._listeners):
            try:
                cb(st)
            except Exception as e:
                self._log_throttled(f"⚠ 패널 갱신 실패: {e!r}")

    def _set(self, state: str, reason: str, *, red: bool = False) -> None:
        self.state = state
        self.reason = reason
        self.reason_red = red
        self._publish()

    def _reject(self, why: str) -> bool:
        """거부 사유를 상태에 남긴다. 'OFF 미확인' 이었으면 그 경고(게이지 전면 확인)를 지우지 않는다."""
        if self._ig is None:
            if self.state == "unconfirmed":
                base = self.reason.split(" / 거부: ")[0]
                self._set("unconfirmed", f"{base} / 거부: {why}", red=True)
            else:
                self._set(self.state if self.state == "auto_off" else "off", f"거부: {why}")
        return False

    def _fail_safe(self, why: str, *, red: bool = False) -> None:
        """예외 시 수동 OFF 로 떨어뜨린다(연결은 강제 종료)."""
        ig = self._ig
        if ig is not None:
            with contextlib.suppress(Exception):
                ig.manual_force_close()
            ig_mod.unregister_manual_claim(ig)
        self._ig = None
        self._task = None
        self._set("unconfirmed" if (red or ig is not None) else "off", why, red=(red or ig is not None))

    def _spawn(self, coro: Awaitable[Any], name: str) -> None:
        try:
            lp = self._loop or asyncio.get_event_loop()
            lp.create_task(coro, name=f"CH{self.ch}IgManual{name}")
        except Exception as e:
            with contextlib.suppress(Exception):
                coro.close()  # type: ignore[attr-defined]
            self._log(f"⚠ 수동 IG 작업 시작 실패: {e!r}")

    def _log(self, msg: str) -> None:
        try:
            self._log_side(msg)
        except Exception as e:   # 화면 로그 실패는 앱 로거로만
            _logger.warning("CH%s 수동 IG 로그 실패: %r / %s", self.ch, e, msg)

    def _log_throttled(self, msg: str, interval: float = 60.0) -> None:
        now = time.monotonic()
        last = self._throttle.get(msg[:40])
        if last is None or now - last >= interval:
            self._throttle[msg[:40]] = now
            self._log(msg)
