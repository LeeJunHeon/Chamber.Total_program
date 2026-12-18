# -*- coding: utf-8 -*-
"""
ig.py — asyncio 기반 IG(이온/진공 게이지) 컨트롤러 (MOXA NPort TCP Server 직결)

의존성: 표준 라이브러리만 사용 (pyserial 불필요)

설계 요점:
  - asyncio Streams + TCP 라인 리더( CR/LF 프레이밍 )
  - 단일 명령 큐(타임아웃/재시도/인터커맨드 gap)
  - 워치독(지수 백오프) 자동 재연결
  - 시퀀스: SIG 1 → 첫 RDI 지연 → 1회 읽기 → 폴링
  - 'IG OFF' 응답 시 자동 재점등(백오프), Base 도달 시 SIG 0
"""


from __future__ import annotations
from dataclasses import dataclass
from collections import deque
from typing import Optional, Callable, Deque, AsyncGenerator, Literal, Awaitable
import asyncio, time, contextlib, socket
import logging
import weakref

from lib import config_common as cfgc
from lib import config_ch2 as cfg_default  # ✅ 기존 동작 유지용 기본 cfg(원하면 ch1 인스턴스는 config_ch1을 넘겨주면 됨)

# =========================
# 이벤트 모델
# =========================
EventKind = Literal["status", "pressure", "base_reached", "base_failed"]

@dataclass
class IGEvent:
    kind: EventKind
    message: Optional[str] = None  # status/failed 사유
    pressure: Optional[float] = None  # pressure 이벤트일 때만 사용

# =========================
#  명령 큐에 넣는 레코드
# =========================
@dataclass
class Command:
    cmd_str: str                              # '\r' 포함 또는 자동 보정
    callback: Optional[Callable[[Optional[str]], None]]  # 응답 1줄 또는 None
    timeout_ms: int
    gap_ms: int
    tag: str
    retries_left: int
    allow_no_reply: bool

# =========================
#  수동 점유 등록부 (IgManualService) — 엔드포인트(host, port)별
# =========================
# 같은 MOXA 포트에 TCP 가 동시에 2개 열리지 않게 한다. 수동 IG 가 포트를 쥐고 있을 때
# 다른 AsyncIG 가 연결하려 하면(start() / 임시 TCP SIG 0) 수동 쪽 release 를 먼저 끝내고 진행한다.
# 점유가 없으면 아무 일도 하지 않는다(수정 전과 같음).
_log = logging.getLogger(__name__)


def normalize_endpoint(host: object, port: object) -> tuple[str, int]:
    """엔드포인트 비교용 정규화(앞뒤 공백 제거·소문자, 포트 정수)."""
    return (str(host or "").strip().lower(), int(port or 0))


@dataclass
class ManualClaim:
    """수동 점유 1건. release = 정상 양보(끄고 닫기, async), force = 즉시 강제 종료(동기, 명령 더 안 보냄)."""
    owner: "AsyncIG"
    release: Callable[[], Awaitable[None]]
    force: Callable[[str], None]
    release_task: Optional[asyncio.Task] = None


_MANUAL_CLAIMS: dict[tuple[str, int], ManualClaim] = {}
_KNOWN_IGS: "weakref.WeakSet[AsyncIG]" = weakref.WeakSet()     # 한 번이라도 연결을 시도한 인스턴스
_SILENCED_IGS: "weakref.WeakSet[AsyncIG]" = weakref.WeakSet()  # 강제 종료된 수동 인스턴스(더 연결·송신 안 함)


def manual_yield_timeout_s() -> float:
    """양보 상한(초) — config_common.IG_MANUAL_YIELD_TIMEOUT_S(common 키, 채널 복사본은 보지 않음)."""
    try:
        v = float(getattr(cfgc, "IG_MANUAL_YIELD_TIMEOUT_S", 2.5))
    except (TypeError, ValueError):
        v = 2.5
    return v if v > 0 else 2.5


def register_manual_claim(owner: "AsyncIG", release: Callable[[], Awaitable[None]],
                          force: Callable[[str], None]) -> bool:
    """owner 의 엔드포인트에 수동 점유를 건다. 다른 점유가 있으면 False(동기 — 호출부 확인과 사이에 await 없음)."""
    ep = owner.endpoint()
    cur = _MANUAL_CLAIMS.get(ep)
    if cur is not None and cur.owner is not owner:
        return False
    _MANUAL_CLAIMS[ep] = ManualClaim(owner=owner, release=release, force=force)
    _KNOWN_IGS.add(owner)
    return True


def silence_instance(ig: "AsyncIG") -> None:
    """수동 인스턴스를 끝냈다고 표시 — 이후 start()·임시 TCP SIG 0 을 하지 않는다(세션마다 새 인스턴스를 쓴다)."""
    _SILENCED_IGS.add(ig)


def unregister_manual_claim(owner: "AsyncIG") -> None:
    """owner 가 건 점유를 모두 푼다(없으면 아무 일 없음)."""
    for ep, c in list(_MANUAL_CLAIMS.items()):
        if c.owner is owner:
            _MANUAL_CLAIMS.pop(ep, None)


def manual_claim_owner(endpoint: tuple[str, int]) -> Optional["AsyncIG"]:
    """엔드포인트의 수동 점유 인스턴스(없으면 None)."""
    c = _MANUAL_CLAIMS.get(normalize_endpoint(*endpoint))
    return c.owner if c else None


def endpoint_in_use_by_others(endpoint: tuple[str, int], exclude: Optional["AsyncIG"] = None) -> bool:
    """수동 인스턴스(exclude)가 아닌 AsyncIG 가 이 엔드포인트로 세션(워치독·연결·양보 대기)을 갖고 있으면 True."""
    ep = normalize_endpoint(*endpoint)
    for ig in list(_KNOWN_IGS):
        if ig is exclude or ig in _SILENCED_IGS:
            continue
        try:
            if ig.endpoint() == ep and ig.session_active():
                return True
        except Exception as e:  # 접근자 실패는 '사용 중'으로 본다(안전 쪽)
            _log.warning("IG 세션 확인 실패 → 사용 중으로 봄: %r", e)
            return True
    return False


def _force_manual_claim(claim: ManualClaim, why: str) -> None:
    """점유를 즉시 강제로 끝낸다(동기): 진행 중 release 취소 → force(연결 강제 종료·송신 금지) → 등록 해제."""
    t = claim.release_task
    if t is not None and not t.done() and t is not asyncio.current_task():
        t.cancel()
    try:
        claim.force(why)
    except Exception as e:
        _log.error("수동 IG 강제 종료 콜백 실패(%s): %r", why, e)
    finally:
        try:
            claim.owner.manual_force_close()      # 콜백이 무엇을 했든 점유 인스턴스는 반드시 끊는다(멱등)
        except Exception as e:
            _log.error("수동 IG 연결 강제 종료 실패(%s): %r", why, e)
        if _MANUAL_CLAIMS.get(claim.owner.endpoint()) is claim:
            _MANUAL_CLAIMS.pop(claim.owner.endpoint(), None)


async def _run_manual_release(claim: ManualClaim) -> None:
    """정상 양보를 상한 안에서 실행. 상한을 넘기거나 실패하면 강제 종료. 끝나면 점유는 반드시 풀려 있다."""
    cap = manual_yield_timeout_s()
    try:
        await asyncio.wait_for(claim.release(), cap)
    except asyncio.TimeoutError:
        _force_manual_claim(claim, f"양보 상한 {cap:g}초 초과")
    except asyncio.CancelledError:
        raise
    except Exception as e:
        _log.error("수동 IG 양보 실패 → 강제 종료: %r", e)
        _force_manual_claim(claim, f"양보 실패: {e!r}")
    finally:
        if _MANUAL_CLAIMS.get(claim.owner.endpoint()) is claim:
            _force_manual_claim(claim, "양보 뒤 점유가 남음")


async def _manual_gate_before_connect(ig: "AsyncIG", oneshot_s: float = 0.0) -> bool:
    """연결 전 관문(start() 맨 앞·임시 TCP SIG 0 앞). False = 이 인스턴스는 연결하지 않는다(강제 종료된 수동).
    oneshot_s > 0(임시 TCP 경로): 통과한 뒤 그 시간 동안 session_active() 가 True — 그 사이 수동 ON 이 접속하지 않게.
    다른 인스턴스의 수동 점유가 있으면 그 release 를 시작(중복 없이 1개)하고 상한까지 기다린 뒤 진행한다.
    release 는 shield — 호출 쪽이 타임아웃으로 취소돼도 release 는 끝까지 간다(자체 상한 있음)."""
    if ig in _SILENCED_IGS:
        return False
    _KNOWN_IGS.add(ig)
    ep = ig.endpoint()
    claim = _MANUAL_CLAIMS.get(ep)
    if claim is None or claim.owner is ig:
        if oneshot_s > 0:
            ig._oneshot_until = time.monotonic() + oneshot_s
        return True
    cap = manual_yield_timeout_s()
    ig._manual_yield_pending = getattr(ig, "_manual_yield_pending", 0) + 1
    try:
        t = claim.release_task
        if t is None or t.done():
            t = asyncio.get_running_loop().create_task(_run_manual_release(claim), name="IGManualRelease")
            claim.release_task = t
        try:
            await asyncio.wait_for(asyncio.shield(t), cap)
        except asyncio.TimeoutError:
            _force_manual_claim(claim, f"양보 상한 {cap:g}초 초과")
    finally:
        ig._manual_yield_pending = max(0, getattr(ig, "_manual_yield_pending", 1) - 1)
    if oneshot_s > 0:
        ig._oneshot_until = time.monotonic() + oneshot_s
    return True


# =========================
#  IG asyncio 컨트롤러
# =========================
class AsyncIG:
    def __init__(self, host: Optional[str] = None, port: Optional[int] = None, cfg=None):
        # ✅ 이 인스턴스가 참조할 config 모듈(채널별로 config_ch1/config_ch2를 넘길 수 있음)
        self._cfg = cfg if cfg is not None else cfg_default

        self._override_host: Optional[str] = host
        self._override_port: Optional[int] = port

        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._reader_task: Optional[asyncio.Task] = None

        # ✅ cfg에서 읽어오는 “캐시 값들”은 한 곳에서 갱신
        self._tx_eol: bytes = b"\r"
        self._tx_eol_str: str = "\r"
        self._skip_echo: bool = True
        self._poll_interval_ms: int = 10_000
        self._bg_poll_interval_ms: int = 10_000
        self._inactivity_s: float = 0.0
        self._drain_timeout_s: float = 2.0

        self._reload_cfg_cached()

        self._connected: bool = False         # ← 누락되어 있던 상태 플래그 추가
        self._ever_connected: bool = False
        self._cleaning: bool = False # ★ cleanup 중복 방지

        # 명령 큐/인플라이트
        self._cmd_q: Deque[Command] = deque()
        self._inflight: Optional[Command] = None

        # 응답 라인 큐(프로토콜 → 워커)
        self._line_q: asyncio.Queue[str] = asyncio.Queue(maxsize=1024)

        # 이벤트 큐(상위/UI 소비용) — 발생한 이벤트는 모두 여기로 들어온다(중앙 큐)
        self._event_q: asyncio.Queue[IGEvent] = asyncio.Queue(maxsize=1024)

        # ✅ 이벤트 구독자(받는 쪽마다 자기 큐) + 중앙 큐 → 구독자 큐 복사 태스크
        #    챔버(상주 펌프)와 Plasma Cleaning(런 동안 펌프)이 같은 IG 를 볼 때
        #    한 큐에서 나눠 꺼내 가면 이벤트 하나가 한쪽에만 간다(Base 도달/압력이 PC 로그에서 빠짐).
        #    MFC 와 같은 방식으로 모든 구독자에게 복사한다. cleanup() 은 이 둘을 건드리지 않는다(상주 펌프 유지).
        self._event_subscribers: list[asyncio.Queue[IGEvent]] = []
        self._event_broadcast_task: Optional[asyncio.Task] = None

        # 태스크들
        self._want_connected: bool = False
        self._watchdog_task: Optional[asyncio.Task] = None
        self._cmd_worker_task: Optional[asyncio.Task] = None
        self._polling_task: Optional[asyncio.Task] = None

        # 베이스 압력 대기
        self._target_pressure = 0.0
        self._waiting_active = False
        self._wait_start_s = 0.0

        # ★ 최신 base-wait만 cleanup 하도록 토큰 사용
        self._base_wait_token = None

        # ✅ 목표 도달 뒤 유지 측정(hold) — hold_s <= 0 이면 쓰지 않는다(기존 동작)
        self._hold_s: float = 0.0
        self._hold_active: bool = False
        self._hold_start_mono: float = 0.0
        self._hold_first_p: Optional[float] = None

        # ✅ 재점등(자동 ON 재시도) 제어 플래그/카운터
        self._suspend_reignite: bool = False     # 종료/취소 중 재점등 금지
        self._total_reignite_attempts: int = 0   # 누적 재점등 횟수
        self._last_wait_success: bool = False

        # ✅ 최근 읽은 압력과 폴링 인터벌(로그용)
        self._last_pressure: Optional[float] = None

        # 워치독 일시정지 플래그
        self._wd_paused: bool = False

        # 백그라운드(상시) 압력 폴링 (wait_for_base와 별개)
        self._bg_poll_task: Optional[asyncio.Task] = None

        # ★ Inactivity 전략 필드
        self._inactivity_s: float = float(self._cfg_get("IG_INACTIVITY_REOPEN_S", 0.0))
        self._last_io_mono: float = 0.0

    def _cfg_get(self, key: str, default):
        # 우선순위: self._cfg(채널) → cfgc(공통) → default
        if hasattr(self._cfg, key):
            return getattr(self._cfg, key)
        return getattr(cfgc, key, default)

    def _reload_cfg_cached(self) -> None:
        # 프로토콜/라인
        self._tx_eol = self._cfg_get("IG_TX_EOL", b"\r")
        self._tx_eol_str = self._tx_eol.decode("ascii", "ignore")
        self._skip_echo = bool(self._cfg_get("IG_SKIP_ECHO", True))

        # 폴링/유휴/드레인
        self._poll_interval_ms = int(self._cfg_get("IG_POLLING_INTERVAL_MS", 10_000))
        self._bg_poll_interval_ms = int(self._cfg_get("IG_POLLING_INTERVAL_MS", 10_000))
        self._inactivity_s = float(self._cfg_get("IG_INACTIVITY_REOPEN_S", 0.0))
        self._drain_timeout_s = float(self._cfg_get("IG_DRAIN_TIMEOUT_S", 2.0))

        # ✅ Apply 반영되도록 여기서 갱신
        self._first_read_delay_ms = int(self._cfg_get("IG_FIRST_READ_DELAY_MS", 5000))

    def reload_runtime_cfg(self) -> None:
        """
        Config Apply(Runtime) 후 main.py에서 호출하는 public 훅.
        - 실행 중 공정을 흔들지 않도록 연결은 건드리지 않고
        - 캐시성 설정값만 다시 읽는다.
        - endpoint 변경/재연결은 main.py가 안전한 시점에 따로 처리한다.
        """
        self._reload_cfg_cached()

    def is_connected(self) -> bool:
        """프리플라이트/상태 체크용: 현재 TCP 연결 여부."""
        return bool(self._connected)
    
    # ---------------------------
    # 공용 API
    # ---------------------------
    async def start(self):
        """워치독/커맨드 워커 시작. (연결은 워치독이 담당)"""

        # ✅ 수동 IG 점유가 있으면 먼저 비켜 받는다(없으면 아무 일 없음). 강제 종료된 수동 인스턴스는 연결하지 않음
        if not await _manual_gate_before_connect(self):
            return

        # ✅ Apply 후 값 변경이 start/connect 시점에 반영되도록
        self._reload_cfg_cached()

        # 죽은 태스크 정리
        if self._watchdog_task and self._watchdog_task.done():
            self._watchdog_task = None
        if self._cmd_worker_task and self._cmd_worker_task.done():
            self._cmd_worker_task = None

        if self._watchdog_task and self._cmd_worker_task:
            return
        
        self._want_connected = True
        loop = asyncio.get_running_loop()
        if not self._watchdog_task:
            self._watchdog_task = loop.create_task(self._watchdog_loop(), name="IGWatchdog")
        if not self._cmd_worker_task:
            self._cmd_worker_task = loop.create_task(self._cmd_worker_loop(), name="IGCmdWorker")
        #await self._emit_status("IG 워치독/워커 시작")

    async def connect(self):
        """start()와 동일 의미의 별칭 — 호출측 일관성 확보."""
        await self.start()

    async def cleanup(self):
        if self._cleaning:          # ★ 중복 호출 가드
            return
        self._cleaning = True

        try:
            # OFF 보내기 전에 재점등 금지/대기 해제만
            self._waiting_active = False
            self._suspend_reignite = True
            self._hold_reset()

            # 1) OFF direct-write 보장 + 짧은 드레인
            try:
                _ = await self._send_off_best_effort(wait_gap_ms=400)
                await self._drain_until_idle(timeout_ms=600)  # fallback enqueue 대비
            except Exception:
                pass

            # 이제 재연결 시도는 중단
            self._want_connected = False

            # 2) 폴링 태스크 중지
            if self._polling_task:
                self._polling_task.cancel()
                try:
                    await self._polling_task
                except asyncio.CancelledError:
                    pass
                except Exception:
                    pass
                self._polling_task = None

            # 백그라운드 폴링 중지
            if self._bg_poll_task:
                self._bg_poll_task.cancel()
                try:
                    await self._bg_poll_task
                except asyncio.CancelledError:
                    pass
                except Exception:
                    pass
                self._bg_poll_task = None

            # 3) 커맨드 워커 중지
            #    ✅ 취소한 자식 태스크를 기다릴 때 올라오는 CancelledError 는 _cancel_and_wait 가 받는다
            #       (기존: except Exception 만 있어 여기서 cleanup 전체가 끊겨 4)~6) 미실행 → 연결이 열린 채 워커만 죽음)
            if self._cmd_worker_task:
                await self._cancel_and_wait(self._cmd_worker_task)
                self._cmd_worker_task = None

            # 4) 워치독 중지
            if self._watchdog_task:
                await self._cancel_and_wait(self._watchdog_task)
                self._watchdog_task = None

            # 5) 큐/라인 비우기
            self._purge_pending("shutdown")

            # 6) TCP 종료
            await self._on_tcp_disconnected()

            await self._emit_status("IG 연결 종료됨")
        finally:
            self._cleaning = False  # ★ 가드 해제

    async def cleanup_quick(self):
        """빠른 종료가 필요할 때 호출 — 현재 단계에서는 cleanup에 위임."""
        await self.cleanup()

    def enqueue(
        self,
        cmd_str: str,
        on_reply: Optional[Callable[[Optional[str]], None]] = None,
        *,
        timeout_ms: Optional[int] = None,
        gap_ms: Optional[int] = None,
        tag: str = "",
        retries_left: int = 5,
        allow_no_reply: bool = False,
    ):
        if timeout_ms is None:
            timeout_ms = int(self._cfg_get("IG_TIMEOUT_MS", 3000))
        if gap_ms is None:
            gap_ms = int(self._cfg_get("IG_GAP_MS", 1000))

        if not cmd_str.endswith(self._tx_eol_str):
            cmd_str += self._tx_eol_str
        self._cmd_q.append(Command(cmd_str, on_reply, int(timeout_ms), int(gap_ms), tag, retries_left, allow_no_reply))

    async def wait_for_base_pressure(
        self,
        base_pressure: float,
        interval_ms: Optional[int] = None,
        *,
        hold_s: float = 0.0,
    ) -> bool:
        """
        IG를 켜고(SIG 1) 목표 압력에 도달할 때까지 폴링(RDI) 후, 도달하면 SIG 0로 끄고 True를 반환.
        시간 초과 시 SIG 0 후 False.
        (진행 중 이벤트는 events() 제너레이터로도 전달)

        hold_s > 0 이면 처음 목표 이하로 읽힌 뒤 IG 를 켠 채 같은 주기(interval_ms)로 RDI 를 계속 읽고,
        hold_s 가 지난 뒤 처음 읽은 유효한 값이 목표 이하일 때 base_reached(pressure=그 값)를 낸다(유지 측정).
        hold_s <= 0(기본)이면 예전과 완전히 같다(Plasma Cleaning 은 인자를 주지 않는다).
        """
        if interval_ms is None:
            interval_ms = int(self._cfg_get("IG_POLLING_INTERVAL_MS", 10_000))

        # ✅ 유지 측정 설정(이번 호출 기준) — 상태는 깨끗이 초기화
        self._hold_reset()
        try:
            self._hold_s = max(0.0, float(hold_s or 0.0))
        except (TypeError, ValueError):
            self._hold_s = 0.0

        # ★ 이번 호출 토큰(세대) 생성
        my_token = object()
        self._base_wait_token = my_token

        if self._waiting_active:
            await self._emit_status("이미 Base Pressure 대기 중입니다. 이전 대기를 정리하고 재시작합니다.")
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self.cancel_wait(), timeout=2.0)
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self.cleanup(), timeout=3.0)

        # 워치독이 연결을 시도/유지
        if (not self._watchdog_task) or self._watchdog_task.done():
            await self.start()

        self._target_pressure = float(base_pressure)
        self._wait_start_s = time.monotonic()
        self._waiting_active = True

        # ✅ 이전 런 값이 남아 “최종압력”이 틀어지는 것 방지
        self._last_pressure = None

        # ✅ 재점등 상태 초기화
        self._suspend_reignite = False
        self._total_reignite_attempts = 0
        self._last_wait_success = False

        await self._emit_status("Base Pressure 대기 시작")

        # (A) IG ON (응답 필수)
        ok = await self._send_and_expect_ok("SIG 1", tag="[IG ON]", retries=5)
        if not ok:
            await self._emit_failed("IG ON 실패")
            await self._send_off_best_effort(wait_gap_ms=200)  # direct-write 경로 사용
            self._waiting_active = False
            return False

        # 첫 RDI 지연 후 1회 읽기
        await self._emit_status(f"IG ON OK → 첫 RDI를 {self._first_read_delay_ms}ms 후 수행")
        await asyncio.sleep(self._first_read_delay_ms / 1000.0)

        timeout_ms = int(self._cfg_get("IG_TIMEOUT_MS", 3000))
        await self._emit_status(f"[FIRST READ] RDI 송신 및 응답 대기 (최대 {timeout_ms}ms)")
        line = await self._send_and_wait_line("RDI", tag="[FIRST READ AFTER ON]", timeout_ms=timeout_ms)

        limit_s = float(self._cfg_get("IG_WAIT_TIMEOUT", 600))

        if line is None:
            await self._emit_status("[FIRST READ] RDI 타임아웃 → 재연결 트리거")
            await self._on_tcp_disconnected()
            # 계속 진행(아래 handle은 None이면 조용히 리턴)
        if not self._waiting_active:
            return False

        await self._handle_rdi_line(line)

        # 폴링 시작 전, 인터벌 저장
        self._poll_interval_ms = int(interval_ms)

        # 폴링 시작
        if self._waiting_active:
            #await self._log_wait_again(self._poll_interval_ms) 중복 로그 삭제
            self._polling_task = asyncio.create_task(self._poll_rdi_loop(interval_ms))

        try:
            # 하드 타임아웃: 내부 timeout + 첫 지연 + 여유
            limit_s = float(self._cfg_get("IG_WAIT_TIMEOUT", 600))
            hard_deadline = self._wait_start_s + limit_s + (self._first_read_delay_ms/1000.0) + 5.0

            while self._waiting_active:
                # 폴링 태스크가 예기치 않게 종료했는지 감시
                if self._polling_task and self._polling_task.done() and self._waiting_active:
                    err = None
                    try:
                        err = self._polling_task.exception()
                    except Exception:
                        pass
                    await self._emit_status(f"폴링 태스크 조기 종료: {repr(err)}")
                    await self._emit_failed("PollingTaskExited")
                    self._waiting_active = False
                    try:
                        await self._send_off_best_effort(wait_gap_ms=200)
                    except Exception:
                        pass
                    break

                # 최종 안전망: 하드 타임아웃 (유지 측정 중이면 그 몫만큼만 늘림 — 아니면 0.0)
                if time.monotonic() > hard_deadline + self._hold_extra_s():
                    await self._emit_status("하드 타임아웃: 상위 가드에 의해 종료")
                    await self._emit_failed("HardTimeout")
                    self._waiting_active = False
                    try:
                        await self._send_off_best_effort(wait_gap_ms=200)
                    except Exception:
                        pass
                    break

                await asyncio.sleep(0.05)

            return getattr(self, "_last_wait_success", False)
        finally:
            # ★ 가장 최신 호출만 cleanup 수행 (이전 호출이 새 호출을 끊는 레이스 방지)
            if self._base_wait_token is my_token:
                try:
                    await asyncio.shield(self.cleanup())
                except asyncio.CancelledError:
                    pass
                except Exception:
                    pass


    async def cancel_wait(self, *, reason: str = "user cancel / stop"):
        self._waiting_active = False
        self._suspend_reignite = True
        self._total_reignite_attempts = 0
        self._hold_reset()

        if self._polling_task:
            self._polling_task.cancel()
            self._polling_task = None

        # ✅ 추가: BG 폴링도 같이 중지 (공정 종료 후 RDI가 계속 나가는 것 방지)
        if self._bg_poll_task:
            self._bg_poll_task.cancel()
            self._bg_poll_task = None

        # 대기/인플라이트 명령은 정리
        self._purge_pending(reason or "user cancel / stop")

        # 연결 상태와 무관하게 여기서 '직접' OFF 보장 경로를 기다림
        try:
            await self._send_off_best_effort(wait_gap_ms=300)
        except asyncio.CancelledError:
            # 종료 중 취소되면 조용히 상위로 전파
            raise
        except Exception:
            # OFF 보장은 best-effort이므로 조용히 무시 가능(로그는 emit_status 안에서 남음)
            pass

    async def events(self) -> AsyncGenerator[IGEvent, None]:
        """
        상태/압력/성공/실패 이벤트를 비동기 제너레이터로 전달.
        여러 소비자(챔버 상주 펌프 + Plasma Cleaning 펌프)가 동시에 호출해도 '모두' 같은 이벤트를 받는다(브로드캐스트).
        """
        # 브로드캐스트 루프 기동 보장(첫 구독 전에 쌓인 이벤트는 첫 구독자가 받는다 — 기존과 같음)
        self._ensure_event_broadcast_task()

        q: asyncio.Queue[IGEvent] = asyncio.Queue(maxsize=1024)
        self._event_subscribers.append(q)
        try:
            while True:
                ev = await q.get()
                yield ev
        finally:
            # 구독 해제 (펌프 태스크 취소/종료 시)
            with contextlib.suppress(ValueError):
                self._event_subscribers.remove(q)

    def _ensure_event_broadcast_task(self) -> None:
        """중앙 이벤트 큐(_event_q) → 구독자 큐로 복사하는 태스크 보장."""
        t = self._event_broadcast_task
        if t and not t.done():
            return
        loop = asyncio.get_running_loop()
        self._event_broadcast_task = loop.create_task(
            self._event_broadcast_loop(), name="IGEventBroadcast"
        )

    async def _event_broadcast_loop(self) -> None:
        """_event_q 에서 꺼낸 이벤트를 모든 구독자 큐에 복사(구독자 큐가 가득 차면 그 큐의 가장 오래된 것을 버림)."""
        try:
            while True:
                ev = await self._event_q.get()
                # 구독자 리스트 스냅샷을 떠서 순회 중 변경에 안전하게 처리
                for q in list(self._event_subscribers):
                    try:
                        q.put_nowait(ev)
                    except asyncio.QueueFull:
                        with contextlib.suppress(Exception):
                            q.get_nowait()
                        with contextlib.suppress(Exception):
                            q.put_nowait(ev)
                    except Exception:
                        pass
        except asyncio.CancelledError:
            return

    async def _cancel_and_wait(self, t: Optional[asyncio.Task]) -> None:
        """
        자식 태스크를 취소하고 끝날 때까지 기다린다.
        - 취소된 자식을 await 하면 CancelledError(BaseException)가 올라온다 → except Exception 으로는 못 잡아
          cleanup()/pause_watchdog() 가 중간에 끊겼다(MFC _cancel_task 와 같은 문제).
        - 자식 취소로 올라온 것은 삼키고, 기다리는 동안 '이 코루틴'에 새 취소 요청이 오면(바깥 취소·타임아웃) 다시 올린다.
          (이전에 받은 취소를 이미 처리한 태스크에서도 잘못 다시 올리지 않도록 '기다리기 전 대비 늘었는지'로 판단)
        """
        if t is None:
            return
        cur = asyncio.current_task()
        if t is cur:
            return
        _cnt = getattr(cur, "cancelling", None)
        before = _cnt() if callable(_cnt) else 0
        t.cancel()
        try:
            await t
        except asyncio.CancelledError:
            if callable(_cnt) and _cnt() > before:
                raise
        except Exception:
            pass

    def _resolve_endpoint(self) -> tuple[str, int]:
        """최종 접속 host/port 결정: override > config 기본값."""
        host = self._override_host if self._override_host else str(self._cfg_get("IG_TCP_HOST", "127.0.0.1"))
        port = self._override_port if self._override_port else int(self._cfg_get("IG_TCP_PORT", 4001))
        return host, port

    # ---------------------------
    # 내부: 연결/워치독
    # ---------------------------
    async def _watchdog_loop(self):
        backoff = int(self._cfg_get("IG_RECONNECT_BACKOFF_START_MS", 1000))
        while self._want_connected:
            if self._connected:
                await asyncio.sleep(int(self._cfg_get("IG_WATCHDOG_INTERVAL_MS", 2000)) / 1000.0)
                continue

            if self._ever_connected:
                await self._emit_status(f"재연결 시도 예약... ({backoff} ms)")
                await asyncio.sleep(backoff / 1000.0)

            if not self._want_connected:
                break

            try:
                host, port = self._resolve_endpoint()
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(host, port),
                    timeout=max(0.5, float(self._cfg_get("IG_CONNECT_TIMEOUT_S", 3.0)))
                )
                self._reader, self._writer = reader, writer
                self._connected = True
                self._ever_connected = True
                backoff = int(self._cfg_get("IG_RECONNECT_BACKOFF_START_MS", 1000))

                # ★ Keepalive는 config에 따름(기본 False 권장)
                try:
                    sock = writer.get_extra_info("socket")
                    if sock is not None:
                        if bool(getattr(cfgc, "IG_TCP_KEEPALIVE", False)):
                            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
                        else:
                            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 0)
                except Exception:
                    pass

                # ★ 연결 직후 IO 시각 초기화
                self._last_io_mono = time.monotonic()

                # 라인 수신 루프 시작
                if self._reader_task and not self._reader_task.done():
                    self._reader_task.cancel()
                    try:
                        await self._reader_task
                    except asyncio.CancelledError:
                        pass
                    except Exception:
                        pass

                self._reader_task = asyncio.create_task(self._tcp_reader_loop(), name="IGTcpReader")

                await self._emit_status(f"{host}:{port} 연결 성공 (TCP)")
            except Exception as e:
                host, port = self._resolve_endpoint()
                await self._emit_status(f"{host}:{port} 연결 실패: {e}")
                backoff = min(backoff * 2, int(self._cfg_get("IG_RECONNECT_BACKOFF_MAX_MS", 20_000)))

    async def _tcp_reader_loop(self):
        assert self._reader is not None
        buf = bytearray()
        RX_MAX = 16 * 1024
        LINE_MAX = 512
        try:
            while self._connected and self._reader:
                chunk = await self._reader.read(128)
                if not chunk:
                    break
                self._last_io_mono = time.monotonic()   # ★ 수신 시각
                buf.extend(chunk)
                if len(buf) > RX_MAX:
                    del buf[:-RX_MAX]
                    await self._emit_status(f"수신 버퍼 과다(RX>{RX_MAX}); 최근 {RX_MAX}B만 보존")

                # CR/LF 라인 파싱
                while True:
                    i_cr = buf.find(b"\r")
                    i_lf = buf.find(b"\n")
                    if i_cr == -1 and i_lf == -1:
                        break
                    idx = i_cr if i_lf == -1 else (i_lf if i_cr == -1 else min(i_cr, i_lf))
                    line_bytes = buf[:idx]
                    drop = idx + 1
                    if drop < len(buf):
                        ch = buf[idx]
                        nxt = buf[idx + 1]
                        if (ch == 13 and nxt == 10) or (ch == 10 and nxt == 13):
                            drop += 1
                    del buf[:drop]

                    if len(line_bytes) > LINE_MAX:
                        line_bytes = line_bytes[:LINE_MAX]

                    try:
                        line = line_bytes.decode("ascii", "ignore").strip()
                    except Exception:
                        line = ""
                    if line:
                        self._on_line_from_tcp(line)

                while buf[:1] in (b"\r", b"\n"):
                    del buf[0:1]
        except asyncio.CancelledError:
            pass
        except Exception as e:
            # ★ 정상 종료(cleanup) 중이거나 재연결 비활성화면 조용히
            if getattr(self, "_want_connected", False) and not getattr(self, "_cleaning", False):
                await self._emit_status(f"리더 루프 예외: {e!r}")
        finally:
            await self._on_tcp_disconnected()

    async def _on_tcp_disconnected(self):
        self._connected = False

        current = asyncio.current_task()
        t = self._reader_task
        if t and not t.done() and t is not current:   # 자기 자신 cancel 방지
            t.cancel()
            try:
                await t
            except asyncio.CancelledError:
                pass
            except Exception:
                pass

        self._reader_task = None

        if self._writer:
            try:
                self._writer.close()
                # 정상 종료 대기 (짧은 제한)
                try:
                    await asyncio.wait_for(self._writer.wait_closed(), timeout=1.5)
                except asyncio.TimeoutError:
                    # 하드 클로즈 (RST)
                    transport = getattr(self._writer, "transport", None)
                    if transport:
                        transport.abort()
            except Exception:
                transport = getattr(self._writer, "transport", None)
                if transport:
                    transport.abort()

        self._reader = None
        self._writer = None

        # 라인 큐 비우기
        try:
            while True:
                self._line_q.get_nowait()
        except Exception:
            pass

        if getattr(self, "_want_connected", False) and not getattr(self, "_cleaning", False):
            await self._emit_status("IG TCP 연결 끊김")

        # 인플라이트 재시도/콜백
        if self._inflight is not None:
            cmd = self._inflight
            self._inflight = None
            if cmd.retries_left > 0:
                cmd.retries_left -= 1
                self._cmd_q.appendleft(cmd)
            else:
                self._safe_callback(cmd.callback, None)

    def _on_line_from_tcp(self, line: str):
        self._last_io_mono = time.monotonic()  # ★ 라인 단위 갱신
        try:
            self._line_q.put_nowait(line)
        except asyncio.QueueFull:
            self._log_status_nowait("라인 큐 포화 → 가장 오래된 라인 폐기")
            with contextlib.suppress(Exception):
                _ = self._line_q.get_nowait()
            with contextlib.suppress(Exception):
                self._line_q.put_nowait(line)

    # ---------------------------
    # 내부: 명령 워커/송수신
    # ---------------------------
    async def _cmd_worker_loop(self):
        """단일 명령 처리 루프(TCP Streams)."""
        while True:
            # cancel 지원
            await asyncio.sleep(0)
            if not self._cmd_q:
                await asyncio.sleep(0.01)
                continue
            if not self._connected or not self._writer:
                await asyncio.sleep(0.05)
                continue

            cmd = self._cmd_q.popleft()
            self._inflight = cmd
            sent_txt = cmd.cmd_str.strip()
            await self._emit_status(f"[SEND] {sent_txt} (tag={cmd.tag})")

            try:
                # ★ 전송 직전 프리플라이트
                await self._reopen_if_inactive()

                await self._absorb_late_lines(30)
                payload = cmd.cmd_str.encode("ascii", "ignore")

                # ★ 송신 직전에 IO 시각 갱신
                self._last_io_mono = time.monotonic()
                self._writer.write(payload)
                await asyncio.wait_for(self._writer.drain(), timeout=self._drain_timeout_s)
            except Exception as e:
                self._inflight = None
                await self._emit_status(f"[SEND-ERROR] {cmd.tag} {sent_txt} 전송 오류: {e!r}")
                if cmd.retries_left > 0:
                    cmd.retries_left -= 1
                    self._cmd_q.appendleft(cmd)
                else:
                    self._safe_callback(cmd.callback, None)
                await self._on_tcp_disconnected()
                continue

            # 응답 필요 없으면 gap만 지키고 다음
            if cmd.allow_no_reply:
                self._safe_callback(cmd.callback, None)
                self._inflight = None

                # ✅ SIG 0 같이 응답을 안 기다리는 명령의 "늦은 OK/에코"가
                # 다음 명령 응답을 오염시키지 않도록 짧게 흡수
                with contextlib.suppress(Exception):
                    await self._absorb_late_lines(min(150, int(cmd.gap_ms)))

                await asyncio.sleep(cmd.gap_ms / 1000.0)
                continue

            # 응답 대기 (에코 스킵)
            try:
                line = await self._read_one_line_skip_echo(sent_txt, cmd.timeout_ms / 1000.0)
            except asyncio.TimeoutError:
                self._inflight = None
                if cmd.retries_left > 0:
                    cmd.retries_left -= 1
                    await self._emit_status(f"[TIMEOUT] {cmd.tag} {sent_txt} / 재시도 남은횟수={cmd.retries_left}")
                    self._cmd_q.appendleft(cmd)
                    await self._on_tcp_disconnected()
                else:
                    await self._emit_status(f"[TIMEOUT] {cmd.tag} {sent_txt} / 재시도 소진")
                    self._safe_callback(cmd.callback, None)
                    await asyncio.sleep(cmd.gap_ms / 1000.0)
                continue

            # 정상 수신
            recv_txt = (line or "").strip()
            await self._emit_status(f"[RECV] {cmd.tag} {sent_txt} ← {recv_txt}")
            self._safe_callback(cmd.callback, recv_txt)
            self._inflight = None
            await asyncio.sleep(cmd.gap_ms / 1000.0)

    async def _read_one_line_skip_echo(self,sent_no_cr: str, timeout_s: float) -> str:
        """라인 큐에서 다음 라인을 읽되, 전송 에코와 빈 라인은 스킵."""
        deadline = time.monotonic() + timeout_s
        while True:
            remain = max(0.0, deadline - time.monotonic())
            if remain <= 0:
                raise asyncio.TimeoutError()
            line = await asyncio.wait_for(self._line_q.get(), timeout=remain)
            if not line:
                continue
            # 공백/대소문자/양끝 제어문자 차이로 인한 오검출 방지
            if self._skip_echo and line.strip().upper() == sent_no_cr.strip().upper():
                continue
            return line

    # ---------------------------
    # 내부: Base Pressure 흐름
    # ---------------------------
    async def _poll_rdi_loop(self, interval_ms: int):
        """주기적 RDI 폴링(미도달 시 대기→재시도, 예외 안전)."""
        try:
            # IG_WAIT_TIMEOUT이 비정상이어도 안전하게 숫자로
            wait_limit_s = float(self._cfg_get("IG_WAIT_TIMEOUT", 600))
            timeout_ms = int(self._cfg_get("IG_TIMEOUT_MS", 3000))

            while self._waiting_active:
                if not self._connected:
                    await asyncio.sleep(max(0.0, interval_ms / 1000.0))
                    continue

                # 1) RDI 1회 시도 (타임아웃은 per-command)
                line = await self._send_and_wait_line(
                    "RDI",
                    tag="[POLL RDI]",
                    timeout_ms=timeout_ms,
                    retries=0,
                )
                if not self._waiting_active:
                    break

                # 2) 처리: 도달/IG OFF/파싱 실패/미도달 모두 내부에서 결정
                await self._handle_rdi_line(line)
                if not self._waiting_active:
                    break  # 도달 또는 실패 처리로 종료된 경우

                # 미도달 안내 로그 추가 (유지 측정 중에는 '미도달'이 아니므로 내지 않음)
                if not self._hold_active:
                    await self._log_wait_again(interval_ms)

                # 3) 전체 대기 시간 초과 → 실패로 종료 (유지 측정 중이면 끝날 수 있게 그 몫만큼만 늘림)
                if (time.monotonic() - self._wait_start_s) > wait_limit_s + self._hold_extra_s():
                    await self._emit_status(f"시간 초과({wait_limit_s:.1f}s): 목표 압력 미도달")
                    await self._emit_failed("목표 압력 도달 실패")
                    self._waiting_active = False
                    await self._send_off_best_effort(wait_gap_ms=200)
                    break

                # 4) 목표 미도달이면 interval 만큼 기다렸다 다음 RDI 반복 (유지 측정도 같은 주기)
                await asyncio.sleep(max(0.0, interval_ms / 1000.0))

        except asyncio.CancelledError:
            # 정상 취소
            pass
        except Exception as e:
            # 조용히 죽지 않도록 실패 전환
            await self._emit_status(f"폴링 태스크 예외: {e!r}")
            await self._emit_failed("InternalError")
            self._waiting_active = False
            try:
                await self._send_off_best_effort(wait_gap_ms=200)
            except Exception:
                pass

    async def _handle_rdi_line(self, line: Optional[str]):
        """RDI 응답 처리(IG OFF → 재점등, 파싱, 도달 판정)."""
        if not self._waiting_active:
            return

        s = (line or "").strip()
        if not s:
            return  # 빈 응답 → 다음 주기에 재시도

        if s.upper() == "IG OFF":
            # ✅ 종료/취소 중에는 재점등 금지
            if not self._waiting_active or self._suspend_reignite:
                return

            # ✅ 유지 측정 중이면 취소(재점등 뒤 다시 목표 이하가 되면 처음부터)
            if self._hold_active:
                self._hold_reset()
                await self._emit_status("유지 측정 중 IG OFF 응답 → 유지 측정 취소(재점등 후 처음부터)")

            max_attempts = int(self._cfg_get("IG_REIGNITE_MAX_ATTEMPTS", 3))

            # ✅ 재점등 총 횟수 상한 (예: 3회) 초과 → 즉시 공정 실패 처리
            if self._total_reignite_attempts >= max_attempts:
                await self._emit_status(
                    f"IG OFF 응답 반복 → 자동 재점등 중단(상한 {max_attempts}회 도달). 공정 실패로 종료"
                )
                # 더 이상 이 wait 루프는 의미 없으므로 종료 플래그 설정
                self._waiting_active = False
                self._suspend_reignite = True
                self._last_wait_success = False

                # chamber_runtime → process_controller 로 전달되는 base_failed 이벤트
                await self._emit_failed("ReigniteLimit")

                # 정리도 백그라운드로 수행 (SIG 0 등)
                asyncio.create_task(self.cleanup())
                return

            # 상한에 아직 도달하지 않았다면 재점등 시도
            self._total_reignite_attempts += 1
            await self._emit_status(
                f"IG OFF 응답 감지 → 자동 재점등 시도({self._total_reignite_attempts}/{max_attempts})"
            )

            # 폴링 태스크 루프 내에서는 다음 콜로 재개
            ok = await self._try_re_on_with_backoff()
            if ok:
                await self._emit_status("재점등 성공. 첫 RDI 후 폴링 재개")
                await asyncio.sleep(self._first_read_delay_ms / 1000.0)
                # 즉시 한 번 더 읽어 최신화
                timeout_ms = int(self._cfg_get("IG_TIMEOUT_MS", 3000))
                line2 = await self._send_and_wait_line("RDI", tag="[AFTER RE-ON]", timeout_ms=timeout_ms, retries=0)

                await self._handle_rdi_line(line2)
            else:
                await self._emit_status("자동 재점등 실패(한도 도달). 폴링만 재개")
            return

        # 숫자 파싱 (예: '1.2x10e-5' → '1.2e-5')
        cleaned = s.lower().replace("x10e", "e")
        try:
            pressure = float(cleaned)
        except Exception:
            await self._emit_status(f"압력 읽기 실패(파싱): {repr(s)}")
            return

        await self._emit_pressure(pressure)

        # ✅ 유지 측정 사용(hold_s > 0) — 도달/완료 판단은 전부 여기서. hold_s <= 0 이면 아래 기존 경로 그대로
        if self._hold_s > 0:
            await self._hold_on_pressure(pressure)
            return

        if pressure <= self._target_pressure:
            await self._emit_status("목표 압력 도달")
            await self._emit_base_reached()
            self._waiting_active = False
            self._last_wait_success = True
            self._suspend_reignite = True

            # 그냥 정리만 예약하면 cleanup 내에서 SIG 0 보장됨
            asyncio.create_task(self.cleanup())
            return

    # ---------------------------
    # 내부: 유지 측정(hold) — hold_s > 0 일 때만 쓰인다
    # ---------------------------
    def _hold_reset(self) -> None:
        """유지 측정 진행 상태만 초기화한다(hold_s·주기 설정은 이번 wait 호출 값 유지)."""
        self._hold_active = False
        self._hold_start_mono = 0.0
        self._hold_first_p = None

    def _hold_margin_s(self) -> float:
        """유지 측정이 끝날 수 있게 hold_s 에 더하는 여유(초): RDI 응답 한도 2회 + 폴링 주기 2회 + 5초."""
        timeout_s = int(self._cfg_get("IG_TIMEOUT_MS", 3000)) / 1000.0
        return 2.0 * timeout_s + 2.0 * (max(0, int(self._poll_interval_ms)) / 1000.0) + 5.0

    def _hold_extra_s(self) -> float:
        """대기 한도에 더할 시간(초). 유지 측정 중일 때만 hold_s + 여유, 아니면 0.0(기존 계산 그대로)."""
        if not self._hold_active:
            return 0.0
        return self._hold_s + self._hold_margin_s()

    async def _hold_on_pressure(self, pressure: float) -> None:
        """유지 측정 판단(hold_s > 0). 처음 목표 이하 → 시작, hold_s 경과 후 첫 유효값 → 완료/미도달 복귀."""
        target = self._target_pressure
        if not self._hold_active:
            if pressure <= target:
                self._hold_active = True
                self._hold_start_mono = time.monotonic()
                self._hold_first_p = pressure
                await self._emit_status(
                    f"목표 압력 도달({pressure:.3e} Torr) → {self._hold_s:g}초 유지 측정 시작"
                )
            return

        if (time.monotonic() - self._hold_start_mono) < self._hold_s:
            return  # 유지 측정 중 — 값은 pressure 이벤트로 이미 나감

        p0 = self._hold_first_p
        p0_txt = f"{p0:.3e}" if p0 is not None else "?"
        if pressure <= target:
            await self._emit_status(f"유지 측정 완료: 최종 {pressure:.3e} Torr (도달 시 {p0_txt} Torr)")
            self._hold_reset()
            await self._emit_base_reached(pressure)
            self._waiting_active = False
            self._last_wait_success = True
            self._suspend_reignite = True

            # 기존 도달 처리와 같음 — cleanup 내에서 SIG 0 보장
            asyncio.create_task(self.cleanup())
            return

        self._hold_reset()
        await self._emit_status(
            f"유지 측정 완료: 최종 {pressure:.3e} Torr > 목표 {target:.3e} Torr (도달 시 {p0_txt} Torr) "
            f"→ 미도달, 일반 폴링으로 계속 대기"
        )

    async def _try_re_on_with_backoff(self) -> bool:
        """IG OFF → SIG 1 재점등; config의 IG_REIGNITE_BACKOFF_MS 적용."""
        # ✅ 종료/취소 중이면 즉시 중단
        if not self._waiting_active or self._suspend_reignite:
            return False

        # ms 리스트를 초로 변환
        backoffs = self._cfg_get("IG_REIGNITE_BACKOFF_MS", [2000, 5000, 10000])
        delays_s = [max(0, int(ms)) / 1000.0 for ms in backoffs] or [2.0, 5.0, 10.0]

        for sec in delays_s:
            if not self._waiting_active or self._suspend_reignite:
                return False
            ok = await self._send_and_expect_ok("SIG 1", tag="[IG RE-ON]", retries=3)
            if ok:
                return True
            await self._emit_status(f"재점등 실패 → {int(sec*1000)}ms 후 재시도")
            await asyncio.sleep(sec)

        return False

    async def _send_and_expect_ok(self, cmd: str, *, tag: str, retries: int) -> bool:
        """cmd 송신 후 'OK'로 시작하는 응답을 기대."""
        for i in range(max(1, int(retries))):
            timeout_ms = int(self._cfg_get("IG_TIMEOUT_MS", 3000))
            line = await self._send_and_wait_line(cmd, tag=tag, timeout_ms=timeout_ms, retries=0)
            if (line or "").strip().upper().startswith("OK"):
                return True
            # 'OK'가 아니면 재연결 트리거
            await self._on_tcp_disconnected()
            # 다음 루프에서 워치독이 다시 연결하고 우리는 다시 시도
        return False

    async def _send_and_wait_line(self, cmd: str, *, tag: str, timeout_ms: int, retries: int = 1) -> Optional[str]:
        """
        cmd를 큐로 보내고 한 줄 응답을 기다린다(에코 스킵).
        재시도는 이 함수가 직접 수행하며, 워커에는 retries_left=0으로 넣는다.
        """
        attempts = max(0, int(retries)) + 1
        for attempt in range(attempts):
            fut: asyncio.Future[Optional[str]] = asyncio.get_running_loop().create_future()

            def _cb(line: Optional[str]):
                if not fut.done():
                    fut.set_result(line)

            # 워커 쪽 재시도는 끈다(retries_left=0)
            self.enqueue(
                cmd,
                _cb,
                timeout_ms=timeout_ms,   # timeout만 함수 인자로 유지
                tag=tag,
                retries_left=0,
                allow_no_reply=False,
            )
            try:
                # 워커 타임아웃 + 약간의 마진(네고 가능)
                return await asyncio.wait_for(fut, timeout=(timeout_ms / 1000.0) + 0.5)
            except asyncio.TimeoutError:
                await self._emit_status(f"{tag} '{cmd}' 응답 타임아웃({timeout_ms}ms)")
                if attempt < attempts - 1:
                    await self._on_tcp_disconnected()
                    await asyncio.sleep(0)
                    continue
                return None

    async def _send_off_best_effort(self, wait_gap_ms: int = 300) -> bool:
        # 0) 가능하면 "큐(워커)"로 보내서 [SEND] 로그 + 프리플라이트(_reopen_if_inactive) 경유
        if (
            self._connected and self._writer
            and self._cmd_worker_task and not self._cmd_worker_task.done()
        ):
            try:
                timeout_ms = int(self._cfg_get("IG_TIMEOUT_MS", 3000))
                gap_base_ms = int(self._cfg_get("IG_GAP_MS", 1000))

                self.enqueue(
                    "SIG 0",
                    timeout_ms=timeout_ms,
                    gap_ms=max(int(wait_gap_ms), gap_base_ms),
                    tag="[IG OFF]",
                    retries_left=0,          # 워커 재시도는 끔(OFF는 best-effort)
                    allow_no_reply=True,     # 응답은 안 기다림
                )
                
                # 큐에서 빠져나가 실제 write/drain까지 끝날 시간을 약간 보장
                await self._drain_until_idle(timeout_ms=max(600, int(wait_gap_ms) + 300))
                await asyncio.sleep(max(0, int(wait_gap_ms)) / 1000.0)
                return True
            except Exception as e:
                await self._emit_status(f"IG OFF 큐 전송 실패 → direct-write로 폴백: {e!r}")
                # 아래 direct-write로 폴백

        # 1) 온라인: 현재 writer 로 바로 송신 (폴백)
        if self._connected and self._writer:
            try:
                await self._emit_status("[SEND] SIG 0 (direct)")
                self._last_io_mono = time.monotonic()
                self._writer.write(b"SIG 0" + self._tx_eol)
                await asyncio.wait_for(self._writer.drain(), timeout=self._drain_timeout_s)
                await asyncio.sleep(max(0, wait_gap_ms) / 1000.0)
                return True
            except Exception as e:
                await self._emit_status(f"IG OFF 전송 실패(online): {e!r}")

        # 2) 오프라인: 임시 TCP one-shot
        # ✅ 임시 TCP 도 같은 관문 — 수동 IG 가 포트를 쥐고 있으면 먼저 비켜 받는다(강제 종료된 수동 인스턴스는 보내지 않음)
        _oneshot_s = (max(0.5, float(self._cfg_get("IG_CONNECT_TIMEOUT_S", 3.0))) + self._drain_timeout_s
                      + max(0, int(wait_gap_ms)) / 1000.0 + 1.0)
        if not await _manual_gate_before_connect(self, oneshot_s=_oneshot_s):
            return False
        try:
            # 2) 오프라인: 임시 TCP one-shot
            host, port = self._resolve_endpoint()
            _, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port),
                timeout=max(0.5, float(self._cfg_get("IG_CONNECT_TIMEOUT_S", 3.0)))
            )
            writer.write(b"SIG 0" + self._tx_eol)
            await asyncio.wait_for(writer.drain(), timeout=self._drain_timeout_s)
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
            await asyncio.sleep(max(0, wait_gap_ms) / 1000.0)
            return True
        except Exception as e:
            await self._emit_status(f"직접 OFF 전송 실패({host}:{port} one-shot): {e!r}")
            return False

    # ---------------------------
    # 내부: 큐/콜백/로깅/이벤트
    # ---------------------------
    def _purge_pending(self, reason: str = "") -> int:
        """인플라이트/대기 명령을 모두 취소하고 버퍼 큐를 비움."""
        purged = 0
        if self._inflight is not None:
            cmd = self._inflight
            self._inflight = None
            purged += 1
            self._safe_callback(cmd.callback, None)

        while self._cmd_q:
            cmd = self._cmd_q.popleft()
            purged += 1
            self._safe_callback(cmd.callback, None)

        # 라인 큐 비우기
        try:
            while True:
                self._line_q.get_nowait()
        except Exception:
            pass

        # 동기 구간: 즉시 status 푸시
        self._log_status_nowait(f"대기 중 명령 {purged}개 폐기 ({reason})")
        return purged

    def _safe_callback(self, cb: Optional[Callable[[Optional[str]], None]], arg: Optional[str]):
        if cb is None:
            return
        try:
            cb(arg)
        except Exception:
            pass

    def _q_put_event_nowait(self, ev: IGEvent):
        """이벤트 큐가 가득 차면 가장 오래된 항목을 버리고 새 이벤트를 넣는다."""
        try:
            self._event_q.put_nowait(ev)
        except asyncio.QueueFull:
            try:
                _ = self._event_q.get_nowait()
            except Exception:
                pass
            try:
                self._event_q.put_nowait(ev)
            except Exception:
                pass

    def _log_status_nowait(self, msg: str) -> None:
        """await 불가한 동기 구간에서 status 이벤트 즉시 푸시"""
        self._q_put_event_nowait(IGEvent(kind="status", message=msg))

    async def _emit_status(self, msg: str):
        self._q_put_event_nowait(IGEvent(kind="status", message=msg))

    async def _emit_pressure(self, p: float):
        self._last_pressure = p
        self._last_pressure_mono = time.monotonic()   # ✅ 읽기 전용 접근자(last_pressure_info)용
        self._q_put_event_nowait(IGEvent(kind="pressure", pressure=p))

    async def _emit_base_reached(self, pressure: Optional[float] = None):
        """base_reached 이벤트. 유지 측정이면 최종 압력을 pressure 에 싣는다(기존 호출은 None — 예전과 같음)."""
        self._q_put_event_nowait(IGEvent(kind="base_reached", pressure=pressure))

    async def _emit_failed(self, why: str):
        msg = why

        # ✅ 목표 미도달 실패일 때만 "최종 압력"을 뒤에 붙임
        if why == "목표 도달 실패" and self._last_pressure is not None:
            msg = (
                f"{why} (최종 {self._last_pressure:.3e} Torr, "
                f"목표 {self._target_pressure:.3e} Torr)"
            )

        self._q_put_event_nowait(IGEvent(kind="base_failed", message=msg))

    # ---------------------------
    # 내부: 유틸
    # ---------------------------
    async def _drain_until_idle(self, timeout_ms: int = 300):
        """_inflight이 비고 큐가 빌 때까지 잠깐 대기(상한 시간 내)."""
        deadline = time.monotonic() + max(0, timeout_ms) / 1000.0
        while time.monotonic() < deadline:
            if self._inflight is None and not self._cmd_q:
                break
            await asyncio.sleep(0.01)

    async def _absorb_late_lines(self, budget_ms: int = 120):
        deadline = time.monotonic() + max(0, budget_ms) / 1000.0
        drained = 0
        while time.monotonic() < deadline:
            try:
                _ = self._line_q.get_nowait()
                drained += 1
            except asyncio.QueueEmpty:
                await asyncio.sleep(0.005)
        if drained:
            await self._emit_status(f"이전 늦은 응답 {drained}개 흡수(다음 명령 오염 방지)")

    async def _log_wait_again(self, interval_ms: int):
        sec = max(0, int(interval_ms)) // 1000
        if self._last_pressure is not None:
            await self._emit_status(
                f"목표 미도달: 현재 {self._last_pressure:.3e} Torr > 목표 {self._target_pressure:.3e} Torr → {sec}초 후 재시도"
            )
        else:
            await self._emit_status(f"목표 미도달 → {sec}초 후 재시도")


    # === IGControllerLike 호환용 얇은 쉼(옵션) ===
    async def ensure_on(self, attempts: int = 5) -> None:
        """
        IGControllerLike.ensure_on 구현:
        - 워치독/워커가 안 떠 있으면 start()
        - 'SIG 1'을 보내 'OK' 응답을 확인 (attempts: 시도 횟수, 기본 5 — 예전과 같음)
        """
        # 워치독/워커 보장
        await self.start()

        ok = await self._send_and_expect_ok("SIG 1", tag="[ensure_on]", retries=attempts)
        if not ok:
            raise RuntimeError("SIG 1 failed (ensure_on)")

    async def ensure_off(self) -> None:
        """
        IGControllerLike.ensure_off 구현:
        - 응답을 기다리지 않고 best-effort로 SIG 0 보장
        """
        await self._send_off_best_effort(wait_gap_ms=300)

    async def read_pressure(self) -> float:
        """
        IGControllerLike.read_pressure 구현:
        - 'RDI' 1회 → 라인 파싱 → Torr(float) 반환
        """
        timeout_ms = int(self._cfg_get("IG_TIMEOUT_MS", 3000))
        line = await self._send_and_wait_line("RDI", tag="[read_pressure]", timeout_ms=timeout_ms, retries=0)
        
        if not line:
            raise RuntimeError("RDI timeout")

        s = line.strip().lower().replace("x10e", "e")
        try:
            return float(s)
        except Exception:
            raise RuntimeError(f"parse error: {line!r}")
        
    # =============== 읽기 전용 접근자 · 수동(IgManualService)용 얇은 메서드 ===============
    def endpoint(self) -> tuple[str, int]:
        """현재 엔드포인트(정규화)."""
        return normalize_endpoint(*self._resolve_endpoint())

    def session_active(self) -> bool:
        """세션 활성: 워치독·명령 워커·리더가 살아 있거나, 연결 중·정리 중·임시 TCP 진행 중이거나, 수동 양보를 기다리는 중."""
        for t in (self._watchdog_task, self._cmd_worker_task, self._reader_task):
            if t is not None and not t.done():
                return True
        if self._cleaning or time.monotonic() < getattr(self, "_oneshot_until", 0.0):
            return True                     # 정리 중·임시 TCP SIG 0 진행 중
        return bool(self._connected) or getattr(self, "_manual_yield_pending", 0) > 0

    def is_base_waiting(self) -> bool:
        """wait_for_base_pressure 진행 중이면 True."""
        return bool(self._waiting_active)

    def last_pressure_info(self) -> tuple[Optional[float], Optional[float]]:
        """(마지막 압력 Torr, 읽은 시각 time.monotonic()) — 없으면 (None, None)."""
        if self._last_pressure is None:
            return None, None
        return self._last_pressure, getattr(self, "_last_pressure_mono", None)

    async def send_off(self) -> bool:
        """SIG 0 최선 송신(응답은 안 기다림 — ensure_off 와 같은 경로). True = 보냄, False = 못 보냄."""
        return bool(await self._send_off_best_effort(wait_gap_ms=300))

    async def read_rdi_line(self, timeout_ms: Optional[int] = None) -> Optional[str]:
        """RDI 1회 — 응답 원문 1줄(None = 무응답). 이벤트 큐에는 [SEND]/[RECV] status 만 남는다(구독자 없으면 버려짐)."""
        if timeout_ms is None:
            timeout_ms = int(self._cfg_get("IG_TIMEOUT_MS", 3000))
        line = await self._send_and_wait_line("RDI", tag="[MANUAL RDI]", timeout_ms=int(timeout_ms), retries=0)
        return line.strip() if line is not None else None

    def manual_force_close(self) -> None:
        """수동 인스턴스 강제 종료(동기): 모든 태스크 취소, TCP 즉시 끊기(abort), 이후 연결·송신 금지."""
        _SILENCED_IGS.add(self)
        self._want_connected = False
        self._waiting_active = False
        self._suspend_reignite = True
        cur = asyncio.current_task()
        for t in (self._polling_task, self._bg_poll_task, self._cmd_worker_task,
                  self._watchdog_task, self._reader_task):
            if t is not None and not t.done() and t is not cur:
                t.cancel()
        w = self._writer
        if w is not None:
            tr = getattr(w, "transport", None)
            if tr is not None:
                with contextlib.suppress(Exception):
                    tr.abort()
        self._connected = False
        self._writer = None
        self._reader = None
        self._cmd_q.clear()
        self._inflight = None

    # ====================== Nport 시리얼 해제 함수 ======================
    # _last_reset_mono: float = 0.0  # 클래스 차원 쿨다운 기록

    # async def _force_release_nport_port(
    #     self,
    #     *,
    #     dll_path: str | None = None,
    #     override_port_index: int | None = None,
    #     lock_timeout_ms: int = 15000,
    #     cooldown_sec: float = 2.0,
    # ):
    #     if os.name != "nt":
    #         return  # 비-Windows는 조용히 skip

    #     # 운영 중 긴급 차단 스위치
    #     if os.environ.get("IG_DISABLE_IPSERIAL_RESET", "").strip().lower() in ("1","true","yes","y"):
    #         await self._emit_status("[IPSerial] reset disabled by env(IG_DISABLE_IPSERIAL_RESET)")
    #         return

    #     # 과도한 리셋 방지
    #     now = time.monotonic()
    #     if (now - getattr(self, "_last_reset_mono", 0.0)) < float(cooldown_sec):
    #         await self._emit_status(f"[IPSerial] skip: cooldown {cooldown_sec:.1f}s")
    #         return

    #     host, tcp_port = self._resolve_endpoint()
    #     port_index = _guess_nport_index_from_tcp_port(tcp_port, override_port_index)

    #     with _WinGlobalMutex(_IPSERIAL_MUTEX_NAME, timeout_ms=int(lock_timeout_ms)) as mx:
    #         if not mx.acquired:
    #             await self._emit_status("[IPSerial] skip: failed to acquire global lock (timeout)")
    #             return

    #         def _work():
    #             exe_dir = Path(sys.argv[0]).resolve().parent
    #             default_dll = exe_dir / "dll" / "IPSerial.dll"
    #             final_dll = str(dll_path or default_dll)
    #             ipser = _MoxaIPSerial(final_dll)  # 싱글톤 재사용
    #             rc = ipser.reset_port(host, port_index)
    #             return rc, final_dll

    #         loop = asyncio.get_running_loop()
    #         rc, used_dll = await loop.run_in_executor(None, _work)

    #     self._last_reset_mono = time.monotonic()
    #     await self._emit_status(
    #         f"[IPSerial] reset: host={host}, index={port_index}, rc={rc}, dll='{used_dll}'"
    #     )
    # ====================== Nport 시리얼 해제 함수 ======================

    # =============== chamber_runtime.py 호환용 어댑터 ===============
    # 1) 워치독 컨트롤 (일시정지/재개)
    async def pause_watchdog(self) -> None:
        """자동 재연결 워치독만 잠시 멈춤(현재 연결은 유지 가능)."""
        self._wd_paused = True
        self._want_connected = False
        t = self._watchdog_task
        if t and not t.done():
            # ✅ 취소한 워치독을 기다릴 때의 CancelledError 를 받는다
            #    (기존: 여기서 끊겨 _bounce_connection 의 연결 끊기/워치독 재개 미실행 → 주소 변경 후 예전 주소에 붙은 채 남음)
            await self._cancel_and_wait(t)
        self._watchdog_task = None

    async def resume_watchdog(self) -> None:
        """pause_watchdog 이후 워치독 재개."""
        self._wd_paused = False
        await self.start()  # start()는 이미 안전하게 재가동 보장

    # 2) 공정 상태 훅: 상시 압력 폴링 on/off
    def set_process_status(self, should_poll: bool) -> None:
        """
        공정 중이면 주기적으로 RDI를 읽어 pressure 이벤트를 방출하고,
        공정이 아니면 폴링을 중단한다. (wait_for_base()와는 별개 루프)
        """
        # ✅ 동기 컨텍스트에서도 안전하게 loop 확보
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = asyncio.get_event_loop_policy().get_event_loop()

        if should_poll:
            # ✅ 워치독/워커가 안 떠있을 수도 있으니 안전하게 start 예약
            loop.create_task(self.start())

            if self._bg_poll_task is None or self._bg_poll_task.done():
                self._bg_poll_task = loop.create_task(self._bg_poll_loop(), name="IGBgPoll")
        else:
            t = self._bg_poll_task
            if t:
                t.cancel()
            self._bg_poll_task = None

            # 공정 종료 시 잔여 명령/응답라인 정리(다음 공정 오염 방지)
            self._waiting_active = False
            self._suspend_reignite = True
            self._purge_pending("process finished")

    async def _bg_poll_loop(self):
        try:
            while True:
                # base 대기 중이면 이 루프는 한템포 쉬어 상호 간섭 방지
                if getattr(self, "_waiting_active", False):
                    await asyncio.sleep(0.2)
                    continue

                # 연결 안 되었으면 인터벌만큼 대기
                if not self._connected:
                    await asyncio.sleep(self._bg_poll_interval_ms / 1000.0)
                    continue

                # 1회 RDI → pressure 이벤트
                timeout_ms = int(self._cfg_get("IG_TIMEOUT_MS", 3000))
                line = await self._send_and_wait_line("RDI", tag="[BG-POLL RDI]", timeout_ms=timeout_ms, retries=0)

                if line:
                    s = line.strip().lower().replace("x10e", "e")
                    try:
                        p = float(s)
                        await self._emit_pressure(p)
                    except Exception:
                        # 파싱 실패는 조용히 스킵
                        pass

                await asyncio.sleep(self._bg_poll_interval_ms / 1000.0)
        except asyncio.CancelledError:
            pass

    # 3) 엔드포인트 변경 + 즉시 재연결 옵션
    def set_endpoint(self, host: str, port: int, *, reconnect: bool = True) -> None:
        """런타임 엔드포인트 변경. reconnect=True면 곧바로 재연결 시도."""
        self._override_host = str(host)
        self._override_port = int(port)
        if reconnect:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = asyncio.get_event_loop_policy().get_event_loop()
            loop.create_task(self._bounce_connection())

    async def _bounce_connection(self) -> None:
        await self.pause_watchdog()
        # 현재 TCP 세션을 정리하고
        try:
            await self._on_tcp_disconnected()
        except Exception:
            pass
        # 워치독을 다시 올려 새 엔드포인트로 접속
        await self.resume_watchdog()

    # 4) 커맨드 라우터(PLC/MFC와 동일 패턴)
    async def command(self, cmd: str, **kwargs) -> None:
        """
        IG용 문자열 명령 라우터.
        - ENSURE_ON / ENSURE_OFF
        - READ_PRESSURE
        - WAIT_FOR_BASE(target: float, interval_ms?: int)
        - CANCEL_WAIT
        - SET_ENDPOINT(host: str, port: int, reconnect?: bool)
        """
        key = (cmd or "").strip().upper()

        try:
            if key == "ENSURE_ON":
                await self.ensure_on()

            elif key == "ENSURE_OFF":
                await self.ensure_off()

            elif key == "READ_PRESSURE":
                p = await self.read_pressure()
                await self._emit_pressure(p)

            elif key == "WAIT_FOR_BASE":
                target = float(kwargs.get("target"))
                interval_ms = int(kwargs.get("interval_ms", self._bg_poll_interval_ms))
                await self.wait_for_base_pressure(target, interval_ms=interval_ms)

            elif key == "CANCEL_WAIT":
                await self.cancel_wait()

            elif key == "SET_ENDPOINT":
                host = kwargs["host"]
                port = int(kwargs["port"])
                reconnect = bool(kwargs.get("reconnect", True))
                self.set_endpoint(host, port, reconnect=reconnect)

            else:
                await self._emit_status(f"[command] 지원하지 않는 IG 명령: {cmd!r}")
        except Exception as e:
            await self._emit_status(f"[command] 예외: {e!r}")

    # (선택) 별칭
    apply_command = command
    # =============== chamber_runtime.py 호환용 어댑터 ===============

    async def _reopen_if_inactive(self):
        """보내기 직전에 유휴 시간 초과/세션 비정상 여부를 점검하고 필요 시 즉시 재연결."""
        # 세션 자체가 없거나 닫혔으면 바로 재연결
        if not self._writer or self._writer.is_closing() or not self._connected:
            await self._on_tcp_disconnected()
            return  # 워치독이 곧 다시 붙임

        # 유휴 시간 검사 (0이면 기능 끔)
        if self._inactivity_s > 0:
            idle = time.monotonic() - (self._last_io_mono or 0.0)
            if idle >= self._inactivity_s:
                await self._emit_status(f"[IG] idle {idle:.1f}s ≥ {self._inactivity_s:.1f}s → 세션 재시작")
                await self._on_tcp_disconnected()  # 워치독이 재연결





