# main.py
# -*- coding: utf-8 -*-
from __future__ import annotations

import sys
import os

# ✅ 파일 선택 헬퍼 모드 — 메인 프로그램이 파일 창을 띄울 때 같은 실행 파일을 "--pick-file" 로 한 번 더 실행한다
#    (util/file_pick.py, 2026-12-16 16:09 메인 루프 32초 정지 → 히터 워치독 트립 대책).
#    아래의 무거운 import·설정 로드·로그 파일 생성·장비/서버(50070)/카메라 초기화보다 먼저 분기해야 한다.
#    QApplication 하나와 파일 창만 띄우고, 결과 파일을 쓴 뒤 정리 단계 없이 바로 끝낸다(결과는 이미 기록됨).
if "--pick-file" in sys.argv[1:]:
    if not getattr(sys, "frozen", False):
        _pf_dir = os.path.dirname(os.path.abspath(__file__))
        if _pf_dir not in sys.path:
            sys.path.insert(0, _pf_dir)
    from util.file_pick import run_pick_file_mode, hard_exit
    hard_exit(run_pick_file_mode(sys.argv[1:]))

import asyncio
import re
import atexit
import logging
import contextlib
import threading
import time
from typing import Optional, Literal
from pathlib import Path
from datetime import datetime
from contextvars import ContextVar

# (선택) 개발 실행 시 import 깨짐 방지
_BASE_DIR = Path(__file__).resolve().parent
if str(_BASE_DIR) not in sys.path:
    sys.path.insert(0, str(_BASE_DIR))

# ✅ Windows 이벤트루프 정책은 Qt/qasync/import 전에 먼저 고정
if sys.platform.startswith("win"):
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

# 추가: host 설치 유틸
# ✅ 내부 모듈 import는 그 다음
from host.setup import install_host
from controller.runtime_state import runtime_state

from PySide6.QtWidgets import (QApplication, QWidget, QStackedWidget, QPlainTextEdit,
                               QTextEdit, QPushButton, QFileDialog, QDialog)
from PySide6.QtCore import Qt, QTimer, QRect, QSettings
from itertools import chain  # ← 추가
from PySide6.QtGui import QCloseEvent
from qasync import QEventLoop

# ✅ Qt(C++) 객체가 이미 delete된 상태인지 체크 (Access Violation 방어)
try:
    from shiboken6 import isValid as _qt_is_valid
except Exception:
    def _qt_is_valid(obj) -> bool:
        return obj is not None

# UI / Controller
from ui.main_window import Ui_Form
from runtime.tsp_runtime import TSPPageController
from runtime.pre_sputter_runtime import PreSputterRuntime
from controller.chat_notifier import ChatNotifier

# 공유 장비(PLC, IG, MFC)
from device.plc import AsyncPLC
from device.mfc import AsyncMFC
from device.ig import AsyncIG

# ▶ 런타임 래퍼
from runtime.chamber_runtime import ChamberRuntime
from runtime.plasma_cleaning_runtime import PlasmaCleaningRuntime  # type: ignore
from runtime.server_page import ServerPage  # ✅ NEW (server_page.py 위치에 맞게 경로 조정)

# 챔버별 설정
from lib import config_ch1, config_ch2
from lib import config_common as cfgc
from lib import link_state  # PLC 링크 다운 중 억제된 알림 건수(재연결 카드에 합산)
from lib import turbo_watch  # 터보 꺼짐 지속 알림 발송기(PLC 끊김 전용 방)
from lib import config_local as cfgl  # CHAT_WEBHOOK_URL 로드

# 에러코드 팝업
from PySide6.QtWidgets import QMessageBox
from util.timed_popup import attach_autoclose
from util.file_pick import pick_open_file  # 공용 비동기 파일 열기(드래그 앤 드롭 끔·ReadOnly·삭제 경로 1개)

# ✅ Runtime Dump(수동 상태 스냅샷) - PyInstaller 누락 방지용(없어도 크래시 안 나게)
try:
    from util.runtime_dump import request_dump
except Exception:
    request_dump = None

# 시스템 로그 저장
from util.app_logging import (
    setup_app_logging,
    install_global_exception_hooks,
    install_asyncio_exception_logging,
    install_warnings_logging,
    install_qt_message_logging,
    uninstall_qt_message_logging,
    install_signal_logging,
    get_app_logger,
    classify_log_level,
)

# ───────────────────────────────────────────────────────────
# PLC 로그 출처를 담는 컨텍스트 (CH1 / CH2 / PC 등)
PLC_ORIGIN: ContextVar[Optional[str]] = ContextVar("PLC_ORIGIN", default=None)

class _PLCProxy:
    """
    AsyncPLC에 대한 얇은 래퍼.
    - 메서드 호출 시 ContextVar(PLC_ORIGIN)에 origin을 세팅한 뒤 실제 AsyncPLC 메서드를 호출.
    - 호출이 끝나면 컨텍스트를 원래대로 돌려놓는다.
    """

    def __init__(self, plc: AsyncPLC, origin: str):
        self._plc = plc
        self._origin = origin

    def __getattr__(self, name):
        attr = getattr(self._plc, name)

        # 속성/필드는 그대로 전달
        if not callable(attr):
            return attr

        # ★ is_connected 는 동기 bool 리턴 메서드라서
        #   프리플라이트(_is_dev_connected)에서 동기 방식으로 바로 호출해야 함.
        #   따라서 Proxy에서 비동기 wrapper 로 감싸지 않고 그대로 돌려준다.
        if name == "is_connected":
            return attr

        async def _wrapper(*args, **kwargs):
            token = PLC_ORIGIN.set(self._origin)
            try:
                result = attr(*args, **kwargs)
                if asyncio.iscoroutine(result):
                    return await result
                return result
            finally:
                PLC_ORIGIN.reset(token)

        return _wrapper

# ───────────────────────────────────────────────────────────
CH_HINT_RE = re.compile(r"\[CH\s*(\d)\]|\bCH(?:=|:)?\s*(\d)\b", re.IGNORECASE)
# ───────────────────────────────────────────────────────────

# ✅ SYSTEM 일자 로그 (공정 로그 파일이 없을 때의 최종 보관처)
#    import 실패가 런타임을 죽이지 않도록 방어한다.
try:
    from util.system_log import system_log_append as _system_log_append
except Exception:  # pragma: no cover
    def _system_log_append(source: str, msg: str) -> None:  # type: ignore[misc]
        return


class MainWindow(QWidget):
    def __init__(self, loop: Optional[asyncio.AbstractEventLoop] = None):
        super().__init__()
        self.ui = Ui_Form()
        self.ui.setupUi(self)

        # ✅ settings.json → config 모듈에 안전하게 덮어쓰기
        try:
            from lib._config_loader import load_settings
            load_settings()
        except Exception as e:
            try:
                print(f"[Config] startup apply failed: {e!r}", file=sys.stderr)
            except Exception:
                pass

        # ✅ Config 팝업 인스턴스 보관(가비지컬렉션/중복창 방지)
        self._boot_plc_task: Optional[asyncio.Task] = None
        self._host_task: Optional[asyncio.Task] = None

        # ✅ 종료 시퀀스 상태 플래그
        self._closing_started: bool = False
        self._close_ready: bool = False
        self._close_task: Optional[asyncio.Task] = None

        # ✅ 공정 중 종료 차단 팝업 중복 방지
        self._close_block_popup_open: bool = False

        # ✅ 종료 확인 팝업 중복 방지
        self._close_confirm_popup_open: bool = False

        # ✅ 공정 중 종료 시도 dump 중복 방지
        self._close_block_dumped_once: bool = False

        # ✅ Integration Time 입력칸을 'Process Name' 입력으로 재활용 (CH1/CH2)
        #   - CSV 자동공정: Process_name 표시
        #   - UI 수동공정: 사용자가 입력 → 로그/구글챗/CSV(Process Note)에 기록
        try:
            self.ui.ch1_integrationTime_label.setText("Process Name")
            self.ui.ch2_integrationTime_label.setText("Process Name")
            # CH1 위젯은 오브젝트명이 오타(intergration)라서 그대로 사용
            tip = "공정명(로그/구글챗/CSV Process Note에 기록). Integration Time은 기본 60ms로 고정됩니다."
            self.ui.ch1_intergrationTime_edit.setToolTip(tip)
            self.ui.ch2_integrationTime_edit.setToolTip(tip)
        except Exception:
            pass

        # ✅ loop/logger를 먼저 준비(시그널 핸들러에서 사용하므로)
        self._loop = loop or asyncio.get_event_loop()
        self._logger = get_app_logger()

        # Power_Select 버튼 토글 → PLC 코일 쓰기 (비동기)
        self.ui.Power_Select_button.toggled.connect(
            lambda on: self._loop.create_task(self._on_power_select_toggled(on))
        )
        
        # ▼ 추가: 텍스트 에디트에서 Tab을 '다음 칸 이동'으로 동작시키기
        self._enable_tab_moves_focus()

        self._apply_ui_defaults_from_config(overwrite=False)

        # --- 스택 및 페이지 매핑 (UI 객체명 고정)
        self._stack: QStackedWidget = self.ui.stackedWidget
        self._pages: dict[str, QWidget] = {
            "pc":  self.ui.page_3,  # Plasma Cleaning
            "ch1": self.ui.page,    # CH1
            "ch2": self.ui.page_2,  # CH2
        }

        # === 공용(공유) 리소스 생성 ===
        # ✅ 구글챗 전송 보관함(util/chat_outbox) — 알림기보다 먼저 시작한다.
        #    전용 스레드가 보내고, 실패하면 보관했다가 다시 보낸다. 상태가 바뀔 때만 1줄을 SYSTEM 로그에 남긴다.
        self._start_chat_outbox(self._loop)

        # ✅ Chat Notifier를 용도별로 분리 (CH1/CH2/PC/TSP/HOST)
        url = getattr(cfgl, "CHAT_WEBHOOK_URL", None)

        def _new_chat(label: str) -> Optional[ChatNotifier]:
            if not url:
                return None
            c = ChatNotifier(url)
            try:
                c.setObjectName(f"ChatNotifier_{label}")
            except Exception:
                pass
            c.start()
            return c

        self.chat_host = _new_chat("HOST")
        self.chat_ch1  = _new_chat("CH1")
        self.chat_ch2  = _new_chat("CH2")
        self.chat_pc   = _new_chat("PC")
        self.chat_tsp  = _new_chat("TSP")

        # ★ PLC 끊김 전용 ChatNotifier (별도 웹훅 URL)
        _plc_url = (getattr(cfgl, "CHAT_WEBHOOK_PLC_DISCONNECT_URL", "") or "").strip()
        self.chat_plc = ChatNotifier(_plc_url) if _plc_url else None
        if self.chat_plc is not None:
            try:
                self.chat_plc.setObjectName("ChatNotifier_PLC_DISCONNECT")
            except Exception:
                pass
            self.chat_plc.set_defer(False)   # 끊김/재연결은 항상 즉시 전송
            self.chat_plc.start()

        # ★ 클라이언트(로봇) 요청 공정 전용 ChatNotifier (별도 웹훅 URL, 비어 있으면 기능 꺼짐)
        #   호스트 요청 공정 로그(util/host_process_log)에 기록이 생길 때만 시작/종료/에러 카드를 보낸다
        #   (공유 CSV 와 같은 기준 — UI·파일·Pre-Sputter 시작은 대상 아님). 기존 방 알림은 그대로.
        _cp_url = (getattr(cfgl, "CHAT_WEBHOOK_CLIENT_PROCESS_URL", "") or "").strip()
        self.chat_client = ChatNotifier(_cp_url) if _cp_url else None
        if self.chat_client is not None:
            try:
                self.chat_client.setObjectName("ChatNotifier_CLIENT_PROCESS")
            except Exception:
                pass
            self.chat_client.set_defer(False)   # 시작/종료/에러는 항상 즉시 전송
            self.chat_client.start()

            # 기록 이벤트는 워커 스레드(재시작 복구)에서도 온다 → 전송은 반드시 이벤트 루프 스레드로 넘긴다
            def _emit_client_process_card(kind: str, info: dict) -> None:
                notifier = getattr(self, "chat_client", None)
                if notifier is None:
                    return

                def _send():
                    with contextlib.suppress(Exception):
                        notifier.notify_client_process(kind, info)

                try:
                    self._loop.call_soon_threadsafe(_send)
                except Exception:
                    with contextlib.suppress(Exception):
                        _send()

            with contextlib.suppress(Exception):
                from util.host_process_log import get_host_log as _ghl_cp
                _ghl_cp().set_event_sink(_emit_client_process_card)

        # ── 현재 PLC 로그의 소유 챔버 (1/2). 없으면 None → 방송 모드
        self._plc_owner: Optional[int] = None
        self.pc = None  # Plasma Cleaning 런타임 핸들

        # PLC (공유) : 실제 AsyncPLC 인스턴스는 하나만 생성
        self.plc: AsyncPLC = AsyncPLC(logger=self._plc_log)

        # ★ PLC 연결 상태 변화 → UI 로그만. 링크 챗 카드는 link_state 발송기(아래)가 단일 소스로 보낸다.
        def _on_plc_conn_change(connected: bool, detail: str):
            self._broadcast_log("PLC", detail)

        self.plc.set_conn_change_callback(_on_plc_conn_change)

        # ★ PLC 링크 전이 → 구글챗 2장(끊김/재연결). 전이는 워커 스레드(to_thread)에서도 일어나므로
        #   발송은 반드시 이벤트 루프 스레드로 마샬링한다.
        def _emit_link_card(kind: str, info: dict) -> None:
            def _send():
                try:
                    notifier = self.chat_plc
                    if notifier is None:
                        return
                    ep = f"{self.plc.cfg.ip}:{self.plc.cfg.port}"
                    if kind == "down":
                        ts = datetime.fromtimestamp(float(info.get("at") or 0.0)).strftime("%H:%M:%S")
                        _rsn = str(info.get("reason") or "미확인")
                        _op = str(info.get("op") or "")
                        sub = f"[CH1&2] PLC 연결 끊김 ({ep}) | 감지 {ts} | 사유={_rsn}"
                        if _op:
                            sub += f" | op={_op}"
                        notifier._post_card("PLC 연결 끊김", subtitle=sub, status="FAIL", urgent=True)
                    else:
                        sub = str(info.get("detail") or f"[CH1&2] PLC 재연결 성공 ({ep})")
                        sub += f" | 끊김 {float(info.get('elapsed_s') or 0.0):.1f}초"
                        _tot = int(info.get("suppressed_total") or 0)
                        if _tot > 0:
                            sub += (f" | 끊긴 동안 억제된 연결 알림 {_tot}건 "
                                    f"({link_state.format_suppressed(_tot, info.get('suppressed_by_code') or {})})")
                        _diag = str(info.get("diag") or "")
                        if _diag and _diag not in ("미확인", "진단중"):
                            sub += f" | 진단={_diag}"
                        notifier._post_card("PLC 재연결", subtitle=sub, status="SUCCESS", urgent=True)
                except Exception:
                    pass
            try:
                self._loop.call_soon_threadsafe(_send)
            except Exception:
                with contextlib.suppress(Exception):
                    _send()

        with contextlib.suppress(Exception):
            link_state.set_emitter(_emit_link_card)

        # ★ 터보 꺼짐 지속/다시 켜짐 → PLC 끊김 전용 방(chat_plc 가 있을 때만). 판정은 PLC 코일 로거(lib/turbo_watch).
        def _emit_turbo_card(kind: str, info: dict) -> None:
            def _send():
                try:
                    notifier = self.chat_plc
                    if notifier is None:
                        return
                    title, sub, status = turbo_watch.card_text(info)
                    notifier._post_card(title, subtitle=sub, status=status, urgent=True)
                except Exception:
                    pass
            try:
                self._loop.call_soon_threadsafe(_send)
            except Exception:
                with contextlib.suppress(Exception):
                    _send()

        if self.chat_plc is not None:
            with contextlib.suppress(Exception):
                turbo_watch.set_emitter(_emit_turbo_card)

        # ★ 챔버/플라즈마별 PLC Proxy 생성 (로그 출처 구분용)
        self._plc_ch1 = _PLCProxy(self.plc, "CH1")
        self._plc_ch2 = _PLCProxy(self.plc, "CH2")
        self._plc_pc  = _PLCProxy(self.plc, "PC")

        # ← 옵션: 부팅 직후 PLC 자동 연결 (공용 PLC로 직접 연결)
        async def _boot_plc():
            try:
                await self.plc.connect()
                self._broadcast_log("PLC", "부팅 시 자동 연결 성공")
            except asyncio.CancelledError:
                return
            except Exception as e:
                self._broadcast_log("PLC", f"부팅 시 자동 연결 실패: {e}")

            # 종료 시작 후에는 logger를 새로 띄우지 않음
            if self._closing_started:
                return

            try:
                # interval_s를 명시하지 않아 settings.json/config_common.py 의
                # PLC_COIL_LOG_INTERVAL_S 값을 따라간다.
                await self.plc.start_plc_coil_csv_logger(
                    # nas_dir/local_dir 미지정 → config_common.py 의
                    #   PLC_COIL_LOG_NAS_DIR / PLC_COIL_LOG_LOCAL_DIR 값을 그대로 사용
                    keys=None,
                )
                from lib import config_common as _cfgc
                _iv = float(getattr(_cfgc, "PLC_COIL_LOG_INTERVAL_S", 5.0))
                self._broadcast_log("PLC", f"PLC COIL CSV ... ({_iv:g}s)")
            except asyncio.CancelledError:
                return
            except Exception as e:
                self._broadcast_log("PLC", f"PLC COIL CSV 로깅 시작 실패: {e!r}")

        self._boot_plc_task = self._loop.create_task(_boot_plc())

        # 로그 루트 (Google Drive 동기화 폴더 → NAS 자동 반영. 로컬 폴백은 런타임 내부 처리)
        self._log_root = Path(
            getattr(cfgc, "LOG_ROOT_DIR",
                    r"G:\공유 드라이브\VanaM_Sputter\Sputter\Logs\CH1&2")
        )

        # ✅ Server 페이지 생성/등록 (단 1회만)
        self.server_page: Optional[QWidget] = None
        try:
            self.server_page = ServerPage(log_root=self._log_root, loop=self._loop)   # 루프 주입(워커 로그 마샬링)
            self._stack.addWidget(self.server_page)
            self._pages["server"] = self.server_page

            if hasattr(self.server_page, "set_host_info"):
                self.server_page.set_host_info(cfgc.HOST_SERVER_HOST, int(cfgc.HOST_SERVER_PORT))
            if hasattr(self.server_page, "set_running"):
                self.server_page.set_running(False)

            self._broadcast_log("NET", "Server page added to stackedWidget")
        except Exception as e:
            self.server_page = None
            self._broadcast_log("NET", f"ServerPage init failed: {e!r}")

        if hasattr(self.server_page, "sigHostStart"):
            self.server_page.sigHostStart.connect(self.request_host_start)
            self.server_page.sigHostStop.connect(self.request_host_stop)
            self.server_page.sigHostRestart.connect(self.request_host_restart)

        # ─────────────────────────────────────────────────────
        # CH1/CH2용 IG/MFC 모두 생성해 보관
        #   - IG: 각 챔버 전용 포트
        #   - MFC: 각 챔버 전용 포트
        #   - Plasma Cleaning에서 Gas Flow는 '항상 MFC1의 ch=3' 정책
        # 채널별 스케일을 명시 주입 (CH1/CH2 각각 자신의 설정 사용)
        scale1 = getattr(config_ch1, "MFC_SCALE_FACTORS", getattr(cfgc, "MFC_SCALE_FACTORS", {1: 1.0, 2: 1.0, 3: 10.0}))
        scale2 = getattr(config_ch2, "MFC_SCALE_FACTORS", getattr(cfgc, "MFC_SCALE_FACTORS", {1: 1.0, 2: 10.0, 3: 2.0}))

        def _new_mfc(**kwargs):
            try:
                return AsyncMFC(**kwargs)
            except TypeError:
                # cfg를 아직 지원 안 하는 버전이어도 기존처럼 동작하게 폴백
                kwargs.pop("cfg", None)
                return AsyncMFC(**kwargs)

        def _new_ig(**kwargs):
            try:
                return AsyncIG(**kwargs)
            except TypeError:
                kwargs.pop("cfg", None)
                return AsyncIG(**kwargs)

        self.mfc1: AsyncMFC = _new_mfc(
            host=getattr(config_ch1, "MFC_TCP_HOST", getattr(cfgc, "MFC_TCP_HOST", "192.168.1.50")),
            port=getattr(config_ch1, "MFC_TCP_PORT", 4003),
            enable_verify=False,
            enable_stabilization=True,
            scale_factors=scale1,
            cfg=config_ch1,   # ✅ 추가
        )
        self.mfc1.resource_key = "MFC1"   # 공유 자원 키(런타임 소유권 관리용)

        self.mfc2: AsyncMFC = _new_mfc(
            host=getattr(config_ch2, "MFC_TCP_HOST", getattr(cfgc, "MFC_TCP_HOST", "192.168.1.50")),
            port=getattr(config_ch2, "MFC_TCP_PORT", 4006),
            enable_verify=False,
            enable_stabilization=True,
            scale_factors=scale2,
            cfg=config_ch2,   # ✅ 추가
        )
        self.mfc2.resource_key = "MFC2"

        # ── GPC3000(MFC) 압력·밸브 위치 상시 CSV 기록 — MFC_STATE_LOG_ENABLED(common) 가 true 일 때만 만들고 시작.
        #    false 면 아무것도 만들지 않아 MFC 명령 대기열·간격·연결이 기존과 완전히 같다.
        self.mfc_state_loggers: list = []
        try:
            if bool(getattr(cfgc, "MFC_STATE_LOG_ENABLED", False)):
                from controller.mfc_state_logger import MfcStateLogger
                for _m, _lb in ((self.mfc1, "CH1"), (self.mfc2, "CH2")):
                    _lg = MfcStateLogger(_m, _lb)
                    _lg.start(self._loop)
                    self.mfc_state_loggers.append(_lg)
                _iv = float(getattr(cfgc, "MFC_STATE_LOG_INTERVAL_S", 1.0))
                self._broadcast_log("MFC", f"MFC 상태 CSV 기록 시작 ({_iv:g}s, {self.mfc_state_loggers[0].log_dir})")
            else:
                self._broadcast_log("MFC", "MFC 상태 CSV 기록 꺼짐")
        except Exception as e:
            self._broadcast_log("MFC", f"MFC 상태 CSV 기록 시작 실패: {e!r}")

        self.ig1: AsyncIG = _new_ig(
            host=getattr(config_ch1, "IG_TCP_HOST", getattr(cfgc, "IG_TCP_HOST", "192.168.1.50")),
            port=getattr(config_ch1, "IG_TCP_PORT", 4001),
            cfg=config_ch1,   # ✅ 추가
        )

        self.ig2: AsyncIG = _new_ig(
            host=getattr(config_ch2, "IG_TCP_HOST", getattr(cfgc, "IG_TCP_HOST", "192.168.1.50")),
            port=getattr(config_ch2, "IG_TCP_PORT", 4002),
            cfg=config_ch2,   # ✅ 추가
        )

        # Plasma Cleaning에서 선택된 챔버 추적(기본 CH1)
        self._pc_use_ch: int = 1

        self._pc_log_autoscroll_pending = False

        # === 챔버 런타임 2개 생성 ===
        self.ch1 = ChamberRuntime(
            ui=self.ui,
            chamber_no=1,
            prefix="ch1_",
            loop=self._loop,
            plc=self._plc_ch1,   # ★ CH1 전용 Proxy
            chat=self.chat_ch1,  # CH1 전용 Notifier
            cfg=config_ch1,
            log_dir=self._log_root,
            mfc=self.mfc1,
            ig=self.ig1,
            on_plc_owner=self._set_plc_owner,
        )

        self.ch2 = ChamberRuntime(
            ui=self.ui,
            chamber_no=2,
            prefix="ch2_",
            loop=self._loop,
            plc=self._plc_ch2,   # ★ CH2 전용 Proxy
            chat=self.chat_ch2,  # CH2 전용 Notifier
            cfg=config_ch2,
            supports_rf_cont=True,   # ✅ CH2 RF 연속파워 강제 사용
            log_dir=self._log_root,
            mfc=self.mfc2,
            ig=self.ig2,
            on_plc_owner=self._set_plc_owner,
        )

        # ✅ CH2 히터(PLC 내장 PID) — SUPPORTS_HEATER=false 면 아무것도 만들지 않는다(창 크기·태스크·PLC I/O 그대로)
        self._init_ch2_heater()

        # ✅ 두께 모니터(STM-100) — SUPPORTS_THICKNESS 가 true 인 채널만 서비스·패널 생성(연결 실패가 다른 장비·시작을 막지 않음)
        self.thickness_services = {}
        self.thickness_panels = {}
        self._init_thickness(1)
        self._init_thickness(2)

        # ✅ IG 수동 ON/OFF·실시간 압력(IG_MANUAL_ENABLED=false 면 아무것도 만들지 않음)
        self.ig_manual_services = {}
        self.ig_panel = None
        self._init_ig_manual()
        self._layout_side_panels()

        # ✅ PC ↔ Main Process 로그 연동 콜백 등록
        self.ch1.set_main_done_callback(self._on_main_done)
        self.ch2.set_main_done_callback(self._on_main_done)

        try:
            # ── Pre-Sputter: 챔버 전용 런타임 2개로 분리 ───────────────────────────
            # ★ PreSputter 예약 알림은 구글챗으로 보내지 않는다(chat=None).
            #   공정 자체의 start/종료 알림은 챔버 notifier가 담당한다.
            self.pre_ch1 = PreSputterRuntime(
                ch1=self.ch1, ch2=None, chat=None, hh=6, mm=0, parallel=False, ui=self.ui
            )
            self.pre_ch1.set_pc_logger(self._append_pc_log_autoscroll)

            self.pre_ch2 = PreSputterRuntime(
                ch1=None, ch2=self.ch2, chat=None, hh=6, mm=0, parallel=False, ui=self.ui
            )
            self.pre_ch2.set_pc_logger(self._append_pc_log_autoscroll)

            # ★ 표시 갱신은 main이 소유(런타임은 상태만 보유)
            for rt in (self.pre_ch1, self.pre_ch2):
                if rt:
                    rt.set_ui_sink(self._refresh_presputter_ui)
            # ─────────────────────────────────────────────────────────────

            # ★ 라디오 기본값: CH1 선택
            try:
                if hasattr(self.ui, "preSputter_useChamber1_radio"):
                    self.ui.preSputter_useChamber1_radio.setChecked(True)
            except Exception:
                pass

            # ★ UI 버튼을 메인에서 직접 분기 연결(선택된 챔버만 제어)
            try:
                self.ui.preSputter_Start_button.clicked.connect(self._on_presputter_reserve_clicked)
                self.ui.preSputter_Stop_button.clicked.connect(self._on_presputter_cancel_clicked)
            except Exception:
                pass

            # ★ 라디오 전환 시 선택 챔버의 예약 상태를 즉시 반영
            for _rb_name in ("preSputter_useChamber1_radio", "preSputter_useChamber2_radio"):
                _rb = getattr(self.ui, _rb_name, None)
                if _rb is not None:
                    with contextlib.suppress(Exception):
                        _rb.toggled.connect(lambda _checked=False: self._on_presputter_chamber_changed())

            # ★ 'Remaining Time' → '예약 상태' 표시로 용도 변경 (라벨은 런타임에 변경)
            with contextlib.suppress(Exception):
                self.ui.preSputter_remainigTime_label.setText("Reservation")

            # ★ Pre-Sputter 전용 레시피 선택 위젯(코드로 동적 생성) + 저장된 경로 복원
            self._build_presputter_recipe_widgets()
            self._load_presputter_recipe_paths()

            # ★ 저장된 예약(챔버/시각) 복원 — sink 등록 뒤에 실행해야 표시가 반영된다
            self._restore_presputter_reservations()

            self._refresh_presputter_ui()
        except Exception as e:
            self._broadcast_log("Auto", f"PreSputter 예약 초기화 실패: {e!r}")

        # === Plasma Cleaning 런타임 생성 (공유 장치 주입) ===
        try:
            self.pc = PlasmaCleaningRuntime(
                ui=self.ui,
                prefix="PC_",               # PC_* 네이밍 사용
                loop=self._loop,
                log_dir=self._log_root,
                plc=self._plc_pc,          # ★ PC 전용 Proxy
                mfc_gas=self.mfc1,         # Gas Flow는 정책상 항상 MFC1 사용
                mfc_pressure=self.mfc1,         # 초기엔 CH1 기준
                ig=self.ig1,               # IG도 초기엔 CH1 기준
                chat=self.chat_pc,         # PC 전용 Notifier
            )

            # ✅ 카메라 레코더 생성 및 각 런타임에 주입
            try:
                from util.camera_recorder import CameraRecorder
                def _cam_notify(msg: str) -> None:
                    # 알림 실패가 촬영/공정에 전파되지 않도록 전부 try/except
                    try:
                        # 카메라 데몬 스레드에서 호출됨 → 로그(Qt 위젯)도 루프 스레드로 마샬링
                        self._loop.call_soon_threadsafe(self._broadcast_log, "CAM", msg)
                    except Exception:
                        pass
                    try:
                        # 카메라 데몬 스레드에서 호출됨 → ChatNotifier 는 이벤트 루프에서 실행되어야
                        # _schedule_post() 의 get_running_loop() 가 성공한다. 루프로 마샬링.
                        # 바로 보낸다(flush) — 한 공정에 한 번만 보내는 것은 CameraRecorder._notify 가 지킨다.
                        chat = getattr(self, "chat_host", None)
                        if chat is not None:
                            self._loop.call_soon_threadsafe(chat.notify_error_with_src, "CAM", msg)
                            self._loop.call_soon_threadsafe(chat.flush)
                    except Exception:
                        pass

                _recorder = CameraRecorder(camera_index=1, interval=1.0, notify_cb=_cam_notify)
                self.ch1.camera_recorder = _recorder
                self.ch2.camera_recorder = _recorder
                self.pc.camera_recorder  = _recorder
                self._broadcast_log("CAM", "CameraRecorder 초기화 성공")
            except Exception as e:
                self._broadcast_log("CAM", f"CameraRecorder 초기화 실패: {e!r}")

            # ✅ PC GDrive 저장 경로 주입 + 콜백 등록
            self._pending_log: dict = {}
            self.pc.set_gdrive_log_dir(
                Path(getattr(cfgc, "GDRIVE_LOG_DIR",
                             "G:/공유 드라이브/VanaM_Sputter/Process_log"))
            )
            self.pc.set_pc_done_callback(self._on_pc_done)

            # ✅ PC 시작 가드: 같은 CH 챔버가 바쁜지(리스트 delay·행 사이·정리 포함) 묻는 함수 주입
            #    (주입 실패가 PC 런타임 전체를 끄지 않도록 따로 감싼다)
            def _chamber_busy(ch: int) -> bool:
                rt = self.ch1 if int(ch) == 1 else self.ch2
                return bool(getattr(rt, "is_busy", False))
            try:
                self.pc.set_chamber_busy_probe(_chamber_busy)
            except Exception as e:
                self._broadcast_log("PC", f"챔버 상태 확인 함수 주입 실패: {e!r}")

        except Exception as e:
            self.pc = None
            try:
                self._broadcast_log("PC", f"Failed to initialize PlasmaCleaningRuntime: {e!r}")
            except Exception:
                pass

        # === TSP 런타임 생성 ===
        tsp_addr = getattr(cfgc, "TSP_RS232_ADDR", getattr(cfgc, "TSP_ADDR", 0x80))
        self.tsp_ctrl = TSPPageController(
            ui=self.ui,
            host=cfgc.TSP_TCP_HOST,
            tcp_port=cfgc.TSP_TCP_PORT,
            addr=int(tsp_addr),
            loop=self._loop,
            chat=self.chat_tsp,     # TSP 전용 Notifier 주입
            log_dir=self._log_root, # ★ NAS 로그 루트 전달 (CH/PC와 동일)
        )

        # --- 페이지 네비 버튼 및 라디오 연결
        self._connect_page_buttons()

        # IG 콜백 + SP4용 MFC 전환을 함께 반영
        self._apply_pc_ch_selection()

        # ★ 외부 제어 서버 기동
        self._host_handle = None

        # ✅ 현재 host가 어떤 주소/포트로 떠 있어야 하는지 추적
        self._host_bound = (
            str(getattr(cfgc, "HOST_SERVER_HOST", "0.0.0.0")),
            int(getattr(cfgc, "HOST_SERVER_PORT", 0)),
        )

        # host → log(tag, text) 콜백
        def _netlog(tag: str, text: str) -> None:
            msg = str(text)
            try:
                sp = getattr(self, "server_page", None)

                t = str(tag or "")
                tu = t.upper()

                self._log_global(tu or t, msg)

                # 1) ServerPage에 먼저 기록(표시는 대문자 통일 권장)
                if sp and hasattr(sp, "append_log"):
                    sp.append_log(tu or t, msg)

               # 2) ✅ 통신/원격 PLC/Host 관련 로그는 ServerPage에만 남기고, 다른 페이지로는 방송 금지
                #    - notify_all(src="HOST") → tag가 "ERROR/HOST" 로 들어옴
                #    - 혹시 다른 HOST 계열 태그가 생겨도 "/HOST" 로 끝나면 같이 차단
                if tu in ("PLC_HOST", "PLC_REMOTE", "NET", "HOST") or tu.endswith("/HOST"):
                    return

                # 3) 그 외 로그는 기존처럼 방송
                self._broadcast_log(tag, msg)

            except Exception as e:
                try:
                    print(f"[netlog] error: {e!r}", file=sys.stderr)
                except Exception:
                    pass

        self._netlog = _netlog
        self._host_task = self._loop.create_task(self._boot_host())

    # ───────────────────────────────────────────────────────────
    def _set_plc_owner(self, ch: Optional[int]) -> None:
        self._plc_owner = ch if ch in (1, 2) else None
        if hasattr(self, "ch1"): self.ch1.set_plc_log_owner(self._plc_owner == 1)
        if hasattr(self, "ch2"): self.ch2.set_plc_log_owner(self._plc_owner == 2)

    def _route_log_to(self, ch: int, src: str, msg: str) -> None:
        if ch == 1 and getattr(self, "ch1", None):
            self.ch1.append_log(src, msg)
        elif ch == 2 and getattr(self, "ch2", None):
            self.ch2.append_log(src, msg)

    def _plc_log(self, fmt, *args):
        msg = (fmt % args) if args else str(fmt)

        src = "PLC"
        m = msg.lstrip()
        if m.startswith("[") and "]" in m:
            src = m[1:m.index("]")].strip() or "PLC"

        self._log_global(src, msg)

        # 0) ContextVar에 출처가 명시되어 있으면 그쪽으로만 라우팅
        origin = None
        try:
            origin = PLC_ORIGIN.get()
        except LookupError:
            origin = None

        if origin == "CH1" and getattr(self, "ch1", None):
            self.ch1.append_log("PLC", msg)
            return
        if origin == "CH2" and getattr(self, "ch2", None):
            self.ch2.append_log("PLC", msg)
            return
        if origin == "PC" and getattr(self, "pc", None):
            # Plasma Cleaning 전용 로그
            self.pc.append_log("PLC", msg)
            return

        # 1) 메시지 안에 [CH1], [CH2] 힌트가 있으면 → 해당 챔버로
        m = CH_HINT_RE.search(msg)
        if m:
            hinted = next((g for g in m.groups() if g), None)
            hinted_ch = int(hinted) if hinted else 0
            if hinted_ch in (1, 2):
                self._route_log_to(hinted_ch, "PLC", msg)
                return
            
        # 2) 힌트가 없고, 현재 PLC 소유 챔버(_plc_owner)가 있으면 그쪽으로
        if self._plc_owner in (1, 2):
            self._route_log_to(self._plc_owner, "PLC", msg)
            return
        
        # 3) (fallback) Plasma Cleaning 실행 중이면 PC 로그로만 보내기
        try:
            pc = getattr(self, "pc", None)
            if pc:
                running = False
                # is_running이 property인 경우
                ir = getattr(pc, "is_running", None)
                if isinstance(ir, bool):
                    running = ir
                elif callable(ir):
                    # 혹시 메서드 형태로 구현된 다른 런타임과도 호환
                    running = bool(ir())
                else:
                    running = bool(getattr(pc, "_running", False))

                if running:
                    pc.append_log("PLC(Global)", msg)
                    return
        except Exception:
            pass

        # 4) 기본: 방송 모드(CH1/CH2)
        #    특정 챔버/PC 로 라우팅되지 않은 로그이므로 SYSTEM 파일에도 남긴다
        self._system_log_append(src, msg)
        if getattr(self, "ch1", None):
            self.ch1.append_log("PLC(Global)", msg)
        if getattr(self, "ch2", None):
            self.ch2.append_log("PLC(Global)", msg)

    # ── 어디에도 귀속되지 않는 로그를 SYSTEM 일자 파일로 남긴다 ──
    #    실제 구현은 util/system_log.py (동기 쓰기 + threading.Lock).
    #    여기는 기존 호출 지점(_broadcast_log / _plc_log)을 위한 얇은 래퍼다.
    def _system_log_append(self, source: str, msg: str) -> None:
        _system_log_append(source, msg)

    def _broadcast_log(self, source: str, msg: str) -> None:
        self._system_log_append(source, msg)
        try:
            self._log_global(source, msg)
            if hasattr(self, "ch1") and self.ch1:
                self.ch1.append_log(source, msg)
        except Exception:
            pass
        try:
            if hasattr(self, "ch2") and self.ch2:
                self.ch2.append_log(source, msg)
        except Exception:
            pass
        try:
            if hasattr(self, "pc") and self.pc:
                self.pc.append_log(source, msg)
        except Exception:
            pass

    def _start_chat_outbox(self, loop: Optional[asyncio.AbstractEventLoop]) -> None:
        """구글챗 보관함에 로그 콜백을 연결하고 시작. 콜백은 전송 스레드에서 불린다 →
        앱 로거(logging)는 바로, SYSTEM 일자 로그는 메인 루프로 넘겨서 쓴다(루프가 없거나 닫혔으면 바로)."""
        try:
            from util import chat_outbox as _outbox
            if not _outbox.enabled():
                return
            ob = _outbox.get_outbox()
            lg = getattr(self, "_logger", None) or logging.getLogger("chat_outbox")

            def _outbox_log(msg: str) -> None:
                with contextlib.suppress(Exception):
                    lg.warning("[CHAT] %s", msg)
                try:
                    if loop is not None and not loop.is_closed():
                        loop.call_soon_threadsafe(_system_log_append, "CHAT", msg)
                        return
                except Exception:
                    pass
                with contextlib.suppress(Exception):
                    _system_log_append("CHAT", msg)

            ob.set_log(_outbox_log)
            ob.start()
        except Exception as e:
            with contextlib.suppress(Exception):
                print(f"[ChatOutbox] start failed: {e!r}", file=sys.stderr)

    def _log_loop_stall(self, msg: str) -> None:
        """메인 루프 멈춤 1줄(util/loop_stall_watch.py 복구 로그) — 서버 로그, SYSTEM 일자 로그 1번,
        CH1·CH2·PC 화면 로그, 공정 중인 런타임의 공정 로그 파일. (런타임 append_log 는 공정 로그 파일이 없으면
        SYSTEM 으로 보내 같은 줄이 SYSTEM 에 최대 4번 들어갔다 → append_log_no_system 을 쓴다)"""
        with contextlib.suppress(Exception):
            sp = getattr(self, "server_page", None)
            if sp is not None and hasattr(sp, "append_log"):
                sp.append_log("LOOP", f"WARN {msg}")
        with contextlib.suppress(Exception):
            self._system_log_append("WARN/LOOP", msg)
        for rt in (getattr(self, "ch1", None), getattr(self, "ch2", None), getattr(self, "pc", None)):
            if rt is None:
                continue
            with contextlib.suppress(Exception):
                fn = getattr(rt, "append_log_no_system", None)
                if callable(fn):
                    fn("WARN/LOOP", msg)

    def _log_global(self, source: str, msg: str) -> None:
        try:
            # ✅ 출처뿐 아니라 메시지 본문 접두어로도 레벨을 판정한다
            #    (예: PLC 의 "WARN lock-wait ..." 가 INFO 로 묻히던 문제)
            #    호스트 요청 PLC 로그의 "시각 [명령] WARN ..." 도 본문으로 판정한다([EL-043]) — util.app_logging
            level = classify_log_level(source, msg)

            # ✅ 시스템 로그는 "중복 최소화"가 목적이므로 WARNING+만 저장
            if level < logging.WARNING:
                return
            self._logger.log(level, "[%s] %s", source, msg)

        except Exception:
            pass

    def _connect_page_buttons(self) -> None:
        if getattr(self, "_page_buttons_bound", False):
            return
        self._page_buttons_bound = True

        self.ui.pc_btnGoCh1.clicked.connect(lambda: self._switch_page("ch1"))
        self.ui.pc_btnGoCh2.clicked.connect(lambda: self._switch_page("ch2"))
        self.ui.ch1_btnGoPC.clicked.connect(lambda: self._switch_page("pc"))
        self.ui.ch1_btnGoCh2.clicked.connect(lambda: self._switch_page("ch2"))
        self.ui.ch2_btnGoPC.clicked.connect(lambda: self._switch_page("pc"))
        self.ui.ch2_btnGoCh1.clicked.connect(lambda: self._switch_page("ch1"))

        # 라디오 그룹 ‘그룹 단위 배타’ 보강 (엣지케이스 방지)
        for gname in ("buttonGroup", "buttonGroup_2"):
            grp = getattr(self.ui, gname, None)
            if grp:
                grp.setExclusive(True)  # ← 한번만 못 박아 둠

        # Plasma Cleaning 챔버 선택 라디오: 기본 CH1 체크 + 핸들러 연결
        try:
            if hasattr(self.ui, "PC_useChamber1_radio"):
                self.ui.PC_useChamber1_radio.setChecked(True)
            for rb in (getattr(self.ui, "PC_useChamber1_radio", None),
                       getattr(self.ui, "PC_useChamber2_radio", None)):
                if rb:
                    rb.toggled.connect(self._on_pc_radio_toggled)
        except Exception:
            pass

        # ✅ PC 페이지의 Server 버튼 → server 페이지로 전환
        btn_server = getattr(self.ui, "Server_button", None)
        if btn_server is not None:
            btn_server.clicked.connect(lambda: self._switch_page("server"))

        # ✅ (추가) PC 페이지의 State Dump 버튼 → runtime dump 저장
        btn_dump = getattr(self.ui, "RuntimeDump_button", None)
        if btn_dump is not None:
            btn_dump.clicked.connect(self._on_runtime_dump_clicked)

        # ✅ Server 페이지 우상단 네비 버튼 연결
        sp = getattr(self, "server_page", None)
        if sp is not None:
            if hasattr(sp, "btnGoPC"):
                sp.btnGoPC.clicked.connect(lambda: self._switch_page("pc"))
            if hasattr(sp, "btnGoCh1"):
                sp.btnGoCh1.clicked.connect(lambda: self._switch_page("ch1"))
            if hasattr(sp, "btnGoCh2"):
                sp.btnGoCh2.clicked.connect(lambda: self._switch_page("ch2"))

    def _on_pc_radio_toggled(self, checked: bool) -> None:
        if not checked:
            return

        # 실행 중 전환 금지 (property/메서드/내부플래그 모두 안전 처리)
        pc = getattr(self, "pc", None)
        if pc:
            running = False
            ir = getattr(pc, "is_running", None)
            if callable(ir):
                running = bool(ir())
            elif isinstance(ir, bool):
                running = ir
            else:
                running = bool(getattr(pc, "_running", False))

            if running:
                try:
                    pc.append_log("PC", "플라즈마 클리닝 실행 중에는 챔버 전환이 불가합니다.")
                except Exception:
                    pass
                # 라디오를 이전 선택으로 되돌림
                try:
                    prev = getattr(self, "_pc_use_ch", 1)
                    if prev == 1 and hasattr(self.ui, "PC_useChamber1_radio"):
                        self.ui.PC_useChamber1_radio.setChecked(True)
                    elif hasattr(self.ui, "PC_useChamber2_radio"):
                        self.ui.PC_useChamber2_radio.setChecked(True)
                except Exception:
                    pass
                return

        # 현재 라디오 상태 읽기
        try:
            ch2_on = hasattr(self.ui, "PC_useChamber2_radio") and self.ui.PC_useChamber2_radio.isChecked()
        except Exception:
            ch2_on = False
        ch = 2 if ch2_on else 1

        # 동일 선택이면 무시
        if ch == getattr(self, "_pc_use_ch", None):
            return

        # 상태 저장 후 선택 반영
        self._pc_use_ch = ch
        self._apply_pc_ch_selection()

    def _apply_pc_ch_selection(self) -> None:
        pc = getattr(self, "pc", None)
        if not pc:
            return

        # 라디오 상태 → 선택 챔버
        ch = 1
        try:
            if hasattr(self.ui, "PC_useChamber2_radio") and self.ui.PC_useChamber2_radio.isChecked():
                ch = 2
        except Exception:
            pass
        self._pc_use_ch = ch

        # 선택된 챔버의 IG
        ig = self.ig1 if ch == 1 else self.ig2

        # ★ IG 디바이스 자체도 교체 (wait_for_base_pressure가 self.ig를 사용)
        try:
            pc.set_ig_device(ig)
        except Exception as e:
            self._broadcast_log("PC", f"IG 디바이스 주입 실패: {e!r}")

        # IG 콜백 주입
        async def _ensure_on():
            fn = getattr(ig, "ensure_on", None) or getattr(ig, "turn_on", None)
            if callable(fn):
                await fn()

        async def _read_mTorr() -> float:
            # 프로젝트의 AsyncIG 구현에서 mTorr 직접 반환 함수가 있으면 사용
            for name in ("read_mTorr", "read_pressure_mTorr", "get_mTorr"):
                fn = getattr(ig, name, None)
                if callable(fn):
                    v = await fn()
                    return float(v)
            # 없으면 Torr 읽고 변환
            read_fn = getattr(ig, "read_pressure", None)
            if not callable(read_fn):
                raise RuntimeError("IG read API not found")
            torr = float(await read_fn())
            return torr * 1000.0

        try:
            pc.set_ig_callbacks(_ensure_on, _read_mTorr)
        except Exception as e:
            self._broadcast_log("PC", f"IG 콜백 바인딩 실패: {e!r}")

        # 선택 챔버에 맞춰 MFC 주입: Gas Flow는 항상 mfc1, SP4는 해당 챔버 MFC
        try:
            mfc_pressure = self.mfc1 if ch == 1 else self.mfc2
            pc.set_mfcs(mfc_gas=self.mfc1, mfc_pressure=mfc_pressure)
        except Exception as e:
            self._broadcast_log("PC", f"MFC 주입 실패: {e!r}")

        # 선택 챔버 번호 런타임에 통지
        try:
            pc.set_selected_ch(ch)
        except Exception:
            pass

        # 안내 로그
        try:
            pc.append_log("PC", f"[Plasma Cleaning] Use CH{ch} IG, SP4 → MFC{ch}, GasFlow → MFC1 ch3")
        except Exception:
            pass

    # ── Plasma Cleaning ↔ Main Process 로그 연동 ─────────────────────
    def _on_pc_done(self, ch: int, process_name: str) -> None:
        """
        PC 완료 시 plasma_cleaning_runtime.py가 호출하는 콜백.
        저장은 plasma_cleaning_runtime이 직접 처리하므로 여기서는 하지 않음.
        pending_log 정리만 담당.
        """
        if not hasattr(self, "_pending_log"):
            self._pending_log = {}

        ch_log = self._pending_log.setdefault(ch, {})

        # 이전 공정 잔존 데이터 정리 (stale 중복 저장 원인이었던 부분)
        if process_name:
            ch_log.pop(process_name, None)
        
    def _on_main_done(self, ch, process_name, data_logger, pc_params_override=None):
        """
        Main Process 완료 시 chamber_runtime.py가 호출하는 콜백.
        - pending_log에 PC 데이터가 있으면 merge 저장
        - 없으면 Main 단독 행으로 저장 (기존 동작 유지)
        반환값: PC params dict (chamber_runtime이 gdrive_save에 전달할 값), 없으면 None
        """
        if not hasattr(self, "_pending_log"):
            self._pending_log = {}

        ch_log = self._pending_log.setdefault(ch, {})

        if not process_name:
            return None

        entry = ch_log.get(process_name, {})

        if entry.get("pc") is not None:
            # PC 데이터 있음 → 꺼내서 반환 (병합 저장)
            pc_params = entry["pc"]
            del ch_log[process_name]
            return pc_params

        # ✅ PC 없음 → 즉시 None 반환 (PENDING 반환하지 않음)
        # 마커도 남기지 않음 — 다음 공정에 영향 주지 않도록
        with contextlib.suppress(Exception):
            ch_log.pop(process_name, None)
            ch_log.pop(f"_done_{process_name}", None)
        return None

    async def _save_pc_only_row(self, ch: int, pc_params: dict) -> None:
        """PC 데이터만으로 xlsx에 단독 행 저장."""
        import contextlib
        try:
            from util.gdrive_logger import save_pc_only
            from lib import config_common as _cfgc
            from pathlib import Path
            log_dir = Path(getattr(_cfgc, "GDRIVE_LOG_DIR",
                                   "G:/공유 드라이브/VanaM_Sputter/Process_log"))
            arc_thresh  = getattr(_cfgc, "GDRIVE_ARC_ALERT_THRESH", 5)
            refp_warn   = getattr(_cfgc, "GDRIVE_REF_P_WARN_W", 20.0)
            # G: 쓰기 — NAS 전용 실행기(포화면 예전처럼 기본 실행기로; 행을 버리지 않는다)
            from util import nas_io
            await nas_io.run_nas_or_default(
                lambda: save_pc_only(ch, pc_params, log_dir, arc_thresh, refp_warn),
            )
        except Exception as e:
            self._broadcast_log("GDrive", f"PC 단독 행 저장 실패: {e!r}")

    async def _save_merged_row(self, ch: int, process_name: str,
                                pc_params: dict, data_logger) -> None:
        try:
            from util.gdrive_logger import save_process_log 
            from lib import config_common as _cfgc
            await save_process_log(   
                ch=ch,
                data_logger=data_logger,
                operator=getattr(data_logger, "process_params", {}).get("operator", ""),
                substrate=getattr(data_logger, "process_params", {}).get("substrate", ""),
                note=getattr(data_logger, "process_params", {}).get("note", ""),
                pc_params=pc_params,
                log_dir=None,
                arc_thresh=getattr(_cfgc, "GDRIVE_ARC_ALERT_THRESH", 5),
                refp_warn=getattr(_cfgc, "GDRIVE_REF_P_WARN_W", 20.0),
                webhook_url=getattr(_cfgc, "CHAT_WEBHOOK_MONITOR_URL", ""),
                arc_alert_sent=False,
            )
        except Exception as e:
            self._broadcast_log("GDrive", f"PC+Main merge 저장 실패: {e!r}")

    def _switch_page(self, key: Literal["pc", "ch1", "ch2", "server"]) -> None:
        page = self._pages.get(key)
        if page:
            self._stack.setCurrentWidget(page)

    def _apply_ui_defaults_from_config(self, *, overwrite: bool) -> None:
        """
        overwrite=False: 사용자가 UI에 이미 뭔가 입력해 둔 경우 덮어쓰지 않음(안전)
        overwrite=True : config 값으로 강제로 UI를 갱신
        """
        # TSP: config_common 기반
        def _set_plain(w, value: str) -> None:
            if not w:
                return
            if (not overwrite) and w.toPlainText().strip():
                return
            w.setPlainText(str(value))

        _set_plain(getattr(self.ui, "TSP_targetPressure_edit", None), getattr(cfgc, "TSP_UI_DEFAULT_TARGET", "2.5e-7"))
        _set_plain(getattr(self.ui, "TSP_setCycle_edit", None), getattr(cfgc, "TSP_UI_DEFAULT_CYCLES", "10"))

        # TSP 자동 예약 시각(기본 05:00) — 사용자가 UI에서 변경 가능
        _set_plain(
            getattr(self.ui, "TSP_SetTime_edit", None),
            "{:02d}:{:02d}".format(
                int(getattr(cfgc, "TSP_DAILY_HH", 5)),
                int(getattr(cfgc, "TSP_DAILY_MM", 0)),
            ),
        )

        # Plasma Cleaning: config_common 기본값 기반
        _set_plain(
            getattr(self.ui, "PC_targetPressure_edit", None),
            str(getattr(cfgc, "PC_DEFAULT_TARGET_PRESSURE_TORR", 5.0e-6))
        )
        _set_plain(
            getattr(self.ui, "PC_gasFlow_edit", None),
            str(getattr(cfgc, "PC_DEFAULT_GAS_FLOW_SCCM", 0.0))
        )
        _set_plain(
            getattr(self.ui, "PC_workingPressure_edit", None),
            str(getattr(cfgc, "PC_DEFAULT_SP4_SETPOINT_MTORR", 2.0))
        )
        _set_plain(
            getattr(self.ui, "PC_rfPower_edit", None),
            str(getattr(cfgc, "PC_DEFAULT_RF_POWER_W", 100.0))
        )
        _set_plain(
            getattr(self.ui, "PC_ProcessTime_edit", None),
            str(getattr(cfgc, "PC_DEFAULT_PROCESS_TIME_MIN", 1.0))
        )

        # CH1/CH2: 현재 config로 기본값이 확정된 항목만 UI 반영
        _set_plain(
            getattr(self.ui, "ch1_basePressure_edit", None),
            str(getattr(config_ch1, "PROCESS_DEFAULT_BASE_PRESSURE",
                        getattr(cfgc, "PROCESS_DEFAULT_BASE_PRESSURE", 1e-5)))
        )
        _set_plain(
            getattr(self.ui, "ch2_basePressure_edit", None),
            str(getattr(config_ch2, "PROCESS_DEFAULT_BASE_PRESSURE",
                        getattr(cfgc, "PROCESS_DEFAULT_BASE_PRESSURE", 1e-5)))
        )

    def _runtime_is_running(self, obj) -> bool:
        if not obj:
            return False

        try:
            ir = getattr(obj, "is_running", None)

            if callable(ir):
                return bool(ir())

            if isinstance(ir, bool):
                return ir

            return bool(getattr(obj, "_running", False))
        except Exception:
            return False

    def _active_run_labels(self) -> list[str]:
        active: list[str] = []

        try:
            if self._runtime_is_running(getattr(self, "ch1", None)):
                active.append("CH1 Sputter")
        except Exception:
            pass

        try:
            if self._runtime_is_running(getattr(self, "ch2", None)):
                active.append("CH2 Sputter")
        except Exception:
            pass

        try:
            if self._runtime_is_running(getattr(self, "pc", None)):
                ch = getattr(self, "_pc_use_ch", None)
                if ch in (1, 2):
                    active.append(f"Plasma Cleaning (CH{ch})")
                else:
                    active.append("Plasma Cleaning")
        except Exception:
            pass

        try:
            if runtime_state.is_running("tsp"):
                active.append("TSP")
        except Exception:
            pass

        return list(dict.fromkeys(active))

    def _build_runtime_dump_extra(self) -> dict:
        extra = {
            "runtime_state": runtime_state.snapshot(),
            "pc_use_ch": getattr(self, "_pc_use_ch", None),
            "plc_owner": getattr(self, "_plc_owner", None),
            "closing_started": getattr(self, "_closing_started", False),
            "close_ready": getattr(self, "_close_ready", False),
        }

        for name in ("plc", "mfc1", "mfc2", "ig1", "ig2", "ch1", "ch2", "pc", "tsp_ctrl", "server_page"):
            try:
                extra[name] = getattr(self, name, None)
            except Exception:
                extra[name] = None

        return extra

    def _request_runtime_dump_internal(self, reason: str, *, log_tag: str = "WARN/DUMP") -> Optional[str]:
        if request_dump is None:
            self._broadcast_log("ERROR/DUMP", "util.runtime_dump import 실패(request_dump=None)")
            return None

        try:
            path = request_dump(
                ui=self.ui,
                loop=self._loop,
                log_root=self._log_root,
                extra_objects=self._build_runtime_dump_extra(),
                reason=reason,
            )
            self._broadcast_log(log_tag, f"Runtime dump saved({reason}): {path}")
            return str(path)
        except RuntimeError as e:
            self._broadcast_log("WARN/DUMP", f"Runtime dump skipped({reason}): {e}")
            return None
        except Exception as e:
            self._broadcast_log("ERROR/DUMP", f"Runtime dump failed({reason}): {e!r}")
            return None

    def _on_runtime_dump_clicked(self) -> None:
        btn = getattr(self.ui, "RuntimeDump_button", None)

        try:
            try:
                if btn is not None:
                    btn.setEnabled(False)
            except Exception:
                pass

            path = self._request_runtime_dump_internal("manual_button", log_tag="WARN/DUMP")

            if path is None and request_dump is None:
                try:
                    QMessageBox.warning(self, "Dump", "util/runtime_dump.py(request_dump) 로드 실패")
                except Exception:
                    pass

        except Exception as e:
            self._broadcast_log("ERROR/DUMP", f"Runtime dump failed: {e!r}")
            try:
                QMessageBox.warning(self, "Dump", f"Runtime dump failed: {e!r}")
            except Exception:
                pass

        finally:
            try:
                if btn is not None:
                    QTimer.singleShot(500, lambda: btn.setEnabled(True))
            except Exception:
                pass

    async def _on_power_select_toggled(self, on: bool) -> None:
        try:
            await self.plc.power_select(on=on)
        except Exception as e:
            self._broadcast_log("PLC", f"Power Select 실패(PLC 연결 확인): {e!r}")
            # 버튼 상태 원복(무한 재호출 방지)
            try:
                btn = self.ui.Power_Select_button
                btn.blockSignals(True)
                btn.setChecked(not on)
            finally:
                try:
                    btn.blockSignals(False)
                except Exception:
                    pass

    def _init_ch2_heater(self) -> None:
        """CH2 히터 서비스·상태 패널 생성. 설정이 꺼져 있으면 아무것도 하지 않고 반환한다.
        패널은 스택 위젯 밖(MainWindow 직속)이라 CH1·PC·Server 페이지에서도 보인다.
        서비스는 CH2 런타임에 붙인다(attach_heater — 레시피 use_heater 공정 연동)."""
        self.heater_service = None
        self.heater_panel = None
        try:
            from lib.heater_config import load_heater_config
            hcfg, warns = load_heater_config(config_ch2)
        except Exception as e:
            with contextlib.suppress(Exception):
                self._broadcast_log("HEATER", f"히터 설정 읽기 실패 — 히터 기능 끔: {e!r}")
            return
        if not hcfg.enabled:
            return
        try:
            from controller.heater_service import HeaterService
            from ui.heater_panel import HeaterPanel, PANEL_W, PANEL_H
            svc = HeaterService(self._plc_ch2, hcfg,
                                log=lambda s, m: self.ch2.append_log(s, m),
                                chat=self.chat_ch2)
            panel = HeaterPanel(svc, hcfg, parent=self)
            panel.setGeometry(QRect(1086, 10, PANEL_W, PANEL_H))
            panel.show()
            self.resize(1086 + PANEL_W + 12, 1010)
            svc.add_listener(panel.update_status)
            for w in warns:
                self.ch2.append_log("HEATER", f"⚠ 히터 설정: {w}")
            svc.start(self._loop)
            self.heater_service = svc
            self.heater_panel = panel
            self.ch2.attach_heater(svc)          # 2단계: 레시피 use_heater 공정 연동
            self.ch2.append_log("HEATER", "CH2 히터 서비스 시작")
        except Exception as e:
            with contextlib.suppress(Exception):
                self._broadcast_log("HEATER", f"CH2 히터 초기화 실패: {e!r}")

    def _init_thickness(self, ch: int) -> None:
        """두께 모니터(STM-100) 상시 읽기 서비스 생성. SUPPORTS_THICKNESS 가 꺼진 채널은 아무것도 하지 않는다.
        패널은 CH2 만(히터 패널 밑 — 위치는 _layout_side_panels). CH1 은 서비스만 켤 수 있는 구조로 둔다.
        서비스는 그 채널 런타임에 붙인다(attach_thickness — use_thickness 켜짐(체크·레시피 T)이면 Thickness 모드)."""
        cfg_mod = config_ch1 if ch == 1 else config_ch2
        rt = self.ch1 if ch == 1 else self.ch2
        try:
            from lib.thickness_config import load_thickness_config
            tcfg, warns = load_thickness_config(cfg_mod, ch)
        except Exception as e:
            with contextlib.suppress(Exception):
                self._broadcast_log("THICKNESS", f"CH{ch} 두께 모니터 설정 읽기 실패 — 기능 끔: {e!r}")
            return
        for w in warns:
            with contextlib.suppress(Exception):
                rt.append_side_log("THICKNESS", f"⚠ 두께 모니터 설정: {w}")
        if not tcfg.enabled:
            return
        try:
            from controller.thickness_service import ThicknessService

            def _proc_info(_rt=rt):
                running = bool(_rt.is_running or _rt.is_busy)
                name = ""
                if running:
                    with contextlib.suppress(Exception):
                        p = _rt.process_controller.current_params or {}
                        name = str(p.get("process_name") or p.get("Process_name") or "").strip()
                return running, name

            # 로그는 화면·SYSTEM 일자 로그에만(append_side_log) — 1단계는 공정 로그를 바꾸지 않는다
            svc = ThicknessService(tcfg, log=lambda s, m, _rt=rt: _rt.append_side_log(s, m), process_info=_proc_info)
            if ch == 2:
                from ui.thickness_panel import ThicknessPanel
                panel = ThicknessPanel(svc, tcfg, parent=self)
                panel.show()
                svc.add_listener(panel.update_status)
                self.thickness_panels[ch] = panel
                try:                             # 런타임이 _u("useThickness_checkbox") 로 쓰도록 화면 객체에 등록(ui 없으면 건너뜀)
                    ui = getattr(self, "ui", None)
                    if ui is not None:
                        setattr(ui, f"ch{ch}_useThickness_checkbox", panel.use_checkbox)
                except Exception as e:
                    with contextlib.suppress(Exception):
                        rt.append_side_log("THICKNESS", f"⚠ use_thickness 체크박스 등록 실패: {e!r}")
            svc.start(self._loop)
            self.thickness_services[ch] = svc
            try:                                 # 2단계: use_thickness 켜짐 → Thickness 모드(목표 두께 도달 시 종료)
                rt.attach_thickness(svc)
                if ch in self.thickness_panels:
                    rt.set_thickness_view(self.thickness_panels[ch].set_process_view)
            except Exception as e:
                rt.append_side_log("THICKNESS", f"⚠ 두께 모니터 공정 연동 실패 — Thickness 모드 끔(Time 모드만): {e!r}")
            rt.append_side_log("THICKNESS", f"CH{ch} 두께 모니터 서비스 시작 ({tcfg.host}:{tcfg.port})")
        except Exception as e:
            self.thickness_panels.pop(ch, None)
            with contextlib.suppress(Exception):
                self._broadcast_log("THICKNESS", f"CH{ch} 두께 모니터 초기화 실패: {e!r}")

    def _ig_busy_reason(self, ch: int) -> str:
        """그 채널 IG 를 공정 쪽이 쓰는 중이면 사유(수동 ON 거부·'공정 사용 중' 표시). 아니면 ''."""
        rt = self.ch1 if ch == 1 else self.ch2
        if bool(getattr(rt, "is_busy", False)) or bool(getattr(rt, "is_running", False)):
            return "공정 중"
        if runtime_state.is_running("pc", ch):
            return "Plasma Cleaning 중"
        if ch == 1 and runtime_state.is_running("tsp"):
            return "TSP 중"
        return ""

    def _init_ig_manual(self) -> None:
        """IG 수동 서비스(채널당 1개)·패널 생성. IG_MANUAL_ENABLED=false 면 아무것도 만들지 않는다.
        수동은 전용 AsyncIG 를 세션마다 새로 만든다(공유 ig1/ig2 는 읽기만) — 공정 로그·DataLogger 에 섞이지 않는다."""
        if not bool(getattr(cfgc, "IG_MANUAL_ENABLED", True)):
            return
        try:
            from controller.ig_manual_service import IgManualService
            from ui.ig_panel import IgPanel
            for ch in (1, 2):
                rt = self.ch1 if ch == 1 else self.ch2
                shared = self.ig1 if ch == 1 else self.ig2
                cfg_mod = config_ch1 if ch == 1 else config_ch2

                def _read_bit(key, _rt=rt):
                    plc = getattr(_rt, "plc", None)
                    if plc is None:
                        raise RuntimeError("PLC 없음")
                    return plc.read_bit(key)

                svc = IgManualService(
                    ch, shared_ig=shared, cfg_mod=cfg_mod,
                    busy_reason=lambda _ch=ch: self._ig_busy_reason(_ch),
                    read_bit=_read_bit,
                    log_side=lambda m, _rt=rt: _rt.append_side_log("IG", m),
                    log_chamber=lambda m, _rt=rt: _rt.append_log("IG", m),
                )
                self.ig_manual_services[ch] = svc
            panel = IgPanel(self.ig_manual_services, parent=self)
            panel.show()
            for svc in self.ig_manual_services.values():
                svc.add_listener(panel.update_status)
                svc.start(self._loop)
            self.ig_panel = panel
        except Exception as e:
            self.ig_manual_services = {}
            self.ig_panel = None
            with contextlib.suppress(Exception):
                self._broadcast_log("IG", f"IG 수동 패널 초기화 실패 — 기능 끔: {e!r}")

    def _layout_side_panels(self) -> None:
        """MainWindow 오른쪽 패널(CH2 히터·두께·IG 수동) 위치와 창 크기를 한 곳에서 정한다.
        히터 패널이 있으면 (1086, 10), 두께 패널은 그 밑(1086, 10+히터 높이+10) — 히터가 없으면 (1086, 10).
        IG 패널은 두께 패널 밑(없으면 그 자리로 올라감).
        두께·IG 패널이 모두 없으면 창 크기를 건드리지 않는다(히터만이면 _init_ch2_heater 가 정한 크기 그대로)."""
        try:
            x, y, w = 1086, 10, 0
            hp = getattr(self, "heater_panel", None)
            if hp is not None and not hp.isHidden():        # 히터 패널 실제 높이 바로 아래(숨기면 두께 패널이 그 자리로)
                y = hp.geometry().bottom() + 1 + 10
                w = max(w, hp.width())
            tp = (getattr(self, "thickness_panels", None) or {}).get(2)
            if tp is not None:
                from ui.thickness_panel import PANEL_W as T_W, PANEL_H as T_H
                tp.setGeometry(QRect(x, y, T_W, T_H))
                y += T_H + 10
                w = max(w, T_W)
            igp = getattr(self, "ig_panel", None)
            if igp is not None:
                from ui.ig_panel import PANEL_W as I_W, PANEL_H as I_H
                igp.setGeometry(QRect(x, y, I_W, I_H))
                y += I_H + 10
                w = max(w, I_W)
            if tp is not None or igp is not None:    # 히터만 있으면 _init_ch2_heater 의 창 크기 그대로
                self.resize(x + w + 12, max(1010, y))
        except Exception as e:
            with contextlib.suppress(Exception):
                self._broadcast_log("THICKNESS", f"오른쪽 패널 배치 실패: {e!r}")

    async def _shutdown_app_async(self) -> None:
        with contextlib.suppress(Exception):
            self._logger.warning(
                "_shutdown_app_async entered. runtime_state=%s",
                runtime_state.snapshot(),
            )

        self._broadcast_log("WARN/EXIT", "앱 종료 정리 시작")

        # 0) 떠 있는 파일 선택 헬퍼 프로세스 정리(util/file_pick.py)
        with contextlib.suppress(Exception):
            from util.file_pick import shutdown_file_pickers
            shutdown_file_pickers()

        # 1) 시작/적용 task 먼저 정리
        for attr in ("_boot_plc_task", "_host_task"):
            t = getattr(self, attr, None)
            if t and not t.done():
                t.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await t
            setattr(self, attr, None)

        # 2) 외부 제어 서버 종료
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await asyncio.wait_for(self._stop_host(), timeout=3.0)

        # 3) PLC COIL CSV logger 종료
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await asyncio.wait_for(self.plc.stop_plc_coil_csv_logger(), timeout=3.0)

        # 3-1) MFC 상태 CSV 기록기 종료 — 런타임의 MFC cleanup 보다 먼저(안 그러면 기록기가 연결을 다시 올린다)
        for _lg in list(getattr(self, "mfc_state_loggers", None) or []):
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await asyncio.wait_for(_lg.stop(), timeout=3.0)

        # 3-2) IG 수동 정리(수동 ON 이면 SIG 0 + 연결 종료, 채널당 상한 3초) — 런타임 정리(cancel_wait)·PLC 닫기 전에
        for _ims in list((getattr(self, "ig_manual_services", None) or {}).values()):
            try:
                await asyncio.wait_for(_ims.shutdown(timeout=3.0), timeout=4.0)
            except (Exception, asyncio.CancelledError) as e:
                with contextlib.suppress(Exception):
                    self._system_log_append("IG", f"IG 수동 정리 실패: {type(e).__name__}")
        with contextlib.suppress(Exception):
            _igp = getattr(self, "ig_panel", None)
            if _igp is not None:
                _igp.shutdown()

        # 4) 런타임 종료
        for rt in (
            getattr(self, "pc", None),
            getattr(self, "ch1", None),
            getattr(self, "ch2", None),
        ):
            if not rt:
                continue

            fn_async = getattr(rt, "shutdown_fast_async", None)
            if callable(fn_async):
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await asyncio.wait_for(fn_async(), timeout=8.0)
            else:
                fn = getattr(rt, "shutdown_fast", None)
                if callable(fn):
                    with contextlib.suppress(Exception):
                        fn()

        # 4-1) CH2 히터 정리(루프 정지 → RUN 이면 RUN=0 1회 → CSV 닫기) — PLC 를 닫기 전에
        _hs = getattr(self, "heater_service", None)
        if _hs is not None:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await asyncio.wait_for(_hs.shutdown(timeout=2.0), timeout=4.0)
        with contextlib.suppress(Exception):
            _hp = getattr(self, "heater_panel", None)
            if _hp is not None:
                _hp.shutdown()

        # 4-2) 두께 모니터 정리(폴링 정지 → 연결 닫기 → CSV 닫기). suppress(Exception) 은 CancelledError 를 못 잡는다
        for _ts in list((getattr(self, "thickness_services", None) or {}).values()):
            try:
                await asyncio.wait_for(_ts.shutdown(timeout=2.0), timeout=4.0)
            except (Exception, asyncio.CancelledError):
                pass
        for _tp in list((getattr(self, "thickness_panels", None) or {}).values()):
            try:
                _tp.shutdown()
            except Exception:
                pass

        # 5) 공유 PLC 종료 (heartbeat / socket / to_thread 정리)
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await asyncio.wait_for(self.plc.close(), timeout=3.0)

        # 6) Chat notifier 종료(버퍼 flush 까지) → 구글챗 보관함 닫기
        for c in (
            getattr(self, "chat_host", None),
            getattr(self, "chat_ch1", None),
            getattr(self, "chat_ch2", None),
            getattr(self, "chat_pc", None),
            getattr(self, "chat_tsp", None),
            getattr(self, "chat_plc", None),
            getattr(self, "chat_client", None),
        ):
            with contextlib.suppress(Exception):
                if c:
                    c.shutdown()
        # 남은 전송을 최대 3초 안에서 보내고(끊겨 있으면 시도 없이) 못 보낸 것은 pending 파일로.
        # close 는 스레드를 기다리므로 메인 루프를 막지 않게 별도 스레드에서 — 기본 실행기를 내리기 전에.
        try:
            from util import chat_outbox as _outbox
            if _outbox._INSTANCE is not None:
                _ob = _outbox._INSTANCE
                _t = threading.Thread(target=_ob.close, args=(3.0,), name="ChatOutboxClose", daemon=True)
                _t.start()
                _t0 = time.monotonic()
                while _t.is_alive() and (time.monotonic() - _t0) < 4.5:
                    await asyncio.sleep(0.05)
                if _t.is_alive():
                    self._system_log_append("CHAT", "구글챗 보관함 닫기가 4.5초 안에 끝나지 않음 — 보관 파일이 최신이 아닐 수 있음")
        except (Exception, asyncio.CancelledError) as e:
            with contextlib.suppress(Exception):
                self._system_log_append("CHAT", f"구글챗 보관함 닫기 실패: {type(e).__name__}")

        # 7) Qt 로그 핸들러 원복
        with contextlib.suppress(Exception):
            uninstall_qt_message_logging(get_app_logger())

        # ✅ 8) asyncio default executor 명시 종료 (qasync hang 방지 핵심)
        #    PLC close / NAS to_thread 등이 executor 스레드에 남아있으면
        #    메인 스레드 종료 시 join 무한 대기 → 프로세스 잔존 / atexit 미실행.
        #    이 호출 한 줄이 표준 cleanup 절차의 마지막 단계.
        # ✅ 호스트 요청 공정 로그 워커 종료(최대 2초만 대기)
        with contextlib.suppress(Exception):
            from util.host_process_log import get_host_log as _ghl
            _ghl().close(2.0)

        # ✅ executor 를 내리기 '전'에 마지막 로그를 남긴다.
        #    (내린 뒤에 남기면 to_thread 경로가 pending 으로 버려져 줄을 잃는다)
        self._broadcast_log("WARN/EXIT", "앱 종료 정리 완료")

        with contextlib.suppress(Exception):
            _loop = asyncio.get_running_loop()
            await _loop.shutdown_default_executor()

        with contextlib.suppress(Exception):
            self._logger.warning("_shutdown_app_async completed")

    def closeEvent(self, event: QCloseEvent) -> None:
        # ✅ cleanup 완료 후 다시 들어온 close면 실제 종료
        if self._close_ready:
            event.accept()
            return super().closeEvent(event)

        # ✅ 이미 종료 시퀀스 시작됨 → 중복 close 무시
        if self._closing_started:
            event.ignore()
            return

        # ✅ 공정 실행 중이면 종료 차단
        active = self._active_run_labels()
        if active:
            detail = ", ".join(active)

            with contextlib.suppress(Exception):
                self._logger.warning(
                    "closeEvent blocked while process running. active=%s, runtime_state=%s",
                    detail,
                    runtime_state.snapshot(),
                )

            self._broadcast_log("WARN/EXIT", f"프로그램 종료 차단: 실행 중 공정 = {detail}")

            # 종료 시도 당시 상태를 1회만 dump 저장
            if not self._close_block_dumped_once:
                self._close_block_dumped_once = True
                with contextlib.suppress(Exception):
                    self._request_runtime_dump_internal("close_blocked_while_running", log_tag="WARN/DUMP")

            if not self._close_block_popup_open:
                self._close_block_popup_open = True
                try:
                    box = QMessageBox(self)
                    box.setIcon(QMessageBox.Warning)
                    box.setWindowTitle("프로그램 종료 차단")
                    box.setText(
                        "현재 공정이 진행 중이므로 프로그램을 종료할 수 없습니다.\n\n"
                        f"실행 중: {detail}\n\n"
                        "공정을 먼저 정상 종료 또는 정지한 뒤 프로그램을 닫아주세요."
                    )
                    box.setStandardButtons(QMessageBox.Ok)
                    box.finished.connect(lambda *_: setattr(self, "_close_block_popup_open", False))
                    attach_autoclose(box, ms=5000)
                    box.show()
                except Exception:
                    self._close_block_popup_open = False

            event.ignore()
            return

        # ✅ 공정이 없을 때도 종료 전 사용자 확인
        if self._close_confirm_popup_open:
            event.ignore()
            return

        self._close_confirm_popup_open = True
        _close_msg = "프로그램을 종료하시겠습니까?"
        with contextlib.suppress(Exception):
            _hst = self.heater_service.status() if getattr(self, "heater_service", None) is not None else {}
            if _hst.get("run"):
                _pv = _hst.get("pv")
                _close_msg += ("\n\nCH2 히터가 운전 중입니다(PV "
                               + ("--.-" if _pv is None else f"{float(_pv):.1f}")
                               + "°C). 종료하면 히터가 꺼집니다.")
        try:
            reply = QMessageBox.question(
                self,
                "프로그램 종료 확인",
                _close_msg,
                QMessageBox.Yes | QMessageBox.No,
                QMessageBox.No,
            )
        finally:
            self._close_confirm_popup_open = False

        if reply != QMessageBox.Yes:
            with contextlib.suppress(Exception):
                self._logger.warning("closeEvent canceled by user")
            self._broadcast_log("WARN/EXIT", "사용자가 프로그램 종료를 취소했습니다.")
            event.ignore()
            return

        # 종료 확인 완료 → 실제 종료 시작
        self._close_block_dumped_once = False
        self._closing_started = True
        event.ignore()

        try:
            spontaneous = event.spontaneous() if hasattr(event, "spontaneous") else None
        except Exception:
            spontaneous = None

        with contextlib.suppress(Exception):
            self._logger.warning(
                "closeEvent accepted. spontaneous=%s, runtime_state=%s",
                spontaneous,
                runtime_state.snapshot(),
            )

        self._broadcast_log("WARN/EXIT", "프로그램 종료 시퀀스 시작")

        with contextlib.suppress(Exception):
            self.setEnabled(False)

        async def _run_close():
            try:
                await self._shutdown_app_async()
            finally:
                self._close_ready = True
                QTimer.singleShot(0, self.close)

        try:
            self._close_task = self._loop.create_task(_run_close())
        except Exception:
            self._close_ready = True
            event.accept()
            super().closeEvent(event)

    def _selected_presputter_ch(self) -> int:
        """Pre-Sputter 라디오 상태로 선택 챔버 반환(기본 1)."""
        try:
            rb2 = getattr(self.ui, "preSputter_useChamber2_radio", None)
            return 2 if (rb2 and rb2.isChecked()) else 1
        except Exception:
            return 1

    @staticmethod
    def _set_plaintext_if_changed(w, text: str) -> None:
        """같은 내용이면 setPlainText를 건너뛴다(매 틱 재렌더 방지)."""
        if w is None or not _qt_is_valid(w):
            return
        with contextlib.suppress(Exception):
            if w.toPlainText() == text:
                return
            w.setPlainText(text)

    def _refresh_presputter_ui(self) -> None:
        """선택된 챔버의 Pre-Sputter 예약 상태를 UI에 렌더링.
        ★ 카운트다운 tick마다 호출되므로 os.path 계열(NAS stat) 호출 금지."""
        with contextlib.suppress(Exception):
            ch = self._selected_presputter_ch()
            rt = self.pre_ch1 if ch == 1 else self.pre_ch2
            status = rt.status_text if rt else "예약 없음"
            left = rt.left_text if rt else "--:--:--"
            self._set_plaintext_if_changed(
                getattr(self.ui, "preSputter_remainigTime_edit", None), status)
            self._set_plaintext_if_changed(
                getattr(self.ui, "preSputter_LeftTime_edit", None), left)
            self._set_plaintext_if_changed(
                getattr(self, "preSputter_Recipe_edit", None),
                self._presputter_recipe_display(ch, rt))

    # ─────────────────────────────────────────────────────────────────
    # Pre-Sputter 전용 레시피
    # ─────────────────────────────────────────────────────────────────
    PRESPUTTER_SETTINGS_ORG = "VanaM"
    PRESPUTTER_SETTINGS_APP = "CH1_2_Program"

    def _presputter_settings(self) -> QSettings:
        return QSettings(self.PRESPUTTER_SETTINGS_ORG, self.PRESPUTTER_SETTINGS_APP)

    def _update_presputter_recipe_cache(self, ch: int, path: str, *, log_missing: bool = False) -> None:
        """레시피 표시 캐시 갱신. 파일 존재 확인은 NAS 전용 실행기(util/nas_io.py)에서 비동기로 한다.
        ★ 예전에는 여기서 os.path.exists() 를 메인 스레드에서 불렀다 — NAS(SMB)가 응답하지 않으면 부팅·레시피 선택
          직후 메인 루프가 네트워크 타임아웃만큼 멈춘다(12/16 대책). 확인 전에는 파일명만 표시하고, 확인 결과가
          '없음'(응답 없음 포함 — 예전 exists() 도 False 였다)이면 '(파일 없음)' 을 붙인다."""
        if not hasattr(self, "_presputter_recipe_cache"):
            self._presputter_recipe_cache = {}
        if not path:
            self._presputter_recipe_cache[int(ch)] = ("", "UI 현재값 사용")
            return
        name = os.path.basename(path)
        self._presputter_recipe_cache[int(ch)] = (path, name)
        self._spawn_detached(self._check_presputter_recipe_exists(int(ch), path, log_missing),
                             name=f"PreSputter.RecipeExists.CH{int(ch)}")

    async def _check_presputter_recipe_exists(self, ch: int, path: str, log_missing: bool) -> None:
        from util import nas_io
        exists, unknown = False, ""
        try:
            exists = bool(await nas_io.run_nas(os.path.exists, path, timeout=10.0))
        except TimeoutError as e:   # 10초 초과·NasBusyError — '없음' 이 아니라 '확인 못함'
            unknown = str(e) or "10초 응답 없음"
        except Exception as e:
            unknown = repr(e)
        cache = getattr(self, "_presputter_recipe_cache", None) or {}
        if (cache.get(int(ch)) or ("",))[0] != path:
            return  # 그사이 다른 레시피로 바뀜
        if unknown:
            cache[int(ch)] = (path, f"{os.path.basename(path)} (확인 실패)")
            self._broadcast_log("Auto", f"PreSputter 레시피 파일 확인 실패(NAS 응답 없음 — 실행 때 다시 읽음): "
                                        f"{path} ({unknown})")
        elif not exists:
            cache[int(ch)] = (path, f"{os.path.basename(path)} (파일 없음)")
            if log_missing:
                self._broadcast_log("Auto", f"PreSputter 레시피 파일 없음: {path}")
        with contextlib.suppress(Exception):
            self._refresh_presputter_ui()

    def _presputter_recipe_display(self, ch: int, rt) -> str:
        """Recipe edit에 표시할 문자열(캐시 조회만 — 파일 접근 없음)."""
        path = (getattr(rt, "recipe_path", None) if rt else None) or ""
        if not path:
            return "UI 현재값 사용"
        cache = getattr(self, "_presputter_recipe_cache", None) or {}
        cached = cache.get(int(ch))
        if cached and cached[0] == path:
            return cached[1]
        # 캐시 미스: 존재 확인 없이 파일명만 표시
        return os.path.basename(path)

    def _build_presputter_recipe_widgets(self) -> None:
        """Pre-Sputter 그룹 하단 빈 영역에 Recipe 버튼/표시 위젯을 동적 생성."""
        with contextlib.suppress(Exception):
            parent = self.ui.preSputter_Start_button.parentWidget()

            self.preSputter_Recipe_button = QPushButton("Recipe", parent)
            self.preSputter_Recipe_button.setObjectName("preSputter_Recipe_button")
            self.preSputter_Recipe_button.setGeometry(QRect(560, 350, 91, 31))
            self.preSputter_Recipe_button.clicked.connect(self._on_presputter_recipe_clicked)

            self.preSputter_Recipe_edit = QPlainTextEdit(parent)
            self.preSputter_Recipe_edit.setObjectName("preSputter_Recipe_edit")
            self.preSputter_Recipe_edit.setGeometry(QRect(560, 385, 201, 31))
            self.preSputter_Recipe_edit.setReadOnly(True)
            self.preSputter_Recipe_edit.setPlainText("UI 현재값 사용")

            self.preSputter_Recipe_button.show()
            self.preSputter_Recipe_edit.show()

    def _load_presputter_recipe_paths(self) -> None:
        """QSettings에 저장된 Pre-Sputter 레시피 경로를 복원해 런타임에 주입."""
        with contextlib.suppress(Exception):
            st = self._presputter_settings()
            for ch_no, key, rt in ((1, "presputter/recipe_ch1", self.pre_ch1),
                                   (2, "presputter/recipe_ch2", self.pre_ch2)):
                if not rt:
                    continue
                path = st.value(key, "", type=str) or ""
                if not path:
                    continue
                # ★ 파일이 없어도 경로는 유지(표시에 '(파일 없음)' 접미사)
                rt.set_recipe_path(path)
                # 존재 확인은 NasIO 에서 비동기 — 없으면 그때 '(파일 없음)' 표시와 같은 로그
                self._update_presputter_recipe_cache(ch_no, path, log_missing=True)

    def _save_presputter_recipe_path(self, ch: int, path: str) -> None:
        with contextlib.suppress(Exception):
            st = self._presputter_settings()
            st.setValue(f"presputter/recipe_ch{int(ch)}", path or "")
            st.sync()

    def _on_presputter_recipe_clicked(self) -> None:
        ch = self._selected_presputter_ch()
        rt = self.pre_ch1 if ch == 1 else self.pre_ch2
        if not rt:
            return
        self._spawn_detached(self._pick_presputter_recipe(ch, rt),
                             name="PreSputter.PickRecipe")

    def _spawn_detached(self, coro, *, name: str = "detached") -> None:
        """참조를 보관해 GC로 죽지 않게 하고, 예외를 로그로 남긴다."""
        if not hasattr(self, "_detached_tasks"):
            self._detached_tasks = set()
        try:
            task = self._loop.create_task(coro, name=name)
        except Exception as e:
            self._broadcast_log("Auto", f"{name} task 생성 실패: {e!r}")
            with contextlib.suppress(Exception):
                coro.close()
            return
        self._detached_tasks.add(task)

        def _done(t: asyncio.Task) -> None:
            self._detached_tasks.discard(t)
            if t.cancelled():
                return
            exc = t.exception()
            if exc is not None:
                self._broadcast_log("Auto", f"{name} 예외: {exc!r}")

        task.add_done_callback(_done)

    async def _pick_presputter_recipe(self, ch: int, rt) -> None:
        """레시피 파일 선택(공용 util/file_pick.py — 기본 별도 프로세스 창, 네이티브 우회·드래그 앤 드롭 끔·ReadOnly)."""
        cur = getattr(rt, "recipe_path", None) or ""
        start_dir = os.path.dirname(cur) if cur else ""

        path = await pick_open_file(
            self, f"CH{ch} Pre-Sputter 레시피 선택", start_dir,
            "Recipe Files (*.csv *.xlsx);;CSV Files (*.csv);;Excel Files (*.xlsx);;All Files (*.*)",
            log=lambda m: self._broadcast_log("Auto", f"PreSputter CH{ch}: {m}"),
        )

        if not path:
            return  # ★ 취소 = 변경 없음 (None = 같은 창이 이미 떠 있음 — 역시 변경 없음)

        rt.set_recipe_path(path)
        self._update_presputter_recipe_cache(ch, path)   # 존재 확인은 NasIO 비동기
        self._save_presputter_recipe_path(ch, path)
        self._broadcast_log("Auto", f"PreSputter CH{ch} 레시피 지정: {path}")
        self._refresh_presputter_ui()

    def _save_presputter_reservation(self, ch: int, reserved: bool,
                                     hh: "int | None", mm: "int | None") -> None:
        """예약 상태를 QSettings에 기록(재시작 후 복원용)."""
        with contextlib.suppress(Exception):
            st = self._presputter_settings()
            st.setValue(f"presputter/reserved_ch{int(ch)}", bool(reserved))
            if reserved and hh is not None and mm is not None:
                st.setValue(f"presputter/reserve_hhmm_ch{int(ch)}", f"{int(hh):02d}:{int(mm):02d}")
            st.sync()

    def _restore_presputter_reservations(self) -> None:
        """QSettings에 저장된 예약을 챔버별로 복원한다."""
        with contextlib.suppress(Exception):
            st = self._presputter_settings()
            for ch, rt in ((1, self.pre_ch1), (2, self.pre_ch2)):
                reserved = st.value(f"presputter/reserved_ch{ch}", False, type=bool)
                hhmm = st.value(f"presputter/reserve_hhmm_ch{ch}", "", type=str) or ""
                if not (rt and reserved):
                    continue
                m = re.match(r"^\s*(\d{1,2})\s*:\s*(\d{1,2})\s*$", hhmm)
                if not m:
                    self._broadcast_log("Auto", f"PreSputter CH{ch} 예약 복원 실패: 시각 형식 오류({hhmm!r})")
                    continue
                hh, mm = int(m.group(1)), int(m.group(2))
                if not (0 <= hh <= 23 and 0 <= mm <= 59):
                    self._broadcast_log("Auto", f"PreSputter CH{ch} 예약 복원 실패: 범위 초과({hhmm!r})")
                    continue
                rt.hh, rt.mm = hh, mm
                rt.start_daily()
                self._broadcast_log("Auto", f"PreSputter CH{ch} 예약 복원: 매일 {hh:02d}:{mm:02d}")
        # 복원 중 두 챔버가 순서대로 SetTime을 썼을 수 있으므로 선택 챔버 값으로 바로잡는다
        self._sync_presputter_settime_from_selected()

    def _sync_presputter_settime_from_selected(self) -> None:
        """선택된 챔버에 살아있는 예약이 있으면 그 시각을 SetTime 입력창에 표시.
        ★ 매 틱 도는 _refresh_presputter_ui()에서는 호출하지 않는다
          (사용자가 타이핑 중일 수 있음)."""
        with contextlib.suppress(Exception):
            ch = self._selected_presputter_ch()
            rt = self.pre_ch1 if ch == 1 else self.pre_ch2
            if not rt or not getattr(rt, "is_reserved", False):
                return  # 예약이 없으면 입력창을 건드리지 않는다
            self._set_plaintext_if_changed(
                getattr(self.ui, "preSputter_SetTime_edit", None),
                f"{int(rt.hh):02d}:{int(rt.mm):02d}",
            )

    def _on_presputter_chamber_changed(self) -> None:
        """Pre-Sputter 라디오 전환 시 상태/레시피/예약시각을 함께 갱신."""
        self._refresh_presputter_ui()
        self._sync_presputter_settime_from_selected()

    def _on_presputter_reserve_clicked(self) -> None:
        ch = self._selected_presputter_ch()
        rt = self.pre_ch1 if ch == 1 else self.pre_ch2
        if not rt:
            return
        if rt.schedule_from_ui():  # ← 해당 챔버만 예약 등록/갱신
            self._save_presputter_reservation(ch, True, rt.hh, rt.mm)

    def _on_presputter_cancel_clicked(self) -> None:
        ch = self._selected_presputter_ch()
        rt = self.pre_ch1 if ch == 1 else self.pre_ch2
        if not rt:
            return
        rt.stop(silent=False)  # ← 해당 챔버만 예약 취소
        self._save_presputter_reservation(ch, False, None, None)

    def _enable_tab_moves_focus(self) -> None:
        # ✔ 각각 찾아서 합치기
        edits = chain(
            self.findChildren(QPlainTextEdit),
            self.findChildren(QTextEdit),
        )
        for w in edits:
            try:
                w.setTabChangesFocus(True)   # Tab/Shift+Tab → 다음/이전 위젯 포커스
                w.setFocusPolicy(Qt.StrongFocus)  # (안전) Tab 포커스 허용
            except Exception:
                pass

    async def _boot_host(self) -> None:
        # 이미 떠있으면 중복 실행 방지
        if getattr(self, "_host_handle", None):
            self._netlog("NET", "Host already running")
            try:
                sp = getattr(self, "server_page", None)
                if sp and hasattr(sp, "set_running"):
                    sp.set_running(True)
            except Exception:
                pass
            return

        try:
            self._host_handle = await install_host(
                host=cfgc.HOST_SERVER_HOST,
                port=int(cfgc.HOST_SERVER_PORT),
                log=self._netlog,
                plc=self.plc,
                ch1=self.ch1,
                ch2=self.ch2,
                pc=self.pc,
                runtime_state=runtime_state,
                chat=self.chat_host,
                popup=self._host_popup,
            )

            self._host_bound = (
                str(cfgc.HOST_SERVER_HOST),
                int(cfgc.HOST_SERVER_PORT),
            )

            # ✅ server 페이지 상태 RUNNING 갱신
            sp = getattr(self, "server_page", None)
            if sp and hasattr(sp, "set_running"):
                sp.set_running(True)
            if sp and hasattr(sp, "set_host_info"):
                sp.set_host_info(cfgc.HOST_SERVER_HOST, int(cfgc.HOST_SERVER_PORT))

            # ✅ NET 로그도 server 페이지로
            self._netlog("NET", f"Host started on {cfgc.HOST_SERVER_HOST}:{cfgc.HOST_SERVER_PORT}")

            # ✅ 호스트 요청 공정 공유 CSV 로그: 이전 종료 미마무리 복구 + 워커 기동
            #    로컬 파일만 보므로 빠르지만, NAS 지연에 휘말리지 않도록 스레드에서 실행한다.
            with contextlib.suppress(Exception):
                import threading as _th
                from util.host_process_log import get_host_log as _ghl
                _th.Thread(target=lambda: _ghl().startup_recover(),
                           name="HostLogStartupRecover", daemon=True).start()

        except Exception as e:
            sp = getattr(self, "server_page", None)
            if sp and hasattr(sp, "set_running"):
                sp.set_running(False)
            self._netlog("NET", f"Host start failed: {e!r}")

    async def _stop_host(self) -> None:
        try:
            hh = getattr(self, "_host_handle", None)
            if not hh:
                self._netlog("NET", "Host already stopped")
            else:
                await hh.aclose()
                self._host_handle = None
                self._netlog("NET", "Host stopped")
        finally:
            sp = getattr(self, "server_page", None)
            if sp and hasattr(sp, "set_running"):
                sp.set_running(False)
    
    # 동시에 떠 있을 수 있는 호스트 팝업 최대 개수
    _HOST_POPUP_MAX_OPEN = 5
    # 호스트 팝업 자동 닫힘(ms)
    _HOST_POPUP_AUTOCLOSE_MS = 15000

    def _host_popup_should_show(self, title: str, text: str) -> bool:
        """이미 같은 (제목, 본문) 창이 떠 있거나 상한을 넘으면 False(로그만 남김)."""
        if not hasattr(self, "_host_msg_boxes"):
            self._host_msg_boxes = []
        key = (str(title), str(text))
        for b in list(self._host_msg_boxes):
            if getattr(b, "_popup_key", None) == key:
                self._broadcast_log("HOST", f"(중복 억제) {title}: {text}")
                return False
        if len(self._host_msg_boxes) >= self._HOST_POPUP_MAX_OPEN:
            self._broadcast_log("HOST", f"(팝업 상한 초과) {title}: {text}")
            return False
        return True

    def _host_popup(self, title: str, text: str) -> None:
        if not self._host_popup_should_show(title, text):
            return

        box = QMessageBox(self)
        box.setWindowTitle(title)
        box.setText(text)
        box.setIcon(QMessageBox.Critical)
        box.setStandardButtons(QMessageBox.Ok)
        box._popup_key = (str(title), str(text))

        self._host_msg_boxes.append(box)

        def _cleanup(_res: int):
            try:
                self._host_msg_boxes.remove(box)
            except ValueError:
                pass
            try:
                box.deleteLater()
            except Exception:
                pass
        box.finished.connect(_cleanup)

        box.open()
        # ✅ Critical 이지만 화면을 계속 가리지 않도록 15초 자동 닫힘
        attach_autoclose(box, ms=self._HOST_POPUP_AUTOCLOSE_MS)

    async def _restart_host(self) -> None:
        await self._stop_host()
        await self._boot_host()

    def request_host_start(self) -> None:
        prev = getattr(self, "_host_task", None)
        if prev and not prev.done():
            prev.cancel()
        self._host_task = self._loop.create_task(self._boot_host())

    def request_host_stop(self) -> None:
        prev = getattr(self, "_host_task", None)
        if prev and not prev.done():
            prev.cancel()
        self._host_task = self._loop.create_task(self._stop_host())

    def request_host_restart(self) -> None:
        prev = getattr(self, "_host_task", None)
        if prev and not prev.done():
            prev.cancel()
        self._host_task = self._loop.create_task(self._restart_host())

    def _append_pc_log_autoscroll(self, msg: str) -> None:
        line = str(msg)

        def _ui() -> None:
            w = getattr(self.ui, "pc_logMessage_edit", None)
            if not w or not _qt_is_valid(w):
                return

            try:
                sb = w.verticalScrollBar()
            except Exception:
                return

            # 사용자가 최하단을 보고 있을 때만 바닥 고정
            stick_to_bottom = True
            try:
                stick_to_bottom = (sb.value() >= (sb.maximum() - 2))
            except Exception:
                pass

            # ✅ UI 스레드에서만 append
            try:
                w.appendPlainText(line)
            except Exception:
                return

            if not stick_to_bottom:
                return

            if getattr(self, "_pc_log_autoscroll_pending", False):
                return
            self._pc_log_autoscroll_pending = True

            def _scroll_bottom():
                self._pc_log_autoscroll_pending = False

                ww = getattr(self.ui, "pc_logMessage_edit", None)
                if not ww or not _qt_is_valid(ww):
                    return

                with contextlib.suppress(Exception):
                    sbb = ww.verticalScrollBar()
                    sbb.setValue(sbb.maximum())
                    ww.ensureCursorVisible()

            # 레이아웃 계산 이후에 최하단 재보정
            QTimer.singleShot(0, _scroll_bottom)

        loop = getattr(self, "_loop", None)
        if loop is None:
            _ui()
            return

        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None

        if running is loop:
            _ui()
        else:
            # ✅ 다른 스레드/다른 루프에서 호출되어도 UI 루프에 안전하게 넘김
            try:
                loop.call_soon_threadsafe(_ui)
            except Exception:
                # 종료 중/loop 닫힘이면 무시
                pass

def main() -> int:
    # ✅ settings.json 을 먼저 검사·적용해야 setup_app_logging 이 LOG_ROOT_DIR override 를 반영한다.
    #    고칠 곳(파일 없음·문법 오류·오타 키·타입 불일치 등)이 하나라도 있으면 값을 하나도 적용하지 않고,
    #    아래 QApplication 생성 뒤 알림창으로 고칠 곳을 보여 주고 시작하지 않는다(장비 연결 전).
    #    (MainWindow.__init__ 의 load_settings() 는 그대로 둔다 — 같은 파일을 다시 적용할 뿐)
    from lib._config_loader import SettingsResult, check_and_load_settings, format_problems, _settings_path
    try:
        cfg_res = check_and_load_settings()
    except Exception as e:
        cfg_res = SettingsResult(path=_settings_path(),
                                 problems=[f"설정 파일 검사 중 예외({e!r}) — 이 내용을 개발 담당에게 알려 주세요"])

    _logger = setup_app_logging(
        app_name="CH_1_2_program",
        file_level=logging.INFO,      # ✅ INFO까지 파일에 저장
        enable_console=False          # 콘솔은 꺼버림 (GUI exe라서)
    )
    install_global_exception_hooks(_logger)
    install_warnings_logging(_logger)
    install_signal_logging(_logger)

    app = QApplication(sys.argv)

    install_qt_message_logging(_logger)

    if cfg_res.problems:
        _logger.error("settings.json 고칠 곳 %d건 → 프로그램을 시작하지 않음 (%s)\n%s",
                      len(cfg_res.problems), cfg_res.path, format_problems(cfg_res))
        from util.settings_error_box import settings_error_box
        settings_error_box(cfg_res).exec()
        return 1
    _logger.info("settings.json 적용: %s (%d개 값)", cfg_res.path, cfg_res.applied)

    try:
        app.aboutToQuit.connect(lambda: _logger.warning("QApplication.aboutToQuit emitted"))
    except Exception:
        pass

    try:
        app.aboutToQuit.connect(lambda: uninstall_qt_message_logging(_logger))
    except Exception:
        pass

    loop = QEventLoop(app)
    asyncio.set_event_loop(loop)

    # ✅ qasync 기본 executor 는 QThreadExecutor(max_workers=10) 고정 — asyncio.to_thread(PLC I/O 포함)가
    #    이 풀을 공유하므로 넉넉히 키운다. 실패해도 조용히 넘어간다.
    try:
        from concurrent.futures import ThreadPoolExecutor as _TPE
        loop.set_default_executor(_TPE(max_workers=32, thread_name_prefix="AppIO"))
    except Exception:
        pass

    install_asyncio_exception_logging(loop, _logger)

    # ✅ Qt 종료 시 asyncio loop도 명시 정지 (run_forever 탈출 트리거)
    #    aboutToQuit이 emit되면 메인 스레드와 다를 수 있으므로 call_soon_threadsafe 필수.
    #    QEventLoop(app) 정의 이후여야 loop 변수가 클로저에 잡힘.
    try:
        app.aboutToQuit.connect(lambda: loop.call_soon_threadsafe(loop.stop))
    except Exception:
        pass

    w = MainWindow(loop)
    w.show()

    # ✅ 프로세스 자기 감시(메모리/핸들/태스크) — 기존 초기화 뒤에 덧붙인다. 실패해도 조용히 넘어간다.
    try:
        from util.self_watch import start_self_watch, stop_self_watch
        _sw_chat = getattr(w, "chat_plc", None) or getattr(w, "chat_ch1", None)
        start_self_watch(loop, chat=_sw_chat, log=lambda m: _logger.warning(m))
        with contextlib.suppress(Exception):
            app.aboutToQuit.connect(stop_self_watch)
    except Exception:
        pass

    # ✅ 메인 루프 멈춤 감지기(util/loop_stall_watch.py) — 2026-12-16 16:09 메인 루프 32초 정지(히터 워치독 트립) 재발 시
    #    멈춘 순간의 메인 스레드 스택을 LOG_ROOT_DIR\CH1&2_Server\loop_stall_YYYYMMDD.log 에 남긴다.
    #    루프가 다시 돌면 "메인 루프 N.N초 멈춤 (스택: 파일명)" 1줄을 서버 로그와 공정 로그 흐름에 남긴다.
    try:
        from util.loop_stall_watch import start_loop_stall_watch, stop_loop_stall_watch

        def _stall_log(msg: str) -> None:
            with contextlib.suppress(Exception):
                _logger.warning("[LOOP] %s", msg)      # 화면 쪽이 실패해도 앱 로그에는 남는다
            with contextlib.suppress(Exception):
                w._log_loop_stall(msg)

        start_loop_stall_watch(loop, log=_stall_log)
        with contextlib.suppress(Exception):
            app.aboutToQuit.connect(stop_loop_stall_watch)
    except Exception as e:
        with contextlib.suppress(Exception):
            _logger.warning("메인 루프 멈춤 감지 설정 실패: %r", e)

    # ✅ 종료 시 떠 있는 파일 선택 헬퍼 프로세스 정리(closeEvent 를 안 타고 끝나는 경우 대비 — atexit 에도 등록돼 있음)
    with contextlib.suppress(Exception):
        from util.file_pick import shutdown_file_pickers
        app.aboutToQuit.connect(shutdown_file_pickers)

    try:
        with loop:
            loop.run_forever()
    except KeyboardInterrupt:
        pass
    finally:
        # ✅ closeEvent를 안 타고 빠져나와도 Qt handler 원복
        try:
            uninstall_qt_message_logging(_logger)
        except Exception:
            pass

    return 0


if __name__ == "__main__":
    if sys.platform.startswith("win"):
        from multiprocessing import freeze_support
        freeze_support()

    raise SystemExit(main())

