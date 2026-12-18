# controller/chamber_runtime.py
# -*- coding: utf-8 -*-
from __future__ import annotations

import csv, asyncio, contextlib, inspect, re, traceback, os, time
import json
import uuid
from datetime import datetime
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Callable, Coroutine, Deque, Literal, Mapping, Optional, Sequence, TypedDict, cast, Union
from collections import deque

from PySide6.QtWidgets import QMessageBox, QFileDialog, QPlainTextEdit, QDialog, QApplication
from PySide6.QtGui import QTextCursor
from PySide6.QtCore import Qt, QTimer  # ← 추가: 모달리티/속성 지정용

# ✅ Qt(C++) 객체가 이미 delete된 상태인지 체크 (Access Violation 방어)
try:
    from shiboken6 import isValid as _qt_is_valid
except Exception:
    def _qt_is_valid(obj: Any) -> bool:
        return obj is not None

# 팝업 자동 닫기(5초) 유틸
from util.timed_popup import attach_autoclose
from util.file_pick import pick_open_file  # 공용 비동기 파일 열기(드래그 앤 드롭 끔·ReadOnly·삭제 경로 1개)
from util import nas_io  # NAS 전용 실행기(PLC I/O 기본 실행기와 분리, 포화 시 즉시 실패)

# 장비
from device.ig import AsyncIG
from device.mfc import AsyncMFC, mfc_resource_key
from device.oes import OESAsync
from device.rga import RGAWorkerClient
from device.dc_power import DCPowerAsync
from device.rf_power import RFPowerAsync
from device.rf_pulse import RFPulseAsync
from device.dc_pulse import AsyncDCPulse

# Google Drive 로그 (선택적 import — 없어도 동작)
try:
    from util.gdrive_logger import save_process_log as _gdrive_save
    _GDRIVE_OK = True
except ImportError:
    _GDRIVE_OK = False

# 그래프/로거/알림
from controller.graph_controller import GraphController
from controller.data_logger import DataLogger
from controller.chat_notifier import ChatNotifier
from controller.process_monitor import ProcessMonitor
from util.log_hub import SessionTextAppender

# ⬇️ 추가: 전역 런타임 상태 레지스트리
from controller.runtime_state import runtime_state

# 공정 컨트롤러(기존 CH2) + CH1은 별도 모듈이 있으면 사용, 없으면 CH2를 공용으로
from controller.process_controller import ProcessController, eta_delay_seconds
from controller.heater_process import HeaterSoakWaiter, HeaterHoldWaiter, heater_wait_timeout_s, itl_missing_text
from controller.thickness_process import (END_ABORT, END_FALLBACK, END_LIMIT, END_THICKNESS, END_TIME, ThicknessEndJudge,
                                          ZeroConfirm, expected_seconds, max_time_s, thickness_mode_of,
                                          use_thickness_on)
from lib.thickness_config import load_judge_params
from errors.app_error import CodedRuntimeError   # 호스트 START 레시피 파일 오류에 응답 코드(E207/E208/E209/E227)를 싣는다

# ---- 타입 (main.py의 정의를 최소 필요만 가져와 복제) -------------------------
RawParams = TypedDict('RawParams', {
    'Process_name': str,
    'process_note': str,
    'base_pressure': float | str,
    'working_pressure': float | str,
    'process_time': float | str,
    'shutter_delay': float | str,
    'dep_rate': float | str | None,
    'thickness': float | str | None,
    'tooling': float | str | None,      # 두께 모니터(Thickness 모드) — 값별로 레시피 우선, 비우면 Factor 팝업
    'density': float | str | None,
    'z_factor': float | str | None,
    'integration_time': int | str,
    'Ar': Literal['T','F'] | bool,
    'O2': Literal['T','F'] | bool,
    'N2': Literal['T','F'] | bool,
    'Ar_flow': float | str,
    'O2_flow': float | str,
    'N2_flow': float | str,
    'use_dc_power': Literal['T','F'] | bool,
    'use_dc_power2': Literal['T','F'] | bool,
    'use_rf_power': Literal['T','F'] | bool,
    'dc_power': float | str,
    'dc_power2': float | str,
    'rf_power': float | str,

    # 🔥 펄스 완전 분리(레거시 키 전부 제거)
    'dc_pulse_off_time': str | float,
    'use_dc_pulse': Literal['T','F'] | bool,
    'dc_pulse_power': float | str,
    'dc_pulse_freq': int | str | None,
    'dc_pulse_duty_cycle': int | str | None,

    'use_rf_pulse': Literal['T','F'] | bool,
    'rf_pulse_power': float | str,
    'rf_pulse_freq': int | str | None,
    'rf_pulse_duty_cycle': int | str | None,

    'gun1': Literal['T','F'] | bool,
    'gun2': Literal['T','F'] | bool,
    'gun3': Literal['T','F'] | bool,
    'main_shutter': Literal['T','F'] | bool,
    'G1 Target': str,
    'G2 Target': str,
    'G3 Target': str,
    'power_select': Literal['T','F'] | bool,

    # CH2 히터(2단계) — 공란이면 사용 안 함
    'use_heater': Literal['T','F'] | bool,
    'heater_temp': float | str,
    'heater_ramp': float | str,
    'heater_soak': float | str,
    'use_thickness': Literal['T','F'] | bool,   # 두께 모니터로 종료(Thickness 모드) — 공란이면 사용 안 함
}, total=False)

NormParams = TypedDict('NormParams', {
    'base_pressure': float,
    'working_pressure': float,
    'process_time': float,
    'shutter_delay': float,
    'dep_rate': float | None,
    'thickness': float | None,
    'tooling': float | None,            # 비어 있으면 None(Factor 팝업 값)
    'density': float | None,
    'z_factor': float | None,
    'integration_time': int,
    'use_ar': bool, 'use_o2': bool, 'use_n2': bool,
    'ar_flow': float, 'o2_flow': float, 'n2_flow': float,
    'use_dc_power': bool, 'dc_power': float,
    'use_dc_power2': bool, 'dc_power2': float,
    'use_rf_power': bool, 'rf_power': float,

    'use_dc_pulse': bool, 'dc_pulse_power': float,
    # ⚠ EnerPulse EP5 장비 파라미터는 Pulse Freq(kHz)와 Off Time(us) 뿐 (매뉴얼 p.29/p.60).
    #    dc_pulse_off_time 이 1급 파라미터이고 dc_pulse_duty 는 표시용 파생값이다.
    'dc_pulse_freq': int | None,
    'dc_pulse_off_time': float | str | None,
    'dc_pulse_duty': float | None,

    'use_rf_pulse': bool, 'rf_pulse_power': float,
    # RF(CESAR)는 kHz 실수 허용(예: 0.5kHz = 500Hz)
    'rf_pulse_freq': float | None, 'rf_pulse_duty': int | None,

    'use_g1': bool, 'use_g2': bool, 'use_g3': bool, 'use_ms': bool,
    'process_note': str,
    'G1_target_name': str, 'G2_target_name': str, 'G3_target_name': str,
    'G1 Target': str, 'G2 Target': str, 'G3 Target': str,
    'use_power_select': bool,
    'chuck_position': str, # ★ CSV의 up/mid/down (또는 "")
    'use_heater': bool,               # CH2 히터: 승온 먼저 → 공정
    'heater_temp': float | None,      # °C
    'heater_ramp': float | None,      # °C/min (None = HEATER_RAMP_RATE_C_PER_MIN)
    'heater_soak': float | None,      # 분 — 도달 확인 뒤 SOAK(시간만 셈). None = 없음
    'use_thickness': bool,            # 두께 모니터로 종료(Thickness 모드)
}, total=False)

# 폴링 타깃도 명확히 분리
TargetsMap = Mapping[Literal["mfc", "dc", "dc2", "rf", "dc_pulse", "rf_pulse"], bool]

def _fallback_log_root() -> Path:
    """로그 폴백 뿌리. 호출 시점에 config_common 을 읽는다(DEC-033).
    cwd 는 쓰지 않는다 — 관리자 바로가기의 '시작 위치'가 비면 System32 가 된다."""
    import sys as _sys
    if getattr(_sys, "frozen", False):
        _base = Path(_sys.executable).resolve().parent
    else:
        _base = Path(__file__).resolve().parents[1]
    try:
        from lib import config_common as _cc
        return Path(getattr(_cc, "LOCAL_FALLBACK_ROOT", _base / "Logs_LocalFallback"))
    except Exception:
        return _base / "Logs_LocalFallback"


# ✅ SYSTEM 일자 로그 (공정 로그 파일이 없을 때의 최종 보관처)
#    import 실패가 런타임을 죽이지 않도록 방어한다.
try:
    from util.system_log import system_log_append as _system_log_append
except Exception:  # pragma: no cover
    def _system_log_append(source: str, msg: str) -> None:  # type: ignore[misc]
        return


def _is_blank_recipe_row(row) -> bool:
    """레시피 행이 '모든 칸이 빈 행'인가(쉼표만 있는 행 포함).

    dict(csv.DictReader 행) / list·tuple(csv.reader 행) 모두 받는다.
    None(모자란 칸)은 빈 칸으로 보고, 리스트 값(restkey)은 원소를 모두 확인한다.
    한 칸이라도 값이 있으면 False — 'delay 5m' 만 있는 행이나 '0' 도 값이다."""
    def _has_value(v) -> bool:
        if v is None:
            return False
        if isinstance(v, (list, tuple)):
            return any(_has_value(x) for x in v)
        return str(v).strip() != ""

    try:
        if isinstance(row, dict):
            vals = row.values()
        elif isinstance(row, (list, tuple)):
            vals = row
        else:
            return False
        return not any(_has_value(v) for v in vals)
    except Exception:
        return False


# 런 로그 마감(END) 전, 장치 cleanup 의 마지막 상태 줄이 큐에 들어올 시간
_RUN_LOG_FOOTER_SETTLE_S = 0.3


# UI 입력 파서가 "검증 실패"를 알리는 센티널 (None = 공란 = 유지 와 구분하기 위함)
_DCP_OFF_INVALID = object()

# ✅ 호스트 요청 공정 공유 CSV 로그 (규약 v3.1). import 실패가 런타임을 죽이지 않게 방어.
try:
    from util.host_process_log import (
        get_host_log as _get_host_log,
        RESULT_SUCCESS as _R_OK, RESULT_FAIL as _R_FAIL,
        RESULT_STOP as _R_STOP, RESULT_UNKNOWN as _R_UNK,
    )
except Exception:  # pragma: no cover
    _get_host_log = None          # type: ignore[assignment]
    _R_OK, _R_FAIL, _R_STOP, _R_UNK = "성공", "실패", "STOP", "미확인"


# ✅ DC Pulse 듀티 ↔ Off Time 환산 (device/dc_pulse.py 와 동일 규칙)
#    매뉴얼 품기28-EPPEP102-V08 p.29/p.60: 장비 파라미터는 Freq(kHz)/Off Time(us) 뿐이다.
try:
    from device.dc_pulse import (
        dcp_duty_to_off_time_us as _dcp_duty_to_off,
        dcp_off_time_to_duty_pct as _dcp_off_to_duty,
        dcp_max_off_time_us as _dcp_max_off,
    )
except Exception:  # pragma: no cover
    def _dcp_duty_to_off(f_khz: float, duty_pct: float) -> float:
        return round(max(0.0, (1000.0 / max(1e-6, f_khz)) * (1.0 - duty_pct / 100.0)), 1)

    def _dcp_off_to_duty(f_khz: float, off_us: float) -> float:
        _p = 1000.0 / max(1e-6, f_khz)
        return round((_p - off_us) / _p * 100.0, 1)

    def _dcp_max_off(f_khz: float) -> float:
        return round(min(10.0, 400.0 / max(1e-6, f_khz)), 1)


@dataclass(frozen=True)
class _RunnerCmd:
    kind: Literal["START", "START_QUEUE", "STOP", "PC_FINISHED"]
    params: NormParams | None = None
    ok: bool | None = None
    detail: dict[str, Any] | None = None
    user_initiated: bool = False

# -----------------------------------------------------------------------------


@dataclass
class _CfgAdapter:
    """config_ch1 / config_ch2 모듈을 추상화해서 접근(필수 키만)."""
    mod: Any
    ch: int  # ← 채널 번호 저장(기본 파일명 등에 사용)

    def _get(self, name: str, default=None):
        """채널별 모듈 값 우선, 없으면 config_common으로 폴백."""
        v = getattr(self.mod, name, None)
        if v is not None:
            return v
        try:
            from lib import config_common as _cc
            return getattr(_cc, name, default)
        except Exception:
            return default

    @property
    def IG_POLLING_INTERVAL_MS(self) -> int:
        return int(self._get("IG_POLLING_INTERVAL_MS", 500))

    @property
    def RGA_CSV_PATH(self) -> Path:
        p = self._get("RGA_CSV_PATH", None)

        # ✅ dict 형태면 채널 키로 선택
        if isinstance(p, dict):
            p = p.get(f"ch{self.ch}") or p.get(str(self.ch)) or p.get(self.ch)

        # ✅ 혹시 RGA_CSV_PATH가 없고, 레거시로 RGA_XLSX_PATH만 있는 경우도 처리
        if not p:
            legacy = self._get("RGA_XLSX_PATH", None)
            if isinstance(legacy, dict):
                p = legacy.get(f"ch{self.ch}")
            elif isinstance(legacy, str):
                p = legacy

        if p:
            return Path(p)
        return _fallback_log_root() / "RGA" / f"RGA_CH{self.ch}.csv"

    @property
    def RGA_NET(self) -> Mapping[str, Any]:
        # 기존 코드 호환(필요시 여전히 접근 가능)
        return self._get("RGA_NET", {}) or {}

    def rga_creds(self) -> tuple[str, str, str]:
        """
        RGA 연결 정보 반환.
        - 단일 dict: {"ip","user","password"}
        - 채널별 dict: {"ch1":{...},"ch2":{...}}
        """
        rnet = self._get("RGA_NET", {}) or {}
        if isinstance(rnet, dict) and "ip" in rnet:
            # 단일 dict 형태
            return (
                rnet.get("ip", ""),
                rnet.get("user", "admin"),
                rnet.get("password", "admin"),
            )
        # 채널별 dict 형태
        block = rnet.get(f"ch{self.ch}", {}) if isinstance(rnet, dict) else {}
        return (
            block.get("ip", ""),
            block.get("user", "admin"),
            block.get("password", "admin"),
        )
    
    @property
    def IG_TCP(self) -> tuple[str, int]:
        return (
            str(self._get("IG_TCP_HOST", "192.168.1.50")),
            int(self._get("IG_TCP_PORT", 4001 if self.ch == 1 else 4002)),
        )

    @property
    def MFC_TCP(self) -> tuple[str, int]:
        return (
            str(self._get("MFC_TCP_HOST", "192.168.1.50")),
            int(self._get("MFC_TCP_PORT", 4003 if self.ch == 1 else 4006)),
        )
    
    @property
    def DCPULSE_TCP(self) -> tuple[str, int]:
        return (
            str(self._get("DCPULSE_TCP_HOST", "192.168.1.50")),
            int(self._get("DCPULSE_TCP_PORT", 4007)),
        )

    @property
    def RFPULSE_TCP(self) -> Optional[tuple[str, int]]:
        """
        (우선) RFPULSE_TCP_HOST/RFPULSE_TCP_PORT
        (폴백) RFPULSE_PORT="ip:port" 형태
        없으면 None
        """
        host = self._get("RFPULSE_TCP_HOST", None)
        port = self._get("RFPULSE_TCP_PORT", None)
        if host is not None and port is not None:
            try:
                return (str(host), int(port))
            except Exception:
                return None

        s = self._get("RFPULSE_PORT", None)
        if not s:
            return None

        try:
            # tuple/list (host, port)도 허용
            if isinstance(s, (tuple, list)) and len(s) == 2:
                return (str(s[0]), int(s[1]))

            s = str(s).strip()
            if ":" in s:
                h, p = s.split(":", 1)
                return (h.strip(), int(p.strip()))
        except Exception:
            return None

        return None
    

HEATER_RAMP_MAX_C_PER_MIN = 60.0   # 레시피 heater_ramp 상한(°C/min)
HEATER_SOAK_MAX_MIN = 480.0        # 레시피 heater_soak 상한(분) — 도달 뒤 SOAK 최대 8시간


def _dc2_allowed(ch: int, want_dc2: bool, heater_on: bool) -> bool:
    """DC2(DC 연속 2호기) 사용 가능 여부. CH2 전용이고, CH2 히터를 켜면 쓸 수 없다 —
    D/A CH3 하나를 DC2 와 히터가 같이 쓸 수 없으므로(배선 변경 후 CH3 = 히터 출력)."""
    return bool(want_dc2) and int(ch) == 2 and not bool(heater_on)


class ChamberRuntime:
    """
    한 챔버 실행 단위(장치/이벤트펌프/그래프/로그/버튼 바인딩).
    - PLC는 외부에서 공유 주입
    - CH1은 건셔터 없음: PLC 콜백에서 MS/G1~G3는 무시(즉시 confirmed)
    - 파워 구성:
        * CH1: DC-Pulse
        * CH2: DC(연속) + RF-Pulse (필요 시 RF 연속도 옵션)
    """

    def __init__(
        self,
        ui: Any,
        chamber_no: int,
        prefix: str,
        loop: asyncio.AbstractEventLoop,
        plc: Any,
        chat: Optional[ChatNotifier],
        cfg: Any,
        log_dir: Path,
        *,
        mfc: Optional[AsyncMFC] = None,
        ig: Optional[AsyncIG] = None,
        supports_dc_cont: Optional[bool] = None,   # DC 연속
        supports_dc_cont2: Optional[bool] = None,  # DC 연속 2호기 (CH2 전용)
        supports_rf_cont: Optional[bool] = None,   # RF 연속
        supports_dc_pulse: Optional[bool] = None,  # DC-Pulse
        supports_rf_pulse: Optional[bool] = None,  # RF-Pulse
        owns_plc: Optional[bool] = None,   # ← 추가: PLC 로그 소유자
        on_plc_owner: Optional[Callable[[Optional[int]], None]] = None,   # ★ 추가
    ) -> None:
        self.ui = ui
        self.ch = int(chamber_no)
        self.prefix = str(prefix)
        self._loop = loop
        self.plc = plc
        self.chat = chat

        # --- 공정 모니터링 (gas/pressure 편차 → 별도 웹훅) ---
        try:
            from lib import config_local as _cfgl
            _monitor_url = getattr(_cfgl, "CHAT_WEBHOOK_MONITOR_URL", "").strip()
        except Exception:
            _monitor_url = ""
        from lib import config_common as _cfgc
        self._process_monitor = ProcessMonitor(
            ch=self.ch,
            webhook_url=_monitor_url,
            flow_tolerance=getattr(_cfgc, "PROCESS_MONITOR_TOLERANCE_FLOW_SCCM", 0.3),
            pressure_tolerance=getattr(_cfgc, "PROCESS_MONITOR_TOLERANCE_PRESSURE_MTORR", 0.3),
            log_func=self.append_log,
        )

        self.cfg = _CfgAdapter(cfg, self.ch)
        self._bg_tasks: list[asyncio.Task[Any]] = []
        self._mfc_seq_lock = asyncio.Lock()
        self._starter_threads: dict[str, asyncio.Task] = {}
        self._bg_started = False
        self._pending_device_cleanup = False
        # ✅ cleanup 중 timeout 발생 여부(정상정리 실패 → 강제 복구 승격 기준)
        self._cleanup_timed_out = False

        # ✅ 강제 복구(Force Recovery) 반복 가드
        # - cleanup timeout이 연속 발생할 때 무한 복구 루프를 막기 위해 카운터를 둔다.
        # - 성공적으로 정리되면 0으로 리셋된다.
        self._force_recover_count = 0

        self._last_polling_targets: TargetsMap | None = None
        self._last_state_text: str | None = None
        # ✅ Runner 구조에서는 delay/cooldown을 stage 코루틴에서 처리하므로 레거시 delay task를 사용하지 않는다.
        self._dc_failed_flag: bool = False     # ★ 추가
        self._dc2_failed_flag: bool = False    # ★ DC2용 (dc_power2)
        # ★ DC 실측 표시 버퍼: {유닛: (P, V, I) | None}. None이면 '-' 로 표시
        self._dc_disp: dict[int, tuple[float, float, float] | None] = {1: None, 2: None}
        self._auto_connect_enabled = True  # ← 실패시 False로 내려 자동 재연결 차단
        self._run_select: dict[str, bool] | None = None  # ← 이번 런에서 펄스 선택 상태
        self._owns_plc = bool(owns_plc if owns_plc is not None else (int(chamber_no) == 1))  # 기본 CH1
        self._notify_plc_owner = on_plc_owner 
        self._main_done_callback: Optional[Callable] = None
        self._last_running_state: Optional[bool] = None

        self._cmd_q: asyncio.Queue[_RunnerCmd] = asyncio.Queue(maxsize=200)
        self._runner_task: asyncio.Task | None = None
        self._runner_state: Literal["IDLE","PREFLIGHT","RUNNING","COOLDOWN","DELAY","CLEANUP","STOPPING"] = "IDLE"
        self._runner_stage_task: asyncio.Task | None = None
        self._runner_stage_kind: str | None = None
        self._runner_queue_mode: bool = False

        # ✅ Runner cmd 디바운스(중복/잔여 STOP이 다음 START를 끊는 레이스 차단)
        self._runner_cmd_start_enqueued: bool = False
        self._runner_cmd_stop_enqueued: bool = False

        # ✅ stage 취소(교체) 의도 플래그: Runner가 stage를 교체하기 위해 cancel 하는 경우를 구분
        self._expected_stage_cancel_task: asyncio.Task | None = None
        self._expected_stage_cancel_kind: str | None = None
    
        # ✅ 런(시작) 세대 번호: 프리플라이트/정리 레이스 방지 + watchdog 식별
        self._run_gen: int = 0
        self._active_run_gen: int = 0
    
        # ✅ Host 응답용 Future (프리플라이트가 끝나면 결과를 세팅)
        self._host_start_future: Optional[asyncio.Future] = None

        # QMessageBox 참조 저장소(비모달 유지용)
        self._msg_boxes: list[QMessageBox] = []  # ← 추가

        # ✅ 종료/정리 중에는 UI 콜백 예약을 중단하기 위한 플래그
        self._shutting_down: bool = False

        # ✅ 기본 전략: config의 SUPPORTS_*를 최우선으로, 없으면 기존 CH 기본값으로 폴백
        def _cfg_bool(*names: str):
            for n in names:
                v = self.cfg._get(n, None)
                if v is not None:
                    return bool(v)
            return None

        if supports_dc_cont is None:
            v = _cfg_bool("SUPPORTS_DC_CONT", "SUPPORTS_DC")  # 레거시 키도 허용
            supports_dc_cont = v if v is not None else (self.ch == 2)

        if supports_dc_cont2 is None:
            v = _cfg_bool("SUPPORTS_DC_CONT2", "SUPPORTS_DC2")
            supports_dc_cont2 = v if v is not None else False   # 기본 OFF

        if supports_rf_cont is None:
            v = _cfg_bool("SUPPORTS_RF_CONT")
            supports_rf_cont = v if v is not None else False

        if supports_dc_pulse is None:
            v = _cfg_bool("SUPPORTS_DC_PULSE", "SUPPORTS_DCPULSE")
            supports_dc_pulse = v if v is not None else (self.ch == 1)

        if supports_rf_pulse is None:
            v = _cfg_bool("SUPPORTS_RFPULSE", "SUPPORTS_RF_PULSE")
            supports_rf_pulse = v if v is not None else (self.ch == 2)

        self.supports_dc_cont  = bool(supports_dc_cont)
        self.supports_dc_cont2 = _dc2_allowed(self.ch, supports_dc_cont2, _cfg_bool("SUPPORTS_HEATER") is True)   # DC2는 CH2 전용, 히터와 배타
        self.supports_rf_cont  = bool(supports_rf_cont)
        self.supports_dc_pulse = bool(supports_dc_pulse)
        self.supports_rf_pulse = bool(supports_rf_pulse)

        # UI 포인터
        self._w_log: QPlainTextEdit | None = self._u("logMessage_edit")
        self._w_state: QPlainTextEdit | None = self._u("processState_edit")

        # 그래프 컨트롤러
        self.graph = GraphController(self._u("rgaGraph_widget"), self._u("oesGraph_widget"))
        try:
            self.graph.reset()
        except Exception:
            self.append_log("Graph", "reset skipped (headless)")

        self._log_root = Path(log_dir)

        # ✅ config_common.py 경로 사용
        self._local_log_dir = Path(
            self.cfg._get(
                f"LOCAL_FALLBACK_CH{self.ch}_DIR",
                _fallback_log_root() / f"CH{self.ch}",
            )
        )

        # ✅ CH 로그는 NAS 경로를 우선 사용
        self._log_dir = self._ensure_log_dir(self._log_root / f"CH{self.ch}")
        self._log_file_path: Path | None = None
        self._prestart_buf: Deque[str] = deque(maxlen=1000)

        # ✅ 실제 write 실패 시에만 fallback_dir 쪽에 생성/전환
        self._run_log_appender = SessionTextAppender(
            fallback_dir=self._local_log_dir,
            encoding="utf-8",
        )

        self._log_q: asyncio.Queue[str | None] = asyncio.Queue(maxsize=4096)
        self._log_writer_task: asyncio.Task | None = None

        # ✅ 로그 writer shutdown 중복 호출 방지(동시 shutdown 레이스 방지)
        self._log_shutdown_lock = asyncio.Lock()

        # ✅ 로그 파일 I/O는 이벤트루프 밖(전용 1-thread)에서만 수행
        self._log_io_exec = ThreadPoolExecutor(
            max_workers=1,
            thread_name_prefix=f"LogIO.CH{self.ch}"
        )

        # ✅ UI 로그 무한 누적 방지(프리징 완화)
        self._ui_log_buf = deque(maxlen=5000)   # UI에 쌓을 임시 버퍼(메모리 보호)
        self._ui_log_timer = None

        if self._w_log:
            # 1) UI 문서 줄 수 제한(이미 있다면 유지/조정)
            self._w_log.setMaximumBlockCount(2000)   # 또는 5000

            # 2) Undo/Redo 끄면 QPlainTextEdit 비용이 줄어듦
            with contextlib.suppress(Exception):
                self._w_log.setUndoRedoEnabled(False)

            # 3) 배치로 찍기 위한 타이머
            self._ui_log_timer = QTimer(self._w_log)
            self._ui_log_timer.setInterval(100)      # 100ms마다 한번만 UI 업데이트
            self._ui_log_timer.timeout.connect(self._flush_ui_log_to_ui)
            self._ui_log_timer.start()

        # 데이터 로거 (Sputter Calib CSV) - CH 로그로 로그를 흘려보내도록 콜백 전달
        self.data_logger = DataLogger(
            ch=self.ch,
            csv_dir=Path(str(self.cfg._get(
                "SPUTTER_CALIB_DB_DIR",
                r"G:\공유 드라이브\VanaM_Sputter\Sputter\Calib\Database",
            ))),
            log_func=lambda msg: self.append_log("CSV", msg),
            thickness_columns=bool(self.cfg._get("SUPPORTS_THICKNESS", False)),
            defer_fs_init=True,   # G: 폴더·머리글 확인을 기동 중 메인 스레드에서 하지 않는다(NasIO, 12/16 점검)
        )

        # 장치 인스턴스(각 챔버 독립)
        mfc_host, mfc_port = self.cfg.MFC_TCP
        ig_host,  ig_port  = self.cfg.IG_TCP

        # 설정에서 채널별 스케일 정보를 불러와 주입
        scale_map = self.cfg._get("MFC_SCALE_FACTORS", {1: 1.0, 2: 1.0, 3: 1.0})
        if not isinstance(scale_map, dict):
            scale_map = {1: 1.0, 2: 1.0, 3: 1.0}

        # MFC/IG를 외부에서 주입하면 그대로 사용하고, 없으면 기존 방식대로 생성
        self.mfc = mfc or AsyncMFC(
            host=mfc_host, port=mfc_port, enable_verify=False, enable_stabilization=True,
            # ★ 챔버별 스케일을 드라이버에 주입
            scale_factors=scale_map,  # ✅ CH별 MFC 스케일 전달
            cfg=self.cfg.mod,  # ✅ 채널 config 주입(=UI Apply 반영/CH별 오버라이드 반영)
        )
        self.ig  = ig or AsyncIG(host=ig_host, port=ig_port, cfg=self.cfg.mod)

        # OES 인스턴스 생성 시 현재 챔버 번호에 따라 USB 채널을 명시적으로 매핑한다.
        # CH1 → USB0, CH2 → USB1. OESAsync 내부 기본 동작도 동일하지만 명확성을 위해 전달한다.
        if self.ch == 1:
            _usb_index = int(self.cfg._get("CHAMBER_OES_USB_INDEX_CH1", 0))
        else:
            _usb_index = int(self.cfg._get("CHAMBER_OES_USB_INDEX_CH2", 1))

        self.oes = OESAsync(chamber=self.ch, usb_index=_usb_index)
        self._oes_initialized = False  # ✅ 워커 init(장치 스캔) 1회만 수행하도록 캐시

        # RGA: worker client (메인에서 srsinst import 안함)
        self.rga = None
        try:
            # logger는 선택사항인데 ChamberRuntime에는 self.logger가 없으니 전달하지 않는다.
            timeout_s = float(self.cfg._get("RGA_WORKER_TIMEOUT_S", 60.0))
            self.rga = RGAWorkerClient(ch=self.ch, logger=None, default_timeout_s=timeout_s)
        except Exception as e:
            # 기존 로그 시스템(append_log)로만 남긴다.
            self.append_log(f"RGA{self.ch}", f"RGAWorkerClient init failed: {e!r} (RGA disabled)")
            self.rga = None

        # 펄스 파워(완전 분리)
        # - on_telemetry를 DataLogger로 직결(있으면 log_dcpulse_power, 없으면 log_dc_power 폴백)
        # - 생성 시점에 host/port도 지정
        if self.supports_dc_pulse:
            _cb = getattr(self.data_logger, "log_dcpulse_power", None)
            if not callable(_cb):
                def _cb(p, v, i):
                    try:
                        self.data_logger.log_dc_power(float(p), float(v), float(i))
                    except Exception:
                        pass
            # host/port는 드라이버가 cfg에서 스스로 읽게 둠(override 고정 방지)
            self.dc_pulse = AsyncDCPulse(on_telemetry=_cb, cfg=self.cfg.mod)
        else:
            self.dc_pulse = None

        # RF Pulse (공유 장비)
        if self.supports_rf_pulse:
            # ✅ cfg 주입: UI Apply로 바뀐 값(타임아웃/간격/백오프 등)을 드라이버가 읽을 수 있게
            self.rf_pulse = RFPulseAsync(cfg=self.cfg.mod)

            # ✅ config 값 런타임 캐시 재반영(드라이버가 __init__에 캐시하는 값이 있으면 특히 중요)
            with contextlib.suppress(Exception):
                if hasattr(self.rf_pulse, "reload_runtime_cfg"):
                    self.rf_pulse.reload_runtime_cfg()

            # ✅ 프리플라이트 전에 endpoint를 먼저 세팅
            # - (우선) RFPULSE_TCP_HOST/PORT
            # - (폴백) RFPULSE_PORT="ip:port"
            rf_tcp = getattr(self.cfg, "RFPULSE_TCP", None)

            # ✅ 레거시 호환: RFPULSE_TCP_HOST/PORT가 없고, RFPULSE_PORT="ip:port"만 있을 때만 override를 건다
            host_defined = self.cfg._get("RFPULSE_TCP_HOST", None)
            port_defined = self.cfg._get("RFPULSE_TCP_PORT", None)

            if (host_defined is None or port_defined is None) and rf_tcp and hasattr(self.rf_pulse, "set_endpoint"):
                host, port = rf_tcp
                with contextlib.suppress(Exception):
                    self.rf_pulse.set_endpoint(host, port)

        else:
            self.rf_pulse = None

        # 연속 파워
        self.dc_power = None
        if self.supports_dc_cont:
            async def _dc_send(power: float):
                # 연속 제어 루프에서는 SET을 건드리지 않는다 → WRITE만 수행
                await self.plc.power_write(power, family="DCV", write_idx=0)

            async def _dc_send_unverified(power: float):
                # no-reply: WRITE만
                await self.plc.power_write(power, family="DCV", write_idx=0)

            async def _dc_read():
                try:
                    P, V, I = await self.plc.power_read(family="DCV", v_idx=0, i_idx=1)
                    return (P, V, I)
                except Exception as e:
                    self.append_log("DCpower", f"read failed: {e!r}")

            # ⬇️ 추가: SET 코일 ON/OFF 콜백
            async def _dc_toggle_enable(on: bool):
                await self.plc.power_enable(on, family="DCV", set_idx=0)

            self.dc_power = DCPowerAsync(
                send_dc_power=_dc_send,
                send_dc_power_unverified=_dc_send_unverified,
                request_status_read=_dc_read,
                toggle_enable=_dc_toggle_enable,   # ← 추가
                name="DC1",
            )

        # 연속 파워 2호기 (CH2 전용)
        #  - SET: DCV_SET_3(M00053), WRITE: DCV_WRITE_3(D00007)
        #  - READ: DCV_READ_6/7(D00010/D00011) = V/I
        #  - 스케일은 1호기와 동일 기종이므로 cfg.dc_* 기본값 그대로 사용
        self.dc_power2 = None
        if self.supports_dc_cont2 and self.plc:
            async def _dc2_send(power: float):
                await self.plc.power_write(power, family="DCV", write_idx=3)

            async def _dc2_send_unverified(power: float):
                await self.plc.power_write(power, family="DCV", write_idx=3)

            async def _dc2_read():
                try:
                    P, V, I = await self.plc.power_read(family="DCV", v_idx=6, i_idx=7)
                    return (P, V, I)
                except Exception as e:
                    self.append_log("DCpower2", f"read failed: {e!r}")

            async def _dc2_toggle_enable(on: bool):
                await self.plc.power_enable(on, family="DCV", set_idx=3)

            self.dc_power2 = DCPowerAsync(
                send_dc_power=_dc2_send,
                send_dc_power_unverified=_dc2_send_unverified,
                request_status_read=_dc2_read,
                toggle_enable=_dc2_toggle_enable,
                name="DC2",
            )

        self.rf_power = None
        if self.supports_rf_cont and self.plc:
            # (CH2 전용) RF 연속 제어 — RF channel 2 사용
            # - SET: DCV_SET_2, WRITE: DCV ch2, READ: DCV_READ_4/5 (FWD/REF)
            async def _rf_send(power: float):
                # SET 래치는 RFPowerAsync의 toggle_enable(True)에서 한 번만 걸어도 됨
                # 여기서는 중복 SET 방지하려면 ensure_set=False로 호출
                await self.plc.rf_apply(float(power), ensure_set=False, rf_ch=2)

            async def _rf_send_unverified(power: float):
                await self.plc.rf_write_w(float(power), rf_ch=2)

            async def _rf_request_read():
                try:
                    rf_zeroing = bool(self.cfg._get("CHAMBER_RF_CONT_ZEROING", False))
                    return await self.plc.rf_read_fwd_ref(rf_ch=2, zeroing=rf_zeroing)
                except Exception as e:
                    self.append_log("RF", f"read failed: {e!r}")
                    return None

            async def _rf_toggle_enable(on: bool):
                await self.plc.rf_enable(bool(on), rf_ch=2)

            self.rf_power = RFPowerAsync(
                send_rf_power=_rf_send,
                send_rf_power_unverified=_rf_send_unverified,
                request_status_read=_rf_request_read,
                toggle_enable=_rf_toggle_enable,
                poll_interval_ms=int(self.cfg._get("CHAMBER_RF_CONT_POLL_INTERVAL_MS", 1000)),
                rampdown_interval_ms=int(self.cfg._get("CHAMBER_RF_CONT_RAMPDOWN_INTERVAL_MS", 50)),
                direct_mode=bool(self.cfg._get("CHAMBER_RF_CONT_DIRECT_MODE", False)),
                write_inv_a=float(self.cfg._get("CHAMBER_RF_CONT_WRITE_INV_A", 1.6546)),
                write_inv_b=float(self.cfg._get("CHAMBER_RF_CONT_WRITE_INV_B", 2.6323)),
            )

        # Gun Target 자동 불러오기 (재고 DB 연동)
        asyncio.ensure_future(self._load_gun_targets())

        # === CH2 히터(2단계) — main.py 가 attach_heater() 로 붙인다(CH2·SUPPORTS_HEATER=true·초기화 성공일 때만) ===
        self._heater = None              # HeaterService
        self._heater_gen = 0             # 공정 히터 작업 세대(취소하면 +1 → 늦게 끝난 비동기 작업은 공정을 건드리지 않음)
        self._heater_job = None          # ("wait", HeaterSoakWaiter) / ("hold", HeaterHoldWaiter) / None
        self._heater_watch = False       # HEATER_SET 성공 ~ 종료 절차 시작: 이상·RUN 꺼짐 감시
        self._heater_rate = None         # 이번 공정 램프 속도(°C/min)
        self._heater_line_t = -1e9       # 공정 로그 히터 상태 줄 — 마지막으로 남긴 시각(히터 서비스 시계)
        self._proc_polling_active = False  # 메인 공정 폴링 중(= Calib CSV·엑셀 히터 표본 수집 구간)

        # === 두께 모니터(2단계) — main.py 가 attach_thickness() 로 붙인다(SUPPORTS_THICKNESS=true·서비스 시작 성공일 때만) ===
        self._thickness = None           # ThicknessService
        self._thk_gen = 0                # 판정 작업 세대(취소·종료하면 +1 → 늦게 끝난 영점은 판정을 시작하지 않음)
        self._thk_judge = None           # ThicknessEndJudge — THICKNESS_WAIT 중에만
        self._thk_last_judge = None      # 이번 런 마지막 판정기(기록용)
        self._thk_zero = None            # THICKNESS_ZERO 결과 {"base": 기준점 nm | None, "reset0": 영점 전 리셋 횟수}
        self._thk_pre = None             # 시작 전 점검에서 정한 값(tooling·density·Z·chuck·건)
        self._thk_rec = {}               # 이번 런 두께 기록(종료 방식·최종 두께·평균 증착률 ...)
        self._thk_view = None            # 패널 진행 영역 갱신 콜백(main.py)

        # === ProcessController 바인딩 ===
        self._bind_process_controller()

        # === UI 버튼 바인딩 (자기 챔버 것만) ===
        self._connect_my_buttons()

        # === 백그라운드 워치독/이벤트펌프 준비는 최초 Start 때 올림 ===
        self._on_process_status_changed(False)

    # ------------------------------------------------------------------
    # 공정 컨트롤러 바인딩
    # ------------------------------------------------------------------
    def reload_runtime_cfg(self) -> None:
        """
        원칙
        - 기존 공정 로직(Runner / preflight / cleanup / polling 흐름)은 건드리지 않는다.
        - 실행 중/정리 중에는 위험한 값(지원 플래그/장비 생성 의존 값)은 바꾸지 않는다.
        - config 값이 비어 있으면 기존처럼 config_ch* -> config_common -> default 로 폴백한다.
        """
        try:
            cfg_mod = getattr(getattr(self, "cfg", None), "mod", None)
            if cfg_mod is None:
                return

            # ✅ 항상 최신 모듈 값을 보도록 adapter만 다시 감싼다.
            self.cfg = _CfgAdapter(cfg_mod, self.ch)

            # ------------------------------------------------------------------
            # 1) 항상 안전한 경로/캐시만 먼저 갱신
            # ------------------------------------------------------------------
            self._local_log_dir = Path(
                self.cfg._get(
                    f"LOCAL_FALLBACK_CH{self.ch}_DIR",
                    _fallback_log_root() / f"CH{self.ch}",
                )
            )

            # SessionTextAppender fallback_dir 갱신 (가능한 API만 안전 호출)
            with contextlib.suppress(Exception):
                if hasattr(self._run_log_appender, "fallback_dir"):
                    self._run_log_appender.fallback_dir = self._local_log_dir
                elif hasattr(self._run_log_appender, "set_fallback_dir"):
                    self._run_log_appender.set_fallback_dir(self._local_log_dir)

            # DataLogger 저장 경로 갱신
            with contextlib.suppress(Exception):
                if getattr(self, "data_logger", None) is not None:
                    self.data_logger.csv_dir = Path(
                        str(
                            self.cfg._get(
                                "SPUTTER_CALIB_DB_DIR",
                                r"G:\공유 드라이브\VanaM_Sputter\Sputter\Calib\Database",
                            )
                        )
                    )

            # ------------------------------------------------------------------
            # 2) 실행 중/정리 중이면 여기서 중단
            #    - 기존 plasma cleaning runtime 때처럼 공정 흐름을 흔들지 않기 위함
            # ------------------------------------------------------------------
            busy = bool(getattr(self.process_controller, "is_running", False)) or (
                str(getattr(self, "_runner_state", "IDLE")).upper() != "IDLE"
            )

            if busy:
                self.append_log(
                    "Config",
                    "Apply(Runtime): 공정/정리 진행 중이므로 ChamberRuntime 고정 캐시는 다음 공정부터 반영됩니다."
                )
                return

            # ------------------------------------------------------------------
            # 3) 비실행 중일 때만 support 플래그 재평가
            #    - 단, 이미 생성된 장비 객체가 없는 항목은 즉시 ON 반영하지 않는다.
            #      (예: rf_pulse 객체가 없는데 SUPPORTS_RFPULSE만 True로 바꾸는 경우)
            # ------------------------------------------------------------------
            def _cfg_bool(*names: str):
                for n in names:
                    v = self.cfg._get(n, None)
                    if v is not None:
                        return bool(v)
                return None

            desired_dc_cont = self.supports_dc_cont
            v = _cfg_bool("SUPPORTS_DC_CONT", "SUPPORTS_DC")
            if v is not None:
                desired_dc_cont = bool(v)

            desired_dc_cont2 = self.supports_dc_cont2
            v = _cfg_bool("SUPPORTS_DC_CONT2", "SUPPORTS_DC2")
            if v is not None:
                desired_dc_cont2 = bool(v)
            desired_dc_cont2 = _dc2_allowed(self.ch, desired_dc_cont2, _cfg_bool("SUPPORTS_HEATER") is True)

            desired_rf_cont = self.supports_rf_cont
            v = _cfg_bool("SUPPORTS_RF_CONT")
            if v is not None:
                desired_rf_cont = bool(v)

            desired_dc_pulse = self.supports_dc_pulse
            v = _cfg_bool("SUPPORTS_DC_PULSE", "SUPPORTS_DCPULSE")
            if v is not None:
                desired_dc_pulse = bool(v)

            desired_rf_pulse = self.supports_rf_pulse
            v = _cfg_bool("SUPPORTS_RFPULSE", "SUPPORTS_RF_PULSE")
            if v is not None:
                desired_rf_pulse = bool(v)

            # ✅ 실제 즉시 반영 가능한 값만 적용
            #    - 객체가 이미 존재하는 장치만 True 반영 가능
            #    - 객체가 없는 장치를 True로 바꾸는 건 런타임 재생성/프로그램 재시작이 필요
            effective_dc_cont = bool(desired_dc_cont and (self.dc_power is not None))
            effective_dc_cont2 = bool(desired_dc_cont2 and (self.dc_power2 is not None))
            effective_rf_cont = bool(desired_rf_cont and (self.rf_power is not None))
            effective_dc_pulse = bool(desired_dc_pulse and (self.dc_pulse is not None))
            effective_rf_pulse = bool(desired_rf_pulse and (self.rf_pulse is not None))

            if desired_dc_cont and self.dc_power is None:
                self.append_log("Config", "DC 연속파 지원 ON 요청은 현재 runtime에 dc_power 객체가 없어 즉시 반영하지 않습니다. 프로그램 재시작 후 반영됩니다.")
            if desired_dc_cont2 and self.dc_power2 is None:
                self.append_log("Config", "DC 연속파 2호기 지원 ON 요청은 현재 runtime에 dc_power2 객체가 없어 즉시 반영하지 않습니다. 프로그램 재시작 후 반영됩니다.")
            if desired_rf_cont and self.rf_power is None:
                self.append_log("Config", "RF 연속파 지원 ON 요청은 현재 runtime에 rf_power 객체가 없어 즉시 반영하지 않습니다. 프로그램 재시작 후 반영됩니다.")
            if desired_dc_pulse and self.dc_pulse is None:
                self.append_log("Config", "DC-Pulse 지원 ON 요청은 현재 runtime에 dc_pulse 객체가 없어 즉시 반영하지 않습니다. 프로그램 재시작 후 반영됩니다.")
            if desired_rf_pulse and self.rf_pulse is None:
                self.append_log("Config", "RF-Pulse 지원 ON 요청은 현재 runtime에 rf_pulse 객체가 없어 즉시 반영하지 않습니다. 프로그램 재시작 후 반영됩니다.")

            self.supports_dc_cont = effective_dc_cont
            self.supports_dc_cont2 = effective_dc_cont2
            self.supports_rf_cont = effective_rf_cont
            self.supports_dc_pulse = effective_dc_pulse
            self.supports_rf_pulse = effective_rf_pulse

            # ProcessController도 동일하게 맞춘다.
            with contextlib.suppress(Exception):
                self.process_controller.supports_dc_cont = self.supports_dc_cont
                self.process_controller.supports_dc_cont2 = self.supports_dc_cont2
                self.process_controller.supports_rf_cont = self.supports_rf_cont
                self.process_controller.supports_dc_pulse = self.supports_dc_pulse
                self.process_controller.supports_rf_pulse = self.supports_rf_pulse

            # ------------------------------------------------------------------
            # 4) 참고 로그
            #    - OES USB index 같은 값은 OES 객체를 새로 만들지 않는 이상 hot reload 대상이 아님
            # ------------------------------------------------------------------
            self.append_log(
                "Config",
                "ChamberRuntime 설정 캐시 갱신 완료 (실행 중 위험한 값은 건드리지 않음, 일부 장치 생성 의존 값은 재시작 필요)"
            )

        except Exception as e:
            self.append_log("Config", f"reload_runtime_cfg 실패: {e!r}")

    def _bind_process_controller(self) -> None:
        # === 콜백 정의(PLC/MFC/파워/OES/RGA/IG) ===

        def cb_plc(cmd: str, on: Any, ch: int | None = None) -> None:
            async def run():
                raw = str(cmd)
                nname = raw.upper()
                onb = bool(on)

                # ⬇️ 추가: 요청 로그 + 총 소요시간 계측 시작
                t0 = 0.0
                try:
                    t0 = asyncio.get_running_loop().time()
                except RuntimeError:
                    pass
                self.append_log("PLC", f"[CH{self.ch}] 요청: {nname} -> {onb} (raw='{raw}', ch={self.ch})")

                try:
                    # CH1: 셔터 + N2 가스 무시
                    if self.ch == 1 and nname in ("G1", "G2", "G3", "N2"):
                        reason = "건 셔터 없음" if nname in ("G1", "G2", "G3") else "N2 라인 없음"
                        self.append_log("PLC", f"[CH1] '{nname}' 명령은 무시({reason}).")
                        self.process_controller.on_plc_confirmed(nname)
                        return

                    if nname == "MV":
                        await self.plc.write_switch(f"MAIN_{int(self.ch)}_GAS_SW", onb)
                    elif nname in ("AR", "O2", "N2", "MAIN"):
                        await self.plc.gas(int(self.ch), nname, on=onb)

                    elif nname == "MS":
                        await self.plc.main_shutter(int(self.ch), open=onb)

                        # ✅ process_monitor shutter 연동
                        with contextlib.suppress(Exception):
                            if onb:
                                self._process_monitor.notify_shutter_open()
                            else:
                                self._process_monitor.notify_shutter_close()

                        # ✅ data_logger shutter 연동
                        with contextlib.suppress(Exception):
                            if onb:
                                self.data_logger.notify_shutter_open()
                            else:
                                self.data_logger.notify_shutter_close()

                        # ✅ Main Shutter 기준 카메라 녹화 시작/정지
                        # RF 파워 사용 공정에서만 카메라 활성화
                        #   CH1: RF Pulse 사용 시
                        #   CH2: RF Power 또는 RF Pulse 사용 시
                        #   CLEANING: RF Power 사용 시
                        try:
                            recorder = getattr(self, "camera_recorder", None)
                            if recorder:
                                if onb:
                                    pc = getattr(self, "process_controller", None)
                                    params = getattr(pc, "current_params", {}) or {}
                                    use_rf       = bool(params.get("use_rf_power", False))
                                    use_rf_pulse = bool(params.get("use_rf_pulse", False))

                                    if use_rf or use_rf_pulse:
                                        # 카메라는 1대: 참여자 집합으로 한 세션을 공유(둘 이상이면 ALL 승격, 같은 모드면 재시작 없음)
                                        _cam_owner = f"chamber{self.ch}"
                                        recorder.set_log_callback(self._cam_log, owner=_cam_owner)  # ✅ 카메라 로그 → 공정 로그+화면
                                        # start() 는 이전 녹화 스레드를 join(3s) 할 수 있다 → 루프를 막지 않도록 스레드에서
                                        await asyncio.to_thread(recorder.start, owner=_cam_owner)   # mode 는 참여자 집합이 정한다
                                        self.append_log("CAM", f"[CH{self.ch}] 카메라 녹화 시작 (mode={recorder.current_mode}, RF={'RF' if use_rf else ''}{'Pulse' if use_rf_pulse else ''})")
                                    else:
                                        self.append_log("CAM", f"[CH{self.ch}] RF 미사용 공정 → 카메라 건너뜀")
                                else:
                                    if recorder.stop(owner=f"chamber{self.ch}"):
                                        self.append_log("CAM", f"[CH{self.ch}] 카메라 녹화 정지")
                                    else:
                                        self.append_log("CAM", f"[CH{self.ch}] 카메라 사용 종료 — 다른 공정이 계속 촬영 중")
                            else:
                                self.append_log("CAM", "camera_recorder 없음 (None)")
                        except Exception as e:
                            self.append_log("CAM", f"카메라 오류: {e!r}")

                    elif nname in ("G1", "G2", "G3"):
                        idx = int(nname[1])
                        await self.plc.write_switch(f"SHUTTER_{idx}_SW", onb)

                    elif nname == "SW_RF_SELECT":
                        # 일반 write 동작은 동일
                        await self.plc.write_switch("SW_RF_SELECT", onb)
                        # ✅ Start 시퀀스의 ON write 직후, 실측값을 로그용
                        #    process_params["use_power_select"] 에 기록.
                        #    - 종료 시퀀스의 OFF write 에서는 덮어쓰지 않도록
                        #      `if onb` 로 가드 (Start 시점 상태만 보존).
                        #    - PLC read 실패 시 레시피 값(start_new_log_session
                        #      에서 미리 채워진 값)을 그대로 유지하고 로그만 남김.
                        if onb:
                            try:
                                actual = bool(await self.plc.read_bit("SW_RF_SELECT"))
                                pp = getattr(self.data_logger, "process_params", None)
                                if isinstance(pp, dict):
                                    pp["use_power_select"] = actual
                                self.append_log(
                                    "PLC",
                                    f"[CH{self.ch}] SW_RF_SELECT 실측 기록(use_power_select={actual})"
                                )
                            except Exception as e:
                                # PLC 읽기 실패 → process_params 변경하지 않음
                                # (start_new_log_session 에서 채워진 레시피 값이 유지됨)
                                pp = getattr(self.data_logger, "process_params", None)
                                recipe_val = pp.get("use_power_select") if isinstance(pp, dict) else None
                                self.append_log(
                                    "PLC",
                                    f"[CH{self.ch}] SW_RF_SELECT 읽기 실패({e!r}) → "
                                    f"레시피 값 유지(use_power_select={recipe_val})"
                                )

                    else:
                        await self.plc.write_switch(raw, onb)

                    self.process_controller.on_plc_confirmed(nname)

                    # ⬇️ 추가: 완료 로그(+ 소요시간)
                    dt_ms = 0.0
                    try:
                        if t0:
                            dt_ms = (asyncio.get_running_loop().time() - t0) * 1000.0
                    except RuntimeError:
                        pass
                    self.append_log("PLC", f"[CH{self.ch}] 완료: {nname} -> {onb} ({dt_ms:.0f} ms)")

                except Exception as e:
                    # ⬇️ 추가: 실패 로그(+ 소요시간)
                    dt_ms = 0.0
                    try:
                        if t0:
                            dt_ms = (asyncio.get_running_loop().time() - t0) * 1000.0
                    except RuntimeError:
                        pass

                    self.process_controller.on_plc_failed(
                        nname,
                        e,
                        code=getattr(e, "code", None) or getattr(e, "error_code", None),
                        meta={
                            "cmd": nname,
                            "raw_cmd": raw,
                            "ch": self.ch,
                            "requested_on": onb,
                            "op": getattr(e, "op", None),
                            "addr": getattr(e, "addr", None),
                        },
                    )
                    self.append_log("PLC", f"명령 실패: {raw} -> {onb}: {e!r}")
            self._spawn_detached(run())

        def cb_mfc(cmd: str, args: Mapping[str, Any]) -> None:
            # 🔒 CH1에선 N2 가스를 완전히 무시
            gas = str(args.get("gas", "")).upper() if isinstance(args, Mapping) else ""
            if self.ch == 1 and gas == "N2":
                self.append_log("MFC", "[CH1] N2 요청 무시 (라인 없음)")
                # 프로세스 진행이 끊기지 않도록 '확인' 신호만 넘겨줌
                self.process_controller.on_mfc_confirmed(cmd)
                return
            
            # ★ 명령 주체(owner)를 실어 보낸다 → 확인/실패가 이 챔버에게만 돌아온다(공유 MFC 교차 방지)
            self._spawn_detached(self.mfc.handle_command(cmd, args, owner=self._mfc_run_owner()))

        def cb_dc_power(value: float):
            if not self.dc_power:
                self.append_log("DCpower", "이 챔버는 DC 연속 파워를 지원하지 않습니다.")
                return
            self._spawn_detached(self.dc_power.start_process(float(value)))

        def cb_dc_stop():
            if self.dc_power:
                self._spawn_detached(self.dc_power.cleanup())

        def cb_dc_power2(value: float):
            if not self.dc_power2:
                self.append_log("DCpower2", "이 챔버는 DC 연속 파워 2호기를 지원하지 않습니다.")
                return
            self._spawn_detached(self.dc_power2.start_process(float(value)))

        def cb_dc2_stop():
            if self.dc_power2:
                self._spawn_detached(self.dc_power2.cleanup())

        def cb_rf_power(value: float):
            if not self.rf_power:
                self.append_log("RFpower", "이 챔버는 RF 연속 파워를 지원하지 않습니다.")
                return
            self._spawn_detached(self.rf_power.start_process(float(value)))

        def cb_rf_stop():
            if self.rf_power:
                self._spawn_detached(self.rf_power.cleanup())

        def cb_dc_pulse_start(
            power: float,
            freq: Union[int, float, str, None],
            off_time: Union[int, float, str, None],
        ) -> None:
            """params=(freq_kHz|None, off_time_us|"DC"|None).
            ⚠ 장비 파라미터는 Freq(kHz)/Off Time(us) 뿐 (매뉴얼 p.29/p.60)."""
            async def run():
                if not self.dc_pulse:
                    self.append_log("DCPulse", "DC-Pulse 미지원 챔버입니다."); return
                try:
                    self._ensure_background_started()
                    # (선행 단계에서 이미 연결/워치독이 올라와 있으므로 start()는 생략해도 무방)
                    ok = await self.dc_pulse.prepare_and_start(
                        power_w=float(power), freq=freq, off_time_us=off_time
                    )
                    if ok:
                        # ✅ 실측값으로 process_params 갱신 (CSV/GDrive/챗이 실제 적용값을 쓰도록)
                        with contextlib.suppress(Exception):
                            pr = await self.dc_pulse.read_actual_pulse_params()
                            if pr:
                                pp = getattr(self.data_logger, "process_params", None)
                                if isinstance(pp, dict):
                                    pp["dc_pulse_freq"]        = pr["freq_khz"]
                                    pp["dc_pulse_duty"]        = pr["duty_pct"]
                                    pp["dc_pulse_duty_cycle"]  = pr["duty_pct"]
                                    pp["dc_pulse_off_time_us"] = pr["off_time_us"]
                                    pp["dc_pulse_off_time"]    = (
                                        "DC" if pr["off_time_us"] is None else pr["off_time_us"]
                                    )
                                _off_txt = ("DC" if pr["off_time_us"] is None
                                            else f"{float(pr['off_time_us']):.1f}us")
                                self.append_log(
                                    "DCPulse",
                                    f"[실측] f={pr['freq_khz']}kHz, off={_off_txt}, duty={pr['duty_pct']}%"
                                )

                    if not ok:
                        # ✅ [C] 장비가 남긴 실제 실패 사유를 그대로 상위로 전달한다
                        why = getattr(self.dc_pulse, "last_failure", None) or "prepare_and_start failed"
                        self.process_controller.on_dc_pulse_failed(
                            why,
                            meta={
                                "stage": "prepare_and_start",
                                "ch": self.ch,
                                "power": float(power),
                                "freq": freq,
                                "off_time": off_time,
                                "returned_ok": False,
                            },
                        )
                        return
                except Exception as e:
                    why = f"DC-Pulse start failed: {e!r}"
                    self.append_log("DCPulse", why)
                    self.process_controller.on_dc_pulse_failed(
                        e,
                        code=getattr(e, "code", None) or getattr(e, "error_code", None),
                        meta={
                            "stage": "prepare_and_start",
                            "ch": self.ch,
                            "power": float(power),
                            "freq": freq,
                            "off_time": off_time,
                        },
                    )
            self._spawn_detached(run())

        # ✅ Output ON 상태에서 Power setpoint만 변경
        #    - 변경 중에는 DCP polling을 잠시 멈춰 queue 혼선을 줄인다.
        #    - 실패 판정은 dc_pulse.events() -> _pump_dcpulse_events 에서 일원화한다.
        def cb_dc_pulse_set_power(power: float) -> None:
            async def run():
                if not self.dc_pulse:
                    self.append_log("DCPulse", "DC-Pulse 미지원 챔버입니다.")
                    return
                try:
                    self._ensure_background_started()

                    ok = await self.dc_pulse.set_reference_power(
                        float(power),
                        pause_polling=True,
                    )
                    if not ok:
                        self.append_log(
                            "DCPulse",
                            "set_reference_power returned False (will be handled by event pump)"
                        )

                except Exception as e:
                    why = f"DC-Pulse set_reference_power failed: {e!r}"
                    self.append_log("DCPulse", why)
                    self.process_controller.on_dc_pulse_failed(
                        e,
                        code=getattr(e, "code", None) or getattr(e, "error_code", None),
                        meta={
                            "stage": "set_reference_power",
                            "ch": self.ch,
                            "power": float(power),
                        },
                    )

            self._spawn_detached(run())

        def cb_dc_pulse_stop():
            async def run():
                if self.dc_pulse:
                    try:
                        # ✅ 이번 런에서 출력을 켠 적 없으면 확인형 OFF(재시도·세션 복구 — 장비 무응답이면 수 분) 대신
                        #    OUTPUT_OFF 1회로 정지 단계를 바로 끝낸다. 켠 적 있거나 이전 OFF 미확인이면 기존 확인형 그대로.
                        _need = getattr(self.dc_pulse, "off_needs_confirm", None)
                        if callable(_need) and not _need():
                            await self.dc_pulse.output_off_unused()
                        else:
                            await self.dc_pulse.output_off()
                    except Exception as e:
                        self.append_log("DCPulse", f"output_off failed: {e!r}")
                        self.process_controller.on_dc_pulse_failed(
                            e,
                            code=getattr(e, "code", None) or getattr(e, "error_code", None),
                            meta={
                                "stage": "output_off",
                                "ch": self.ch,
                            },
                        )
            self._spawn_detached(run())

        def cb_rf_pulse_start(power: float, freq: int | None, duty: int | None) -> None:
            async def run():
                if not self.rf_pulse:
                    self.append_log("RFPulse", "RF-Pulse 미지원 챔버입니다.")
                    return
                try:
                    self._ensure_background_started()
                    await self.rf_pulse.start_pulse_process(float(power), freq, duty)
                    with contextlib.suppress(Exception):
                        pr = await self.rf_pulse.read_actual_pulse_params()
                        if pr:
                            pp = getattr(self.data_logger, "process_params", None)
                            if isinstance(pp, dict):
                                pp["rf_pulse_freq"]        = pr["freq_khz"]
                                pp["rf_pulse_duty_cycle"]  = pr["duty_pct"]
                                pp["rf_pulse_off_time_us"] = pr["off_time_us"]

                except Exception as e:
                    why = f"RF-Pulse start failed: {e!r}"
                    self.append_log("RFPulse", why)
                    self.process_controller.on_rf_pulse_failed(
                        e,
                        code=getattr(e, "code", None) or getattr(e, "error_code", None),
                        meta={
                            "stage": "start_pulse_process",
                            "ch": self.ch,
                            "power": float(power),
                            "freq": freq,
                            "duty": duty,
                        },
                    )
            self._spawn_detached(run())

        # ✅ 추가: Output ON 상태에서 RF-Pulse Power setpoint만 변경
        def cb_rf_pulse_set_power(power: float) -> None:
            async def run():
                if not self.rf_pulse:
                    self.append_log("RFPulse", "RF-Pulse 미지원 챔버입니다.")
                    return
                try:
                    self._ensure_background_started()

                    ok = await self.rf_pulse.set_reference_power(float(power), pause_polling=True)
                    if not ok:
                        # rf_pulse가 command_failed 이벤트를 이미 올리므로,
                        # 여기서는 로그만 남기고 실패 판정은 _pump_rfpulse_events로 일원화
                        self.append_log("RFPulse", "set_reference_power returned False (will be handled by event pump)")

                except Exception as e:
                    why = f"RF-Pulse set_reference_power failed: {e!r}"
                    self.append_log("RFPulse", why)
                    self.process_controller.on_rf_pulse_failed(
                        e,
                        code=getattr(e, "code", None) or getattr(e, "error_code", None),
                        meta={
                            "stage": "set_reference_power",
                            "ch": self.ch,
                            "power": float(power),
                        },
                    )

            self._spawn_detached(run())

        def cb_rf_pulse_stop():
            async def run():
                if not self.rf_pulse:
                    return
                try:
                    # ✅ 이번 런에서 RF 출력을 켠 적 없으면 확인형 OFF(최대 RFPULSE_OFF_DEADLINE_S) 대신 RF_OFF 1회로
                    #    정지 단계를 바로 끝낸다. 켠 적 있거나 이전 OFF 미확인이면 기존 확인형 그대로.
                    _need = getattr(self.rf_pulse, "off_needs_confirm", None)
                    if callable(_need) and not _need():
                        self.rf_pulse.stop_unused()
                    else:
                        self.rf_pulse.stop_process()
                except Exception as e:
                    self.append_log("RFPulse", f"stop_process failed: {e!r}")
                    self.process_controller.on_rf_pulse_failed(
                        e,
                        code=getattr(e, "code", None) or getattr(e, "error_code", None),
                        meta={
                            "stage": "stop_process",
                            "ch": self.ch,
                        },
                    )
            self._spawn_detached(run())

        def cb_ig_wait(base_pressure: float) -> None:
            async def _run():
                self._ensure_background_started()
                # ✅ 스퍼터 base 대기 전용 주기(PROCESS_IG_POLL_INTERVAL_MS, 기본 1초)와 도달 후 유지 측정(PROCESS_BASE_PRESSURE_HOLD_S)
                #    IG_POLLING_INTERVAL_MS 는 그대로 둔다(장비 settings.json 값과 섞이지 않게 새 키를 쓴다)
                ok = await self.ig.wait_for_base_pressure(
                    float(base_pressure),
                    interval_ms=self._process_ig_poll_interval_ms(),
                    hold_s=self._process_base_hold_s(),
                )
                self.append_log("IG", f"wait_for_base_pressure returned: {ok}")
            self._spawn_detached(_run())

        def cb_ig_cancel():
            self._spawn_detached(self.ig.cancel_wait())

        def cb_oes_run(duration_sec: float, integration_ms: int):
            async def run():
                try:
                    self._ensure_task_alive(f"Pump.OES.{self.ch}", self._pump_oes_events)
                    self._ensure_background_started()

                    if hasattr(self.oes, "drain_events"):
                        with contextlib.suppress(Exception):
                            await self.oes.drain_events()

                    # ✅ 실제 공정 경로에서도 동일 timeout 정책을 강제
                    oes_init_timeout_s = float(self.cfg._get("CHAMBER_OES_INIT_TIMEOUT_S", 30.0))

                    if not getattr(self, "_oes_initialized", False):
                        ok = await self.oes.initialize_device(timeout_s=oes_init_timeout_s, force=False)
                        if not ok:
                            detail = getattr(self.oes, "_init_error", None) or "unknown"
                            raise RuntimeError(f"OES 초기화 실패: {detail}")
                        self._oes_initialized = True

                    self._soon(self._safe_clear_oes_plot)
                    self._oes_active = True
                    await self.oes.run_measurement(duration_sec, integration_ms)

                except Exception as e:
                    self._oes_active = False
                    self._oes_initialized = False  # 다음 런에서 재초기화 시도
                    self.append_log("OES", f"OES 실패: {e!r}")

                    if self.chat:
                        with contextlib.suppress(Exception):
                            self.chat.notify_text(f"[OES] 실패: {e!r}")
                            if hasattr(self.chat, "flush"):
                                self.chat.flush()

                    self.process_controller.on_oes_failed(
                        "OES",
                        e,
                        code=getattr(e, "code", None) or getattr(e, "error_code", None),
                        meta={
                            "stage": "run_measurement",
                            "ch": self.ch,
                            "duration_sec": float(duration_sec),
                            "integration_ms": int(integration_ms),
                        },
                    )

            self._spawn_detached(run())

        def cb_rga_scan():
            async def _run():
                timeout_s = float(self.cfg._get("RGA_WORKER_TIMEOUT_S", 60.0))
                self._soon(self._graph_clear_rga_plot_safe)

                try:
                    # ✅ auto_connect 차단 상태여도 Pump.RGA는 올려야 finished/data를 소비함
                    if self.rga:
                        self._ensure_task_alive(f"Pump.RGA.{self.ch}", self._pump_rga_events)

                    if self.rga:
                        await self.rga.scan_histogram_to_csv(timeout_s=timeout_s)
                    else:
                        raise RuntimeError("RGA 어댑터 없음")

                except Exception as e:
                    self.append_log("RGA", f"예외로 RGA 스캔 실패: {e!r} → 다음 단계")

                finally:
                    # ✅ 핵심: 펌프/이벤트 누락이 있어도 공정이 여기서 영원히 멈추지 않게 한다
                    try:
                        self.process_controller.on_rga_finished()
                    except Exception:
                        pass

            self._spawn_detached(_run())

        # === CH2 히터(2단계) ===
        def cb_heater_set(target: float, rate: Optional[float]) -> None:
            gen = self._heater_gen

            async def run():
                pc = self.process_controller
                svc = self._heater
                if svc is None:
                    pc.on_heater_failed("히터 기능이 꺼져 있습니다(SUPPORTS_HEATER=false 또는 히터 초기화 실패)", code="E830")
                    return
                ok, why = svc.is_ready()
                if not ok:
                    pc.on_heater_failed(f"히터 사용 불가 — {why}", code="E830")
                    return
                r = float(rate) if rate else float(svc.cfg.ramp_rate)
                running = bool(svc.status().get("run"))
                svc.take_over("process")
                svc.set_context(self._heater_process_context())
                try:
                    await svc.set_hold_armable(False, "공정이 작업 조건에서 유지값을 다시 잰다")
                    if running:
                        ok, why = await svc.apply_target(float(target), r, owner="process")
                    else:
                        ok, why = await svc.turn_on(float(target), rate=r, owner="process")
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    ok, why = False, repr(e)
                if gen != self._heater_gen:
                    return                       # 그 사이 정지·취소 — 히터 정리는 공정 종료 후 러너가 한다
                if not ok:
                    if not svc.status().get("run"):
                        svc.release("process")
                    pc.on_heater_failed(f"히터 설정 실패 — {why}", code="E830")
                    return
                self._heater_rate = r
                self._heater_watch = True
                self.append_log("HEATER", f"공정 히터 설정 — 목표 {float(target):.1f}°C · {r:g}°C/min "
                                          f"({'운전 중 목표 변경' if running else '운전 시작'})")
                pc.on_heater_set_ok()
            self._spawn_detached(run(), name="HeaterSet")

        def cb_heater_wait(target: float, soak_s: Optional[float] = None) -> None:
            """승온 대기 시작. soak_s = 레시피 heater_soak(초) — 도달 확인 뒤 시간만 세는 SOAK(None = 없음)."""
            svc = self._heater
            if svc is None:
                self.process_controller.on_heater_failed("히터 서비스 없음", code="E830")
                return
            c = svc.cfg
            rate = float(self._heater_rate or c.ramp_rate)
            hold = 0.0 if soak_s is None else float(soak_s)
            to, why = heater_wait_timeout_s(svc.status().get("pv"), float(target), rate,
                                            base_timeout_s=c.wait_timeout_s, approach_zone=c.approach_zone,
                                            approach_min_rate=c.approach_min_rate, soak_sec=c.soak_time_s)
            if soak_s is None:
                self.append_log("HEATER", f"히터 승온 대기 — 목표 {float(target):.1f}°C ±{c.soak_tol:g}°C 를 "
                                          f"{c.soak_time_s:.0f}초 유지하면 진행, 한도 {to / 60:.0f}분({why})")
            else:
                self.append_log("HEATER", f"히터 승온 대기 — 목표 {float(target):.1f}°C ±{c.soak_tol:g}°C 를 "
                                          f"{c.soak_time_s:.0f}초 유지하면 도달, 그 뒤 SOAK {hold / 60:g}분(레시피 heater_soak, "
                                          f"시간만 셈) 후 진행. 도달 한도 {to / 60:.0f}분({why})")
            self._heater_job = ("wait", HeaterSoakWaiter(float(target), tol=c.soak_tol, soak_sec=c.soak_time_s,
                                                         timeout_s=to, hold_sec=hold, clock=svc.clock,
                                                         log=lambda m: self.append_log("HEATER", m)))

        def cb_heater_hold() -> None:
            gen = self._heater_gen

            async def run():
                pc = self.process_controller
                svc = self._heater
                if svc is None:
                    pc.on_heater_failed("히터 서비스 없음", code="E830")
                    return
                await svc.set_hold_armable(True, "")
                if gen != self._heater_gen:
                    return
                snap = svc.hold_snapshot()
                if snap.get("mode") == "off":
                    self.append_log("HEATER", "유지 모드 꺼짐(HEATER_HOLD_MODE=off) — 포화 감시만 다시 켜고 진행")
                    pc.on_heater_hold_ok()
                    return
                c = svc.cfg
                self.append_log("HEATER", f"히터 유지 모드 측정 시작(작업 압력·플라즈마 조건) — 최대 {c.hold_wait_s:.0f}초")
                self._heater_job = ("hold", HeaterHoldWaiter(timeout_s=c.hold_wait_s,
                                                             give_up_seq0=int(snap.get("give_up_seq") or 0),
                                                             clock=svc.clock,
                                                             log=lambda m: self.append_log("HEATER", m)))
            self._spawn_detached(run(), name="HeaterHold")

        def cb_heater_cancel() -> None:
            self._heater_gen += 1
            self._heater_job = None
            self._heater_watch = False

        # === 두께 모니터(2단계) ===
        def cb_thickness_zero(confirm_s: float) -> None:
            """THICKNESS_ZERO — 메인 셔터를 열기 전에 영점(B) → 영점 확인(ZeroConfirm, 최대 confirm_s 초) → 기준점을 정해 두고
            on_thickness_zero_done. 확인이 안 되거나 영점이 실패해도 그때 값을 기준점으로 진행(경고 → 이번 런 경고 목록)."""
            self._thk_gen = getattr(self, "_thk_gen", 0) + 1
            gen = self._thk_gen
            self._thk_zero = None

            async def run():
                pc = self.process_controller
                svc = getattr(self, "_thickness", None)
                rec = getattr(self, "_thk_rec", None)
                time_rec = isinstance(rec, dict) and rec.get("mode") == "Time"   # Time 모드 두께 기록 — 기준점은 기록에만 쓴다
                if svc is None:
                    self._thk_zero = {"base": None, "reset0": 0}
                    if time_rec:
                        rec["zero_base"] = None
                    pc.on_thickness_zero_done()
                    return
                reset0 = int(svc.status().get("reset_seen") or 0)
                ok, why = await svc.zero("B", why="메인 셔터 열기 전 영점")
                if gen != self._thk_gen:
                    return
                if not ok:
                    self.append_log("THICKNESS", f"⚠ 영점 명령 실패({why})")
                jp, _w = load_judge_params(self.cfg.mod)
                zc = ZeroConfirm(jp, start_t=time.monotonic(), seq0=svc.status().get("seq"), zero_ok=bool(ok))
                self._thk_view_set("Time" if time_rec else "Thickness", "—", 0.0, "영점 확인 중")
                while True:
                    r = zc.tick(svc.status(), time.monotonic())
                    if r is not None:
                        break
                    await asyncio.sleep(0.1)
                    if gen != self._thk_gen:
                        return
                self.append_log("THICKNESS", r.log)
                if r.warning:
                    with contextlib.suppress(Exception):
                        self._run_warnings.append(r.warning)
                self._thk_zero = {"base": r.base, "reset0": reset0}
                if time_rec:
                    rec["zero_base"] = r.base
                pc.on_thickness_zero_done()
            self._spawn_detached(run(), name="ThicknessZero")

        def cb_thickness_start(target: float, expected_s: float, limit_s: float) -> None:
            """THICKNESS_WAIT 시작(메인 셔터를 연 뒤) — THICKNESS_ZERO 에서 정한 기준점으로 판정기를 만든다.
            기준점이 없으면(영점 확인 중 두께 값 없음·영점 단계 없음) 처음부터 영구 시간 대체."""
            pc = self.process_controller
            svc = getattr(self, "_thickness", None)
            if svc is None:
                pc.on_thickness_fallback(expected_s, "두께 서비스 없음 — 예상시간으로 시간 대체")
                return
            st = svc.status()
            zinfo = getattr(self, "_thk_zero", None) or {"base": None, "reset0": int(st.get("reset_seen") or 0)}
            dep = float((pc.current_params or {}).get("dep_rate") or 0.0) or (float(target) / max(1.0, float(expected_s)))
            jp, _w = load_judge_params(self.cfg.mod)
            j = ThicknessEndJudge(float(target), dep, jp, start_t=svc.clock(), base=zinfo.get("base"),
                                  seq0=st.get("seq"), reset0=int(zinfo.get("reset0") or 0),
                                  log=lambda m: self.append_log("THICKNESS", m))
            self._thk_judge = j
            self._thk_last_judge = j
            base = zinfo.get("base")
            self.append_log("THICKNESS", f"두께 판정 시작 — 목표 {float(target):g} nm · 기준점 "
                                         f"{'없음' if base is None else f'{float(base):.2f} nm'} · 레시피 증착률 {dep:g} nm/s · "
                                         f"예상 {float(expected_s):.0f}초 · 상한 {float(limit_s):.0f}초")
            self._thk_view_set("Thickness", f"{float(target):.1f} nm", 0.0, "메인 공정 진행")
            ev = j.start_event()
            if ev is not None:
                self._thk_apply_event(ev, j)

        def cb_thickness_end(kind: str) -> Optional[str]:
            self._thk_gen = getattr(self, "_thk_gen", 0) + 1
            self._thk_judge = None
            with contextlib.suppress(Exception):
                self._thk_stop_oes()
            return self._thk_on_end(str(kind))

        def cb_thickness_cancel() -> None:
            self._thk_gen = getattr(self, "_thk_gen", 0) + 1
            self._thk_judge = None

        # 컨트롤러 생성
        self.process_controller = ProcessController(
            send_plc=cb_plc,
            send_mfc=cb_mfc,

            # 연속 파워
            send_dc_power=cb_dc_power, 
            stop_dc_power=cb_dc_stop,
            send_dc_power2=cb_dc_power2,
            stop_dc_power2=cb_dc2_stop,
            send_rf_power=cb_rf_power, 
            stop_rf_power=cb_rf_stop,

            # 펄스 파워(완전 분리)
            start_dc_pulse=cb_dc_pulse_start, 
            stop_dc_pulse=cb_dc_pulse_stop,
            set_dc_pulse_power=cb_dc_pulse_set_power,   # ✅ 추가

            start_rf_pulse=cb_rf_pulse_start, 
            stop_rf_pulse=cb_rf_pulse_stop,
            set_rf_pulse_power=cb_rf_pulse_set_power,   # ✅ 추가

            ig_wait=cb_ig_wait, 
            cancel_ig=cb_ig_cancel,
            rga_scan=cb_rga_scan, 
            oes_run=cb_oes_run,

            heater_set=cb_heater_set,
            heater_wait=cb_heater_wait,
            heater_hold=cb_heater_hold,
            cancel_heater=cb_heater_cancel,

            thickness_zero=cb_thickness_zero,
            thickness_start=cb_thickness_start,
            thickness_end=cb_thickness_end,
            cancel_thickness=cb_thickness_cancel,
            thickness_supported=self._thickness_supported,

            ch=self.ch,
            supports_dc_cont=self.supports_dc_cont,
            supports_dc_cont2=self.supports_dc_cont2,
            supports_rf_cont=self.supports_rf_cont,
            supports_dc_pulse=self.supports_dc_pulse,
            supports_rf_pulse=self.supports_rf_pulse,
        )

        # 이벤트 펌프 루프(컨트롤러 → UI/로거/다음공정)
        self._ensure_task_alive("Pump.PC", self._pump_pc_events)

    # ------------------------------------------------------------------
    # 이벤트 펌프들
    async def _pump_pc_events(self) -> None:
        q = self.process_controller.event_q
        while True:
            ev = await q.get()
            kind = ev.kind
            payload = ev.payload or {}
            try:
                if kind == "log":
                    self.append_log(payload.get("src", f"PC{self.ch}"), payload.get("msg", ""))

                elif kind == "state":
                    self._apply_process_state_message(payload.get("text", ""))

                elif kind == "status":
                    self._on_process_status_changed(bool(payload.get("running", False)))

                elif kind == "started":
                    params = payload.get("params", {}) or {}

                    # ✅ 공정명 키 통일: process_name을 정식 키로 사용
                    #    (레거시 키 Process_name / process_note는 동일값으로 유지)
                    pname = str(params.get("process_name") or params.get("Process_name") or params.get("process_note") or "").strip()
                    if not pname:
                        pname = f"Run CH{self.ch}"
                    params["process_name"] = pname
                    params["Process_name"] = pname
                    params["process_note"] = pname

                    # ✅ 시작 카드 전송(성공 시 로그 X, 실패만 로그)
                    # AFTER: 시작 카드 전송 후 즉시 flush
                    if self.chat:
                        p = dict(params)
                        p.setdefault("ch", self.ch)
                        p["prefix"] = f"CH{self.ch} Sputter"

                        # ➋ 리스트 공정이면 공정명에 " (i/n)"을 덧붙이고 인덱스도 함께 넘김
                        try:
                            total = len(getattr(self, "process_queue", []) or [])
                            cur   = int(getattr(self, "current_process_index", -1)) + 1
                            if total > 0 and cur > 0:
                                name_key = "Process_name" if "Process_name" in p else ("process_name" if "process_name" in p else None)
                                if name_key:
                                    base = (str(p.get(name_key, "")) or f"Run CH{self.ch}").strip()
                                    p[name_key] = f"{base} ({cur}/{total})"
                                p["process_index"] = cur
                                p["process_total"] = total
                        except Exception:
                            pass

                        p = self._format_card_payload_for_chat(p)
                        try:
                            ret = self.chat.notify_process_started(p)
                            if inspect.iscoroutine(ret):
                                await ret
                            # ★ 추가: 버퍼링 드롭 방지(즉시 밀어내기)
                            if hasattr(self.chat, "flush"):
                                self.chat.flush()
                        except Exception as e:
                            self.append_log("CHAT", f"구글챗 시작 카드 전송 실패: {e!r}")

                    # ✅ 시작시각 확정: 버튼-누른-시각 우선, 없으면 지금 시각 (둘 다 tz 없음)
                    params = dict(params)
                    t0 = params.get("t0_pressed_wall") or datetime.now().isoformat(timespec="seconds")
                    params["t0_wall"]   = t0
                    params["started_at"] = t0  # 하위호환 키 동일값

                    self._oes_active = False  # OES는 별도 cb에서 True로 바꿈

                    # Plasma Cleaning 스타일 헤더 포함한 오픈 (중복 방지)
                    if not getattr(self, "_log_file_path", None):
                        self._open_run_log(params)
                    else:
                        self.append_log("Logger", f"이미 열린 로그 파일 사용: {self._log_file_path.name}")

                    self.data_logger.start_new_log_session(params)
                    self._runtime_arc_notified = False  # ✅ 추가: 런타임 레벨 arc 알림 중복 방지 플래그
                    self._proc_polling_active = False  # 새 공정 — 메인 공정 폴링 전
                    self._thk_run_started(params)      # 두께 기록 초기화(두께 모니터가 붙은 채널만)

                    try:
                        # ✅ Arc 카운터 초기화
                        if self.dc_pulse is not None:
                            with contextlib.suppress(Exception):
                                self.dc_pulse.reset_arc_counts()
                        self._gdrive_arc_sent = False
                        
                        # 성공 시에도 명시적으로 남겨 두면 나중에 추적이 쉬움
                        self.append_log("CSV", "Sputter Calib 로그 세션 시작")
                    except Exception as e:
                        # 시작 자체가 실패한 경우도 CH 로그에 남김
                        self.append_log("CSV", f"Sputter Calib 로그 세션 시작 실패: {e!r}")

                    self._soon(self._graph_reset_safe)

                    # ✅ 텍스트 알림은 기존 그대로 유지
                    name = (params.get("process_name")
                            or params.get("Process_name")
                            or params.get("process_note")
                            or f"Run CH{self.ch}")
                    t = params.get("process_time", 0) or 0
                    line = f"▶️ CH{self.ch} '{name}' 시작 (t={float(t):.1f}s)"
                    self.append_log("MAIN", line)

                    # ★ 공정 모니터 활성화 (gas/pressure 편차 감시)
                    with contextlib.suppress(Exception):
                        self._process_monitor.activate(params)

                    # 폴링 타깃 초기화
                    self._last_polling_targets = None

                elif kind == "finished":
                    ok = False
                    detail = {}
                    try:
                        ok = bool(payload.get("ok", False))
                        detail = payload.get("detail", {}) or {}

                        # ✅ test/stop 판별 (기존 로직 영향 없음)
                        is_test = bool(detail.get("test_mode", False))
                        is_stopped = bool(detail.get("stopped", False))
                        is_test_cancel = is_test and is_stopped

                        # ============================
                        # ✅ CSV용 Result/실제 시간 반영
                        # ============================

                        # 1) Result 매핑: (process_controller는 SUCCESS/FAIL/STOP을 보냄)
                        raw_result = str(detail.get("result") or "").strip().upper()
                        if raw_result in ("SUCCESS", "OK", "TRUE", "1"):
                            result = "성공"
                        elif raw_result in ("STOP", "STOPPED", "CANCEL", "CANCELED", "CANCELLED"):
                            result = "stop"
                        elif raw_result in ("FAIL", "FAILED", "ERROR", "FALSE", "0"):
                            result = "실패"
                        else:
                            # detail에 result가 없을 때만 최소 폴백(추정 X: ok/stopped로만 결정)
                            result = "stop" if is_stopped else ("성공" if ok else "실패")

                        # ✅ 호스트 요청 공정 로그: 이 행의 결과만 기억해 둔다.
                        #    (다중 행 레시피는 큐 전체가 끝나야 1줄로 확정된다)
                        with contextlib.suppress(Exception):
                            _hr = getattr(self, "_host_run", None)
                            if isinstance(_hr, dict):
                                _errs = detail.get("errors") or []
                                _hr["last_row"] = {
                                    "ok": bool(ok),
                                    "stopped": bool(is_stopped),
                                    "result": result,
                                    "reason": str(
                                        detail.get("reason")
                                        or detail.get("error_detail")
                                        or (_errs[0] if _errs else "")
                                        or ""
                                    ),
                                }

                        # 2) DataLogger의 process_params에 덮어쓰기(여기가 핵심)
                        try:
                            pp = getattr(self.data_logger, "process_params", None)
                            if isinstance(pp, dict):
                                # 공정명도 확실히 통일
                                pname = str(detail.get("process_name") or detail.get("Process_name") or detail.get("process_note") or "").strip()
                                if pname:
                                    pp["process_name"] = pname
                                    pp["Process_name"] = pname
                                    pp["process_note"] = pname

                                # Result 컬럼용
                                pp["result"] = result
                                pp["stopped"] = bool(is_stopped)

                                # 실제 진행 시간(분) → 기존 컬럼(shutter_delay / process_time)에 그대로 넣기
                                v = detail.get("actual_shutter_delay_min", None)
                                if v is not None:
                                    pp["shutter_delay"] = float(v)

                                v = detail.get("actual_process_time_min", None)
                                if v is not None:
                                    pp["process_time"] = float(v)

                        except Exception as e:
                            self.append_log("CSV", f"Sputter Calib CSV 메타 갱신 실패(무시): {e!r}")

                        # 3) 이제 기록(성공/실패/stop 모두 기록)
                        self.append_log("CSV", f"Sputter Calib CSV 기록 요청 (ok={ok}, result={result})")
                        
                        # - data_logger가 'ok=False면 return'인 현재 버전이면, 아래 인자를 ok로 두면 실패/stop이 기록되지 않습니다.
                        # - data_logger를 실패/stop도 기록하도록 수정한 뒤에는 ok를 그대로 넘겨도 됩니다.
                        self._thk_finalize_record()   # 두께 열(두께 모니터가 붙은 채널만)
                        self._thk_stop_recording()    # 연속 기록 CSV 멈춤·파일 닫기(공정 중에만 기록)
                        self.data_logger.finalize_and_write_log(ok)
                        # CH2 히터: 메인 공정 구간 요약 한 줄(Calib CSV·엑셀 히터 열과 같은 값)
                        self._heater_log_summary()

                        # ✅ Google Drive 엑셀 로그 (메인 공정과 완전 독립)
                        if _GDRIVE_OK and ok:
                            try:
                                from lib import config_common as _cfgc
                                if self.dc_pulse is not None:
                                    s, h = self.dc_pulse.arc_counts
                                    self.data_logger.process_params["soft_arc_count"] = s
                                    self.data_logger.process_params["hard_arc_count"] = h
                                    # ✅ 점화/증착 구간을 나눈 요약을 로그로 남긴다
                                    #    (엑셀 열은 기존 Soft/Hard 그대로 — 열 추가 금지)
                                    #    DC Pulse 출력을 실제로 켠 런(ran)에서만 — RF Pulse 전용 런에서
                                    #    "합계=0 … 0x8C 동작=아니오" 가 찍혀 리셋 실패로 오독되던 문제
                                    with contextlib.suppress(Exception):
                                        _as = self.dc_pulse.arc_summary
                                        if _as.get("ran"):
                                            self.append_log(
                                                f"DCPulse{self.ch}",
                                                f"[arc] 런 요약: 합계={_as['run_total']} "
                                                f"(soft={_as['run_soft']} hard={_as['run_hard']}) | "
                                                f"점화={_as['ign_total']} "
                                                f"(soft={_as['ign_soft']} hard={_as['ign_hard']}) | "
                                                f"증착={_as['depo_total']} "
                                                f"(soft={_as['depo_soft']} hard={_as['depo_hard']}) | "
                                                f"0x8C 동작={({'yes': '예', 'no': '아니오', 'unknown': '확인불가'}.get(_as.get('reset_state')) or ('예' if _as.get('reset_ok') else '아니오'))}, "
                                                f"종료값 확정={'예' if _as['final_read'] else '아니오'}"
                                            )

                                _pname = str(
                                    self.data_logger.process_params.get("process_name")
                                    or self.data_logger.process_params.get("Process_name")
                                    or ""
                                ).strip()
                                _cb = getattr(self, "_main_done_callback", None)
                                _pc_params = _cb(self.ch, _pname, self.data_logger) if callable(_cb) else None

                                # ✅ PENDING은 더 이상 반환되지 않으므로 None or dict만 옴
                                _t = asyncio.create_task(
                                    _gdrive_save(
                                        ch=self.ch,
                                        data_logger=self.data_logger,
                                        operator=self.data_logger.process_params.get("operator", ""),
                                        substrate=self.data_logger.process_params.get("substrate", ""),
                                        note=self.data_logger.process_params.get("note", ""),
                                        pc_params=_pc_params if isinstance(_pc_params, dict) else None,
                                        log_dir=None,
                                        arc_thresh=getattr(_cfgc, "GDRIVE_ARC_ALERT_THRESH", 5),
                                        refp_warn=getattr(_cfgc, "GDRIVE_REF_P_WARN_W", 20.0),
                                        webhook_url=getattr(_cfgc, "CHAT_WEBHOOK_MONITOR_URL", ""),
                                        # ✅ runtime 이 이미 Arc 경고를 보냈으면 GDrive 는 중복 발송하지 않는다
                                        arc_alert_sent=bool(
                                            getattr(self, "_runtime_arc_notified", False)
                                            or getattr(self, "_gdrive_arc_sent", False)
                                        ),
                                    )
                                )
                                def _on_gdrive_done(t):
                                    try:
                                        if t.result():
                                            self._gdrive_arc_sent = True
                                        self.append_log("CSV", "GDrive 저장 완료")
                                    except Exception as e:
                                        self.append_log("CSV", f"GDrive 저장 실패: {e!r}")
                                _t.add_done_callback(_on_gdrive_done)

                            except Exception as e:
                                self.append_log("CSV", f"GDrive 저장 준비 실패: {e!r}")

                        # ✅ Arc (런 누적) — 챗 종료 카드에 표시
                        with contextlib.suppress(Exception):
                            if self.dc_pulse is not None:
                                _s, _h = self.dc_pulse.arc_counts
                                detail.setdefault("soft_arc_count", int(_s))
                                detail.setdefault("hard_arc_count", int(_h))
                                with contextlib.suppress(Exception):
                                    _as = self.dc_pulse.arc_summary
                                    detail.setdefault("arc_ign_total", int(_as["ign_total"]))
                                    detail.setdefault("arc_depo_total", int(_as["depo_total"]))
                                    detail.setdefault("arc_reset_ok", bool(_as["reset_ok"]))
                                    detail.setdefault("arc_final_read", bool(_as["final_read"]))

                        # ➊ 카드 헤더용 prefix: "CHx Sputter"
                        detail.setdefault("ch", self.ch)
                        detail.setdefault("prefix", f"CH{self.ch} Sputter")

                        # ➋ 리스트 공정 표기 (i/n) 동일하게 적용
                        try:
                            total = len(getattr(self, "process_queue", []) or [])
                            cur   = int(getattr(self, "current_process_index", -1)) + 1
                            if total > 0 and cur > 0:
                                name_key = "Process_name" if "Process_name" in detail else ("process_name" if "process_name" in detail else None)
                                if name_key:
                                    base = (str(detail.get(name_key, "")) or f"Run CH{self.ch}").strip()
                                    detail[name_key] = f"{base} ({cur}/{total})"
                                detail["process_index"] = cur
                                detail["process_total"] = total
                        except Exception:
                            pass

                        # ✅ 종료 카드 전송(성공 시 로그 X, 실패만 로그)
                        if self.chat:
                            # 라우팅/표시용 힌트 보강: CH2 누락으로 전송이 드롭/오경로 되는 문제 방지
                            payload = dict(detail)
                            payload.setdefault("ch", self.ch)           # ← 필수(라우팅)
                            payload.setdefault("prefix", self.prefix)   # ← 표시/구분용
                            # 시작 카드와 키를 맞춰 카드 템플릿이 동일하게 먹히도록 보정
                            if "process_note" not in payload and "process_name" in payload:
                                payload["process_note"] = payload["process_name"]

                            try:
                                # ✅ chuck 경고/목표 위치를 종료 카드로 전달
                                pos = str(getattr(self, "_run_chuck_position", "") or "").strip()
                                if pos:
                                    payload.setdefault("chuck_position", pos)

                                warns = list(getattr(self, "_run_warnings", []) or [])
                                if warns:
                                    payload.setdefault("warnings", warns)

                                self._thk_card_fields(payload)   # 종료 방식·최종 두께(기록이 있을 때만)
                                ret = self.chat.notify_process_finished_detail(ok, payload)
                                if inspect.iscoroutine(ret):
                                    await ret
                                # Plasma cleaning과 동일하게 즉시 밀어내기(버퍼링 드롭 방지)
                                if hasattr(self.chat, "flush"):
                                    self.chat.flush()
                            except Exception as e:
                                self.append_log("CHAT", f"구글챗 종료 카드 전송 실패: {e!r}")

                            # 👇 추가: 카드가 잘려 보일 때를 대비해 '실패 이유'만 텍스트로 별도 전송
                            # ✅ 실패 이유 텍스트는 "진짜 실패"에만
                            if (not ok) and (not detail.get("stopped", False)):
                                reason = (str(detail.get("reason") or "")).strip()
                                if not reason:
                                    errs = detail.get("errors", [])
                                    if isinstance(errs, (list, tuple)) and errs:
                                        reason = str(errs[0])
                                    elif isinstance(errs, str):
                                        reason = errs
                                if reason:
                                    try:
                                        r = self.chat.notify_text(f"❌ CH{self.ch} 공정 실패 이유: {reason}")
                                        if inspect.iscoroutine(r):
                                            await r
                                        # ★ 추가: 실패 텍스트도 카드 직후에 바로 나가도록 즉시 flush
                                        if hasattr(self.chat, "flush"):
                                            self.chat.flush()
                                    except Exception as _e:
                                        self.append_log("CHAT", f"실패 이유 텍스트 알림 실패: {_e!r}")

                        try:
                            if self._skip_mfc_finalize_due_to_pc():
                                self.append_log("MFC", f"다른 공정이 MFC 사용 중({self._mfc_users_text()}) "
                                                       f"→ mfc on_process_finished 생략(공유 자원 보호), 이 챔버 몫만 정리")
                                self._mfc_release_own("finished")
                            else:
                                self.mfc.on_process_finished(ok)
                        except Exception:
                            pass

                        # ★ 공정 모니터 비활성화
                        with contextlib.suppress(Exception):
                            self._process_monitor.deactivate()

                        # 0) 재연결 선차단 + 폴링 완전 OFF
                        self._auto_connect_enabled = False
                        self._run_select = None
                        self._last_polling_targets = None
                        # 남아 있을 수 있는 폴링 스위치를 즉시 모두 내림(장치 내부 워치독 종료 유도)
                        self._apply_polling_targets({"mfc": False, "dc_pulse": False, "rf_pulse": False, "dc": False, "dc2": False, "rf": False})

                        # ✅ finished 이벤트에서는 "결과 기록/카드/알림"까지만 수행한다.
                        #   - 장치 정리(_stop_device_watchdogs)
                        #   - 다음 공정 진행(큐 advance)
                        #   은 Runner가 PC_FINISHED 명령을 받아 "순차적으로" 처리한다.

                        self._last_polling_targets = None
                    except Exception as e:
                        self.append_log("MAIN", f"예외 발생 (finished 처리): {e}")
                        # ✅ 여기서 Runner/큐/UI를 리셋하지 않는다.
                        # (stale finished/후행 이벤트가 다음 공정을 끊는 레이스 방지)
                        pass

                    finally:
                        try:
                            stopped = bool(detail.get("stopped"))

                            if ok or stopped:
                                # ✅ 정상 종료(ok=True) 또는 사용자 STOP(stopped=True)은 idle로 표시
                                runtime_state.clear_error("chamber", self.ch)
                            else:
                                # ✅ 실패만 error
                                _reason = (str(detail.get("reason") or "")).strip()
                                if not _reason:
                                    _errs = detail.get("errors", None)
                                    if isinstance(_errs, (list, tuple)) and _errs:
                                        _reason = str(_errs[0])
                                    elif isinstance(_errs, str):
                                        _reason = _errs
                                if not _reason:
                                    _reason = "process failed"

                                runtime_state.set_error("chamber", self.ch, _reason)

                                # ✅ 실패 알림창: 사용자가 OK를 누르면 status 표시가 idle로 돌아가도록
                                try:
                                    _pname = (str(detail.get("process_name") or "").strip() or
                                            str(detail.get("Process_name") or "").strip() or
                                            "(process)")
                                    self._post_critical(
                                        f"CH{self.ch} 공정 실패",
                                        f"{_pname}\n\n사유: {_reason}\n\n확인을 누르면 상태 표시가 Idle로 변경됩니다.",
                                        clear_status_to_idle=True,
                                    )
                                except Exception:
                                    pass

                            runtime_state.mark_finished("chamber", self.ch)

                            # ✅ Runner에 finished 통지 (정리/다음 공정 진행은 Runner가 담당)
                            self._runner_put(_RunnerCmd(kind="PC_FINISHED", ok=bool(ok), detail=dict(detail)))

                        except Exception:
                            pass

                elif kind == "aborted":
                    try:
                        if self.chat:
                            try:
                                ret = self.chat.notify_text(f"🛑 CH{self.ch} 공정 중단")
                                if inspect.iscoroutine(ret):
                                    await ret
                            except Exception as e:
                                self.append_log("CHAT", f"구글챗 중단 알림 전송 실패: {e!r}")

                        # ✅ runtime_state는 '중단'으로만 마킹(선택)
                        try:
                            if not runtime_state.has_error("chamber", self.ch):
                                runtime_state.set_error("chamber", self.ch, "aborted")
                            runtime_state.mark_finished("chamber", self.ch)
                        except Exception:
                            pass

                        # ✅ 핵심: aborted는 Runner에만 통지하고,
                        #    UI/큐/딜레이/스테이지는 절대 여기서 건드리지 않는다.
                        self._runner_put(_RunnerCmd(
                            kind="PC_FINISHED",
                            ok=False,
                            detail={"stopped": True, "reason": "aborted"}
                        ))

                        self.append_log("MAIN", f"[PC] aborted event received → forwarded to Runner (ignored if stale)")

                    except Exception as e:
                        self.append_log("MAIN", f"예외 발생 (aborted 처리): {e}")
                        # ❌ 여기서도 _clear_queue_and_reset_ui() 같은 리셋 금지
                        pass

                elif kind == "polling_targets":
                    targets = dict(payload.get("targets") or {})
                    self._last_polling_targets = targets
                    self._apply_polling_targets(targets)

                elif kind == "polling":
                    active = bool(payload.get("active", False))
                    self._proc_polling_active = active   # 메인 공정 구간 — 히터 표본 수집 창

                    # ✅ 공정이 실제 실행 중일 때만 자동 기동
                    if active and self._auto_connect_enabled and self.process_controller.is_running:
                        self._ensure_background_started()

                    # ✅ 제거: "안전망" _apply_polling_targets 호출 삭제
                    #    → polling_targets 이벤트에서 이미 처리됨. 여기서 또 호출하면 모든 장비에
                    #      set_process_status(False)가 중복 실행되어 로그 노이즈 + 불필요한 큐 정리 발생
                    # if not active:
                    #     self._apply_polling_targets({"mfc": False, ...})

                    params = getattr(self.process_controller, "current_params", {}) or {}
                    use_dc_pulse = bool(params.get("use_dc_pulse", False))
                    use_rf_pulse = bool(params.get("use_rf_pulse", False))
                    use_dc_cont  = bool(params.get("use_dc_power", False))
                    use_dc_cont2 = bool(params.get("use_dc_power2", False))
                    use_rf_cont  = bool(params.get("use_rf_power", False))

                    # ✅ 동시 사용 허용 정책: 같은 계열(펄스↔연속) 상호 배타 제거
                    base_targets = {
                        "mfc":      active,
                        "dc_pulse": active and self.supports_dc_pulse and use_dc_pulse,
                        "rf_pulse": active and self.supports_rf_pulse and use_rf_pulse,
                        "dc":       active and self.supports_dc_cont  and use_dc_cont,
                        "dc2":      active and self.supports_dc_cont2 and use_dc_cont2,
                        "rf":       active and self.supports_rf_cont  and use_rf_cont,
                    }

                    if self._last_polling_targets:
                        lt = self._last_polling_targets
                        targets = {
                            "mfc":      base_targets["mfc"]      and bool(lt.get("mfc", False)),
                            "dc_pulse": base_targets["dc_pulse"] and bool(lt.get("dc_pulse", False)),
                            "rf_pulse": base_targets["rf_pulse"] and bool(lt.get("rf_pulse", False)),
                            "dc":       base_targets["dc"]       and bool(lt.get("dc", False)),
                            "dc2":      base_targets["dc2"]      and bool(lt.get("dc2", False)),
                            "rf":       base_targets["rf"]       and bool(lt.get("rf", False)),
                        }
                    else:
                        targets = base_targets

                    self._apply_polling_targets(targets)

                else:
                    self.append_log(f"MAIN{self.ch}", f"알 수 없는 PC 이벤트: {kind} {payload}")

            except Exception as e:
                self.append_log(f"MAIN{self.ch}", f"PC 이벤트 처리 예외: {e!r} (kind={kind})")
            finally:
                await asyncio.sleep(0)

    async def _pump_mfc_events(self) -> None:
        async for ev in self.mfc.events():
            k = ev.kind
            if k in ("command_confirmed", "command_failed"):
                # ★ 공유 MFC: 다른 주체(PC 등)의 확인/실패는 이 챔버 공정 토큰과 무관 → 넘기지 않는다
                #   (owner 가 없는 이벤트는 공용 → 기존처럼 넘긴다)
                _ow = getattr(ev, "owner", None)
                if _ow is not None and _ow != self._mfc_run_owner():
                    continue
            if k == "status":
                self.append_log(f"MFC{self.ch}", ev.message or "")
            elif k == "command_confirmed":
                self.process_controller.on_mfc_confirmed(ev.cmd or "")
            elif k == "command_failed":
                self.process_controller.on_mfc_failed(
                    ev.cmd or "",
                    ev.reason or "unknown",
                    code=getattr(ev, "code", None) or getattr(ev, "error_code", None),
                    meta={
                        "cmd": ev.cmd,
                        "gas": getattr(ev, "gas", None),
                        "kind": k,
                        "ch": self.ch,
                    },
                )
                # 중복 방지: 런타임에서 MFC 장비오류 카드는 전송하지 않음
            elif k == "flow":
                gas = ev.gas or ""
                flow = float(ev.value or 0.0)
                with contextlib.suppress(Exception):
                    self._dl_fire_and_forget(self.data_logger.log_mfc_flow, gas, flow)
                self.append_log(f"MFC{self.ch}", f"[poll] {gas}: {flow:.2f} sccm")
                
                # ★ 공정 모니터: 메인 공정 폴링 구간에서만 체크
                targets = getattr(self, "_last_polling_targets", None) or {}
                if targets.get("mfc"):
                    with contextlib.suppress(Exception):
                        self._process_monitor.check_flow(gas, flow)

            elif k == "pressure":
                txt = ev.text or (f"{ev.value:.3g}" if ev.value is not None else "")

                # ✅ Working Pressure는 메인 공정(process time) 폴링 구간에서만 수집
                #    - process_controller 에서 polling=True 인 DELAY(step) 동안만
                #      _last_polling_targets["mfc"] 가 True 가 됨
                targets = getattr(self, "_last_polling_targets", None) or {}
                if targets.get("mfc"):
                    with contextlib.suppress(Exception):
                        self.data_logger.log_mfc_pressure(txt)

                    # ★ 공정 모니터: pressure 체크
                    if ev.value is not None:
                        with contextlib.suppress(Exception):
                            self._process_monitor.check_pressure(float(ev.value))

                # UI / 로그에는 기존처럼 항상 표시
                self.append_log(f"MFC{self.ch}", f"[poll] ChamberP: {txt}")

    async def _pump_ig_events(self) -> None:
        async for ev in self.ig.events():
            k = ev.kind
            # ✅ 같은 CH Plasma Cleaning 이 이 IG 를 쓰는 동안 상태·압력은 PC 쪽이 기록한다
            #    (IG 이벤트는 모든 구독자에게 복사된다 → PC 펌프가 같은 줄을 받는다).
            #    챔버가 기록하면 챔버 로그와 다음 런 로그 앞부분(프리버퍼)에 PC 구간 줄이 섞인다.
            #    Base 도달/실패는 기존처럼 process_controller 로 넘긴다(챔버 공정이 안 돌면 원래 무시됨).
            if k in ("status", "pressure") and self._ig_in_use_by_pc():
                continue
            if k == "status":
                self.append_log(f"IG{self.ch}", ev.message or "")
            elif k == "pressure":
                try:
                    if ev.pressure is not None:
                        self._dl_fire_and_forget(self.data_logger.log_ig_pressure, float(ev.pressure))
                        _note = getattr(self.data_logger, "note_ig_pressure", None)
                        if callable(_note):
                            _note(float(ev.pressure))   # 이벤트 순서 그대로 '마지막 값'(루프에서 대입만)
                    elif ev.message:
                        self.data_logger.log_ig_pressure(ev.message)
                except Exception:
                    pass
            elif k == "base_reached":
                # 유지 측정 최종값(있으면) → Base Pressure 기록값. IG_OK 처리보다 먼저 저장
                _set_final = getattr(self.data_logger, "set_ig_base_final", None)
                if getattr(ev, "pressure", None) is not None and callable(_set_final):
                    try:
                        _set_final(float(ev.pressure))
                    except Exception as e:
                        self.append_log(f"IG{self.ch}", f"⚠ Base Pressure 최종값 저장 실패: {e!r}")
                self.process_controller.on_ig_ok()
            elif k == "base_failed":
                self.process_controller.on_ig_failed(
                    "IG",
                    ev.message or "unknown",
                    code=getattr(ev, "code", None) or getattr(ev, "error_code", None),
                    meta={
                        "kind": k,
                        "pressure": getattr(ev, "pressure", None),
                        "ch": self.ch,
                    },
                )
                # 중복 방지: 런타임에서 IG 오류 카드는 전송하지 않음

    async def _pump_rga_events(self) -> None:
        adapter = self.rga
        if not adapter:
            return

        tag = f"RGA{self.ch}"
        finished_called = False  # ✅ 중복 방지(혹시 failed/finished 둘 다 들어오거나 예외 발생 시)

        try:
            async for ev in adapter.events():
                if ev.kind == "status":
                    self.append_log(tag, ev.message or "")

                elif ev.kind == "data":
                    self._graph_update_rga_safe(ev.mass_axis, ev.pressures)
                    # finish는 finished 이벤트에서만 처리(중복 방지)

                elif ev.kind == "finished":
                    if not finished_called:
                        finished_called = True
                        try:
                            self.process_controller.on_rga_finished()
                        except Exception as e:
                            self.append_log(tag, f"on_rga_finished() error: {e!r}")

                elif ev.kind == "failed":
                    why = ev.message or "RGA failed"
                    self.append_log(tag, f"측정 실패: {why} → 다음 단계")

                    # ✅ 워커가 준 stdout/stderr 있으면 같이 남겨서 원인 추적 가능하게
                    with contextlib.suppress(Exception):
                        payload = getattr(ev, "payload", None) or {}
                        stderr = (payload.get("stderr") or "").strip()
                        stdout = (payload.get("stdout") or "").strip()
                        if stderr:
                            self.append_log(tag, f"stderr: {stderr[-800:]}")
                        if stdout:
                            self.append_log(tag, f"stdout: {stdout[-800:]}")

                    if self.chat:
                        with contextlib.suppress(Exception):
                            self.chat.notify_text(f"[{tag}] 측정 실패: {why} → 건너뜀")
                            if hasattr(self.chat, "flush"):
                                self.chat.flush()

                    if not finished_called:
                        finished_called = True
                        self.process_controller.on_rga_finished()

        except Exception as e:
            # ✅ adapter.events() 자체가 예외로 끊겨도 공정은 계속 진행되게
            self.append_log(tag, f"RGA event pump crashed: {e!r} → 다음 단계")
            if self.chat:
                with contextlib.suppress(Exception):
                    self.chat.notify_text(f"[{tag}] 이벤트 루프 예외: {e!r} → 건너뜀")
                    if hasattr(self.chat, "flush"):
                        self.chat.flush()

            if not finished_called:
                self.process_controller.on_rga_finished()

    async def _pump_dc_events(self) -> None:
        if not self.dc_power:
            return
        async for ev in self.dc_power.events():
            k = ev.kind
            if k == "status":
                self.append_log("DC1", ev.message or "")
            elif k == "display":
                with contextlib.suppress(Exception):
                    self.data_logger.log_dc_power(
                        float(ev.power  or 0.0),
                        float(ev.voltage or 0.0),
                        float(ev.current or 0.0),
                    )
                self._display_dc(ev.power, ev.voltage, ev.current)
                self.append_log("DC1", f"측정: {float(ev.power or 0.0):.1f} W, {float(ev.voltage or 0.0):.1f} V, {float(ev.current or 0.0):.3f} A")
            elif k == "target_reached":
                self.process_controller.on_dc_target_reached()
            elif k == "target_failed":
                self._dc_failed_flag = True
                # 즉시 챗 카드(과전류/출력 이상 구분). 전송 실패가 공정 실패 처리를 막지 않도록 suppress
                _msg = str(ev.message or "")
                if self.chat:
                    with contextlib.suppress(Exception):
                        _unit = "DC Power"
                        if "과전류" in _msg or "overcurrent" in _msg.lower():
                            _head = f"⚠️ CH{self.ch} {_unit} 과전류 차단 → 전체 공정 중단"
                        else:
                            _head = f"CH{self.ch} {_unit} 출력 이상 → 전체 공정 중단"
                        self.chat.notify_error_with_src("DC1", f"{_head} | {_msg}")
                        if hasattr(self.chat, "flush"):
                            self.chat.flush()
                self.process_controller.on_dc_target_failed(
                    ev.message or "low-power",
                    code=getattr(ev, "code", None) or getattr(ev, "error_code", None),
                    meta={
                        "kind": k,
                        "power": getattr(ev, "power", None),
                        "voltage": getattr(ev, "voltage", None),
                        "current": getattr(ev, "current", None),
                        "ch": self.ch,
                    },
                )
            elif k == "power_off_failed":
                # ⚠ 0W 쓰기 미확인 — 출력이 켜져 있을 수 있다
                self._warn_power_off_unconfirmed("DC1", ev)
                self._dc_failed_flag = False                # 다음 종료 절차의 정상 OFF 를 삼키지 않게
                self.process_controller.on_power_off_failed(
                    "DC Power", "DC_OFF",
                    ev.message or "DC1 Power OFF 미확인",
                    code=getattr(ev, "code", None) or getattr(ev, "error_code", None),
                    meta={"kind": k, "ch": self.ch, "safety": "output_state_unconfirmed"},
                )
            elif k == "power_off_finished":
                if not self._dc_failed_flag:                # ★ 추가: 실패 시에는 OK 토큰(다음 스텝 진행) 차단
                    self.process_controller.on_dc_off_finished()
                else:
                    self._dc_failed_flag = False            #    1회성 플래그 해제

    async def _pump_dc2_events(self) -> None:
        if not self.dc_power2:
            return
        async for ev in self.dc_power2.events():
            k = ev.kind
            if k == "status":
                self.append_log("DC2", ev.message or "")
            elif k == "display":
                with contextlib.suppress(Exception):
                    self.data_logger.log_dc2_power(
                        float(ev.power  or 0.0),
                        float(ev.voltage or 0.0),
                        float(ev.current or 0.0),
                    )
                self._display_dc(ev.power, ev.voltage, ev.current, unit=2)
                self.append_log("DC2", f"측정: {float(ev.power or 0.0):.1f} W, {float(ev.voltage or 0.0):.1f} V, {float(ev.current or 0.0):.3f} A")
            elif k == "target_reached":
                self.process_controller.on_dc2_target_reached()
            elif k == "target_failed":
                self._dc2_failed_flag = True
                # 즉시 챗 카드(과전류/출력 이상 구분). 전송 실패가 공정 실패 처리를 막지 않도록 suppress
                _msg = str(ev.message or "")
                if self.chat:
                    with contextlib.suppress(Exception):
                        _unit = "DC2"
                        if "과전류" in _msg or "overcurrent" in _msg.lower():
                            _head = f"⚠️ CH{self.ch} {_unit} 과전류 차단 → 전체 공정 중단"
                        else:
                            _head = f"CH{self.ch} {_unit} 출력 이상 → 전체 공정 중단"
                        self.chat.notify_error_with_src("DC2", f"{_head} | {_msg}")
                        if hasattr(self.chat, "flush"):
                            self.chat.flush()
                self.process_controller.on_dc2_target_failed(
                    ev.message or "low-power",
                    code=getattr(ev, "code", None) or getattr(ev, "error_code", None),
                    meta={
                        "kind": k,
                        "power": getattr(ev, "power", None),
                        "voltage": getattr(ev, "voltage", None),
                        "current": getattr(ev, "current", None),
                        "ch": self.ch,
                        "unit": 2,
                    },
                )
            elif k == "power_off_failed":
                self._warn_power_off_unconfirmed("DC2", ev)
                self._dc2_failed_flag = False
                self.process_controller.on_power_off_failed(
                    "DC2 Power", "DC2_OFF",
                    ev.message or "DC2 Power OFF 미확인",
                    code=getattr(ev, "code", None) or getattr(ev, "error_code", None),
                    meta={"kind": k, "ch": self.ch, "safety": "output_state_unconfirmed"},
                )
            elif k == "power_off_finished":
                if not self._dc2_failed_flag:
                    self.process_controller.on_dc2_off_finished()
                else:
                    self._dc2_failed_flag = False

    async def _pump_rf_events(self) -> None:
        if not self.rf_power:
            return
        async for ev in self.rf_power.events():
            k = ev.kind
            if k == "status":
                self.append_log(f"RF{self.ch}", ev.message or "")
            elif k == "display":
                fwd = float(ev.forward or 0.0)
                ref = float(ev.reflected or 0.0)
                # 데이터 로거 저장 + UI 갱신 + 텍스트 로그
                with contextlib.suppress(Exception):
                    self._dl_fire_and_forget(self.data_logger.log_rf_power, fwd, ref)
                self._display_rf(fwd, ref)
                self.append_log(f"RF{self.ch}", f"[poll] fwd={fwd:.1f}W, ref={ref:.1f}W")
            elif k == "target_reached":
                self.process_controller.on_rf_target_reached()
            elif k == "target_failed":
                self.process_controller.on_rf_target_failed(
                    ev.message or "unknown",
                    code=getattr(ev, "code", None) or getattr(ev, "error_code", None),
                    meta={
                        "kind": k,
                        "forward": getattr(ev, "forward", None),
                        "reflected": getattr(ev, "reflected", None),
                        "ch": self.ch,
                    },
                )
            elif k == "power_off_failed":
                self._warn_power_off_unconfirmed("RF", ev)
                self.process_controller.on_power_off_failed(
                    "RF Power", "RF_OFF",
                    ev.message or "RF Power OFF 미확인",
                    code=getattr(ev, "code", None) or getattr(ev, "error_code", None),
                    meta={"kind": k, "ch": self.ch, "safety": "output_state_unconfirmed"},
                )
            elif k == "power_off_finished":
                self.process_controller.on_rf_off_finished()

    def _warn_power_off_unconfirmed(self, unit: str, ev) -> None:
        """PLC D/A 전원의 0W 쓰기 미확인 경고(로그 + 런 경고 + 챗). 실패해도 조용히 넘어간다."""
        alert = (f"⚠️ CH{self.ch} {unit} Power OFF 실패 - 출력 상태 미확인 "
                 f"(켜져 있을 가능성 있음). 전원 장비 출력과 PLC D/A(SET/WRITE)를 즉시 확인하세요.")
        with contextlib.suppress(Exception):
            self.append_log(f"{unit}{self.ch}" if unit == "RF" else unit, alert)
        try:
            warns = getattr(self, "_run_warnings", None)
            if isinstance(warns, list):
                warns.append(f"{unit} Power OFF 실패(출력 상태 미확인)")
        except Exception:
            pass
        if self.chat:
            with contextlib.suppress(Exception):
                self.chat.notify_error_with_src(unit, alert)
                if hasattr(self.chat, "flush"):
                    self.chat.flush()

    async def _pump_rfpulse_events(self) -> None:
        if not self.rf_pulse:
            return
        async for ev in self.rf_pulse.events():
            k = ev.kind
            if k == "status":
                self.append_log(f"RFPulse{self.ch}", ev.message or "")
                
                # ★ 변경: REFP 경고/복귀는 Monitor 웹훅(가스/압력 편차와 동일 채널)으로 전달
                msg = ev.message or ""
                if "REFP_WARN" in msg or "REFP 정상 복귀" in msg:
                    with contextlib.suppress(Exception):
                        import re
                        # 원본 메시지:
                        #   "⚠ REFP_WARN: REFP=5.3W ≥ 5.0W (공정은 계속 진행)"
                        #   "REFP 정상 복귀: REFP=2.1W < 5.0W"
                        nums = re.findall(r"(\d+(?:\.\d+)?)\s*W", msg)
                        refp_w = float(nums[0]) if len(nums) >= 1 else 0.0
                        warn_w = float(nums[1]) if len(nums) >= 2 else 0.0
                        recovered = ("정상 복귀" in msg)
                        proc_name = str(
                            getattr(self.process_controller, "current_params", {}).get("process_name")
                            or f"CH{self.ch}"
                        )
                        self._process_monitor.notify_refp_warning(
                            refp_w, warn_w,
                            recovered=recovered,
                            process_name=proc_name,
                        )
                            
            elif k == "power":
                with contextlib.suppress(Exception):
                    fwd = float(ev.forward or 0.0)
                    ref = float(ev.reflected or 0.0)
                    self._dl_fire_and_forget(self.data_logger.log_rfpulse_power, fwd, ref)
                    self._display_rf(fwd, ref)   # ← 추가: 화면 갱신
            elif k == "target_reached":
                self.process_controller.on_rf_pulse_target_reached()
            elif k == "command_failed":
                _cmd = str(getattr(ev, "cmd", None) or "")
                _meta = {"cmd": getattr(ev, "cmd", None), "kind": k, "ch": self.ch}
                if _cmd == "RF_OFF":
                    # ⚠ 출력이 켜져 있을 수 있다 — DC Pulse OUTPUT_OFF 실패와 같은 방식으로 먼저 경고
                    alert = (f"⚠️ CH{self.ch} RF Pulse OFF 실패 - 출력 상태 미확인 "
                             f"(켜져 있을 가능성 있음). RF Pulse 장비의 출력 상태를 즉시 확인하세요.")
                    self.append_log(f"RFPulse{self.ch}", alert)
                    try:
                        warns = getattr(self, "_run_warnings", None)
                        if isinstance(warns, list):
                            warns.append("RF Pulse OFF 실패(출력 상태 미확인)")
                    except Exception:
                        pass
                    if self.chat:
                        with contextlib.suppress(Exception):
                            self.chat.notify_error_with_src("RFPulse", alert)
                            if hasattr(self.chat, "flush"):
                                self.chat.flush()
                    _meta["safety"] = "output_state_unconfirmed"
                    # ✅ OFF 실패는 '그 전원의 단계' 만 끝낸다
                    self.process_controller.on_power_off_failed(
                        "RFPulse", "RFPULSE_OFF",
                        ev.reason or "unknown",
                        code=getattr(ev, "code", None) or getattr(ev, "error_code", None),
                        meta=_meta,
                    )
                else:
                    self.process_controller.on_rf_pulse_failed(
                        ev.reason or "unknown",
                        code=getattr(ev, "code", None) or getattr(ev, "error_code", None),
                        meta=_meta,
                    )
            elif k == "power_off_finished":
                self.process_controller.on_rf_pulse_off_finished()

    async def _pump_dcpulse_events(self) -> None:
        if not self.dc_pulse:
            return
        async for ev in self.dc_pulse.events():
            try:
                k = ev.kind
                if k == "status":
                    self.append_log(f"DCPulse{self.ch}", ev.message or "")
                
                elif k == "telemetry":
                    # 장비 내부 폴링 결과(P/V/I)를 화면/로거에 반영
                    P = getattr(ev, "power",   None)
                    V = getattr(ev, "voltage", None)
                    I = getattr(ev, "current", None)

                    # 혹시 dict 형태로 올 수도 있으니 보강
                    if (P is None or V is None or I is None) and hasattr(ev, "eng"):
                        eng = getattr(ev, "eng") or {}
                        P = P if P is not None else float(eng.get("P_W", 0.0))
                        V = V if V is not None else float(eng.get("V_V", 0.0))
                        I = I if I is not None else float(eng.get("I_A", 0.0))

                    # on_telemetry가 이미 DataLogger에 기록했다면 중복 방지
                    if not callable(getattr(self.data_logger, "log_dcpulse_power", None)):
                        try:
                            self.data_logger.log_dc_power(float(P or 0.0), float(V or 0.0), float(I or 0.0))
                        except Exception:
                            pass

                    self._display_dc(P, V, I)
                    # 원시 삼중값 병기(감사용) — 앞부분 P=/V=/I= 형식은 기존 분석 스크립트 호환을 위해 유지
                    _raw = getattr(ev, "raw", None) or {}
                    _raw_s = (f" (raw P/I/V={_raw.get('P')}/{_raw.get('I')}/{_raw.get('V')})"
                              if _raw else "")
                    self.append_log(
                        f"DCPulse{self.ch}",
                        f"[telemetry] P={float(P or 0):.1f} W, V={float(V or 0):.2f} V, I={float(I or 0):.3f} A{_raw_s}"
                    )

                elif k == "arc_threshold_reached":
                    # ✅ 런타임 레벨 중복 방지 (dc_pulse 내부 가드의 2차 방어선)
                    if getattr(self, "_runtime_arc_notified", False):
                        continue
                    self._runtime_arc_notified = True

                    _d = ev.data or {}
                    soft = int(_d.get("run_soft", getattr(ev, "power", 0) or 0))
                    hard = int(_d.get("run_hard", getattr(ev, "voltage", 0) or 0))
                    proc_name = str(
                        getattr(self.process_controller, "current_params", {}).get("process_name")
                        or f"CH{self.ch}"
                    )
                    _el = float(_d.get("elapsed_s", 0.0) or 0.0)
                    _el_txt = f"{int(_el // 60)}분{int(_el % 60):02d}초" if _el >= 60 else f"{_el:.0f}초"
                    _rate = _d.get("rate")
                    _calc = _d.get("calc_rate")
                    _rate_lim = _d.get("rate_limit")
                    _why = ", ".join(
                        w for w, on in (
                            ("아크율", _d.get("by_rate")),
                            ("점화 구간 과다", _d.get("by_ign")),
                            ("증착 구간 과다", _d.get("by_depo")),
                        ) if on
                    ) or "-"
                    msg = (
                        f"⚠️ CH{self.ch} DC Pulse Arc 경고 ({_why})\n"
                        f"공정: {proc_name}\n"
                        f"출력 ON 후 {_el_txt} — 런 누적 Soft {soft} / Hard {hard} (합 {soft + hard})\n"
                        f"점화 {_d.get('ign_total', '-')} (기준 {_d.get('ign_limit', '-')}) / "
                        f"증착 {_d.get('depo_total', '-')} (기준 {_d.get('depo_limit', '-')})\n"
                        f"최근 아크율 장비 {_rate if _rate is not None else '-'}/s, "
                        f"계산 {_calc if _calc is not None else '-'}/s "
                        f"(기준 {_rate_lim}/s x{_d.get('rate_n', '')})\n"
                        f"장비 원시값 SAT={_d.get('raw_soft', '-')} ANT={_d.get('raw_hard', '-')}"
                    )
                    self.append_log(f"DCPulse{self.ch}", msg)
                    with contextlib.suppress(Exception):
                        self._process_monitor.notify_arc_warning(
                            soft_arc=soft,
                            hard_arc=hard,
                            process_name=proc_name,
                        )

                elif k == "command_confirmed":
                    cmd = (ev.cmd or "").upper()

                    # 시작 step은 OUTPUT_ON 확인으로 완료
                    if cmd.startswith("OUTPUT_ON"):
                        self.process_controller.on_dc_pulse_target_reached()

                    # 중간 power 변경 step은 REF_POWER 확인으로 완료
                    elif cmd.startswith("REF_POWER"):
                        self.process_controller.on_dc_pulse_set_confirmed()

                    elif cmd.startswith("OUTPUT_OFF"):
                        self.process_controller.on_dc_pulse_off_finished()

                elif k == "command_failed":
                    why_raw = ev.reason or "unknown"
                    why = str(why_raw).lower()
                    cmd = (ev.cmd or "").upper()

                    self.append_log(f"DCPulse{self.ch}", f"CMD FAIL: {cmd} ({why_raw})")

                    # ✅ OUTPUT_OFF 실패는 별도 안전 경고
                    #    (phase 검사보다 '먼저' — prepare 창 안의 STOP 도 놓치지 않는다)
                    if cmd.startswith("OUTPUT_OFF"):
                        alert = (
                            f"⚠️ CH{self.ch} DC Pulse OUTPUT OFF 실패 - 출력 상태 미확인 "
                            f"(켜져 있을 가능성 있음). 장비 패널의 HV/OUTPUT 상태를 즉시 확인하세요."
                        )

                        self.append_log(f"DCPulse{self.ch}", alert)

                        try:
                            warns = getattr(self, "_run_warnings", None)
                            if isinstance(warns, list):
                                warns.append("DC Pulse OUTPUT OFF 실패(출력 상태 미확인)")
                        except Exception:
                            pass

                        if self.chat:
                            with contextlib.suppress(Exception):
                                self.chat.notify_error_with_src("DCPulse", alert)
                                if hasattr(self.chat, "flush"):
                                    self.chat.flush()

                        self.process_controller.on_power_off_failed(
                            "DCPulse", "DCPULSE_OFF",
                            "OUTPUT_OFF 미확인(출력 상태 미확인)",
                            code=getattr(ev, "code", None) or getattr(ev, "error_code", None),
                            meta={
                                "cmd": cmd,
                                "kind": k,
                                "ch": self.ch,
                                "safety": "output_state_unconfirmed",
                            },
                        )
                        continue

                    # ✅ [C] prepare_and_start 가 직접 False 를 리턴하는 경로는
                    #    cb_dc_pulse_start 가 last_failure 로 이미 보고했다.
                    #    여기서 또 보고하면 "Step 0 UNKNOWN" 으로 덮어써지므로 생략한다.
                    #    ⚠ OUTPUT_OFF 안전 경고는 '위에서' 먼저 처리한다 — 설정 단계 도중
                    #       STOP 이 들어오면 output_off() 가 prepare 창 안에서 실행되므로,
                    #       이 검사가 앞에 있으면 안전 경고가 통째로 사라진다(이중 안전망).
                    if ((ev.data or {}).get("phase") == "prepare"):
                        continue

                    # ✅ 내부 진단/복구용 명령 실패는 공정 실패로 승격하지 않는다.
                    if cmd.startswith("READ_") or cmd == "FAULT_RESET":
                        continue

                    # AUTO_STOP은 진짜 공정 실패 — 챗 카드에 실제 사유(why_raw)를 싣는다
                    if cmd == "AUTO_STOP" or "target_failed" in why:
                        if self.chat:
                            with contextlib.suppress(Exception):
                                if "overcurrent" in why:
                                    _head = f"⚠️ CH{self.ch} DC Pulse 과전류 차단 → 전체 공정 중단"
                                elif "low_current" in why:
                                    _head = f"CH{self.ch} DC Pulse 저전류 감지 → 전체 공정 중단"
                                else:
                                    _head = f"CH{self.ch} DC Pulse 세트포인트 이탈(연속) 또는 P=0W 감지 → 전체 공정 중단"
                                self.chat.notify_error_with_src("DCPulse", f"{_head} | {why_raw}")
                                if hasattr(self.chat, "flush"):
                                    self.chat.flush()

                    self.process_controller.on_dc_pulse_failed(
                        why_raw,
                        code=getattr(ev, "code", None) or getattr(ev, "error_code", None),
                        meta={
                            "cmd": cmd,
                            "kind": k,
                            "ch": self.ch,
                        },
                    )

            except Exception as e:
                # 펌프 루프 자체가 죽지 않도록 방어
                self.append_log(f"DCPulse{self.ch}", f"[pump] 예외 발생: {e!r}")

    async def _pump_oes_events(self) -> None:
        async for ev in self.oes.events():
            try:
                k = getattr(ev, "kind", None)
                if k == "status":
                    self.append_log(f"OES{self.ch}", ev.message or ""); continue
                if k in ("data", "spectrum", "frame"):
                    x = getattr(ev, "x", None)
                    if x is None: x = getattr(ev, "wavelengths", None)
                    if x is None: x = getattr(ev, "lambda_axis", None)

                    y = getattr(ev, "y", None)
                    if y is None: y = getattr(ev, "intensities", None)
                    if y is None: y = getattr(ev, "counts", None)

                    if x is not None and y is not None:
                        x_list = x.tolist() if hasattr(x, "tolist") else list(x)
                        y_list = y.tolist() if hasattr(y, "tolist") else list(y)
                        self._post_update_oes_plot(x_list, y_list)
                    else:
                        self.append_log(f"OES{self.ch}", f"경고: 데이터 필드 없음: kind={k}")
                    continue

                elif k == "finished":
                    # ✅ cb_oes_run()에서 _oes_active=True로 올린 '이번 런'만 처리
                    if not getattr(self, "_oes_active", False):
                        self.append_log(f"OES{self.ch}", "이전 런 잔여 'finished' 이벤트 무시")
                        continue

                    ok = bool(getattr(ev, "success", False))
                    out_csv = getattr(ev, "out_csv", None) or getattr(ev, "csv_path", None)
                    msg = getattr(ev, "message", None) or ("측정 완료" if ok else "measure failed")

                    if ok:
                        if out_csv:
                            self.append_log(f"OES{self.ch}", f"{msg} (csv={out_csv})")
                        else:
                            self.append_log(f"OES{self.ch}", msg)
                        self._oes_active = False
                        self.process_controller.on_oes_ok()
                    else:
                        # 실패면 stderr tail도 남겨서 원인 추적이 가능하게
                        err_tail = getattr(ev, "error", None)
                        if out_csv:
                            self.append_log(f"OES{self.ch}", f"측정 실패: {msg} (csv={out_csv}) → 종료 절차로 전환")
                        else:
                            self.append_log(f"OES{self.ch}", f"측정 실패: {msg} → 종료 절차로 전환")

                        if err_tail:
                            _t = str(err_tail)
                            if len(_t) > 2000:
                                _t = _t[:2000] + "..."
                            self.append_log(f"OES{self.ch}", f"워커 stderr tail:\n{_t}")

                        self._oes_active = False
                        # 실패 시 다음 런에서 init을 다시 시도하도록 캐시 무효화
                        self._oes_initialized = False
                        self.process_controller.on_oes_failed(
                            "OES",
                            msg,
                            meta={
                                "kind": k,
                                "success": ok,
                                "csv": out_csv,
                                "stderr_tail": err_tail,
                                "ch": self.ch,
                            },
                        )
                    continue

                self.append_log(f"OES{self.ch}", f"알 수 없는 이벤트: {ev!r}")
            except Exception as e:
                self.append_log(f"OES{self.ch}", f"이벤트 처리 예외: {e!r}")
                continue

    # ------------------------------------------------------------------
    # 백그라운드 시작/보장
    def _ensure_task_alive(self, name: str, coro_factory: Callable[[], Coroutine[Any, Any, Any]]) -> None:
        """
        ✅ 핵심 구조 변경
        - Pump.*(이벤트 펌프)는 '상주(keep-alive)'로 유지
        - 공정 종료 cleanup에서 cancel 대상으로 넣지 않음(= _bg_tasks에 넣지 않음)

        왜?
        - 기존 구조는 finished 처리 중 _stop_device_watchdogs()에서 _bg_tasks를 대량 cancel하는데,
        이 cancel이 꼬이면 다음 공정 StartAfterPreflight가 생성/스케줄되지 않는 문제가 생김.
        """
        if not hasattr(self, "_keepalive_tasks"):
            self._keepalive_tasks: dict[str, asyncio.Task] = {}

        t = self._keepalive_tasks.get(name)
        if t and not t.done():
            return

        loop = self._loop
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None

        def _create() -> None:
            # ✅ 추가: 예약 실행 시점에 “이미 살아있는 task”가 생겼으면 중복 생성 금지
            exist = self._keepalive_tasks.get(name)
            if exist and not exist.done():
                return
                
            try:
                task = loop.create_task(coro_factory(), name=name)
            except Exception as e:
                tb = "".join(traceback.format_exception(type(e), e, e.__traceback__)).rstrip()
                self.append_log(f"Task{self.ch}", f"[{name}] create_task failed:\n{tb}")
                return

            def _done(tsk: asyncio.Task) -> None:
                # 끝나면 dict에서 제거 (다음 ensure에서 재생성)
                with contextlib.suppress(Exception):
                    if self._keepalive_tasks.get(name) is tsk:
                        self._keepalive_tasks.pop(name, None)
                if tsk.cancelled():
                    return
                with contextlib.suppress(Exception):
                    exc = tsk.exception()
                    if exc:
                        tb2 = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__)).rstrip()
                        self.append_log(f"Task{self.ch}", f"[{name}] crashed:\n{tb2}")

            task.add_done_callback(_done)
            self._keepalive_tasks[name] = task

        if running is loop:
            _create()
        else:
            loop.call_soon_threadsafe(_create)

    def _ensure_background_started(self) -> None:
        # 🔒 실패 등으로 자동 연결 차단 중이면 아무 것도 올리지 않음
        if not getattr(self, "_auto_connect_enabled", True):
            return
        if getattr(self, "_ensuring_bg", False):
            return
        self._ensuring_bg = True
        try:
            self._ensure_devices_started()
            sel = getattr(self, "_run_select", None) or {}

            self._ensure_task_alive("Pump.PC", self._pump_pc_events)
            self._ensure_task_alive(f"Pump.MFC.{self.ch}", self._pump_mfc_events)  # 항상
            self._ensure_task_alive(f"Pump.IG.{self.ch}",  self._pump_ig_events)   # 항상

            if self.rga:
                self._ensure_task_alive(f"Pump.RGA.{self.ch}", self._pump_rga_events)

            # 연속 DC/RF는 PLC 경유 제어라 기존 그대로(변경 없음)
            if self.dc_power:
                self._ensure_task_alive(f"Pump.DC.{self.ch}", self._pump_dc_events)
            if self.dc_power2:
                self._ensure_task_alive(f"Pump.DC2.{self.ch}", self._pump_dc2_events)
            if self.rf_power:
                self._ensure_task_alive(f"Pump.RF.{self.ch}", self._pump_rf_events)

            # 펄스 펌프는 선택된 경우에만
            if self.dc_pulse and sel.get("dc_pulse", False):
                self._ensure_task_alive(f"Pump.DCPulse.{self.ch}", self._pump_dcpulse_events)
            if self.rf_pulse and sel.get("rf_pulse", False):
                self._ensure_task_alive(f"Pump.RFPulse.{self.ch}", self._pump_rfpulse_events)

            self._ensure_task_alive(f"Pump.OES.{self.ch}", self._pump_oes_events)

            self._bg_started = True
        finally:
            self._ensuring_bg = False

    # ──────────────────────────────────────────────────────────────
    # 디바이스 start/connect 보장(중복 호출 안전)
    # ──────────────────────────────────────────────────────────────
    def _ensure_devices_started(self) -> None:
        """MFC/IG는 start(), PLC는 connect()로 워치독/하트비트까지 기동."""
        # ✅ DevStart 태스크가 살아있으면 재생성하지 않음
        t = getattr(self, "_devstart_task", None)
        if isinstance(t, asyncio.Task) and (not t.done()):
            self._devices_started = True
            return

        if getattr(self, "_devices_started", False):
            return

        task = self._spawn_detached(self._start_devices_task(), store=True, name=f"DevStart.CH{self.ch}")
        if task is None:
            # create_task 실패(또는 다른 스레드에서 예약만 된 경우) → 다음 주기에 재시도 가능하게 둠
            self._devices_started = False
            self.append_log("MAIN", "[DevStart] task 생성 실패/지연 → 다음 주기에 재시도")
            return

        self._devstart_task = task
        self._devices_started = True

    async def _start_devices_task(self) -> None:
        # ✅ 개발자 모드: PLC/MFC/IG 자동 연결 생략 (연결 실패·재시도 로그 스팸 방지)
        #    Start 시 preflight는 그대로 동작하므로 시작 흐름 테스트에는 영향 없음
        try:
            from lib import config_common as _cc
            if getattr(_cc, "DEV_MODE", False):
                self.append_log("MAIN", "[DEV] 개발자 모드: 장치 자동 연결 생략")
                return
        except Exception:
            pass

        async def _maybe_start_or_connect(obj, label: str, *, log: bool = True):
            if not obj:
                return
            try:
                if self._is_dev_connected(obj):        # ★ 이미 연결됨
                    if log:
                        self.append_log(label, "already connected → skip")
                    return
                
                meth = getattr(obj, "start", None) or getattr(obj, "connect", None)
                if not callable(meth):
                    if log:
                        self.append_log(label, "start/connect 메서드 없음 → skip")
                    return
                
                # ⬇️ start/connect가 동기(blocking)여도 이벤트루프를 막지 않게: to_thread + timeout
                timeout_s = float(getattr(self.cfg.mod, "DEVICE_START_TIMEOUT_S", 20.0))

                try:
                    # meth() 호출 자체를 백그라운드 스레드에서 수행
                    res = await asyncio.wait_for(asyncio.to_thread(meth), timeout=timeout_s)
                except asyncio.TimeoutError:
                    if log:
                        self.append_log(label, f"{getattr(meth, '__name__', 'start/connect')} timeout({timeout_s}s) → skip")
                    return
                except Exception as e:
                    if log:
                        self.append_log(label, f"{getattr(meth, '__name__', 'start/connect')} 호출 실패: {e!r}")
                    return

                # meth가 coroutine을 “반환”하는 타입이면 여기서 await
                if inspect.isawaitable(res):
                    try:
                        await asyncio.wait_for(res, timeout=timeout_s)
                    except asyncio.TimeoutError:
                        if log:
                            self.append_log(label, f"{getattr(meth, '__name__', 'start/connect')} await timeout({timeout_s}s) → skip")
                        return

                if log:
                    self.append_log(label, f"{getattr(meth, '__name__', 'start/connect')} 호출 완료")

            except Exception as e:
                try:
                    name = meth.__name__  # type: ignore[attr-defined]
                except Exception:
                    name = "start/connect"
                if log:
                    self.append_log(label, f"{name} 실패: {e!r}")

        sel = getattr(self, "_run_select", None) or {}

        # PLC는 공유 → 소유자만 로그 출력 (비소유자는 연결 시도하되 로그 무음)
        await _maybe_start_or_connect(self.plc, "PLC", log=self._owns_plc)

        # 나머지는 기존대로 각 챔버에서 로그 출력
        await _maybe_start_or_connect(self.mfc, "MFC")
        await _maybe_start_or_connect(self.ig,  "IG")

        # 펄스 장비는 '이번 런에서 선택된 경우에만' 연결 시도
        if self.dc_pulse and sel.get("dc_pulse", False):
            await _maybe_start_or_connect(self.dc_pulse, "DCPulse")
        if self.rf_pulse and sel.get("rf_pulse", False):
            await _maybe_start_or_connect(self.rf_pulse, "RFPulse")

    # ------------------------------------------------------------------
    # 표시/입력/상태
    def _display_rf(self, for_p: Optional[float], ref_p: Optional[float]) -> None:
        if for_p is None or ref_p is None:
            self.append_log("MAIN", "for.p/ref.p 비어있음"); return
        self._set("forP_edit", f"{for_p:.2f}")
        self._set("refP_edit", f"{ref_p:.2f}")

    def _display_dc(self, power: Optional[float], voltage: Optional[float], current: Optional[float],
                    *, unit: int = 1) -> None:
        if power is None or voltage is None or current is None:
            self.append_log("MAIN", "P/V/I 비어있음"); return

        # DC2 미도입(=dc_power2 None)이면 기존 단일 표시 그대로 유지 (CH1 DC Pulse 경로 포함)
        if self.dc_power2 is None:
            self._set("Power_edit",   f"{power:.1f}")
            self._set("Voltage_edit", f"{voltage:.1f}")
            self._set("Current_edit", f"{current:.3f}")
            return

        u = 2 if int(unit) == 2 else 1
        self._dc_disp[u] = (float(power), float(voltage), float(current))
        self._render_dc_display()

    def _render_dc_display(self) -> None:
        """DC1|DC2 병기 렌더. 값이 없는 유닛은 '-' 로 표시."""
        d1 = self._dc_disp.get(1)
        d2 = self._dc_disp.get(2)

        def _pair(i: int, fmt: str) -> str:
            a = format(d1[i], fmt) if d1 else "-"
            b = format(d2[i], fmt) if d2 else "-"
            return f"{a}|{b}"

        self._set("Power_edit",   _pair(0, ".0f"))
        self._set("Voltage_edit", _pair(1, ".0f"))
        self._set("Current_edit", _pair(2, ".2f"))

    def _set_pulse_radio(self, leaf: str, checked: bool) -> None:
        """펄스 선택 라디오 세터.
        위젯이 autoExclusive(False) 이고 QButtonGroup 에도 묶여 있지 않으므로
        setChecked(bool) 만으로 켜고 끌 수 있다(둘 다 미선택 상태 유지 가능).
        배타 처리는 _bind_pulse_selector_signals 가 담당한다.
        """
        btn = self._u(leaf)
        if btn is None:
            return
        with contextlib.suppress(Exception):
            btn.setChecked(bool(checked))

    # ── 펄스 선택 라디오: 배타 처리 + 공유 입력칸 라벨 전환 ──
    #  - DC Pulse: 장비 파라미터가 Off Time(µs). 듀티 개념이 없다(매뉴얼 p.29/p.60)
    #  - RF Pulse: CESAR 는 듀티(%)가 장비 파라미터다(사양 4-75)
    _PULSE_LABEL_DC = "DC Pulse Off Time [µs]"
    _PULSE_LABEL_RF = "RF Pulse Duty Cycle [%]"
    _PULSE_LABEL_NONE = "Duty [%] / Off Time [µs]"

    def _sync_pulse_duty_label(self) -> None:
        """현재 선택에 맞춰 공유 입력칸 라벨 문구를 바꾼다. 위젯이 없으면 조용히 통과."""
        with contextlib.suppress(Exception):
            # CH1 은 _alias_leaf 가 dcPulseDutyCycle_label 로 바꿔주고, CH2 는 이 이름 그대로다
            lab = self._u("rfPulseDutyCycle_label")
            if lab is None or not hasattr(lab, "setText"):
                return
            dc_on = bool(getattr(self._u("dcPulsePower_radio"), "isChecked", lambda: False)())
            rf_on = bool(getattr(self._u("rfPulsePower_radio"), "isChecked", lambda: False)())
            if dc_on:
                lab.setText(self._PULSE_LABEL_DC)
            elif rf_on:
                lab.setText(self._PULSE_LABEL_RF)
            else:
                lab.setText(self._PULSE_LABEL_NONE)

    def _bind_pulse_selector_signals(self) -> None:
        """두 라디오의 toggled 에 배타 처리 + 라벨 전환을 연결한다(중복 연결 방지).

        autoExclusive=False 이므로 선택된 라디오를 다시 클릭하면 그대로 해제된다
        (= '둘 다 미선택' 상태를 만들 수 있다). 한쪽이 켜지면 다른 쪽을 끈다.
        """
        if getattr(self, "_pulse_sel_bound", False):
            return

        def _on_toggled(checked: bool, me: str, other: str) -> None:
            if getattr(self, "_pulse_sel_syncing", False):
                return
            self._pulse_sel_syncing = True
            try:
                if checked:
                    with contextlib.suppress(Exception):
                        w = self._u(other)
                        if w is not None and bool(getattr(w, "isChecked", lambda: False)()):
                            w.setChecked(False)
            finally:
                self._pulse_sel_syncing = False
            self._sync_pulse_duty_label()

        n = 0
        for me, other in (("dcPulsePower_radio", "rfPulsePower_radio"),
                          ("rfPulsePower_radio", "dcPulsePower_radio")):
            w = self._u(me)
            sig = getattr(w, "toggled", None) if w is not None else None
            if sig is None:
                continue
            with contextlib.suppress(Exception):
                sig.connect(lambda checked=False, _m=me, _o=other: _on_toggled(checked, _m, _o))
                n += 1
        if n:
            self._pulse_sel_bound = True
        self._sync_pulse_duty_label()

    def _dcp_off_text_for_ui(self, params, freq_txt: str) -> str:
        """레시피 dict → 공유 입력칸에 표시할 DC Pulse Off Time 문자열.
        dc_pulse_off_time 우선, 없으면 레거시 dc_pulse_duty_cycle 을 환산한다."""
        raw = str(params.get("dc_pulse_off_time", "") or "").strip()
        if raw:
            if raw.upper() == "DC":
                return "DC"
            try:
                return f"{float(raw):.1f}"
            except Exception:
                return raw
        legacy = str(params.get("dc_pulse_duty_cycle") or params.get("dc_pulse_duty") or "").strip()
        if not legacy:
            return ""
        try:
            f = float(str(freq_txt).strip())
            if f > 0:
                return f"{_dcp_duty_to_off(f, float(legacy)):.1f}"
        except Exception:
            pass
        return ""

    def _rfp_freq_max_khz(self) -> float:
        """RF Pulse 주파수 상한 [kHz]. CESAR 사양 3-5 = 30 kHz (설정으로 조정 가능)."""
        try:
            hz = float(self.cfg._get("RFPULSE_FREQ_MAX_HZ", 30000.0))
        except Exception:
            hz = 30000.0
        return (hz if hz > 0 else 30000.0) / 1000.0

    def _parse_dcp_off_time_input(self, txt: Optional[str], freq_khz):
        """공유 입력칸의 DC Pulse Off Time 입력을 파싱한다.

        반환: None(공란=유지) / "DC"(DC 모드) / float(us) / _DCP_OFF_INVALID(검증 실패)
        매뉴얼 품기28-EPPEP102-V08 p.12/13: Off Time 은 1.0 ~ min(10.0, 400/f_kHz) us.
        """
        sv = str(txt or "").strip()
        if sv == "":
            return None
        if sv.upper() == "DC":
            return "DC"
        try:
            v = round(float(sv), 1)
        except Exception:
            self._post_warning(
                "입력값 확인",
                "DC-Pulse Off Time 은 숫자(µs) 또는 'DC' 여야 합니다.\n"
                "공란이면 장비 현재값을 유지합니다."
            )
            return _DCP_OFF_INVALID

        _max = _dcp_max_off(float(freq_khz)) if freq_khz else 10.0
        if not (1.0 <= v <= _max):
            _fx = f"{float(freq_khz):g}kHz 기준 " if freq_khz else "(주파수 공란 → 절대 상한) "
            self._post_warning(
                "입력값 확인",
                f"DC-Pulse Off Time {v:.1f}µs 는 허용 범위 밖입니다.\n"
                f"{_fx}1.0 ~ {_max:.1f}µs (매뉴얼 p.13 그림3: 상한 = min(10.0, 400/f))"
            )
            return _DCP_OFF_INVALID
        return v

    @staticmethod
    def _pulse_endpoint_of(dev) -> Optional[str]:
        """펄스 드라이버의 실효 엔드포인트 'host:port'. 해석 실패 시 None(가드는 fail-open)."""
        try:
            fn = getattr(dev, "_resolve_endpoint", None)
            if callable(fn):
                host, port = fn()
                return f"{str(host).strip()}:{int(port)}"
        except Exception:
            pass
        return None

    def _on_process_status_changed(self, running: bool) -> None:
        # ✅ 런 단위 MFC 사용 등록/해제(시작 클릭 직후 ~ 종료 절차 끝). 공유 MFC 의 전체 정리
        #    (대기열 폐기/상태 초기화/연결 종료)는 다른 주체가 이 등록을 보고 미룬다.
        with contextlib.suppress(Exception):
            if running:
                runtime_state.begin_run_use(self._mfc_run_owner(), [mfc_resource_key(self.mfc)])
            else:
                runtime_state.end_run_use(self._mfc_run_owner())

        # ✅ 공정 종료 시 이 챔버가 점유한 펄스 엔드포인트 클레임을 일괄 해제
        #    (정상/실패/중단/preflight 실패 모두 이 함수를 지나므로 해제 누락 불가)
        if not running:
            with contextlib.suppress(Exception):
                runtime_state.release_pulse_endpoints(self.ch)

        # ✅ Start/Stop 버튼은 '상태와 무관하게 항상 활성화' (사용자 요구)
        b_start = self._u("Start_button"); b_stop = self._u("Stop_button")
        if b_start:
            with contextlib.suppress(Exception):
                b_start.setEnabled(True)
        if b_stop:
            with contextlib.suppress(Exception):
                b_stop.setEnabled(True)

        # ★ PLC 소유권 콜백은 running 값이 실제로 바뀐 경우에만 호출
        prev = getattr(self, "_last_running_state", None)
        if prev is None or prev != running:
            cb = getattr(self, "_notify_plc_owner", None)
            if callable(cb):
                try:
                    cb(self.ch if running else None)
                except Exception:
                    pass

        self._last_running_state = running

    # === 외부 공개: 현재 챔버 공정 실행 여부 ===
    @property
    def is_running(self) -> bool:
        try:
            return bool(self.process_controller.is_running)
        except Exception:
            return False

    @property
    def is_busy(self) -> bool:
        """외부 감시용: START enqueue ~ 큐 완주/UI 정리 완료까지 True.
        is_running(process_controller 기준)과 달리 프리플라이트·Chuck 이동·
        큐 행 사이 구간에서도 True 를 유지한다."""
        if bool(getattr(self, "_runner_cmd_start_enqueued", False)):
            return True
        if str(getattr(self, "_runner_state", "IDLE")) != "IDLE":
            return True
        try:
            return bool(self.process_controller.is_running)
        except Exception:
            return False

    def _apply_process_state_message(self, message: str) -> None:
        if getattr(self, "_last_state_text", None) == message:
            return
        self._last_state_text = message
        if self._w_state:
            self._w_state.setPlainText(message)

    def _fmt_hms(self, seconds: float) -> str:
        if seconds < 0:
            seconds = 0
        s = int(seconds)
        h, m, sec = s // 3600, (s % 3600) // 60, s % 60
        return f"{h:02d}:{m:02d}:{sec:02d}"

    def _set_state_text(self, text: str) -> None:
        self._last_state_text = str(text)
        if self._w_state:
            try:
                self._w_state.setPlainText(self._last_state_text)
            except Exception:
                pass

    # ------------------------------------------------------------------
    # 파일 로딩 / UI 반영
    def _connect_my_buttons(self) -> None:
        if not self._has_ui():
            self._set_default_ui_values()  # 필요 없으면 생략 가능
            return

        btn = self._u("Start_button")
        if btn: btn.clicked.connect(self._handle_start_clicked)

        btn = self._u("Stop_button")
        if btn: btn.clicked.connect(self._handle_stop_clicked)

        btn = self._u("processList_button")
        if btn:
            btn.clicked.connect(lambda: self._spawn_detached(self._handle_process_list_clicked_async()))

        if self._w_log:
            self._w_log.setMaximumBlockCount(2000)

        # ✅ Dep.Rate / Thickness 입력 시 Process Time 자동계산
        dep_w   = self._u("depRate_edit")
        thick_w = self._u("thickness_edit")
        if dep_w:
            dep_w.textChanged.connect(self._recalc_process_time)
        if thick_w:
            thick_w.textChanged.connect(self._recalc_process_time)

        self._set_default_ui_values()

    def _recalc_process_time(self) -> None:
        """Dep.Rate 또는 Thickness 변경 시 Process Time 자동계산.
        Process Time 칸이 비었거나 0 이하이거나, 프로그램이 마지막으로 넣은 글자(_pt_auto_text)일 때만 계산값을 넣는다
        — 사람이 직접 넣은 값은 덮어쓰지 않는다."""
        try:
            dep   = float(self._get_text("depRate_edit")   or 0)
            thick = float(self._get_text("thickness_edit") or 0)
            if dep > 0 and thick > 0:
                t_min = thick / dep / 60.0
                # 시그널 루프 방지: processTime_edit 값이 이미 같으면 갱신 안 함
                current = self._get_text("processTime_edit")
                new_val = f"{t_min:.3f}"
                try:
                    _empty = (not current) or float(current) <= 0
                except Exception:
                    _empty = False
                if not (_empty or current == getattr(self, "_pt_auto_text", None)):
                    return
                if current != new_val:
                    self._set("processTime_edit", new_val)
                self._pt_auto_text = new_val
        except Exception:
            pass

    def _reject_process_list_if_busy(self, file_path: str) -> bool:
        """공정 중·프리플라이트·큐 진행 중(is_busy)이면 고른 레시피를 적용하지 않고 True."""
        try:
            busy = bool(self.is_busy)
        except Exception:
            busy = False
        if busy:
            msg = f"CH{self.ch} 공정 진행 중이라 고른 레시피를 적용하지 않습니다: {file_path}"
            self.append_log("File", msg)
            with contextlib.suppress(Exception):
                self._post_warning("레시피 적용 안 함", msg)
        return busy

    async def _handle_process_list_clicked_async(self) -> None:
        start_dir = (
            getattr(self, "_last_process_list_dir", "")
            or str(self.cfg._get("PROCESS_LIST_START_DIR", r"\\VanaM_NAS\VanaM_toShare"))
        )

        file_path = await self._aopen_file(
            caption=f"CH{self.ch} 프로세스 리스트 파일 선택",
            start_dir=start_dir,
            name_filter="Recipe Files (*.csv *.xlsx);;CSV Files (*.csv);;Excel Files (*.xlsx);;All Files (*)"
        )

        if file_path is None:
            return  # 같은 창이 이미 떠 있음(util/file_pick.py 가 로그를 남김) — 아무것도 하지 않는다

        if file_path:
            with contextlib.suppress(Exception):
                self._last_process_list_dir = str(Path(file_path).parent)

        if not file_path:
            self.append_log("File", "파일 선택 취소")
            return

        self.append_log("File", f"선택된 파일: {file_path}")

        # 창이 떠 있는 사이 로봇 등이 공정을 시작했으면 레시피 목록을 덮어쓰지 않는다
        if self._reject_process_list_if_busy(file_path):
            return

        # ✅ NAS 파일 open을 NAS 전용 실행기(util/nas_io.py)로 분리 (CSV / XLSX 겸용)
        def _load_csv_rows():
            rows = []
            row_nos: list[int] = []          # 각 행의 원래 행 번호(헤더=1행)
            blank = 0

            def _push(row: dict, lineno: int):
                name = (str(row.get('Process_name') or row.get('#') or '').strip()
                        or f"공정 {len(rows)+1}")
                row['Process_name'] = name
                rows.append(row)
                row_nos.append(int(lineno))

            if str(file_path).lower().endswith(".xlsx"):
                # ── Excel 레시피: 1행=헤더, 이후 행=공정 (첫 번째 시트만 사용, '범례' 등 추가 시트 무시) ──
                from openpyxl import load_workbook
                wb = load_workbook(file_path, read_only=True, data_only=True)
                try:
                    ws = wb.worksheets[0]
                    it = ws.iter_rows(values_only=True)
                    header = [str(h).strip() if h is not None else "" for h in next(it, [])]
                    for lineno, vals in enumerate(it, start=2):
                        row = {}
                        empty = True
                        for h, v in zip(header, vals):
                            if not h:
                                continue
                            s = "" if v is None else str(v).strip()
                            if s:
                                empty = False
                            row[h] = s
                        if not empty:
                            _push(row, lineno)
                finally:
                    wb.close()
            else:
                with open(file_path, mode='r', encoding='utf-8-sig', newline='') as csvfile:
                    reader = csv.DictReader(csvfile)
                    for lineno, row in enumerate(reader, start=2):
                        # ✅ 쉼표만 있는 행(모든 칸이 빈 행)은 공정이 아니다 — 큐에 넣지 않는다
                        if _is_blank_recipe_row(row):
                            blank += 1
                            continue
                        _push(row, lineno)
            return rows, row_nos, blank

        try:
            rows, _row_nos, _blank = await nas_io.run_nas(_load_csv_rows, timeout=30.0)
        except nas_io.NasBusyError as e:
            self.append_log("File", f"CSV 로드 실패 — {e}: {file_path}")
            return
        except asyncio.TimeoutError:
            self.append_log("File", f"CSV 로드 30초 timeout (NAS 응답 지연): {file_path}")
            return
        except Exception as e:
            self.append_log("File", f"파일 처리 오류: {e}")
            return

        if _blank:
            self.append_log("File", f"빈 행 {_blank}개 건너뜀 (모든 칸이 빈 행)")

        _raw_errs = self._validate_raw_rows(list(rows or []), row_numbers=_row_nos)
        if _raw_errs:
            self.append_log("File", f"레시피 오류 {len(_raw_errs)}건:\n - " + "\n - ".join(_raw_errs))
            self._post_warning(
                "레시피 오류",
                f"레시피 오류 {len(_raw_errs)}건:\n" + "\n".join(f"- {e}" for e in _raw_errs),
            )
            return

        # 읽는 동안(최대 30초) 공정이 시작됐을 수도 있다 — 적용 직전에 한 번 더 확인
        if self._reject_process_list_if_busy(file_path):
            return

        self.process_queue = [cast(RawParams, r) for r in rows]
        self.current_process_index = -1
        if not self.process_queue:
            self.append_log("File", "파일에 공정이 없습니다.")
            return

        self.append_log("File", f"총 {len(self.process_queue)}개 공정 읽음.")
        self._update_ui_from_params(self.process_queue[0])

    def _update_ui_from_params(self, params: RawParams) -> None:
        if self._w_log:
            if getattr(self, "process_queue", None):
                total = len(self.process_queue); current = getattr(self, "current_process_index", -1) + 1
                self.append_log("UI", f"[CH{self.ch}] 자동 공정 ({current}/{total}) 준비: '{params.get('Process_name','')}'")
            else:
                self.append_log("UI", f"[CH{self.ch}] 단일 공정 UI 업데이트: '{params.get('process_note','')}'")

        _set = self._set

        # ✅ CH1/CH2 가 같은 T/F 해석을 쓰도록 공용 헬퍼
        def _is_true(v) -> bool:
            return str(v).strip().upper() in ("T", "TRUE", "1", "Y", "YES")

        # --- Pulse UI ---
        if self.ch == 1:
            # ✅ CH1: Pulse 입력(Edit/Freq/Duty)은 dcPulse* 1세트를 공용으로 사용한다.
            #    RF/DC 선택은 라디오(rfPulsePower_radio / dcPulsePower_radio)로 표시한다.
            use_rf_flag = _is_true(params.get("use_rf_pulse", "F"))
            use_dc_flag = _is_true(params.get("use_dc_pulse", "F"))

            rf_power = params.get("rf_pulse_power", "0")
            rf_freq  = str(params.get("rf_pulse_freq", "")).strip()
            rf_duty  = str(params.get("rf_pulse_duty_cycle") or params.get("rf_pulse_duty") or "").strip()

            dc_power = params.get("dc_pulse_power", "0")
            dc_freq  = str(params.get("dc_pulse_freq", "")).strip()
            # ✅ DC 는 공유 입력칸에 Off Time(us)을 표시한다(레거시 duty 만 있으면 환산).
            dc_duty  = self._dcp_off_text_for_ui(params, dc_freq)

            # ✅ 표시 판정은 use_*_pulse 만 따른다(값 기반 승격 없음)
            #    ⚠ RF/DC 동시 선택은 Start 시 거부된다(같은 시리얼 포트, 입력칸 공유)
            self._set_pulse_radio("rfPulsePower_radio", use_rf_flag)
            self._set_pulse_radio("dcPulsePower_radio", use_dc_flag)
            if use_rf_flag and use_dc_flag:
                self.append_log("UI", "[CH1] RF/DC Pulse 동시 지정 레시피 → Start 시 거부됨")

            if use_rf_flag:
                power, freq, duty = rf_power, rf_freq, rf_duty
            elif use_dc_flag:
                power, freq, duty = dc_power, dc_freq, dc_duty
            else:
                power, freq, duty = "0", "", ""

            _set("dcPulsePower_edit", power)
            _set("dcPulseFreq_edit",      "" if str(freq).strip() in ("", "0", "nan") else str(freq).strip())
            _set("dcPulseDutyCycle_edit", "" if str(duty).strip() in ("", "0", "nan") else str(duty).strip())

        else:
            # CH2: 입력칸은 rfPulse* 1세트를 RF/DC 공유(CH1과 동일 UX), 선택은 라디오로 표시
            use_rfp = _is_true(params.get('use_rf_pulse', 'F'))
            use_dcp = _is_true(params.get('use_dc_pulse', 'F'))
            self._set_pulse_radio("rfPulsePower_radio", use_rfp)
            self._set_pulse_radio("dcPulsePower_radio", use_dcp)
            if use_rfp and use_dcp:
                self.append_log("UI", "[CH2] RF/DC Pulse 동시 지정 레시피 → Start 시 거부됨")

            if use_rfp:
                pw  = str(params.get('rf_pulse_power', '0'))
                frq = str(params.get('rf_pulse_freq', '')).strip()
                dty = str(params.get('rf_pulse_duty_cycle') or params.get('rf_pulse_duty') or '').strip()
            elif use_dcp:
                pw  = str(params.get('dc_pulse_power', '0'))
                frq = str(params.get('dc_pulse_freq', '')).strip()
                # ✅ DC 는 공유 입력칸에 Off Time(us)을 표시한다(레거시 duty 만 있으면 환산).
                dty = self._dcp_off_text_for_ui(params, frq)
            else:
                pw, frq, dty = "0", "", ""

            _set("rfPulsePower_edit",     pw)
            _set("rfPulseFreq_edit",      '' if frq in ('', '0') else frq)
            _set("rfPulseDutyCycle_edit", '' if dty in ('', '0') else dty)

        # ✅ 라디오 세팅 후 공유 입력칸 라벨을 현재 선택에 맞춘다
        self._bind_pulse_selector_signals()
        self._sync_pulse_duty_label()

        # DC-Power
        _set("dcPower_checkbox", params.get('use_dc_power', 'F') == 'T')
        _set("dcPower_edit", params.get('dc_power', '0'))
        _set("dcPower2_checkbox", params.get('use_dc_power2', 'F') == 'T')
        _set("dcPower2_edit", params.get('dc_power2', '0'))

        # RF-Power
        _set("rfPower_checkbox", params.get('use_rf_power', 'F') == 'T')
        _set("rfPower_edit",     params.get('rf_power', '0'))
        
        # ✅ Integration Time 입력칸을 'Process Name' 입력으로 재활용
        #    (CSV 자동 공정: Process_name 표시 / UI 수동 공정: 사용자가 입력)
        _set("integrationTime_edit", params.get('Process_name', params.get('process_note', '')))
        _set("arFlow_edit", params.get('Ar_flow', '0'))
        _set("o2Flow_edit", params.get('O2_flow', '0'))
        _set("n2Flow_edit", params.get('N2_flow', '0'))
        _set("workingPressure_edit", params.get('working_pressure', '0'))
        _set("basePressure_edit", params.get('base_pressure', '0'))
        _set("shutterDelay_edit", params.get('shutter_delay', '0'))

        # ✅ dep.rate: CSV 헤더가 "dep.rate"(점) 또는 "dep_rate"(밑줄) 둘 다 지원
        _dep_rate_val = str(params.get('dep_rate', '') or params.get('dep.rate', '') or '')
        _set("depRate_edit",   _dep_rate_val)
        _set("thickness_edit", str(params.get('thickness', '') or ''))
        # ✅ processTime_edit: 행에 값이 있으면 그 값(입력한 값 취급), 없으면 칸을 비우고 dep_rate·thickness 계산값
        #    (화면 표시가 실제로 쓰는 시간과 같게 — 직전 칸에 사람이 넣은 값이 남아 있지 않게)
        _pt = params.get('process_time', 0)
        if float(_pt or 0) > 0:
            _set("processTime_edit", _pt)
        else:
            _set("processTime_edit", "")
            self._recalc_process_time()
        # 두께 모니터 사용(use_thickness) — CH2 두께 패널 체크박스(없으면 무시)
        _set("useThickness_checkbox", _is_true(params.get('use_thickness', 'F')))

        _set("G1_checkbox", params.get('gun1', 'F') == 'T')
        _set("G2_checkbox", params.get('gun2', 'F') == 'T')
        _set("G3_checkbox", params.get('gun3', 'F') == 'T')
        _set("Ar_checkbox", params.get('Ar', 'F') == 'T')
        _set("O2_checkbox", params.get('O2', 'F') == 'T')
        _set("N2_checkbox", params.get('N2', 'F') == 'T')
        _set("mainShutter_checkbox", params.get('main_shutter', 'F') == 'T')
        _set("powerSelect_checkbox", params.get('power_select', 'F') == 'T')

        # ---- CH1: 단일 타겟 위젯에 한 번만 세팅 ----
        if self.ch == 1:
            name = str(params.get('G1 Target', '')).strip()
            _set("g1Target_name", name)
            if not name:
                asyncio.ensure_future(self._load_gun_targets())
        else:
            _set("g1Target_name", str(params.get('G1 Target', '')).strip())
            _set("g2Target_name", str(params.get('G2 Target', '')).strip())
            _set("g3Target_name", str(params.get('G3 Target', '')).strip())
            if not any([
                str(params.get('G1 Target', '')).strip(),
                str(params.get('G2 Target', '')).strip(),
                str(params.get('G3 Target', '')).strip(),
            ]):
                asyncio.ensure_future(self._load_gun_targets())

    def _set(self, leaf: str, v: Any) -> None:
        w = self._u(leaf)
        if w is None:
            return
        try:
            if hasattr(w, "setChecked"):
                w.setChecked(bool(v))
                return

            if hasattr(w, "setValue"):
                try:
                    w.setValue(v if isinstance(v, (int, float)) else float(str(v)))
                except Exception:
                    pass
                else:
                    return

            s = str(v)
            if hasattr(w, "setPlainText"):
                w.setPlainText(s)
                return
            if hasattr(w, "setText"):
                w.setText(s)
                return
        except Exception as e:
            self.append_log("UI", f"_set('{leaf}') 실패: {e!r}")

    # ✅ Gate(밸브) 인터락: 시작하려는 챔버의 Gate가 CLOSED인지 확인
    async def _check_gate_closed_before_start(self) -> bool:
        """
        Gate lamp 기준 상태 판정.
        - closed: CLOSE_LAMP=True & OPEN_LAMP=False
        - open  : OPEN_LAMP=True  & CLOSE_LAMP=False
        - moving_or_unknown: 둘 다 False
        - invalid_both_true: 둘 다 True (배선/맵/PLC 로직 이상 가능)

        시작 조건:
        - 'closed'일 때만 True
        - 그 외는 모두 False(시작 차단)
        """
        self._gate_fail_reason: str = "unknown"

        if not getattr(self, "plc", None):
            self._gate_fail_reason = "PLC 연결 없음"
            self.append_log("MAIN", f"[CH{self.ch}] PLC 없음 → Gate 상태 확인 불가 → 시작 차단")
            return False

        ch = int(getattr(self, "ch", 0) or 0)
        if ch not in (1, 2):
            self._gate_fail_reason = f"잘못된 CH 번호 ({ch})"
            self.append_log("MAIN", f"[CH{self.ch}] 잘못된 CH={ch} → 시작 차단")
            return False

        open_key = f"G_V_{ch}_OPEN_LAMP"
        close_key = f"G_V_{ch}_CLOSE_LAMP"

        gate_retry_count = int(self.cfg._get("CHAMBER_GATE_RECHECK_COUNT", 5))
        gate_read_timeout_s = float(self.cfg._get("CHAMBER_GATE_READ_TIMEOUT_S", 0.6))
        gate_retry_interval_s = float(self.cfg._get("CHAMBER_GATE_RECHECK_INTERVAL_S", 0.2))

        # (선택) 전이 상태(moving)일 때 잠깐만 재확인(짧게)
        for _ in range(gate_retry_count):  # 최대 gate_retry_count 회 재시도
            try:
                open_lamp = await asyncio.wait_for(self.plc.read_bit(open_key), timeout=gate_read_timeout_s)
                close_lamp = await asyncio.wait_for(self.plc.read_bit(close_key), timeout=gate_read_timeout_s)
                open_lamp = bool(open_lamp)
                close_lamp = bool(close_lamp)

            except KeyError as e:
                self._gate_fail_reason = f"PLC 주소맵 키 없음 ({e})"
                self.append_log("MAIN", f"[CH{self.ch}] PLC 주소맵에 gate lamp 키 없음: {e} → 시작 차단")
                return False
            except Exception as e:
                self.append_log("MAIN", f"[CH{self.ch}] Gate lamp 읽기 실패: {type(e).__name__}: {e} → 재시도 중")
                await asyncio.sleep(gate_retry_interval_s)
                continue

            if close_lamp and (not open_lamp):
                # ✅ 정상: CLOSED
                return True

            if open_lamp and (not close_lamp):
                # ❌ OPEN
                self._gate_fail_reason = "Gate OPEN 상태"
                self.append_log("MAIN", f"[CH{self.ch}] Gate 상태=OPEN (open={open_lamp}, close={close_lamp})")
                return False

            if open_lamp and close_lamp:
                # ❌ 비정상(둘 다 TRUE)
                self._gate_fail_reason = "Gate lamp 이상 (OPEN/CLOSE 모두 True)"
                self.append_log("MAIN", f"[CH{self.ch}] Gate lamp 이상(OPEN/CLOSE 모두 TRUE) (open={open_lamp}, close={close_lamp})")
                return False

            # 둘 다 False면 moving/unknown → 잠깐 기다렸다가 재확인
            await asyncio.sleep(gate_retry_interval_s)

        self._gate_fail_reason = "Gate 이동 중 / 상태 불명 (재시도 초과)"
        self.append_log("MAIN", f"[CH{self.ch}] Gate 상태=moving_or_unknown (OPEN/CLOSE 모두 FALSE) → 시작 차단")
        return False

    async def _check_main_valve_open_before_start(self) -> bool:
        """
        Main Valve 열림 여부 판정 (PLC 미수정 — 프로그램에서 재구성).
        래더상 M_V_OUT = M_V_SW AND M_V_인터락 (일반 코일)이므로,
        두 코일을 읽어 둘 다 True면 실제 밸브 OUT=True(열림)와 동일하다.
        인터락 조건: AIR · GAUGE_A · ROTARY_PUMP · FORELINE · TURBO_START · /VENT
        → 둘 다 True면 '터보 가동 + 벤트 아님 + 압력 낮음'까지 함께 보장.

        시작 조건:
        - sw=True & interlock=True 일 때만 True (그 외 시작 차단)
        """
        self._mv_fail_reason: str = "unknown"

        if not getattr(self, "plc", None):
            self._mv_fail_reason = "PLC 연결 없음"
            self.append_log("MAIN", f"[CH{self.ch}] PLC 없음 → Main Valve 상태 확인 불가 → 시작 차단")
            return False

        ch = int(getattr(self, "ch", 0) or 0)
        if ch not in (1, 2):
            self._mv_fail_reason = f"잘못된 CH 번호 ({ch})"
            self.append_log("MAIN", f"[CH{self.ch}] 잘못된 CH={ch} → 시작 차단")
            return False

        sw_key = f"M_V_{ch}_SW"
        itlk_key = f"M_V_{ch}_인터락"

        mv_retry_count = int(self.cfg._get("CHAMBER_MAINVALVE_RECHECK_COUNT", 5))
        mv_read_timeout_s = float(self.cfg._get("CHAMBER_MAINVALVE_READ_TIMEOUT_S", 0.6))
        mv_retry_interval_s = float(self.cfg._get("CHAMBER_MAINVALVE_RECHECK_INTERVAL_S", 0.2))

        last_sw = False
        last_itlk = False

        for _ in range(mv_retry_count):
            try:
                sw = await asyncio.wait_for(self.plc.read_bit(sw_key), timeout=mv_read_timeout_s)
                itlk = await asyncio.wait_for(self.plc.read_bit(itlk_key), timeout=mv_read_timeout_s)
                sw = bool(sw)
                itlk = bool(itlk)
            except KeyError as e:
                self._mv_fail_reason = f"PLC 주소맵 키 없음 ({e})"
                self.append_log("MAIN", f"[CH{self.ch}] PLC 주소맵에 Main Valve 키 없음: {e} → 시작 차단")
                return False
            except Exception as e:
                self.append_log("MAIN", f"[CH{self.ch}] Main Valve 읽기 실패: {type(e).__name__}: {e} → 재시도 중")
                await asyncio.sleep(mv_retry_interval_s)
                continue

            if sw and itlk:
                # ✅ M_V_OUT = SW AND 인터락 = True → Main Valve 열림
                return True

            last_sw, last_itlk = sw, itlk
            # 아직 열림 아님(전이 중일 수 있음) → 잠깐 후 재확인
            await asyncio.sleep(mv_retry_interval_s)

        if not last_itlk:
            self._mv_fail_reason = "Main Valve 인터락 불충족 (벤트 상태이거나 터보/러프펌프/압력 조건 미충족)"
        elif not last_sw:
            self._mv_fail_reason = "Main Valve가 열려있지 않음 (인터락 충족, 밸브 미개방)"
        else:
            self._mv_fail_reason = "Main Valve 상태 불명"
        self.append_log("MAIN", f"[CH{self.ch}] Main Valve 미개방 (sw={last_sw}, interlock={last_itlk}) → 시작 차단")
        return False
    
    async def _pulse_reconnect_safe(
        self,
        dev: Any,
        label: str,
        host: str,
        port: int,
        *,
        timeout_s: float | None = None,
    ) -> None:
        """
        STOP 직후 다음 런에서 pulse reconnect 중 내부 watchdog cancel이
        CancelledError로 새는 경우를 '조용한 stage cancel'이 아니라
        '명시적인 reconnect 실패'로 바꿔준다.
        """
        if timeout_s is None:
            timeout_s = float(self.cfg._get("CHAMBER_PULSE_RECONNECT_TIMEOUT_S", 2.0))

        if not dev or not hasattr(dev, "set_endpoint_reconnect"):
            return

        try:
            self.append_log("MAIN", f"[Runner] {label} reconnect 시작: {host}:{port}")
            await asyncio.wait_for(dev.set_endpoint_reconnect(host, port), timeout=timeout_s)
            self.append_log("MAIN", f"[Runner] {label} reconnect 완료")
        except asyncio.TimeoutError:
            raise RuntimeError(f"{label} reconnect timeout({timeout_s:.1f}s)")
        except asyncio.CancelledError:
            # STOP / stage-switch로 의도적으로 취소된 경우는 그대로 올려보낸다.
            if getattr(self, "_expected_stage_cancel_task", None) is asyncio.current_task():
                raise

            self.append_log(
                "MAIN",
                f"[Runner] {label} reconnect 중 예상치 못한 CancelledError 발생"
            )
            raise RuntimeError(f"{label} reconnect cancelled unexpectedly")
        except Exception as e:
            raise RuntimeError(f"{label} reconnect failed: {e!r}")

    async def _start_after_preflight(self, params: NormParams, run_gen: int) -> None:
        try:
            # ✅ 더 최신 Start가 들어오면(세대 불일치) 이 태스크는 조용히 종료
            if int(getattr(self, "_active_run_gen", 0)) != int(run_gen):
                return

            # ✅ 이전 런 cleanup 제한 플래그를 클리어 (정상 종료 후 다음 런 시작을 위해)
            self._pending_device_cleanup = False

            # ------------------------------------------------------------
            # TEST MODE : preflight/인터락/chuck/장비연결 전부 스킵
            # ------------------------------------------------------------
            if bool(params.get("test_mode", False)):
                # ✅ TEST MODE에서는 장비 자동연결/워치독을 절대 올리지 않음
                self._auto_connect_enabled = False
                self._run_select = None

                time_str = str(params.get("time", "")).strip()
                dur_s = float(params.get("test_duration_sec", 0.0) or 0.0)

                if dur_s <= 0 and time_str:
                    dur_s = self._parse_duration_seconds(time_str.lower())
                    params["test_duration_sec"] = dur_s

                if dur_s <= 0:
                    try:
                        dur_s = float(params.get("process_time", 0.0)) * 60.0
                    except Exception:
                        dur_s = 0.0

                dur_s = max(1.0, float(dur_s))

                # ✅ 카드/로그용 분 단위
                params.setdefault("process_time", round(dur_s / 60.0, 3))
                params.setdefault("process_note", params.get("Process_name") or "TEST")

                note = params.get("process_note") or "TEST"
                self.append_log("MAIN", f"[TEST MODE] '{note}' 장비 제어 스킵 / {dur_s:.1f}s 시뮬레이션")
                self._host_report_start(True, f"TEST MODE: {time_str or f'{dur_s:.0f}s'}")

                # ✅ 상태 RUNNING (UI/상태/구글챗 흐름은 정상 공정과 동일)
                self._on_process_status_changed(True)

                # ✅ 더 최신 Start가 들어오면(세대 불일치) start_process 호출 금지
                if int(getattr(self, "_active_run_gen", 0)) != int(run_gen):
                    return

                # ✅ 핵심: ProcessController가 TEST MODE(DELAY) 시퀀스로 실행
                self.process_controller.start_process(params)
                return
            # ------------------------------------------------------------
            
            # ✅ REAL MODE부터 여기서 장비 연결/백그라운드 허용
            self._auto_connect_enabled = True

            # ✅ 이번 런에서 실제로 사용할 펄스만 표시(IG/MFC는 항상 연결이므로 제외)
            #    판정 기준은 use_*_pulse 뿐이다. 값(power/freq/duty)으로 추정하지 않는다.
            use_rf_pulse = bool(params.get("use_rf_pulse", False)) and self.supports_rf_pulse
            use_dc_pulse = bool(params.get("use_dc_pulse", False)) and self.supports_dc_pulse

            self._run_select = {
                "dc_pulse": use_dc_pulse,
                "rf_pulse": use_rf_pulse,
            }

            # ✅ [FIX] 공유 엔드포인트 가드를 reconnect/background start보다 '먼저' 수행.
            #    (기존: reconnect → bg start → claim 순서라, 거부 직전에 이미 MOXA 세션을
            #     건드려 다른 챔버의 정상 연결을 흔들 수 있었음)
            # 공유 펄스 장비 가드: '같은 엔드포인트'를 다른 챔버가 사용 중이면 시작 거부
            #    - 엔드포인트가 다르면(향후 장비 증설) 동시 실행 허용
            #    - 같은 챔버의 재클레임은 허용, 해석 실패 시 가드 스킵(fail-open)
            #    - 해제는 _on_process_status_changed(False)에서 일괄 수행
            _pulse_claims: list[tuple[str, str]] = []
            if use_dc_pulse and self.dc_pulse:
                _ep = self._pulse_endpoint_of(self.dc_pulse)
                if _ep:
                    _pulse_claims.append(("DC-Pulse", _ep))
            if use_rf_pulse and self.rf_pulse:
                _ep = self._pulse_endpoint_of(self.rf_pulse)
                if _ep:
                    _pulse_claims.append(("RF-Pulse", _ep))
            for _kind_nm, _ep in _pulse_claims:
                _ok_claim, _owner = runtime_state.claim_pulse_endpoint(_ep, _kind_nm, self.ch)
                if not _ok_claim:
                    _o_ch = _owner.get("ch") if isinstance(_owner, dict) else "?"
                    _o_kind = _owner.get("kind") if isinstance(_owner, dict) else "?"
                    _msg = f"{_kind_nm} 시작 불가: 동일 주소({_ep}) 장비를 CH{_o_ch}({_o_kind}) 공정이 사용 중입니다."
                    self.append_log("MAIN", _msg)
                    self._post_warning("공유 장비 사용 중", _msg)
                    with contextlib.suppress(Exception):
                        self._host_report_start(False, _msg)
                    with contextlib.suppress(Exception):
                        runtime_state.set_error("chamber", self.ch, _msg)
                        runtime_state.mark_finished("chamber", self.ch)
                    self._on_process_status_changed(False)   # ← 부분 클레임도 여기서 해제됨
                    return

            # ✅ Pulse는 각 장비의 "자기 포트" 설정을 그대로 사용한다. (덮어쓰기 금지)
            # - DC Pulse  : cfg.DCPULSE_TCP
            # - RF Pulse  : RFPulseAsync 내부 설정(또는 cfg.RFPULSE_TCP가 있으면 그 값)

            pulse_reconnect_timeout_s = float(self.cfg._get("CHAMBER_PULSE_RECONNECT_TIMEOUT_S", 2.0))

            # (선택) DC는 필요시 재연결만 수행
            if use_dc_pulse and self.dc_pulse and hasattr(self.dc_pulse, "set_endpoint_reconnect"):
                host, port = self.cfg.DCPULSE_TCP
                await self._pulse_reconnect_safe(
                    self.dc_pulse,
                    "DC-Pulse",
                    host,
                    port,
                    timeout_s=pulse_reconnect_timeout_s,
                )

            # ✅ RF는 DCPULSE_TCP로 절대 덮어쓰지 않는다.
            #    - RFPulseAsync가 내부적으로 RF 포트를 알고 있으면: 아무 것도 안 해도 됨
            #    - cfg.RFPULSE_TCP가 준비되어 있으면: 그 값으로만 reconnect
            if use_rf_pulse and self.rf_pulse and hasattr(self.rf_pulse, "set_endpoint_reconnect"):
                rf_tcp = getattr(self.cfg, "RFPULSE_TCP", None)
                if rf_tcp:
                    host, port = rf_tcp
                    await self._pulse_reconnect_safe(
                        self.rf_pulse,
                        "RF-Pulse",
                        host,
                        port,
                        timeout_s=pulse_reconnect_timeout_s,
                    )
                # else: RFPulseAsync 내부 설정을 그대로 사용

            self._ensure_background_started()

            # ✅ Start 클릭 시점에 OES init을 백그라운드로 '미리' 수행
            self._kick_oes_init_background(force=False)

            self._on_process_status_changed(True)

            timeout_no_pulse = float(self.cfg._get("CHAMBER_PREFLIGHT_TIMEOUT_S", 8.0))
            timeout_with_pulse = float(self.cfg._get("CHAMBER_PREFLIGHT_TIMEOUT_WITH_PULSE_S", 10.0))
            timeout = timeout_with_pulse if (use_dc_pulse or use_rf_pulse) else timeout_no_pulse
            
            ok, failed = await self._preflight_connect(params, timeout_s=timeout)

            if not ok:
                fail_list = ", ".join(failed) if failed else "알 수 없음"
                self.append_log("MAIN", f"필수 장비 연결 실패: {fail_list} → 시작 중단")
                self._post_critical(
                    "장비 연결 실패",
                    "다음 장비 연결을 확인하지 못했습니다:\n"
                    f" - {fail_list}\n\n케이블/전원/포트 설정 확인 후 재시도"
                )

                # ✅ 자동 재연결 자체 차단 (이후 _ensure_background_started 가 장치 start 못 올리도록)
                self._auto_connect_enabled = False

                # ✅ 이미 올라가 있던 워치독/연결 태스크 완전 정지
                try:
                    await self._stop_device_watchdogs(light=False)
                except Exception:
                    pass

                # (선택) 폴링 상태도 명시적으로 내려줌 — 없어도 무방
                with contextlib.suppress(Exception):
                    if not self._skip_mfc_finalize_due_to_pc():
                        self.mfc.set_process_status(False)
                with contextlib.suppress(Exception):
                    # ✅ 같은 CH Plasma Cleaning 이 IG 를 쓰는 중이면 리셋하지 않는다(진행 중인 Base 대기를 끊음)
                    if hasattr(self.ig, "set_process_status") and not self._ig_in_use_by_pc():
                        self.ig.set_process_status(False)
                with contextlib.suppress(Exception):
                    if self.dc_pulse and hasattr(self.dc_pulse, "set_process_status"):
                        self.dc_pulse.set_process_status(False)

                self._on_process_status_changed(False)

                # ✅ 실패 종료 상태를 runtime_state에 명확히 기록
                try:
                    runtime_state.set_error("chamber", self.ch, f"preflight connect failed: {fail_list}")
                    runtime_state.mark_finished("chamber", self.ch)
                except Exception:
                    pass

                raise RuntimeError(f"preflight connect failed: {fail_list}")
            
            # ✅ Gate(밸브) 인터락: 시작하려는 챔버의 Gate가 열려 있으면 공정 시작을 차단
            # - Plasma Cleaning은 Gate를 열고 진행하므로, Gate Open 상태면 Sputter Start 금지
            ok_gate = await self._check_gate_closed_before_start()
            if not ok_gate:
                _gate_reason = getattr(self, '_gate_fail_reason', 'Gate 상태 이상')
                self.append_log("MAIN", f"[CH{self.ch}] Gate 체크 실패 ({_gate_reason}) → 공정 시작 차단")

                # ↓ 이 블록 추가
                if self.chat:
                    with contextlib.suppress(Exception):
                        _gate_note = params.get("process_note") or params.get("Process_name") or "알 수 없음"
                        self.chat.notify_error_event(
                            f"CH{self.ch}",
                            "E301",
                            f"Gate 체크 실패: {_gate_reason} → 공정 시작 차단 (공정: {_gate_note})",
                        )
                        self.chat.flush()

                # ✅ 이미 올라간 연결/펌프/점유를 정리(특히 RF-Pulse 점유 해제 목적)
                self._auto_connect_enabled = False
                with contextlib.suppress(Exception):
                    await self._stop_device_watchdogs(light=False)

                self._on_process_status_changed(False)
                with contextlib.suppress(Exception):
                    runtime_state.set_error("chamber", self.ch, f"gate check failed: {_gate_reason}")
                    runtime_state.mark_finished("chamber", self.ch)

                raise RuntimeError(f"gate check failed: {_gate_reason}")
            
            # ✅ Main Valve 인터락: Main Valve가 열려 있을 때만 공정 시작 허용
            # - PLC 미수정. 래더상 M_V_OUT = M_V_SW AND M_V_인터락 → 두 코일을 읽어 재구성.
            # - 벤트/터보정지/압력높음이면 인터락이 깨져 차단됨.
            ok_mv = await self._check_main_valve_open_before_start()
            if not ok_mv:
                _mv_reason = getattr(self, '_mv_fail_reason', 'Main Valve 상태 이상')
                self.append_log("MAIN", f"[CH{self.ch}] Main Valve 체크 실패 ({_mv_reason}) → 공정 시작 차단")

                if self.chat:
                    with contextlib.suppress(Exception):
                        _mv_note = params.get("process_note") or params.get("Process_name") or "알 수 없음"
                        self.chat.notify_error_event(
                            f"CH{self.ch}",
                            "E301",
                            f"Main Valve 체크 실패: {_mv_reason} → 공정 시작 차단 (공정: {_mv_note})",
                        )
                        self.chat.flush()

                self._auto_connect_enabled = False
                with contextlib.suppress(Exception):
                    await self._stop_device_watchdogs(light=False)

                self._on_process_status_changed(False)
                with contextlib.suppress(Exception):
                    runtime_state.set_error("chamber", self.ch, f"main valve check failed: {_mv_reason}")
                    runtime_state.mark_finished("chamber", self.ch)

                raise RuntimeError(f"main valve check failed: {_mv_reason}")
            
            # 두께 모니터 Thickness 모드 — 장비 동작(Chuck 이동) 전에 거부할 수 있는 것부터 본다.
            # Time 모드(두께 모니터가 붙은 채널)는 Chuck 위치가 정해진 뒤 Factor 적용을 시도만 한다(실패해도 시작은 막지 않음).
            self._thk_pre = None
            _thk_mode, _code, _msg = self._thickness_start_plan(params)
            if _code:
                await self._thickness_reject(params, _code, _msg)
            _thk_time = (not _thk_mode) and self._thickness_supported()
            if _thk_time:
                with contextlib.suppress(Exception):
                    if float(params.get("thickness") or 0) > 0:
                        self.append_log("THICKNESS", f"use_thickness=F → 두께 모니터로 끝내지 않고 시간(process_time "
                                                     f"{float(params.get('process_time') or 0):g}분)으로 종료합니다(두께는 기록만)")
            if _thk_mode:
                _code, _msg = self._thickness_check_basic(params)
                if _code:
                    await self._thickness_reject(params, _code, _msg)

            # 가스 단계 설정(PROCESS_GAS_STEP_LEVELS) 검사 — 잘못되면 Chuck 이동 전에 시작 거부(E211). 시퀀스 생성에서도 같은 검사로 막는다
            _gs_err = self.process_controller.gas_step_levels_error()
            if _gs_err:
                await self._gas_step_reject(params, _gs_err)

            # ★ 추가: 공정 시작 직전 Chuck 위치 선행 설정
            self._run_chuck_position = str(params.get("chuck_position") or "").strip().lower()
            self._run_warnings = []

            ok_chuck = await self._set_chuck_position_if_needed(params)
            if not ok_chuck:
                pos = self._run_chuck_position
                warn = f"Chuck 위치 이동 실패 (target='{pos}')" if pos else "Chuck 위치 이동 실패"
                self.append_log("MAIN", f"⚠️ {warn} → 공정은 계속 진행")
                self._run_warnings.append(warn)
                # ✅ 여기서 실패처리/return/큐 fail 처리/critical/error 기록 전부 하지 않음

            if not params.get("chuck_position"):
                if self.plc:
                    actual = await self._read_chuck_pos(self.ch)
                    if actual != "unknown":
                        params["chuck_position"] = actual

            # 두께 모니터 Thickness 모드 — Chuck 위치가 정해진 뒤 Factor 확인·장비에 재료값 쓰기(되읽기 확인)
            if _thk_mode:
                _code, _msg = await self._thickness_apply_material(params, bool(ok_chuck))
                if _code:
                    await self._thickness_reject(params, _code, _msg)
                params["thickness_mode"] = True
                # 시작 카드용 예상·상한(초) — 컨트롤러의 THICKNESS_WAIT 와 같은 계산
                with contextlib.suppress(Exception):
                    _exp = expected_seconds(float(params["thickness"]), float(params["dep_rate"]))
                    params["thickness_expected_s"] = _exp
                    params["thickness_limit_s"] = max_time_s(_exp, load_judge_params(self.cfg.mod)[0])
            elif _thk_time:
                await self._thickness_time_prepare(params, bool(ok_chuck))

            self._last_polling_targets = None
            self.append_log("MAIN", "장비 연결 확인 완료 → 공정 시작")

            with contextlib.suppress(Exception):
                runtime_state.mark_started("chamber", self.ch)

            # CH2 히터: 이 공정은 히터를 안 쓰는데 히터가 운전 중이면 1줄 남긴다(공정은 히터를 건드리지 않는다)
            with contextlib.suppress(Exception):
                _hs = getattr(self, "_heater", None)
                if _hs is not None and not params.get("use_heater") and _hs.status().get("run"):
                    self.append_log("HEATER", "히터가 운전 중이지만 이 공정은 히터를 쓰지 않습니다(use_heater=F) — 히터는 그대로 둡니다")

            self.process_controller.start_process(params)

            # ✅ 호스트 요청 공정 로그: 실제 시작 시각 + per-run 로그 파일명
            with contextlib.suppress(Exception):
                self._host_run_mark_started()

        except Exception as e:
            note = params.get("process_note", "알 수 없는")
            msg = f"오류: '{note}' 시작 실패. ({e})"
            self.append_log("MAIN", msg)
            self._post_critical("오류", msg)

            # ✅ Host start 요청이 걸려있으면 즉시 실패 응답(대기/타임아웃 방지)
            with contextlib.suppress(Exception):
                self._host_report_start(False, msg)

            # ✅ 자동 재연결 차단 + 워치독/점유 정리(RF-Pulse 점유 해제 포함)
            self._auto_connect_enabled = False
            with contextlib.suppress(Exception):
                await self._stop_device_watchdogs(light=False)

            # ✅ 예외로 비정상 종료 → error 표시(정상 종료만 idle)
            with contextlib.suppress(Exception):
                runtime_state.set_error("chamber", self.ch, msg)
                runtime_state.mark_finished("chamber", self.ch)

            self._on_process_status_changed(False)
            raise RuntimeError(msg)

    def _kick_oes_init_background(self, *, force: bool = True) -> None:
        """Start 버튼을 눌렀을 때 OES init을 백그라운드로 미리 수행한다."""
        if not getattr(self, "oes", None):
            return

        t = getattr(self, "_oes_init_task", None)
        if t and not t.done():
            return

        async def _run():
            try:
                self.append_log(f"OES{self.ch}", "[OES] init (background) begin")
                self._ensure_background_started()

                # ✅ 메인 timeout은 워커 내부 timeout(25s)보다 길어야 함
                oes_init_timeout_s = float(self.cfg._get("CHAMBER_OES_INIT_TIMEOUT_S", 30.0))

                ok = await self.oes.initialize_device(
                    timeout_s=oes_init_timeout_s,
                    force=force,
                )
                self._oes_initialized = bool(ok)

                if ok:
                    self.append_log(f"OES{self.ch}", f"[OES] init (background) OK (timeout={oes_init_timeout_s:.1f}s)")
                else:
                    err = getattr(self.oes, "_init_error", None) or "unknown"
                    self.append_log(
                        f"OES{self.ch}",
                        f"[OES] init (background) FAIL: {err} (timeout={oes_init_timeout_s:.1f}s)"
                    )

            except Exception as e:
                self._oes_initialized = False
                self.append_log(f"OES{self.ch}", f"[OES] init (background) EXC: {type(e).__name__}: {e}")

        self._oes_init_task = self._spawn_detached(_run(), store=True, name=f"OES.init.{self.ch}")

    async def _wait_device_connected(self, dev: object, name: str, timeout_s: float) -> bool:
        """장비 연결 여부가 True가 될 때까지 대기(타임아웃).
        ⚠️ qasync(QEventLoop) 환경에서 loop.time()이 간헐적으로 정지/비정상 값을 반환하는 케이스가 있어,
        프리플라이트가 영원히 끝나지 않는 현상을 막기 위해 time.monotonic() 기반으로 구현한다.
        """
        t0 = time.monotonic()
        while True:
            if self._is_dev_connected(dev):
                return True

            if (time.monotonic() - t0) >= float(timeout_s):
                self.append_log(name, f"연결 확인 실패(타임아웃 {timeout_s:.1f}s)")
                return False

            await asyncio.sleep(0.2)

    async def _preflight_connect(self, params: Mapping[str, Any], timeout_s: float = 8.0) -> tuple[bool, list[str]]:
        need: list[tuple[str, object]] = [("PLC", self.plc), ("MFC", self.mfc), ("IG", self.ig)]

        use_dc_pulse = bool(params.get("use_dc_pulse", False))
        use_rf_pulse = bool(params.get("use_rf_pulse", False))

        if use_dc_pulse and self.dc_pulse:
            need.append(("DC-Pulse", self.dc_pulse))
        if use_rf_pulse and self.rf_pulse:
            need.append(("RF-Pulse", self.rf_pulse))

        stop_evt = asyncio.Event()
        prog_task = asyncio.create_task(self._preflight_progress_log(need, stop_evt))

        try:
            results = await asyncio.gather(
                *[self._wait_device_connected(dev, name, timeout_s) for name, dev in need],
                return_exceptions=False
            )
        finally:
            stop_evt.set()
            with contextlib.suppress(Exception):
                await prog_task

        failed = [name for (name, _), ok in zip(need, results) if not ok]
        ok = len(failed) == 0
    
        # ✅ 여기서만 Host로 성공/실패 신호를 보낸다
        if ok:
            self._host_report_start(True, "preflight OK")
        else:
            self._host_report_start(False, "장비 연결 실패: " + ", ".join(failed))

        return ok, failed
    
    async def _read_chuck_pos(self, ch: int) -> str:
        try:
            up  = bool(await self.plc.read_bit(f"Z{ch}_UP_LOCATION"))
            mid = bool(await self.plc.read_bit(f"Z{ch}_MID_LOCATION"))
            dn  = bool(await self.plc.read_bit(f"Z{ch}_DOWN_LOCATION"))
            if int(up) + int(mid) + int(dn) == 1:
                return "up" if up else ("mid" if mid else "down")
        except Exception:
            pass
        return "unknown"
    
    async def _set_chuck_position_if_needed(self, params: Mapping[str, Any]) -> bool:
        """
        레시피에 chuck_position 값이 있으면(공란 제외) 공정 시작 전에 1회만 Chuck 위치를 조정.

        handlers.py 의 chuck_up/chuck_down 과 동일한 구조:
        - Z_M_P_{CH}_SW (Z-POWER) ON 유지
        - 방향 스위치(Z_M_P_{CH}_CW/MID/CCW_SW) ON 유지
        - Z{CH}_*_LOCATION 램프를 폴링해서 목표 위치 도달 여부 확인
        - 타임아웃/예외 시에도 스위치는 반드시 OFF
        """
        pos = str(params.get("chuck_position") or "").strip().lower()
        if not pos:
            # 공란이면 스킵
            return True

        ch = 1 if int(getattr(self, "ch", 1)) != 2 else 2

        # 허용 값 체크
        if pos not in ("up", "mid", "down"):
            self.append_log("PLC", f"[CH{self.ch}] 알 수 없는 chuck_position='{pos}' → 스킵")
            return True

        # POWER / 방향 스위치 / 위치 램프 매핑 (handlers.py와 동일한 구조)
        power_sw = f"Z_M_P_{ch}_SW"
        if pos == "up":
            move_sw = f"Z_M_P_{ch}_CW_SW"
            lamp_bit = f"Z{ch}_UP_LOCATION"
        elif pos == "mid":
            move_sw = f"Z_M_P_{ch}_MID_SW"
            lamp_bit = f"Z{ch}_MID_LOCATION"
        else:  # "down"
            move_sw = f"Z_M_P_{ch}_CCW_SW"
            lamp_bit = f"Z{ch}_DOWN_LOCATION"

        if not self.plc:
            self.append_log("PLC", f"[CH{self.ch}] PLC 미연결 상태 → Chuck 제어 불가")
            return False

        timeout_s = float(self.cfg._get("CHAMBER_CHUCK_MOVE_TIMEOUT_S", 60.0))
        power_on_settle_s = float(self.cfg._get("CHAMBER_CHUCK_POWER_ON_SETTLE_S", 0.2))
        poll_interval_s = float(self.cfg._get("CHAMBER_CHUCK_POLL_INTERVAL_S", 0.3))

        async def _read_actual_pos() -> str:
            """3개 lamp 비트를 읽어 실제 위치 반환. 실패 시 'unknown'."""
            try:
                up  = bool(await self.plc.read_bit(f"Z{ch}_UP_LOCATION"))
                mid = bool(await self.plc.read_bit(f"Z{ch}_MID_LOCATION"))
                dn  = bool(await self.plc.read_bit(f"Z{ch}_DOWN_LOCATION"))
                if int(up) + int(mid) + int(dn) == 1:
                    return "up" if up else ("mid" if mid else "down")
            except Exception:
                pass
            return "unknown"

        try:
            # (A) 이미 목표 위치인지 먼저 한 번 확인
            try:
                already = bool(await self.plc.read_bit(lamp_bit))
            except Exception:
                already = False

            if already:
                self.append_log(
                    "PLC",
                    f"[CH{self.ch}] Chuck '{pos}' 이미 목표 위치 ({lamp_bit}=True) → 이동 생략",
                )
                # ✅ 이미 목표 위치 → params 그대로 유지 (pos == 실측값)
                return True

            # (B) POWER ON → MOVE ON
            self.append_log(
                "PLC",
                f"[CH{self.ch}] Chuck '{pos}' 이동 시작: {power_sw} → {move_sw} → {lamp_bit} 폴링",
            )
            # ✅ 상태창 표시
            self._set_state_text(f"Chuck {pos.upper()} 이동 중…")

            await self.plc.write_switch(power_sw, True)
            await asyncio.sleep(power_on_settle_s)
            await self.plc.write_switch(move_sw, True)

            # (C) 램프 폴링 (최대 timeout_s)
            deadline = time.monotonic() + timeout_s
            while time.monotonic() < deadline:
                try:
                    ok = bool(await self.plc.read_bit(lamp_bit))
                except Exception:
                    ok = False

                if ok:
                    # 성공: 스위치 OFF
                    with contextlib.suppress(Exception):
                        await self.plc.write_switch(move_sw, False)
                        await self.plc.write_switch(power_sw, False)
                    self.append_log(
                        "PLC",
                        f"[CH{self.ch}] Chuck '{pos}' 이동 성공 ({lamp_bit}=True)",
                    )
                    # ✅ 성공: lamp 확인으로 이미 pos 검증됨 → params 그대로 유지
                    return True

                await asyncio.sleep(poll_interval_s)

            # (D) 타임아웃: 스위치 OFF 후 실패 반환
            with contextlib.suppress(Exception):
                await self.plc.write_switch(move_sw, False)
                await self.plc.write_switch(power_sw, False)

            actual = await _read_actual_pos()
            self.append_log(
                "PLC",
                f"[CH{self.ch}] Chuck '{pos}' 타임아웃({int(timeout_s)}s) — 실측 위치: {actual}",
            )
            # ✅ 실패: 실측 위치로 덮어씀
            params["chuck_position"] = actual  # type: ignore[index]
            return False

        except Exception as e:
            # (E) 예외 시에도 스위치 OFF 보장
            with contextlib.suppress(Exception):
                try:
                    await self.plc.write_switch(move_sw, False)
                    await self.plc.write_switch(power_sw, False)
                except Exception:
                    pass

            actual = await _read_actual_pos()
            self.append_log(
                "PLC",
                f"[CH{self.ch}] Chuck '{pos}' 이동 중 예외: {e!r} — 실측 위치: {actual}",
            )
            # ✅ 실패: 실측 위치로 덮어씀
            params["chuck_position"] = actual  # type: ignore[index]
            return False

    # ------------------------------------------------------------------
    # Start/Stop (개별 챔버)
    # ------------------------------------------------------------------
    def _handle_start_clicked(self, _checked: bool = False, *,
                              origin: str = "ui",
                              origin_meta: Optional[dict] = None):
        """
        ✅ Runner 기반 시작 처리

        - 기존(레거시): Start 클릭 시 프리플라이트/시작을 detached task로 흩뿌리고,
        process_controller finished 이벤트 펌프에서 cleanup/다음 공정까지 직접 수행
        → 공정 종료 직후 다음 공정 시작 레이스/태스크 누수로 “프리플라이트 멈춤”이 재발 가능

        - 현재: Start 클릭은 Runner 큐에 START/START_QUEUE 명령만 enqueue.
        실제 프리플라이트/공정 시작/종료 정리/다음 공정 진행은 Runner가 순차 처리
        """
        try:
            self._ensure_runner_started()

            remain = runtime_state.remaining_cooldown("chamber", self.ch, cooldown_s=60.0)
            if remain > 0.0:
                secs = int(remain + 0.999)
                self._host_report_start(False, f"cooldown {remain:.0f}s remaining")
                self._post_warning("대기 필요", f"이전 공정 종료 후 1분 대기 필요합니다.\n{secs}초 후에 시작하십시오.")
                return
            
            # ✅ 이전 cleanup이 timeout으로 끝났고 강제 복구도 실패한 상태라면 Start를 막는다.
            if bool(getattr(self, "_pending_device_cleanup", False)):
                self._host_report_start(False, "cleanup pending")
                self._post_warning(
                    "정리 미완료",
                    "이전 공정의 장치 정리가 완전히 끝나지 않았습니다(타임아웃).\n"
                    "STOP을 한 번 더 눌러 강제 복구를 재시도하거나, 필요하면 프로그램을 재시작하세요.\n"
                    "(정리 로그에 남아있는 장치 이름이 원인입니다.)",
                )
                return

            # Runner가 바쁘면 중복 Start 금지
            if getattr(self, "_runner_state", "IDLE") != "IDLE":
                self._host_report_start(False, f"runner busy: {getattr(self,'_runner_state','')}")
                self._post_warning("대기 중", "이전 공정/정리가 아직 진행 중입니다. 잠시 후 다시 시도하세요.")
                return

            if runtime_state.is_running("chamber", self.ch):
                self._host_report_start(False, "this chamber already running")
                self._post_warning("실행 오류", f"CH{self.ch}는 이미 다른 공정이 실행 중입니다.")
                return

            # ✅ 같은 CH Plasma Cleaning 실행 중이면 장치를 건드리기 전에 거절(다른 CH 의 PC 는 막지 않는다)
            #    그대로 진행하면 프리플라이트 후 게이트 체크(PC 가 게이트를 연다)에서 늦게 실패하고,
            #    그 실패 정리가 PC 와 같이 쓰는 IG 의 Base 대기를 끊는다(+ 에러 기록/챗 E301).
            #    호스트 START_SPUTTER 는 handlers 가 같은 이유로 먼저 거절한다(CSV 로드 중 PC 가 시작된 경우만 여기서 걸림).
            if runtime_state.is_running("pc", self.ch):
                self._host_report_start(False, f"CH{self.ch} Plasma Cleaning 실행 중")
                self._post_warning("실행 오류", f"CH{self.ch} Plasma Cleaning이 실행 중입니다.\n끝난 뒤 시작하십시오.")
                return

            if self.process_controller.is_running:
                self._host_report_start(False, "process controller busy")
                self._post_warning("실행 오류", "다른 공정이 실행 중입니다.")
                return

            self._auto_connect_enabled = True

            # (1) 파일 기반 자동 공정
            if getattr(self, "process_queue", None):
                self.append_log("MAIN", f"[CH{self.ch}] 파일 기반 자동 공정 시작")
                self.current_process_index = -1

                # ✅ 호스트 요청 공정 로그: 여기서부터 러너가 소유한다
                self._host_run_begin(origin, origin_meta)

                # Runner state는 Runner 내부에서만 변경
                self._runner_put(_RunnerCmd(kind="START_QUEUE"))
                return

            # (2) 단일 공정
            vals = self._validate_single_run_inputs()
            if vals is None:
                self._host_report_start(False, "invalid inputs")
                return

            base_pressure = float(self._get_text("basePressure_edit") or 1e-5)
            working_pressure = float(self._get_text("workingPressure_edit") or 0.0)
            shutter_delay = float(self._get_text("shutterDelay_edit") or 0.0)

            _dep_rate_txt  = (self._get_text("depRate_edit")   or "").strip()
            _thickness_txt = (self._get_text("thickness_edit") or "").strip()
            _dep_rate  = float(_dep_rate_txt)  if _dep_rate_txt  else None
            _thickness = float(_thickness_txt) if _thickness_txt else None

            self._recalc_process_time()   # ← 추가: 위젯 자동계산 강제 반영
            process_time = float(self._get_text("processTime_edit") or 0.0)
            _ut_w = self._u("useThickness_checkbox")           # CH2 두께 패널 체크박스 — 없으면(CH1) 미사용
            try:
                _use_thickness = bool(_ut_w.isChecked()) if _ut_w is not None else False
            except Exception:
                _use_thickness = False
            process_name = (self._get_text("integrationTime_edit") or "").strip()
            process_note = process_name if process_name else f"Single CH{self.ch}"

            params: dict[str, Any] = {
                "base_pressure": base_pressure,
                "integration_time": 60,
                "working_pressure": working_pressure,
                "shutter_delay": shutter_delay,
                "process_time": process_time,
                "dep_rate":    _dep_rate,      
                "thickness":   _thickness,      
                "use_thickness": _use_thickness,
                "process_note": process_note,
                "Process_name": process_note,  # (다른 코드 참조가 있어 유지)
                **vals,
                "t0_pressed_wall": datetime.now().isoformat(timespec="seconds"),
                "t0_pressed_ns":   time.monotonic_ns(),
            }

            # vals에 "G1_target_name"이 있으므로 "G1 Target" 키도 동기화
            params.setdefault("G1 Target",  params.get("G1_target_name", ""))
            params.setdefault("G2 Target",  params.get("G2_target_name", ""))
            params.setdefault("G3 Target",  params.get("G3_target_name", ""))

            with contextlib.suppress(Exception):
                if not getattr(self, "_log_file_path", None):
                    self._open_run_log(params)

            errs = self._validate_norm_params(cast(NormParams, params))
            if errs:
                self._host_report_start(False, "; ".join(errs))
                self._post_warning("입력값 확인", "\n".join(f"- {e}" for e in errs))
                return

            self.append_log("MAIN", "입력 검증 통과 → Runner START")

            # ✅ 호스트 요청 공정 로그: 여기서부터 러너가 소유한다
            self._host_run_begin(origin, origin_meta)

            # ✅ Runner만 _runner_state를 소유하게 한다(여기서 선점 금지)
            self._runner_put(_RunnerCmd(kind="START", params=cast(NormParams, params)))

        except Exception as e:
            tb = "".join(traceback.format_exception(type(e), e, e.__traceback__)).rstrip()
            self.append_log("MAIN", f"_handle_start_clicked 예외:\n{tb}")
            self._host_report_start(False, f"exception: {e!r}")
            with contextlib.suppress(Exception):
                self._post_critical("실행 오류", "공정 시작 준비 중 내부 오류가 발생했습니다.\n로그를 확인하세요.")

    def _handle_stop_clicked(self, _checked: bool = False):
        self.request_stop_all(user_initiated=True)

    def start_presputter_from_ui(self) -> bool:
        """
        Pre-Sputter 자동 실행 진입점.
        'Start' 버튼을 누른 것과 동일한 경로로, 현재 UI 값(기본값/마지막값)으로 1회 실행한다.
        """
        if self.is_running:
            self.append_log("MAIN", f"[CH{self.ch}] PreSputter: 이미 공정 중입니다.")
            return False
        try:
            # 버튼 클릭과 동일 경로(쿨다운·검증·프리플라이트·로깅 모두 재사용)
            self._handle_start_clicked(False, origin="presputter")
            self.append_log("MAIN", f"[CH{self.ch}] PreSputter 자동 시작 (UI 현재값)")
            return True
        except Exception as e:
            self.append_log("MAIN", f"[CH{self.ch}] PreSputter 시작 실패: {e!r}")
            return False

    def request_stop_all(self, user_initiated: bool):
        """
        ✅ 구조 변경:
        - STOP은 어떤 상태든 Runner로 일원화
        - '공정 중이지 않다'로 STOP이 막히던 케이스 제거
        """
        self._runner_put(_RunnerCmd(kind="STOP", user_initiated=bool(user_initiated)))


    # ======================= runner 메서드 =======================
    def _ensure_runner_started(self) -> None:
        """
        챔버당 1개의 Runner만 존재하도록 보장한다.

        핵심:
        - '검사/생성'을 반드시 이벤트루프 스레드에서 수행해야 레이스로 2개가 뜨지 않는다.
        - 이미 떠버린 중복 Runner가 있으면(all_tasks에서 name 기준) 자동 cancel해서 복구한다.
        """
        loop = self._loop
        runner_name = f"Runner.CH{self.ch}"

        def _start_in_loop() -> None:
            # 1) 이미 떠있는 중복 Runner 정리(자가 복구)
            try:
                me = getattr(self, "_runner_task", None)
                for t in asyncio.all_tasks():
                    if t is me:
                        continue
                    if not isinstance(t, asyncio.Task):
                        continue
                    if t.done():
                        continue
                    # 이름이 동일한 Runner가 2개 이상이면 중복
                    if getattr(t, "get_name", None) and t.get_name() == runner_name:
                        t.cancel()
                        with contextlib.suppress(Exception):
                            self.append_log("MAIN", f"[Runner] duplicate runner cancelled: {t!r}")
            except Exception:
                pass

            # 2) Runner가 없으면 1개만 생성
            t = getattr(self, "_runner_task", None)
            if isinstance(t, asyncio.Task) and (not t.done()):
                return

            try:
                # _ensure_runner_started() 안에서 runner 생성하는 부분만 교체
                token = uuid.uuid4().hex
                self._runner_token = token
                self._runner_task = loop.create_task(self._runner_main(token), name=runner_name)
            except Exception as e:
                tb = "".join(traceback.format_exception(type(e), e, e.__traceback__)).rstrip()
                self.append_log("Task", f"[{runner_name}] create_task failed:\n{tb}")

        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None

        if running is loop:
            _start_in_loop()
        else:
            with contextlib.suppress(Exception):
                loop.call_soon_threadsafe(_start_in_loop)


    def _runner_put(self, cmd: _RunnerCmd) -> None:
        loop = self._loop

        def _do_put() -> None:
            # ✅ put 직전에 루프 스레드에서 Runner 1개 보장(중복 정리 포함)
            self._ensure_runner_started()

            # ============================================================
            # ✅ 핵심: START/STOP 중복 enqueue 차단 (레이스/잔여 STOP 방지)
            # ============================================================
            if cmd.kind in ("START", "START_QUEUE"):
                if getattr(self, "_runner_cmd_start_enqueued", False):
                    self.append_log("MAIN", f"[Runner] drop duplicate {cmd.kind} (already enqueued)")
                    return
                self._runner_cmd_start_enqueued = True

            elif cmd.kind == "STOP":
                # STOP은 연타/중복 시그널이 들어오면 다음 START를 끊을 수 있으므로 1개만 유지
                # 단, _pending_device_cleanup(취소 타임아웃) 상태에서는 STOP 재시도가 필요하니 허용
                if getattr(self, "_runner_cmd_stop_enqueued", False) and (not getattr(self, "_pending_device_cleanup", False)):
                    self.append_log("MAIN", "[Runner] drop duplicate STOP (already enqueued)")
                    return
                self._runner_cmd_stop_enqueued = True

            try:
                self._cmd_q.put_nowait(cmd)
            except asyncio.QueueFull:
                # rollback
                if cmd.kind in ("START", "START_QUEUE"):
                    self._runner_cmd_start_enqueued = False
                elif cmd.kind == "STOP":
                    self._runner_cmd_stop_enqueued = False
                self.append_log("MAIN", f"[Runner] cmd queue full → drop: {cmd.kind}")

        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None

        if running is loop:
            _do_put()
        else:
            with contextlib.suppress(Exception):
                loop.call_soon_threadsafe(_do_put)


    async def _runner_start_stage(
        self,
        kind: str,
        coro: Coroutine[Any, Any, Any],
        *,
        cancel_timeout: float = 10.0,
    ) -> None:
        """
        Runner 내부에서만 쓰는 '단일 stage task' 실행기.
        - 기존 stage는 cancel 후 "완전히 끝날 때까지" 기다려 레이스를 제거한다.

        ✅ 중요: stage cancel이 timeout이면(=아직 살아있을 수 있음) 새 stage를 시작하면 안 된다.
        (유령 stage + 동시 실행 → ADVANCE_QUEUE cancelled / 대기중 멈춤 유발)
        """
        await self._runner_cancel_stage(timeout=cancel_timeout, reason=f"start:{kind}")

        # cancel이 timeout이면 _runner_stage_task가 그대로 남아있다 → 새 stage 시작 금지
        t_prev = getattr(self, "_runner_stage_task", None)
        if isinstance(t_prev, asyncio.Task) and (not t_prev.done()):
            self.append_log("MAIN", f"[Runner] start_stage blocked: previous stage still alive kind={getattr(self, '_runner_stage_kind', None)}")
            # 시작은 막되, UI는 멈춰있는 것처럼 보이지 않게 IDLE로 표시(단, pending cleanup으로 Start는 차단됨)
            self._runner_state = "IDLE"
            return

        self._runner_stage_kind = kind
        t_stage = self._spawn_detached(
            coro,
            store=False,
            name=f"RunnerStage.{kind}.CH{self.ch}",
        )
        self._runner_stage_task = t_stage

        if isinstance(t_stage, asyncio.Task):
            def _clear_stage_done(task: asyncio.Task) -> None:
                with contextlib.suppress(Exception):
                    if getattr(self, "_runner_stage_task", None) is task:
                        self._runner_stage_task = None
                        self._runner_stage_kind = None

            t_stage.add_done_callback(_clear_stage_done)


    async def _runner_cancel_stage(
        self,
        *,
        timeout: float = 10.0,
        reason: str = "stage-switch",
    ) -> None:
        """
        stage task가 있으면 취소하고 종료까지(최대 timeout) 기다린다.

        ✅ 핵심:
        - timeout 내에 stage가 끝나지 않으면: 참조를 지우지 않는다(유령 stage 방지)
        - 대신 _pending_device_cleanup=True로 승격해서 다음 Start를 차단한다.
        """
        t = getattr(self, "_runner_stage_task", None)

        # stage가 없거나 이미 끝났으면 정리
        if not isinstance(t, asyncio.Task) or t.done():
            self._runner_stage_task = None
            self._runner_stage_kind = None
            return

        cur = asyncio.current_task()
        if t is cur:
            return

        kind = getattr(self, "_runner_stage_kind", None)
        state = getattr(self, "_runner_state", None)

        # Runner가 의도적으로 cancel하는 경우 표시(취소 핸들러에서 “예상된 취소”로 처리)
        self._expected_stage_cancel_task = t
        self._expected_stage_cancel_kind = kind

        self.append_log(
            "MAIN",
            f"[Runner] cancel stage begin kind={kind} state={state} reason={reason} timeout={timeout:.1f}s"
        )

        try:
            t.cancel()
            try:
                await asyncio.wait_for(t, timeout=timeout)
            except asyncio.TimeoutError:
                # ❗ stage가 아직 살아있을 수 있음 → 참조 유지 + 시작 차단
                self.append_log(
                    "MAIN",
                    f"[Runner] stage cancel TIMEOUT ({timeout:.1f}s) kind={kind} state={state} → pending cleanup"
                )
                self._pending_device_cleanup = True
                self._cleanup_timed_out = True
                with contextlib.suppress(Exception):
                    self._set_state_text("정리 지연(취소 타임아웃). STOP을 한 번 더 눌러 복구를 시도하세요.")
                return
            except asyncio.CancelledError:
                pass
            except Exception as e:
                self.append_log("MAIN", f"[Runner] stage cancel wait exception kind={kind}: {e!r} (ignored)")
        finally:
            if getattr(self, "_expected_stage_cancel_task", None) is t:
                self._expected_stage_cancel_task = None
                self._expected_stage_cancel_kind = None

        # 여기까지 왔으면 done이거나 거의 확실히 종료
        if t.done():
            self._runner_stage_task = None
            self._runner_stage_kind = None


    def _cancel_delay_task(self) -> None:
        """
        ✅ 레거시 호환: 'delay/countdown task'만 정리하는 안전 버전

        Runner 구조에서는 START_SINGLE/ADVANCE_QUEUE 같은 stage는 _runner_stage_task로 운용된다.
        그런데 _cancel_delay_task()가 stage를 cancel하면,
        '이전 공정의 늦은 aborted/reset/cleanup'이 '다음 공정 stage'까지 끊어버리는 레이스가 생긴다.

        따라서 이 함수는:
        - 과거 레거시 delay/countdown task가 남아있을 때만 cancel
        - ❌ _runner_stage_task(현재 stage)는 절대 cancel하지 않는다
        (stage 취소는 STOP/_runner_cancel_stage 또는 shutdown_fast에서 명시적으로 수행)
        """
        legacy_attrs = (
            "_delay_main_task",
            "_delay_countdown_task",
            "_delay_task",
            "_countdown_task",
        )

        cancelled_any = False
        for attr in legacy_attrs:
            t = getattr(self, attr, None)
            if isinstance(t, asyncio.Task) and (not t.done()):
                cancelled_any = True
                with contextlib.suppress(Exception):
                    t.cancel()
            # 참조 제거(다음 런에 영향 방지)
            with contextlib.suppress(Exception):
                if getattr(self, attr, None) is t:
                    setattr(self, attr, None)

        # (선택) 디버그 로그: 레거시가 실제로 있었을 때만
        if cancelled_any:
            self.append_log("MAIN", "[Legacy] cancel delay/countdown tasks")

    
    async def _runner_handle_stop(self, user_initiated: bool) -> None:
        """
        Runner STOP 처리(단일 진입점).

        원칙
        1) 현재 stage(preflight/쿨다운/딜레이/advance 등)가 있으면 먼저 취소한다.
        2) ProcessController가 RUNNING이면 장치 cleanup은 하지 않고 request_stop()만 보낸다.
           - finished 이벤트가 들어오면 AFTER_FINISH stage가 cleanup을 수행한다.
        3) RUNNING이 아니면 지금 즉시 heavy cleanup을 수행하고 UI를 Idle로 복구한다.

        ✅ 공정 로직/장비 파라미터는 바꾸지 않고,
           "정지 처리의 주체"만 Runner로 모으는 구조 변경이다.
        """
        self.append_log("MAIN", f"[Runner] STOP 요청(user={user_initiated}) state={getattr(self, '_runner_state', '')}")
        self._heater_stop_user = bool(user_initiated)   # 히터 종료 카드 사유(사용자/원격 STOP)

        # 리스트 자동 진행은 여기서 끊는다(완료/실패/STOP 후 다음 공정으로 넘어가지 않게)
        self._runner_queue_mode = False

        # 정지 중 자동 재연결/백그라운드 재기동 방지
        self._auto_connect_enabled = False

        # stage 취소 (프리플라이트/딜레이/큐 advance 등)
        await self._runner_cancel_stage(timeout=10.0, reason="stop")

        # cancel timeout이면 stage가 아직 살아있을 수 있다 → 강제 복구 모드로 승격
        t_stage = getattr(self, "_runner_stage_task", None)
        if isinstance(t_stage, asyncio.Task) and (not t_stage.done()):
            self.append_log("MAIN", f"[Runner] STOP: stage cancel incomplete(kind={getattr(self,'_runner_stage_kind',None)}) → pending cleanup")
            self._pending_device_cleanup = True
            self._runner_state = "IDLE"
            with contextlib.suppress(Exception):
                self._set_state_text("정리 지연(취소 미완료). STOP을 한 번 더 눌러 복구를 시도하세요.")
            return

        # 공정이 실행 중이면: PC에 stop 요청만 보낸다(장치 정리는 finished 이후)
        if bool(getattr(self.process_controller, "is_running", False)):
            self.append_log("MAIN", "[Runner] STOP → process_controller.request_stop()")
            with contextlib.suppress(Exception):
                self._set_state_text("STOP 요청 중... (공정 종료 대기)")
            with contextlib.suppress(Exception):
                self.process_controller.request_stop()
            # 여기서는 상태를 IDLE로 만들지 않는다. finished가 오면 AFTER_FINISH가 정리한다.
            return

        # 공정 시작 전 상태(preflight/idle/delay)라면 지금 바로 정리한다.
        self.append_log("MAIN", "[Runner] STOP → 공정 시작 전 상태, 즉시 정리(cleanup)")
        with contextlib.suppress(Exception):
            self._apply_polling_targets({"mfc": False, "dc_pulse": False, "rf_pulse": False, "dc": False, "rf": False})

        # START stage에서 mark_started를 찍었을 수 있으므로, 여기서 running 상태가 남지 않게 마무리
        with contextlib.suppress(Exception):
            runtime_state.mark_finished("chamber", self.ch)

        with contextlib.suppress(Exception):
            await self._stop_device_watchdogs(light=False)

        # ✅ 호스트 요청 공정 로그: 시작 전 사용자 STOP
        with contextlib.suppress(Exception):
            self._host_run_set_explicit("STOP", "사용자 STOP (시작 전)")

        with contextlib.suppress(Exception):
            self._clear_queue_and_reset_ui()

        self._runner_state = "IDLE"


    async def _runner_main(self, token: str) -> None:
        """
        Runner 메인 루프:
        - UI/Host/기타 경로에서 들어오는 START/START_QUEUE/STOP/PC_FINISHED를 '단일 지점'에서 순차 처리.
        - stage 실행은 _runner_start_stage()로 통일한다.
        """
        while True:
            cmd = await self._cmd_q.get()

            # ✅ 디바운스 플래그 해제: 이제부터는 Runner state/stage로 중복 방지
            if cmd.kind in ("START", "START_QUEUE"):
                self._runner_cmd_start_enqueued = False
            elif cmd.kind == "STOP":
                self._runner_cmd_stop_enqueued = False

            # ✅ get 직후에도 재확인: stale runner가 명령을 “먹어버리는” 걸 방지
            if getattr(self, "_runner_token", None) != token:
                with contextlib.suppress(Exception):
                    self._cmd_q.put_nowait(cmd)  # put back
                return

            try:
                if cmd.kind == "START":
                    # ✅ 중복 START 방지: stage가 이미 실행 중이면 무시
                    t_stage = getattr(self, "_runner_stage_task", None)
                    if isinstance(t_stage, asyncio.Task) and (not t_stage.done()):
                        self.append_log(
                            "MAIN",
                            f"[Runner] START ignored (stage running kind={getattr(self,'_runner_stage_kind',None)})"
                        )
                        continue

                    if not isinstance(cmd.params, dict):
                        self.append_log("MAIN", "[Runner] START: params missing → ignore")
                        continue

                    self._runner_queue_mode = False
                    self._runner_state = "PREFLIGHT"
                    await self._runner_start_stage("START_SINGLE", self._runner_stage_start_single(cmd.params))

                elif cmd.kind == "START_QUEUE":
                    # ✅ 중복 START_QUEUE 방지: stage가 이미 실행 중이면 무시
                    t_stage = getattr(self, "_runner_stage_task", None)
                    if isinstance(t_stage, asyncio.Task) and (not t_stage.done()):
                        self.append_log(
                            "MAIN",
                            f"[Runner] START_QUEUE ignored (stage running kind={getattr(self,'_runner_stage_kind',None)})"
                        )
                        continue

                    self._runner_queue_mode = True
                    self._runner_state = "COOLDOWN"
                    await self._runner_start_stage("ADVANCE_QUEUE", self._runner_stage_advance_queue(was_successful=True))

                elif cmd.kind == "PC_FINISHED":
                    prev_state = getattr(self, "_runner_state", "IDLE")

                    # ✅ RUNNING/STOPPING 흐름이 아닌데 finished가 오면 “stale 이벤트”로 보고 무시
                    if prev_state not in ("RUNNING", "STOPPING", "CLEANUP"):
                        self.append_log("MAIN", f"[Runner] PC_FINISHED ignored (state={prev_state})")
                        continue

                    ok = bool(cmd.ok)
                    detail = dict(cmd.detail or {})
                    self._runner_state = "CLEANUP"
                    await self._runner_start_stage("AFTER_FINISH", self._runner_stage_after_finish(ok, detail))

                elif cmd.kind == "STOP":
                    # STOP은 즉시 처리(현재 stage 취소/정리)
                    self._runner_state = "STOPPING"
                    await self._runner_handle_stop(cmd.user_initiated)

                else:
                    self.append_log("MAIN", f"[Runner] unknown cmd: {cmd.kind}")

            except Exception as e:
                tb = "".join(traceback.format_exception(type(e), e, e.__traceback__)).rstrip()
                self.append_log("MAIN", f"[Runner] loop exception:\n{tb}")
                with contextlib.suppress(Exception):
                    self._clear_queue_and_reset_ui()
                self._runner_state = "IDLE"

    
    async def _runner_stage_start_single(self, params: NormParams) -> None:
        """
        단일 공정 실행(Runner Stage):
        - preflight → process_controller.start_process()까지 진행
        - 실패하면 여기서 cleanup 후 IDLE로 복귀
        """
        try:
            # 세대 번호 갱신 (기존 로직 유지)
            self._run_gen = int(getattr(self, "_run_gen", 0)) + 1
            gen = self._run_gen
            self._active_run_gen = gen

            # ✅ 기존 _safe_start_process와 동일하게 "시작" 상태를 먼저 찍어 둔다.
            # - preflight 중에도 다른 Start를 막고
            # - Host/외부에서 is_running 판정을 일관되게 하기 위함
            with contextlib.suppress(Exception):
                runtime_state.mark_started("chamber", self.ch)

            # ✅ 프리플라이트/시작은 "await"로 직접 실행 (detached로 던지지 않음)
            await self._start_after_preflight(params, gen)

            # 여기까지 왔으면 PC가 start_process를 호출한 상태(= RUNNING 진입)
            self._runner_state = "RUNNING"

        except asyncio.CancelledError:
            self.append_log("MAIN", "[Runner] START_SINGLE cancelled")

            # ✅ Runner가 stage 교체/STOP 처리 중 의도적으로 cancel한 경우:
            #    - 여기서 queue/UI/state를 건드리면 다음 stage(또는 STOP cleanup)가 망가질 수 있음
            if getattr(self, "_expected_stage_cancel_task", None) is asyncio.current_task():
                raise

            # ✅ 의도치 않은 cancel(외부 cancel/레이스)일 때만 최소 복구
            with contextlib.suppress(Exception):
                runtime_state.mark_finished("chamber", self.ch)
            self._runner_queue_mode = False
            self._runner_state = "IDLE"
            raise

        except Exception as e:
            self.append_log("MAIN", f"[Runner] START_SINGLE failed: {e!r}")
            # 실패 시 정리 + UI 리셋
            with contextlib.suppress(Exception):
                self._auto_connect_enabled = False
                await self._stop_device_watchdogs(light=False)
            with contextlib.suppress(Exception):
                self._host_run_set_explicit("실패", f"시작 실패: {e}")
            with contextlib.suppress(Exception):
                self._clear_queue_and_reset_ui()
            self._runner_state = "IDLE"

    
    async def _runner_stage_after_finish(self, ok: bool, detail: dict[str, Any]) -> None:
        """
        process_controller finished 이후:
        - 장치 정리
        - (큐 모드 + 성공이면) 다음 공정으로 advance
        """
        try:
            stopped = bool(detail.get("stopped", False))
            is_test = bool(detail.get("test_mode", False))
            is_test_cancel = bool(is_test and stopped)

            # 0) CH2 히터: 다음 공정도 히터를 쓰면 유지, 아니면 끈다(실패·정지·마지막 행 포함)
            try:
                await self._heater_after_row(ok=bool(ok), stopped=stopped, detail=detail)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.append_log("HEATER", f"⚠ 공정 종료 후 히터 처리 예외: {e!r}")

            # 1) 자동연결 차단 후 정리
            self._auto_connect_enabled = False

            if not is_test_cancel:
                self.append_log("MAIN", "[Runner] finished → device cleanup")
                await self._stop_device_watchdogs(light=False)
            else:
                self.append_log("MAIN", "[Runner] [TEST] STOP finished → cleanup skip")

            # 2) 공정 종료 후 공통 리셋
            self._last_polling_targets = None

            # 3) 큐 진행 여부 결정
            #    - STOP/stopped면 다음 공정으로 넘어가지 않음
            if self._runner_queue_mode and ok and (not stopped):
                self.append_log("MAIN", "[Runner] queue advance (ok)")
                self._runner_state = "COOLDOWN"

                # 중요:
                # AFTER_FINISH stage 내부에서 다음 stage를 직접 시작하면
                # 현재 _runner_stage_task가 아직 자기 자신(AFTER_FINISH)이라
                # "start_stage blocked: previous stage still alive kind=AFTER_FINISH"
                # 가 발생할 수 있다.
                #
                # 따라서 현재 stage가 완전히 끝난 뒤,
                # runner main 루프가 다음 START_QUEUE 명령을 처리하도록
                # 다음 틱에 enqueue만 하고 여기서는 바로 반환한다.
                self._soon(self._runner_put, _RunnerCmd(kind="START_QUEUE"))
                return

            # 큐 종료(실패/stop/마지막) → UI 정리
            self.append_log("MAIN", f"[Runner] queue end (ok={ok}, stopped={stopped}) → reset")
            self._runner_queue_mode = False
            with contextlib.suppress(Exception):
                self._clear_queue_and_reset_ui()
            self._runner_state = "IDLE"

        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.append_log("MAIN", f"[Runner] AFTER_FINISH exception: {e!r}")
            with contextlib.suppress(Exception):
                self._host_run_set_explicit("미확인", f"AFTER_FINISH 예외: {e}")
            with contextlib.suppress(Exception):
                self._clear_queue_and_reset_ui()
            self._runner_state = "IDLE"


    async def _runner_stage_advance_queue(self, was_successful: bool) -> None:
        """
        큐 모드(파일 기반 자동 공정) Runner Stage:
        - 다음 params 선택
        - delay step이면 대기 후 다음으로 계속
        - normal step이면 preflight → start_process 진입
        """
        try:
            if not was_successful:
                self.append_log("MAIN", "[Runner] prev failed → stop queue")
                self._runner_queue_mode = False
                with contextlib.suppress(Exception):
                    self._clear_queue_and_reset_ui()
                self._runner_state = "IDLE"
                return

            # ✅ delay step 재귀를 없애기 위해: 여기부터 루프로 돌린다.
            while True:
                # 다음 index
                self.current_process_index = int(getattr(self, "current_process_index", -1)) + 1
                q = list(getattr(self, "process_queue", []) or [])

                if self.current_process_index >= len(q):
                    self.append_log("MAIN", "[Runner] queue finished → reset")
                    self._runner_queue_mode = False
                    with contextlib.suppress(Exception):
                        self._host_run_set_explicit("성공", "")
                    with contextlib.suppress(Exception):
                        self._clear_queue_and_reset_ui()
                    self._runner_state = "IDLE"
                    return

                # 다음 step params
                params = q[self.current_process_index]
                self._update_ui_from_params(params)

                # ✅ CSV에 G1/G2/G3 Target이 비어있으면 DB에서 로딩 완료 대기
                _needs_db = not any([
                    str(params.get("G1 Target", "") or params.get("G1_target_name", "")).strip(),
                    str(params.get("G2 Target", "") or params.get("G2_target_name", "")).strip(),
                    str(params.get("G3 Target", "") or params.get("G3_target_name", "")).strip(),
                ])
                if _needs_db:
                    try:
                        await asyncio.wait_for(self._load_gun_targets(), timeout=3.0)
                    except asyncio.TimeoutError:
                        self.append_log(
                            "TARGET",
                            f"[CH{self.ch}] Gun Target DB 3초 초과 — 빈 값으로 진행 (공정 진행)"
                        )
                    except Exception as e:
                        self.append_log(
                            "TARGET",
                            f"[CH{self.ch}] Gun Target DB 실패: {e!r} — 빈 값으로 진행"
                        )

                # ------------------------------
                # (A) delay step 처리
                #  ① 전용 'delay' 컬럼 우선: 10 → 10분, 90s / 10m / 1h30m 형식 지원
                #  ② (하위호환) Process_name의 'delay 10m' 패턴
                # ------------------------------
                name = str(params.get("Process_name") or params.get("process_note", "")).strip()
                duration_s = 0.0
                label = ""

                _dcol = str(params.get("delay", "") or "").strip()
                if _dcol:
                    try:
                        duration_s = float(_dcol) * 60.0          # 숫자만 → 분
                        label = f"{_dcol}분"
                    except Exception:
                        duration_s = float(self._parse_duration_seconds(_dcol.lower()))
                        label = _dcol
                else:
                    m = re.match(r"^\s*delay\s*(\d+)\s*([smhd]?)\s*$", name, re.IGNORECASE) if name else None
                    if m:
                        amount = int(m.group(1))
                        unit = (m.group(2) or "m").lower()
                        factor = {"s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}[unit]
                        duration_s = float(amount) * factor
                        unit_txt = {"s": "초", "m": "분", "h": "시간", "d": "일"}[unit]
                        label = f"{amount}{unit_txt}"

                if duration_s > 0:
                    disp = name if name else f"delay {label}"

                    # ✅ 외부 START_SPUTTER는 "큐 공정이 정상 수락되어 delay 단계에 진입"한 시점도 성공으로 본다.
                    #    delay-first recipe에서는 실제 preflight가 나중에 실행되므로,
                    #    여기서 host 응답 future를 먼저 success로 완료해 timeout fail을 막는다.
                    self._host_report_start(True, f"delay accepted: {label}")

                    self.append_log("Process", f"[Runner] '{disp}' 단계: {label} 대기 시작")
                    # 상태 표시 + 카운트다운(취소 가능: STOP이 오면 stage task cancel됨)
                    remain = int(duration_s)
                    while remain > 0:
                        self._set_state_text(f"지연 대기 중: {label} · 남은 시간 {self._fmt_hms(remain)}")
                        await asyncio.sleep(1)
                        remain -= 1

                    self.append_log("Process", f"[Runner] '{disp}' 지연 완료 → 다음 스텝")
                    await asyncio.sleep(0)
                    continue

                # ------------------------------
                # (B) TEST MODE marker 처리 (기존과 동일)
                # ------------------------------
                marker = str(params.get("#") or "").strip().lower()
                if marker == "test":
                    time_str = str(params.get("time") or "").strip()
                    test_duration_sec = self._parse_duration_seconds(time_str.lower())
                    params["test_mode"] = True
                    params["test_duration_sec"] = test_duration_sec
                    if test_duration_sec > 0:
                        params.setdefault("process_time", round(test_duration_sec / 60.0, 3))
                    params.setdefault("process_note", params.get("Process_name") or "TEST")

                norm = self._normalize_params_for_process(params)

                # 검증(기존 동일)
                errs = self._validate_norm_params(norm)
                if errs:
                    with contextlib.suppress(Exception):
                        if not getattr(self, "_log_file_path", None):
                            self._open_run_log(norm)
                    self.append_log("Validate", "CSV 공정 파라미터 오류:\n - " + "\n - ".join(errs))
                    with contextlib.suppress(Exception):
                        self._host_report_start(False, "CSV 공정 파라미터 오류: " + "; ".join(errs))
                    self._runner_queue_mode = False
                    with contextlib.suppress(Exception):
                        self._host_run_set_explicit("실패", "레시피 파라미터 오류: " + "; ".join(errs))
                    with contextlib.suppress(Exception):
                        self._clear_queue_and_reset_ui()
                    self._runner_state = "IDLE"
                    return

                # 다음 공정은 새 로그 파일로
                self._log_file_path = None
                with contextlib.suppress(Exception):
                    self._open_run_log(norm)

                # ------------------------------
                # (C) 쿨다운(기존 동일)
                # ------------------------------
                try:
                    remain = float(runtime_state.remaining_cooldown("chamber", self.ch, 60.0))
                except Exception:
                    remain = 0.0

                first_step = (self.current_process_index == 0)
                delay_s = max(0.0, float(remain))

                if delay_s > 0.0 and not first_step:
                    reason = "쿨다운 대기"
                    self.append_log("MAIN", f"[Runner] cooldown wait: {delay_s:.1f}s ({reason})")
                    r = int(delay_s)
                    while r > 0:
                        self._set_state_text(f"다음 공정 대기중 ({reason}) · 남은 시간 {self._fmt_hms(r)}")
                        await asyncio.sleep(1)
                        r -= 1

                # ------------------------------
                # (D) preflight → start (await로 직접)
                # ------------------------------
                self._runner_state = "PREFLIGHT"
                self._run_gen = int(getattr(self, "_run_gen", 0)) + 1
                gen = self._run_gen
                self._active_run_gen = gen

                with contextlib.suppress(Exception):
                    runtime_state.mark_started("chamber", self.ch)

                await self._start_after_preflight(norm, gen)
                self._runner_state = "RUNNING"
                return

        except asyncio.CancelledError:
            self.append_log("MAIN", "[Runner] ADVANCE_QUEUE cancelled")

            if getattr(self, "_expected_stage_cancel_task", None) is asyncio.current_task():
                raise

            with contextlib.suppress(Exception):
                runtime_state.mark_finished("chamber", self.ch)

            self._runner_queue_mode = False
            self._runner_state = "IDLE"
            raise

        except Exception as e:
            self.append_log("MAIN", f"[Runner] ADVANCE_QUEUE failed: {e!r}")
            with contextlib.suppress(Exception):
                self._host_report_start(False, f"공정 시작 실패: {e}")
            with contextlib.suppress(Exception):
                self._host_run_set_explicit("실패", f"공정 시작 실패: {e}")
            self._runner_queue_mode = False
            with contextlib.suppress(Exception):
                self._auto_connect_enabled = False
                await self._stop_device_watchdogs(light=False)
            with contextlib.suppress(Exception):
                self._clear_queue_and_reset_ui()
            self._runner_state = "IDLE"
    # ======================= runner 메서드 =======================

    
    def _mfc_run_owner(self) -> str:
        """공유 MFC 에서 이 챔버를 가리키는 주체 이름(명령 owner / 런·폴링 사용자 이름)."""
        return f"chamber{self.ch}"

    def _mfc_other_users(self) -> set:
        """이 챔버의 MFC 를 지금 쓰는 '다른' 주체 = 폴링 사용자 ∪ 런 사용자 − 나."""
        return runtime_state.other_users(mfc_resource_key(self.mfc), self._mfc_run_owner())

    def _mfc_users_text(self) -> str:
        with contextlib.suppress(Exception):
            return ", ".join(sorted(self._mfc_other_users())) or "-"
        return "-"

    def _mfc_release_own(self, reason: str) -> None:
        """공유 중일 때 이 챔버 몫만 정리(대기열 전체 폐기/전체 초기화 없음)."""
        fn = getattr(self.mfc, "release_owner", None)
        if callable(fn):
            with contextlib.suppress(Exception):
                fn(self._mfc_run_owner(), reason=reason)

    def _skip_mfc_finalize_due_to_pc(self) -> bool:
        """
        이 챔버의 MFC 를 다른 주체(PC 또는 다른 챔버)가 아직 쓰고 있으면 True
        → 전체 정리(폴링 중단/대기열 폐기/상태 초기화/연결 종료)를 생략한다.
        장치 기준: 폴링 사용자 ∪ 런 사용자(시작 수락 ~ 자기 정리 끝) − 나. 채널 조합 하드코딩 없음.
        (예: CH2 PC 는 MFC1(가스)·MFC2(SP4) 를 런 동안 등록 → CH1 은 MFC1, CH2 는 MFC2 가 보호된다)
        """
        try:
            return bool(self._mfc_other_users())
        except Exception:
            return False


    async def _mfc_cleanup_if_unshared(self, mfc) -> None:
        """MFC 연결 종료 직전 재확인: 그 사이 다른 공정(PC 등)이 사용을 시작했으면 끊지 않는다.
        (재확인과 cleanup 시작 사이에 await 가 없어서, 반대편 시작과 엇갈리지 않는다)"""
        if self._skip_mfc_finalize_due_to_pc():
            self.append_log("MFC", f"연결 종료 직전 재확인: 다른 공정이 사용 중({self._mfc_users_text()}) → mfc cleanup 생략")
            return
        await mfc.cleanup()

    def _ig_in_use_by_pc(self) -> bool:
        """
        같은 CH 의 Plasma Cleaning 이 실행 중이면 True.
        PC 는 항상 선택한 CH 의 IG(ig1/ig2 — 이 챔버와 같은 객체)를 쓰고, 시작 수락~종료 정리 끝까지 running 이다.
        → 그동안 챔버는 이 IG 를 대기 취소/정리/상태 리셋/강제 종료하지 않는다(PC 의 Base 대기·연결 보호).
        """
        try:
            return bool(runtime_state.is_running("pc", int(self.ch)))
        except Exception:
            return False

    def _process_ig_poll_interval_ms(self) -> int:
        """스퍼터 공정 base 대기의 RDI 주기(ms). 채널 설정 PROCESS_IG_POLL_INTERVAL_MS(기본 1000). 이상값이면 1000."""
        try:
            v = int(float(self.cfg._get("PROCESS_IG_POLL_INTERVAL_MS", 1000)))
        except (TypeError, ValueError) as e:
            self.append_log("IG", f"⚠ PROCESS_IG_POLL_INTERVAL_MS 값 오류({e!r}) → 1000ms 사용")
            return 1000
        if v <= 0:
            self.append_log("IG", f"⚠ PROCESS_IG_POLL_INTERVAL_MS={v} (0 이하) → 1000ms 사용")
            return 1000
        return v

    def _process_base_hold_s(self) -> float:
        """목표 도달 뒤 유지 측정 시간(초). 채널 설정 PROCESS_BASE_PRESSURE_HOLD_S(기본 20). 0 이하 = 유지 측정 없음."""
        try:
            return max(0.0, float(self.cfg._get("PROCESS_BASE_PRESSURE_HOLD_S", 20.0)))
        except (TypeError, ValueError) as e:
            self.append_log("IG", f"⚠ PROCESS_BASE_PRESSURE_HOLD_S 값 오류({e!r}) → 20초 사용")
            return 20.0

    async def _ig_cleanup_if_unshared(self, ig) -> None:
        """IG 연결 종료 직전 재확인: 그 사이 같은 CH Plasma Cleaning 이 시작했으면 끊지 않는다.
        (재확인과 cleanup 시작 사이에 await 가 없다 — _mfc_cleanup_if_unshared 와 같은 형태)"""
        if self._ig_in_use_by_pc():
            self.append_log("IG", "연결 종료 직전 재확인: 같은 CH Plasma Cleaning 이 IG 사용 중 → ig cleanup 생략")
            return
        await ig.cleanup()

    async def _stop_device_watchdogs(self, *, light: bool = False) -> None:
        if light:
            with contextlib.suppress(Exception):
                if not self._skip_mfc_finalize_due_to_pc():
                    self.mfc.set_process_status(False)
            if self.dc_pulse:
                with contextlib.suppress(Exception): self.dc_pulse.set_process_status(False)
            if self.rf_pulse:
                with contextlib.suppress(Exception): self.rf_pulse.set_process_status(False)
            if self.dc_power and hasattr(self.dc_power, "set_process_status"):
                with contextlib.suppress(Exception): self.dc_power.set_process_status(False)
            if self.dc_power2 and hasattr(self.dc_power2, "set_process_status"):
                with contextlib.suppress(Exception): self.dc_power2.set_process_status(False)
            if self.rf_power and hasattr(self.rf_power, "set_process_status"):
                with contextlib.suppress(Exception): self.rf_power.set_process_status(False)
            return

        # ✅ 이번 cleanup이 “완전히 끝났는지” 표시
        #    - False면 정상 정리 완료
        #    - True면 정상 정리 실패(→ 아래에서 Force Recovery 승격)
        self._cleanup_timed_out = False

        pending_cleanup_names: list[str] = []

        # ✅ heavy 시작 직후도 한 번 더 OFF
        with contextlib.suppress(Exception):
            if self._skip_mfc_finalize_due_to_pc():
                self.append_log("MFC", f"다른 공정이 MFC 사용 중({self._mfc_users_text()}) "
                                       f"→ mfc 폴링/상태 리셋 생략(공유 자원 보호), 이 챔버 몫만 정리")
                self._mfc_release_own("cleanup")
            elif self.mfc and hasattr(self.mfc, "on_process_cleanup"):
                self.mfc.on_process_cleanup()          # 실패가 아니므로 라벨은 'cleanup'
            elif self.mfc and hasattr(self.mfc, "on_process_finished"):
                self.mfc.on_process_finished(False)
            elif self.mfc and hasattr(self.mfc, "set_process_status"):
                self.mfc.set_process_status(False)

        if self.dc_pulse:
            with contextlib.suppress(Exception): self.dc_pulse.set_process_status(False)
        if self.rf_pulse:
            with contextlib.suppress(Exception): self.rf_pulse.set_process_status(False)
        if self.dc_power and hasattr(self.dc_power, "set_process_status"):
            with contextlib.suppress(Exception): self.dc_power.set_process_status(False)
        if self.dc_power2 and hasattr(self.dc_power2, "set_process_status"):
            with contextlib.suppress(Exception): self.dc_power2.set_process_status(False)
        if self.rf_power and hasattr(self.rf_power, "set_process_status"):
            with contextlib.suppress(Exception): self.rf_power.set_process_status(False)

        loop = self._loop_from_anywhere()

        # 0) bg task cancel (timeout)
        try:
            current = asyncio.current_task()
            live = [t for t in getattr(self, "_bg_tasks", []) if t and not t.done() and t is not current]
            for t in live:
                with contextlib.suppress(Exception):
                    t.cancel()

            if live:
                try:
                    await asyncio.wait_for(asyncio.gather(*live, return_exceptions=True), timeout=5.0)
                except asyncio.TimeoutError:
                    self._cleanup_timed_out = True
                    with contextlib.suppress(Exception):
                        names = [getattr(t, "get_name", lambda: repr(t))() for t in live]
                    self.append_log("MAIN", f"⚠ bg task cancel timeout: {names!r}")
        finally:
            self._bg_tasks = []

        # 1) IG cancel (timeout 유지)
        #    ✅ 같은 CH Plasma Cleaning 이 IG 를 쓰는 중이면 건드리지 않는다(PC 의 Base 대기를 끊지 않도록)
        _skip_ig = self._ig_in_use_by_pc()
        if _skip_ig:
            self.append_log("IG", "같은 CH Plasma Cleaning 이 IG 사용 중 → IG 대기 취소/정리 생략 (공유 장치 보호)")
        try:
            if (not _skip_ig) and self.ig and hasattr(self.ig, "cancel_wait"):
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self._ig_cancel_for_cleanup(), timeout=2.0)
        except Exception:
            pass

        # 2) device cleanup (timeout)
        # 2-A) ✅ OES는 stop 요청만 던지고 기다리지 않는다.
        #      - one-shot 모드: 다음 공정에서 init을 다시 타도록 캐시 리셋
        #      - daemon 모드: OES daemon을 계속 유지하므로 캐시 유지
        if self.oes:
            with contextlib.suppress(Exception):
                if hasattr(self.oes, "stop_measurement"):
                    self._spawn_detached(
                        self.oes.stop_measurement(wait=False),
                        store=False,
                        name=f"Cleanup.OESAsync.CH{self.ch}.DETACHED",
                    )
                else:
                    self._spawn_detached(
                        self.oes.cleanup(),
                        store=False,
                        name=f"Cleanup.OESAsync.CH{self.ch}.DETACHED",
                    )

            # ✅ daemon 모드에서는 init 캐시를 깨지 않는다(상주 유지)
            if not bool(getattr(self.oes, "_daemon_enabled", False)):
                self._oes_initialized = False

        # 2-B) device cleanup (timeout) - ✅ OES는 제외하고 나머지만 기다림
        # ✅ PC가 mfc1(gas)을 공유 사용 중이면 self.mfc.cleanup()을 생략 (공유 자원 보호)
        _skip_mfc = self._skip_mfc_finalize_due_to_pc()
        if _skip_mfc:
            self.append_log("MFC", f"다른 공정이 MFC 사용 중({self._mfc_users_text()}) → mfc cleanup 생략 (공유 자원 보호)")
        cleanup_tasks: list[asyncio.Task] = []
        for dev in (self.ig, self.mfc, self.dc_pulse, self.rf_pulse, self.dc_power, self.dc_power2, self.rf_power, self.rga):
            if dev is self.mfc and _skip_mfc:
                continue
            if dev and hasattr(dev, "cleanup"):
                try:
                    # MFC/IG 는 연결 종료 직전에 다른 사용자를 한 번 더 확인한다
                    if dev is self.mfc:
                        coro = self._mfc_cleanup_if_unshared(dev)
                    elif dev is self.ig:
                        coro = self._ig_cleanup_if_unshared(dev)
                    else:
                        coro = dev.cleanup()
                except Exception:
                    continue
                try:
                    nm = getattr(dev, "NAME", None) or dev.__class__.__name__
                    cleanup_tasks.append(loop.create_task(coro, name=f"Cleanup.{nm}.CH{self.ch}"))
                except Exception:
                    cleanup_tasks.append(loop.create_task(coro))

        if cleanup_tasks:
            cleanup_timeout_s = 15.0  # ✅ OES 때문에 75초로 늘리지 않음
            done, pending = await asyncio.wait(cleanup_tasks, timeout=cleanup_timeout_s)
            if pending:
                self._cleanup_timed_out = True

                pn: list[str] = []
                with contextlib.suppress(Exception):
                    pn = [t.get_name() for t in pending]
                if not pn:
                    pn = [repr(t) for t in pending]
                pending_cleanup_names = list(pn)

                self.append_log("MAIN", f"⚠ device cleanup timeout: {pending_cleanup_names!r}")

                for t in pending:
                    with contextlib.suppress(Exception):
                        t.cancel()

                # ✅ cancel 했는데도 안 죽는 cleanup이 있으면 여기서 무한 대기 가능 → 2초로 끊음
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*pending, return_exceptions=True),
                        timeout=2.0
                    )
                except asyncio.TimeoutError:
                    self._cleanup_timed_out = True
                    with contextlib.suppress(Exception):
                        pn2 = [getattr(t, "get_name", lambda: repr(t))() for t in pending]
                    self.append_log("MAIN", f"⚠ cleanup cancel timeout(2s): {pn2!r} (detached/leaked)")

        # 2-C) ✅ 정리 중 출력 OFF 미확인 경고.
        #      펌프(Pump.*)는 _keepalive_tasks 로 상주하므로 정리 이후에 장치가 낸 이벤트도 처리된다.
        #      다만 '정리 중 대기 한도로 취소된 OFF' 는 결과 이벤트가 아예 없으므로 여기서 직접 알린다.
        for _dev, _nm in ((self.rf_pulse, "RF Pulse"), (self.dc_pulse, "DC Pulse"),
                          (self.dc_power, "DC Power"), (self.dc_power2, "DC Power2"),
                          (self.rf_power, "RF Power")):
            if _dev is None:
                continue
            if not getattr(_dev, "cleanup_off_unconfirmed", False):
                continue
            _w = f"⚠ 정리 중 {_nm} 출력 OFF 미확인 — 장비 출력 상태 확인 필요"
            with contextlib.suppress(Exception):
                self.append_log("MAIN", _w)
            if self.chat:
                with contextlib.suppress(Exception):
                    self.chat.notify_error_with_src(_nm, _w)
                    if hasattr(self.chat, "flush"):
                        self.chat.flush()

        # 3) footer 먼저
        #    ⚠ 장치 cleanup 의 마지막 상태 줄은 이벤트 펌프 → append_log → call_soon 으로
        #      몇 틱 늦게 큐에 들어온다. END 를 바로 넣으면 그 줄이 END 뒤로 밀리거나 유실된다.
        await self._settle_run_log_before_footer()
        with contextlib.suppress(Exception):
            self._close_run_log()

        # 4) writer 완전 종료 (timeout)
        #    내부 NAS flush(6.0s) + close(2.0s+2.0s) 가 직렬 실행되므로,
        #    호출측은 그보다 큰 10.0s 로 잡아 정상 케이스에서 오발동 방지.
        try:
            t = loop.create_task(self._shutdown_log_writer(), name=f"ShutdownLogWriter.CH{self.ch}")
            try:
                await asyncio.wait_for(t, timeout=10.0)
            except asyncio.TimeoutError:
                self._cleanup_timed_out = True
                self.append_log("MAIN", "⚠ log writer shutdown timeout")
                with contextlib.suppress(Exception):
                    t.cancel()
                    try:
                        await asyncio.wait_for(asyncio.gather(t, return_exceptions=True), timeout=2.0)
                    except asyncio.TimeoutError:
                        self._cleanup_timed_out = True
                        self.append_log("MAIN", "⚠ log writer cancel timeout(2s): leaked")
        except Exception:
            self._cleanup_timed_out = True
            with contextlib.suppress(Exception):
                self.append_log("MAIN", "⚠ log writer shutdown exception")

        # 5) 파일 경로/버퍼 초기화
        self._log_file_path = None
        with contextlib.suppress(Exception):
            self._prestart_buf.clear()

        self._bg_started = False
        self._devices_started = False
        self._run_select = None

        # ------------------------------------------------------------------
        # ✅ 정상 정리(Graceful cleanup) 완료 여부 판정
        #    - _cleanup_timed_out == False : 정상 정리 완료 → 다음 공정 진행 허용
        #    - _cleanup_timed_out == True  : 정상 정리 실패 → 자동 강제 복구(Force Recovery) 승격 시도
        # ------------------------------------------------------------------
        if not getattr(self, "_cleanup_timed_out", False):
            self._pending_device_cleanup = False
            # 강제 복구 카운터는 정상 정리 성공 시 리셋
            self._force_recover_count = 0
            return

        # ✅ 정상 정리 실패: 자동 강제 복구 시도
        ok_force = False
        with contextlib.suppress(Exception):
            ok_force = await asyncio.wait_for(
                self._force_recover_after_cleanup_timeout(pending_cleanup_names),
                timeout=25.0,
            )

        if ok_force:
            # 강제 복구가 성공하면 Start 제한을 해제하고 다음 공정으로 진행 가능
            self._cleanup_timed_out = False
            self._pending_device_cleanup = False
            self._force_recover_count = 0
            self.append_log("MAIN", "🧯 강제 복구 성공 → Start 제한 해제")
        else:
            # 강제 복구도 실패하면 안전상 Start 제한 유지
            self._pending_device_cleanup = True
            self.append_log("MAIN", "⚠ cleanup 미완료(타임아웃) + 강제 복구 실패 → Start 제한 유지")

    async def _force_recover_after_cleanup_timeout(self, pending_cleanup_names: list[str]) -> bool:
        """
        강제 복구(Force Recovery)

        목적:
        - 정상 정리(Graceful cleanup)가 timeout/누수로 실패했을 때,
          프로그램 재시작 없이 다음 공정을 계속할 수 있도록
          "통신/핸들/대기"를 최대한 강하게 끊고 내부 상태를 리셋한다.

        성공 기준(현실적 기준):
        - 여기서 예외 없이 수행되고, 최소한 'Start를 막아야 할 이유'를 줄였다고 판단되면 True
        - 반복 실패가 누적되면 False(재시작 권고)
        """
        # 가드: 너무 자주 강제복구하면 오히려 누수/불안정 증가
        self._force_recover_count = int(getattr(self, "_force_recover_count", 0)) + 1
        if self._force_recover_count > 3:
            self.append_log("MAIN", f"⚠ 강제 복구 {self._force_recover_count}회 반복 → 프로그램 재시작 권고")
            return False

        self.append_log("MAIN", f"🧯 강제 복구 시작 (count={self._force_recover_count}, pending={pending_cleanup_names!r})")

        # 0) 자동 연결/폴링 강제 OFF (통신이 계속 발생하면 MOXA idle disconnect도 안 걸릴 수 있음)
        self._auto_connect_enabled = False
        with contextlib.suppress(Exception):
            self._apply_polling_targets({"mfc": False, "dc_pulse": False, "rf_pulse": False, "dc": False, "rf": False})

        # 1) starter task들 취소 (있다면)
        try:
            st = getattr(self, "_starter_threads", None)
            if isinstance(st, dict) and st:
                live = [t for t in st.values() if isinstance(t, asyncio.Task) and (not t.done())]
                for t in live:
                    with contextlib.suppress(Exception):
                        t.cancel()
                if live:
                    with contextlib.suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(asyncio.gather(*live, return_exceptions=True), timeout=2.0)
                st.clear()
        except Exception:
            pass

        # 2) 장치 transport를 “가능한 만큼” 강제로 close (best-effort)
        dev_list = [
            ("IG", self.ig),
            ("MFC", self.mfc),
            ("DCPulse", self.dc_pulse),
            ("RFPulse", self.rf_pulse),
            ("DCPower", self.dc_power),
            ("DCPower2", self.dc_power2),
            ("RFPower", self.rf_power),
            ("RGA", self.rga),
            ("OES", self.oes),
        ]
        # ✅ 다른 공정이 쓰는 공유 장치는 강제로 닫지 않는다
        #    · IG  — 같은 CH Plasma Cleaning 실행 중(_ig_in_use_by_pc)
        #    · MFC — 다른 런/폴링 사용자 있음(_skip_mfc_finalize_due_to_pc, 무거운 정리와 같은 판정)
        _keep_shared: list[str] = []
        with contextlib.suppress(Exception):
            if self._ig_in_use_by_pc():
                _keep_shared.append("IG")
        with contextlib.suppress(Exception):
            if self._skip_mfc_finalize_due_to_pc():
                _keep_shared.append("MFC")
        if _keep_shared:
            self.append_log("MAIN", f"🧯 강제 복구: 다른 공정이 사용 중인 공유 장치는 닫지 않음 → {', '.join(_keep_shared)}")
        for name, dev in dev_list:
            if dev is None or name in _keep_shared:
                continue
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self._hard_close_device_transport(dev, name), timeout=3.0)

        # 3) 로그 writer가 누수(leaked)된 케이스는 executor/queue를 재생성해서 로그 기능을 살린다
        try:
            t = getattr(self, "_log_writer_task", None)
            if isinstance(t, asyncio.Task) and (not t.done()):
                with contextlib.suppress(Exception):
                    t.cancel()
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(asyncio.gather(t, return_exceptions=True), timeout=1.5)

            ex = getattr(self, "_log_io_exec", None)
            if ex is not None:
                with contextlib.suppress(Exception):
                    ex.shutdown(wait=False, cancel_futures=True)  # type: ignore[arg-type]

            self._log_io_exec = ThreadPoolExecutor(max_workers=1, thread_name_prefix=f"LogIO.CH{self.ch}")
            self._log_q = asyncio.Queue(maxsize=4096)
            self._log_writer_task = None
        except Exception:
            self.append_log("MAIN", "⚠ 강제 복구: log writer 재초기화 실패(무시)")

        # 4) 내부 상태 리셋 (다음 런에서 start/start_devices를 다시 태우도록)
        self._bg_started = False
        self._devices_started = False

        self.append_log("MAIN", "🧯 강제 복구 완료(최대한 복구 시도)")
        return True
    
    async def _hard_close_device_transport(self, dev: Any, label: str) -> None:
        """
        cleanup()이 timeout/누수로 실패했을 때, 가능한 방식으로 transport를 강제 close 한다.
        - 장치 클래스마다 메서드명이 달라서, 존재하는 메서드를 best-effort로 호출한다.
        """
        # 1) 장치가 제공하는 강제 종료류 메서드 우선 시도
        methods = [
            "force_close",
            "close_transport",
            "disconnect",
            "close",
            "shutdown",
            "stop",
            "abort",
            "reset_connection",
        ]

        for m in methods:
            fn = getattr(dev, m, None)
            if callable(fn):
                try:
                    r = fn()
                    if inspect.isawaitable(r):
                        await r
                except Exception:
                    pass

        # 2) 내부 transport 후보 속성에서 close() 시도
        candidate_attrs = [
            "_ser", "ser", "_serial", "serial",
            "_client", "client",
            "_sock", "sock", "_socket", "socket",
            "_writer", "writer",
            "_transport", "transport",
        ]

        for a in candidate_attrs:
            obj = getattr(dev, a, None)
            if obj is None:
                continue

            close_fn = getattr(obj, "close", None)
            if callable(close_fn):
                with contextlib.suppress(Exception):
                    r = close_fn()
                    if inspect.isawaitable(r):
                        await r

            wc = getattr(obj, "wait_closed", None)
            if callable(wc):
                with contextlib.suppress(Exception):
                    r = wc()
                    if inspect.isawaitable(r):
                        await r

        with contextlib.suppress(Exception):
            self.append_log("MAIN", f"🧯 force-close attempted: {label}")

    async def shutdown_fast_async(self) -> None:
        self._shutting_down = True
        self._auto_connect_enabled = False

        self._cancel_delay_task()

        try:
            if self.ig and hasattr(self.ig, "cancel_wait"):
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(self.ig.cancel_wait(), timeout=1.0)
        except Exception:
            pass

        loop = asyncio.get_running_loop()
        current = asyncio.current_task()

        # ✅ runner / stage task 먼저 정지
        runner_tasks = []
        for t in (
            getattr(self, "_runner_stage_task", None),
            getattr(self, "_runner_task", None),
        ):
            if isinstance(t, asyncio.Task) and (not t.done()) and t is not current:
                runner_tasks.append(t)

        for t in runner_tasks:
            with contextlib.suppress(Exception):
                t.cancel()

        if runner_tasks:
            with contextlib.suppress(Exception):
                await asyncio.gather(*runner_tasks, return_exceptions=True)

        self._runner_stage_task = None
        self._runner_stage_kind = None
        self._runner_task = None

        # ✅ 일반 bg task 정지
        live = [t for t in getattr(self, "_bg_tasks", []) if t and not t.done() and t is not current]
        for t in live:
            with contextlib.suppress(Exception):
                loop.call_soon(t.cancel)

        if live:
            with contextlib.suppress(Exception):
                await asyncio.gather(*live, return_exceptions=True)

        self._bg_tasks = []

        # ✅ keepalive task 정지
        keepalive = [
            t for t in getattr(self, "_keepalive_tasks", {}).values()
            if t and not t.done() and t is not current
        ]
        for t in keepalive:
            with contextlib.suppress(Exception):
                loop.call_soon(t.cancel)

        if keepalive:
            with contextlib.suppress(Exception):
                await asyncio.gather(*keepalive, return_exceptions=True)

        self._keepalive_tasks = {}

        self._bg_started = False
        self._devices_started = False
        self._run_select = None

        # ✅ 장치 정리
        tasks = []
        for dev in (self.ig, self.mfc, self.dc_pulse, self.rf_pulse, self.dc_power, self.dc_power2, self.rf_power, self.oes, self.rga):
            if not dev:
                continue
            try:
                if hasattr(dev, "cleanup_quick"):
                    tasks.append(dev.cleanup_quick())
                elif hasattr(dev, "cleanup"):
                    tasks.append(dev.cleanup())
            except Exception:
                pass

        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        # ✅ 로그 마무리
        with contextlib.suppress(Exception):
            self._close_run_log()

        with contextlib.suppress(Exception):
            await self._shutdown_log_writer()

        self._log_file_path = None
        with contextlib.suppress(Exception):
            self._prestart_buf.clear()


    def shutdown_fast(self) -> None:
        self._spawn_detached(self.shutdown_fast_async(), name=f"ShutdownFast.CH{self.ch}")

    # ------------------------------------------------------------------
    # 입력 검증 / 정규화 / delay 처리
    def _get_text(self, leaf: str) -> str:
        w = self._u(leaf)
        return w.toPlainText().strip() if w else ""

    def _validate_single_run_inputs(self) -> dict[str, Any] | None:
        if self.ch == 1:
            use_ar = bool(getattr(self._u("Ar_checkbox"), "isChecked", lambda: False)())
            use_o2 = bool(getattr(self._u("O2_checkbox"), "isChecked", lambda: False)())
            use_n2 = bool(getattr(self._u("N2_checkbox"), "isChecked", lambda: False)())
            if not (use_ar or use_o2 or use_n2):
                self._post_warning("선택 오류", "가스를 하나 이상 선택해야 합니다.")
                return None

            def _read_flow(name: str) -> float:
                txt = self._get_text(name) or "0"
                v = float(txt)
                if v < 0:
                    raise ValueError()
                return v

            try:
                ar_flow = _read_flow("arFlow_edit") if use_ar else 0.0
                o2_flow = _read_flow("o2Flow_edit") if use_o2 else 0.0
                n2_flow = _read_flow("n2Flow_edit") if use_n2 else 0.0
            except Exception:
                self._post_warning("입력값 확인", "가스 유량 입력을 확인하세요.")
                return None

            # ✅ CH1에서 RF-Pulse 임시 사용: 지원 여부(supports) 반영
            use_rf_pulse = self.supports_rf_pulse and bool(getattr(self._u("rfPulsePower_radio"), "isChecked", lambda: False)())
            use_dc_pulse = self.supports_dc_pulse and bool(getattr(self._u("dcPulsePower_radio"), "isChecked", lambda: False)())

            # ✅ RF/DC Pulse 동시 선택 거부 (같은 시리얼 포트 + 입력칸 공유)
            if use_rf_pulse and use_dc_pulse:
                self._post_warning(
                    "선택 오류",
                    "RF Pulse와 DC Pulse는 동시에 사용할 수 없습니다 "
                    "(같은 시리얼 포트, 입력칸 공유). 하나만 선택하세요."
                )
                return None

            # 최소 1개 선택
            if not (use_rf_pulse or use_dc_pulse):
                if self.supports_rf_pulse:
                    self._post_warning("선택 오류", "CH1은 RF-Pulse(또는 DC-Pulse) 중 하나를 선택해야 합니다.")
                elif self.supports_dc_pulse:
                    self._post_warning("선택 오류", "CH1은 DC-Pulse를 선택해야 합니다.")
                else:
                    self._post_warning("선택 오류", "CH1에서 사용 가능한 파워 장치가 없습니다.")
                return None

            # 기본값
            dc_pulse_power = 0.0; dc_pulse_freq = None; dc_pulse_off = None; dc_pulse_duty = None
            rf_pulse_power = 0.0; rf_pulse_freq = None; rf_pulse_duty = None

            if use_dc_pulse:
                # ---- 기존 DC-Pulse 검증 유지 ----
                try:
                    dc_pulse_power = float(self._get_text("dcPulsePower_edit") or "0")
                    if dc_pulse_power <= 0:
                        raise ValueError()
                except ValueError:
                    self._post_warning("입력값 확인", "DC-Pulse Target Power(W)를 확인하세요.")
                    return None

                txtf = self._get_text("dcPulseFreq_edit")
                if txtf:
                    try:
                        dc_pulse_freq = int(float(txtf))  # kHz
                        if dc_pulse_freq < 20 or dc_pulse_freq > 150:
                            raise ValueError()
                    except ValueError:
                        self._post_warning("입력값 확인", "DC-Pulse Freq(kHz)는 20..150 범위입니다.")
                        return None

                # ✅ 공유 입력칸은 DC 선택 시 Off Time(us). "DC"=DC 모드, 공란=유지
                txtd = self._get_text("dcPulseDutyCycle_edit")
                dc_pulse_off = self._parse_dcp_off_time_input(txtd, dc_pulse_freq)
                if dc_pulse_off is _DCP_OFF_INVALID:
                    return None

            if use_rf_pulse:
                # ---- CH2에서 쓰는 RF-Pulse 검증 로직을 CH1에도 동일 적용 ----
                try:
                    rf_pulse_power = float(self._get_text("dcPulsePower_edit") or "0")
                    if rf_pulse_power <= 0:
                        raise ValueError()
                except ValueError:
                    self._post_warning("입력값 확인", "RF Pulse Target Power(W)를 확인하세요.")
                    return None

                txtf = self._get_text("dcPulseFreq_edit")
                if txtf:
                    _fmax_khz = self._rfp_freq_max_khz()
                    try:
                        # ✅ CESAR 는 kHz 실수 허용(0.5kHz=500Hz). int 절단 금지
                        rf_pulse_freq = float(txtf)
                        if not (0.001 <= rf_pulse_freq <= _fmax_khz):
                            raise ValueError()
                    except ValueError:
                        self._post_warning(
                            "입력값 확인",
                            f"RF Pulse Freq(kHz)는 0.001..{_fmax_khz:g} 범위입니다.\n"
                            "(CESAR 사양 3-5: 1Hz~30kHz — 초과 시 W40으로 출력 차단)"
                        )
                        return None

                txtd = self._get_text("dcPulseDutyCycle_edit")
                if txtd:
                    try:
                        rf_pulse_duty = int(float(txtd))
                        if rf_pulse_duty < 1 or rf_pulse_duty > 99:
                            raise ValueError()
                    except ValueError:
                        self._post_warning("입력값 확인", "RF Pulse Duty(%) 1..99")
                        return None

            g1n = self._get_text("g1Target_name")
            g2n = self._get_text("g2Target_name")
            g3n = self._get_text("g3Target_name")

            return {
                "use_ms": bool(getattr(self._u("mainShutter_checkbox"), "isChecked", lambda: False)()),
                "use_g1": False, "use_g2": False, "use_g3": False,
                "use_ar": use_ar, "use_o2": use_o2, "use_n2": use_n2,
                "ar_flow": ar_flow, "o2_flow": o2_flow, "n2_flow": n2_flow,

                # CH1 단일공정에서는 연속파는 일단 미사용(필요하면 확장)
                "use_rf_power": False, "use_dc_power": False, "use_dc_power2": False,

                "use_dc_pulse": use_dc_pulse,
                "dc_pulse_power": dc_pulse_power,
                "dc_pulse_freq": dc_pulse_freq,
                "dc_pulse_off_time": dc_pulse_off,
                "dc_pulse_duty": (
                    100.0 if isinstance(dc_pulse_off, str)
                    else (_dcp_off_to_duty(float(dc_pulse_freq), float(dc_pulse_off))
                          if (dc_pulse_off is not None and dc_pulse_freq) else None)
                ),

                "use_rf_pulse": use_rf_pulse,
                "rf_pulse_power": rf_pulse_power,
                "rf_pulse_freq": rf_pulse_freq,
                "rf_pulse_duty": rf_pulse_duty,

                "G1_target_name": g1n, "G2_target_name": g2n, "G3_target_name": g3n,
                "use_power_select": bool(getattr(self._u("powerSelect_checkbox"), "isChecked", lambda: False)()),
            }

        elif self.ch == 2:
            # -----------------------------
            # ✅ CH2 단일 실행(UI) 검증/파라미터 생성
            # -----------------------------
            use_ar = bool(getattr(self._u("Ar_checkbox"), "isChecked", lambda: False)())
            use_o2 = bool(getattr(self._u("O2_checkbox"), "isChecked", lambda: False)())
            use_n2 = bool(getattr(self._u("N2_checkbox"), "isChecked", lambda: False)())

            if not (use_ar or use_o2 or use_n2):
                self._post_warning("선택 오류", "가스를 하나 이상 선택해야 합니다.")
                return None

            def _read_flow(name: str) -> float:
                txt = self._get_text(name) or "0"
                v = float(txt)
                if v < 0:
                    raise ValueError()
                return v

            try:
                ar_flow = _read_flow("arFlow_edit") if use_ar else 0.0
                o2_flow = _read_flow("o2Flow_edit") if use_o2 else 0.0
                n2_flow = _read_flow("n2Flow_edit") if use_n2 else 0.0
            except Exception:
                self._post_warning("입력값 확인", "가스 유량 입력을 확인하세요.")
                return None
            
            # ✅ CH2: 연속 파워(DC/RF)
            use_dc_power = bool(getattr(self._u("dcPower_checkbox"), "isChecked", lambda: False)())
            use_dc_power2 = bool(getattr(self._u("dcPower2_checkbox"), "isChecked", lambda: False)())
            use_rf_power = bool(getattr(self._u("rfPower_checkbox"), "isChecked", lambda: False)())

            dc_power = 0.0
            dc_power2 = 0.0
            rf_power = 0.0

            if use_dc_power:
                try:
                    dc_power = float(self._get_text("dcPower_edit") or "0")
                    if dc_power <= 0:
                        raise ValueError()
                except Exception:
                    self._post_warning("입력값 확인", "DC Power(W)를 확인하세요.")
                    return None

            if use_dc_power2:
                try:
                    dc_power2 = float(self._get_text("dcPower2_edit") or "0")
                    if dc_power2 <= 0:
                        raise ValueError()
                except Exception:
                    self._post_warning("입력값 확인", "DC2 Power(W)를 확인하세요.")
                    return None

            if use_rf_power:
                try:
                    rf_power = float(self._get_text("rfPower_edit") or "0")
                    if rf_power <= 0:
                        raise ValueError()
                except Exception:
                    self._post_warning("입력값 확인", "RF Power(W)를 확인하세요.")
                    return None

            # ✅ CH2: Pulse 선택(DC-Pulse / RF-Pulse)
            use_dc_pulse = self.supports_dc_pulse and bool(getattr(self._u("dcPulsePower_radio"), "isChecked", lambda: False)())
            use_rf_pulse = self.supports_rf_pulse and bool(getattr(self._u("rfPulsePower_radio"), "isChecked", lambda: False)())

            # ✅ RF/DC Pulse 동시 선택 거부 (같은 시리얼 포트 + 입력칸 공유)
            if use_rf_pulse and use_dc_pulse:
                self._post_warning(
                    "선택 오류",
                    "RF Pulse와 DC Pulse는 동시에 사용할 수 없습니다 "
                    "(같은 시리얼 포트, 입력칸 공유). 하나만 선택하세요."
                )
                return None

            # 기본값
            dc_pulse_power = 0.0
            dc_pulse_freq = None
            dc_pulse_off = None
            dc_pulse_duty = None

            rf_pulse_power = 0.0
            rf_pulse_freq = None
            rf_pulse_duty = None

            if use_dc_pulse:
                # ---- DC-Pulse 검증 (입력칸은 RF와 공유: CH1과 동일 UX) ----
                try:
                    dc_pulse_power = float(self._get_text("rfPulsePower_edit") or "0")
                    if dc_pulse_power <= 0:
                        raise ValueError()
                except Exception:
                    self._post_warning("입력값 확인", "DC-Pulse Target Power(W)를 확인하세요.")
                    return None

                txtf = self._get_text("rfPulseFreq_edit")
                if txtf:
                    try:
                        dc_pulse_freq = int(float(txtf))
                        if dc_pulse_freq < 20 or dc_pulse_freq > 150:
                            raise ValueError()
                    except Exception:
                        self._post_warning("입력값 확인", "DC-Pulse Freq(kHz)는 20..150 범위입니다.")
                        return None

                # ✅ 공유 입력칸은 DC 선택 시 Off Time(us). "DC"=DC 모드, 공란=유지
                txtd = self._get_text("rfPulseDutyCycle_edit")
                dc_pulse_off = self._parse_dcp_off_time_input(txtd, dc_pulse_freq)
                if dc_pulse_off is _DCP_OFF_INVALID:
                    return None

            if use_rf_pulse:
                # ---- RF-Pulse 검증 ----
                try:
                    rf_pulse_power = float(self._get_text("rfPulsePower_edit") or "0")
                    if rf_pulse_power <= 0:
                        raise ValueError()
                except Exception:
                    self._post_warning("입력값 확인", "RF-Pulse Target Power(W)를 확인하세요.")
                    return None

                txtf = self._get_text("rfPulseFreq_edit")
                if txtf:
                    _fmax_khz = self._rfp_freq_max_khz()
                    try:
                        # ✅ CESAR 는 kHz 실수 허용(0.5kHz=500Hz). int 절단 금지
                        rf_pulse_freq = float(txtf)
                        if not (0.001 <= rf_pulse_freq <= _fmax_khz):
                            raise ValueError()
                    except Exception:
                        self._post_warning(
                            "입력값 확인",
                            f"RF-Pulse Freq(kHz)는 0.001..{_fmax_khz:g} 범위입니다.\n"
                            "(CESAR 사양 3-5: 1Hz~30kHz — 초과 시 W40으로 출력 차단)"
                        )
                        return None

                txtd = self._get_text("rfPulseDutyCycle_edit")
                if txtd:
                    try:
                        rf_pulse_duty = int(float(txtd))
                        if rf_pulse_duty < 1 or rf_pulse_duty > 99:
                            raise ValueError()
                    except Exception:
                        self._post_warning("입력값 확인", "RF-Pulse Duty(%)는 1..99 범위입니다.")
                        return None

            # ✅ 최소 1개 파워 동작 선택 확인(정책)
            if not (use_dc_power or use_dc_power2 or use_rf_power or use_dc_pulse or use_rf_pulse):
                self._post_warning("선택 오류", "DC1/DC2/RF Power 또는 DC/RF Pulse 중 하나 이상 선택해야 합니다.")
                return None

            g1n = self._get_text("g1Target_name")
            g2n = self._get_text("g2Target_name")
            g3n = self._get_text("g3Target_name")

            return {
                "use_ms": bool(getattr(self._u("mainShutter_checkbox"), "isChecked", lambda: False)()),
                "use_g1": bool(getattr(self._u("G1_checkbox"), "isChecked", lambda: False)()),
                "use_g2": bool(getattr(self._u("G2_checkbox"), "isChecked", lambda: False)()),
                "use_g3": bool(getattr(self._u("G3_checkbox"), "isChecked", lambda: False)()),
                "use_ar": use_ar, "use_o2": use_o2, "use_n2": use_n2,
                "ar_flow": ar_flow, "o2_flow": o2_flow, "n2_flow": n2_flow,

                "use_dc_power": use_dc_power,
                "dc_power": dc_power,
                "use_dc_power2": use_dc_power2,
                "dc_power2": dc_power2,
                "use_rf_power": use_rf_power,
                "rf_power": rf_power,

                "use_dc_pulse": use_dc_pulse,
                "dc_pulse_power": dc_pulse_power,
                "dc_pulse_freq": dc_pulse_freq,
                "dc_pulse_off_time": dc_pulse_off,
                "dc_pulse_duty": (
                    100.0 if isinstance(dc_pulse_off, str)
                    else (_dcp_off_to_duty(float(dc_pulse_freq), float(dc_pulse_off))
                          if (dc_pulse_off is not None and dc_pulse_freq) else None)
                ),

                # CH2도 RF-Pulse 사용 가능
                "use_rf_pulse": use_rf_pulse,
                "rf_pulse_power": rf_pulse_power,
                "rf_pulse_freq": rf_pulse_freq,
                "rf_pulse_duty": rf_pulse_duty,

                # ✅ P.W select는 Start를 막지 않음: 값만 전달
                "use_power_select": bool(getattr(self._u("powerSelect_checkbox"), "isChecked", lambda: False)()),

                "G1_target_name": g1n, "G2_target_name": g2n, "G3_target_name": g3n,
            }

        # (방어) 혹시 모르는 값
        return None

    def _normalize_params_for_process(self, raw: RawParams) -> NormParams:
        def tf(v): return str(v).strip().upper() in ("T","TRUE","1","Y","YES")
        def fget(key, default="0"):
            try: return float(str(raw.get(key, default)).strip())
            except Exception: return float(default)
        def iget(key, default="0"):
            try: return int(float(str(raw.get(key, default)).strip()))
            except Exception: return int(default)
        _g1_raw = str(raw.get("G1 Target", "") or raw.get("G1_target_name", "")).strip()
        _g2_raw = str(raw.get("G2 Target", "") or raw.get("G2_target_name", "")).strip()
        _g3_raw = str(raw.get("G3 Target", "") or raw.get("G3_target_name", "")).strip()

        # ✅ CSV/params에 없으면 UI 위젯에서 직접 읽기 (DB 로딩값 포함)
        if not _g1_raw:
            _g1_raw = self._get_text("g1Target_name")
        if not _g2_raw:
            _g2_raw = self._get_text("g2Target_name")
        if not _g3_raw:
            _g3_raw = self._get_text("g3Target_name")

        _use_g1 = bool(raw.get("use_g1", False)) or tf(raw.get("gun1", "F"))
        _use_g2 = bool(raw.get("use_g2", False)) or tf(raw.get("gun2", "F"))
        _use_g3 = bool(raw.get("use_g3", False)) or tf(raw.get("gun3", "F"))

        if self.ch == 1:
            g1t, g2t, g3t = _g1_raw, "", ""
        else:
            g1t = _g1_raw if _use_g1 else ""
            g2t = _g2_raw if _use_g2 else ""
            g3t = _g3_raw if _use_g3 else ""

        # ▼ 추가: chuck_position(up/mid/down, 공란이면 스킵)
        _pos = str(raw.get("chuck_position", "")).strip().lower()
        if _pos not in ("up", "mid", "down"):
            _pos = ""

        def _opt_int_from_keys(*keys):
            for k in keys:
                s = str(raw.get(k, "")).strip()
                if s != "":
                    try:
                        return int(float(s))
                    except Exception:
                        return None
            return None

        def _float_from_keys(default: str, *keys):
            for k in keys:
                s = str(raw.get(k, "")).strip()
                if s != "":
                    try:
                        return float(s)
                    except Exception:
                        break
            return float(default)

        def _opt_float_from_keys(*keys):
            """공란이면 None, 숫자면 float. 변환 실패도 None(전수검증이 별도로 잡는다)."""
            for k in keys:
                s = str(raw.get(k, "")).strip()
                if s != "":
                    try:
                        return float(s)
                    except Exception:
                        return None
            return None

        def _off_time_from_keys(*keys):
            """Off Time [us] 파서. 공란=None(유지), "DC"=DC 모드, 숫자=us.
            해석 불가는 앞단 _validate_raw_rows 가 이미 막지만, 이중 안전망으로 로그를 남긴다."""
            for k in keys:
                sv = str(raw.get(k, "")).strip()
                if sv == "":
                    continue
                if sv.upper() == "DC":
                    return "DC"
                try:
                    return round(float(sv), 1)
                except Exception:
                    self.append_log(
                        "Params",
                        f"[경고] {k}='{sv}' 해석 불가 → 유지"
                    )
                    return None
            return None

        if self.ch == 1:
            # ✅ CH1: RF/DC Pulse 둘 다 CSV에서 독립적으로 사용 (두 컬럼 유지)
            use_dc_pulse = tf(raw.get("use_dc_pulse", "F"))
            dc_pulse_power = _float_from_keys("0", "dc_pulse_power")
            dc_pulse_freq  = _opt_int_from_keys("dc_pulse_freq")
            dc_pulse_off   = _off_time_from_keys("dc_pulse_off_time")
            dc_pulse_duty_legacy = _opt_int_from_keys("dc_pulse_duty_cycle")

            use_rf_pulse = tf(raw.get("use_rf_pulse", "F"))
            rf_pulse_power = _float_from_keys("0", "rf_pulse_power")
            # RF(CESAR)는 kHz 실수 허용 — int 절단 금지(0.5kHz = 500Hz)
            rf_pulse_freq  = _opt_float_from_keys("rf_pulse_freq")
            rf_pulse_duty  = _opt_int_from_keys("rf_pulse_duty_cycle")

        else:
            # ✅ CH2: 기존 키 그대로 사용
            use_dc_pulse = tf(raw.get("use_dc_pulse", "F"))
            dc_pulse_power = _float_from_keys("0", "dc_pulse_power")
            dc_pulse_freq  = _opt_int_from_keys("dc_pulse_freq")
            dc_pulse_off   = _off_time_from_keys("dc_pulse_off_time")
            dc_pulse_duty_legacy = _opt_int_from_keys("dc_pulse_duty_cycle")

            use_rf_pulse = tf(raw.get("use_rf_pulse", "F"))
            rf_pulse_power = _float_from_keys("0", "rf_pulse_power")
            rf_pulse_freq  = _opt_float_from_keys("rf_pulse_freq")
            rf_pulse_duty  = _opt_int_from_keys("rf_pulse_duty_cycle")

        # ── Off Time 결정 (CH1/CH2 공통) ──
        #    dc_pulse_off_time 이 1급. 없고 레거시 dc_pulse_duty_cycle 만 있으면 환산한다.
        if dc_pulse_off is None and dc_pulse_duty_legacy is not None:
            if dc_pulse_freq:
                dc_pulse_off = _dcp_duty_to_off(float(dc_pulse_freq), float(dc_pulse_duty_legacy))
                self.append_log(
                    "Params",
                    f"[호환] dc_pulse_duty_cycle {dc_pulse_duty_legacy}% @{dc_pulse_freq}kHz "
                    f"→ dc_pulse_off_time {dc_pulse_off:.1f}us 로 환산"
                )
            else:
                self.append_log(
                    "Params",
                    f"[경고] dc_pulse_duty_cycle={dc_pulse_duty_legacy}% 가 있으나 dc_pulse_freq 가 비어 "
                    "Off Time 으로 환산할 수 없습니다 → Off Time 유지(keep)"
                )

        # 표시용 듀티(파생값). Off Time 과 주파수가 모두 있을 때만 계산한다.
        if isinstance(dc_pulse_off, str):          # "DC"
            dc_pulse_duty = 100.0
        elif dc_pulse_off is not None and dc_pulse_freq:
            dc_pulse_duty = _dcp_off_to_duty(float(dc_pulse_freq), float(dc_pulse_off))
        else:
            dc_pulse_duty = None

        # ✅ dep.rate: CSV 헤더가 "dep.rate"(점) 또는 "dep_rate"(밑줄) 둘 다 지원
        def fget_deprate() -> float | None:
            for key in ("dep_rate", "dep.rate"):
                s = str(raw.get(key, "")).strip()
                if s:
                    try:
                        v = float(s)
                        return v if v > 0 else None
                    except Exception:
                        pass
            return None

        _dep_rate  = fget_deprate()
        _thickness = fget("thickness", "0") or None

        # ✅ process_time 역산: CSV에서 비어있고 dep_rate + thickness가 모두 있으면 자동 계산
        _process_time = fget("process_time", "0")
        if _process_time <= 0.0 and _dep_rate and _thickness:
            try:
                _process_time = float(_thickness) / float(_dep_rate) / 60.0  # nm / (nm/s) / 60 = 분
                self.append_log("Params", f"process_time 자동 계산: {_thickness}nm ÷ {_dep_rate}nm/s = {_process_time:.3f}분")
            except Exception:
                pass

        res: NormParams = {
            "base_pressure":     fget("base_pressure", "1e-5"),
            "working_pressure":  fget("working_pressure", "0"),
            "process_time":      _process_time,
            "dep_rate":          _dep_rate,
            "thickness":         _thickness,
            "shutter_delay":     fget("shutter_delay", "0"),
            "integration_time":  iget("integration_time", "60"),
            "dc_power":          fget("dc_power", "0"),
            "dc_power2":         fget("dc_power2", "0"),
            "rf_power":          fget("rf_power", "0"),

            "use_dc_pulse":      use_dc_pulse,
            "dc_pulse_power":    dc_pulse_power,
            "dc_pulse_freq":     dc_pulse_freq,
            "dc_pulse_off_time": dc_pulse_off,     # us | "DC" | None (1급)
            "dc_pulse_duty":     dc_pulse_duty,    # 표시용 파생값

            "use_rf_pulse":      use_rf_pulse,
            "rf_pulse_power":    rf_pulse_power,
            "rf_pulse_freq":     rf_pulse_freq,
            "rf_pulse_duty":     rf_pulse_duty,

            "use_rf_power":      tf(raw.get("use_rf_power", "F")),
            "use_dc_power":      tf(raw.get("use_dc_power", "F")),
            "use_dc_power2":     tf(raw.get("use_dc_power2", "F")),
            "use_ar":            tf(raw.get("Ar", "F")),
            "use_o2":            tf(raw.get("O2", "F")),
            "use_n2":            tf(raw.get("N2", "F")),
            "ar_flow":           fget("Ar_flow", "0"),
            "o2_flow":           fget("O2_flow", "0"),
            "n2_flow":           fget("N2_flow", "0"),
            "use_g1":            _use_g1,
            "use_g2":            _use_g2,
            "use_g3":            _use_g3,
            "use_ms":            tf(raw.get("main_shutter", "F")),
            "process_note":      raw.get("Process_name", raw.get("process_note", "")),
            "G1_target_name":    g1t, "G2_target_name": g2t, "G3_target_name": g3t,
            "G1 Target":         g1t, "G2 Target": g2t, "G3 Target": g3t,
            "use_power_select":  tf(raw.get("power_select", "F")),

            # ★ 추가
            "chuck_position":    _pos,

            # CH2 히터(2단계)
            "use_heater":        tf(raw.get("use_heater", "F")),
            "heater_temp":       _opt_float_from_keys("heater_temp"),
            "heater_ramp":       _opt_float_from_keys("heater_ramp"),
            "heater_soak":       _opt_float_from_keys("heater_soak"),
            "use_thickness":     tf(raw.get("use_thickness", "F")),   # 두께 모니터로 종료(Thickness 모드) — 공란·열 없음 = 미사용
            # 두께 모니터 Thickness 모드 — 값별로 레시피 우선, 비우면 Factor 팝업 값(Time 모드는 쓰지 않음)
            "tooling":           _opt_float_from_keys("tooling"),
            "density":           _opt_float_from_keys("density"),
            "z_factor":          _opt_float_from_keys("z_factor"),
        }
        if not res["use_heater"] and (res["heater_temp"] is not None or res["heater_ramp"] is not None
                                      or res["heater_soak"] is not None):
            self.append_log("Params", f"use_heater=F 이므로 히터를 쓰지 않습니다 "
                                      f"(heater_temp={res['heater_temp']}, heater_ramp={res['heater_ramp']}, "
                                      f"heater_soak={res['heater_soak']} 은 무시)")
            res["heater_temp"] = None
            res["heater_ramp"] = None
            res["heater_soak"] = None

        # ✅ (옵션) DC Pulse 중간 power 변경용 컬럼 전달
        # - 비어있으면 ProcessController가 기존처럼 무시함
        res["power_change_time"] = str(raw.get("power_change_time", "") or "").strip()
        res["change_power_value"] = str(raw.get("change_power_value", "") or "").strip()

        # ------------------------------------------------------------
        # ✅ Pulse 파라미터 정규화
        #  - use_*_pulse 컬럼이 "사용 여부의 유일한 기준"이다.
        #    power/freq/duty 값으로 사용을 추정(승격)하지 않는다.
        #  - use_*=F 이면 남아 있는 값은 0/None 으로 지워서 하류로 새지 않게 한다.
        #  - CH1/CH2 각자 독립된 RF Pulse 장비 사용 (CH1: port 4008, CH2: port 4005)
        # ------------------------------------------------------------
        def _normalize_pulse(kind: str, supported: bool) -> None:
            """kind: "rf" | "dc" """
            use_key = f"use_{kind}_pulse"
            p_key, f_key, d_key = (f"{kind}_pulse_power",
                                   f"{kind}_pulse_freq",
                                   f"{kind}_pulse_duty")
            label = "RF-Pulse" if kind == "rf" else "DC-Pulse"

            _power = res.get(p_key, 0.0) or 0.0
            _freq = res.get(f_key)
            _duty = res.get(d_key)

            def _clear() -> None:
                res[use_key] = False
                res[p_key] = 0.0
                res[f_key] = None
                res[d_key] = None
                if kind == "dc":
                    res["dc_pulse_off_time"] = None

            if bool(res.get(use_key)):
                if supported:
                    return
                _clear()
                self.append_log(
                    "Params",
                    f"CH{self.ch}: {label} 미지원 설정 → OFF 처리합니다.",
                )
                return

            # use_*=F : 값이 남아 있으면 무시했음을 한 줄 남긴다(경고일 뿐, 공정을 막지 않는다)
            _had_value = False
            try:
                _had_value = float(_power) > 0.0
            except Exception:
                _had_value = False
            _had_value = _had_value or (_freq is not None) or (_duty is not None)

            _clear()
            if _had_value:
                self.append_log(
                    "Params",
                    f"{label}: {use_key}=F 이므로 사용하지 않습니다 "
                    f"(레시피의 power={_power}, freq={_freq}, duty={_duty} 은 무시).",
                )

        _normalize_pulse("rf", bool(self.supports_rf_pulse))
        _normalize_pulse("dc", bool(self.supports_dc_pulse))

        # 🔒 CH1은 N2 라인이 없으므로 강제 무시
        if self.ch == 1:
            if res.get("use_n2") or (res.get("n2_flow", 0.0) or 0.0) > 0.0:
                self.append_log("Params", "CH1은 N2 미지원 → N2 설정을 무시합니다.")
            res["use_n2"] = False
            res["n2_flow"] = 0.0

        # TEST MODE 행(# = test): 러너가 붙인 표시·시간을 그대로 넘긴다.
        # 공정 컨트롤러는 test_mode 가 있으면 장비 제어 없이 DELAY 한 단계만 만든다(_create_process_sequence).
        # 이 키가 빠지면 TEST 행이 실제 공정으로 취급된다(2026-03-04 러너 재구성 때 생긴 문제).
        if bool(raw.get("test_mode", False)):
            res["test_mode"] = True
            try:
                res["test_duration_sec"] = float(raw.get("test_duration_sec") or 0.0)
            except (TypeError, ValueError):
                res["test_duration_sec"] = 0.0
            res["time"] = str(raw.get("time", "") or "").strip()

        return res

    # --- delay 단계 ---
    def _graph_reset_safe(self) -> None:
        try:
            self.graph.reset()
        except Exception:
            self.append_log("Graph", "reset skipped (headless)")

    def _graph_clear_rga_plot_safe(self) -> None:
        try:
            self.graph.clear_rga_plot()
        except Exception:
            self.append_log("Graph", "clear_rga_plot skipped (headless)")

    def _graph_update_rga_safe(self, x, y) -> None:
        try:
            x_list = x.tolist() if hasattr(x, "tolist") else x
            y_list = y.tolist() if hasattr(y, "tolist") else y
            self.graph.update_rga_plot(x_list, y_list)
        except Exception as e:
            self.append_log("Graph", f"update_rga_plot skipped: {e!r}")

    def _safe_clear_oes_plot(self) -> None:
        try: self.graph.clear_oes_plot()
        except Exception as e:
            self.append_log("OES", f"그래프 초기화 실패(무시): {e!r}")

    def _post_update_oes_plot(self, x: Sequence[float], y: Sequence[float]) -> None:
        def _safe_draw():
            try:
                # ✅ 종료 중이면 그래프 갱신 자체를 버림
                if getattr(self, "_shutting_down", False):
                    return

                graph = getattr(self, "graph", None)
                if not graph or not _qt_is_valid(graph):
                    return

                # ✅ 최소한 OES 그래프 핵심 객체가 살아있는지 확인
                for obj_name in ("oes_series", "oes_axis_x", "oes_axis_y"):
                    obj = getattr(graph, obj_name, None)
                    if obj is None or not _qt_is_valid(obj):
                        return

                xx = x.tolist() if hasattr(x, "tolist") else list(x)
                yy = y.tolist() if hasattr(y, "tolist") else list(y)
                graph.update_oes_plot(xx, yy)

            except Exception as e:
                self.append_log("OES", f"그래프 업데이트 실패(무시): {e!r}")

        self._soon(_safe_draw)

    # ------------------------------------------------------------------
    # 폴링/상태
    def _apply_polling_targets(self, targets: TargetsMap) -> None:
        mfc_on = bool(targets.get('mfc', False))
        dcpl_on = bool(targets.get('dc_pulse', False))
        rfpl_on = bool(targets.get('rf_pulse', False))
        dc_on   = bool(targets.get('dc', False))
        dc2_on  = bool(targets.get('dc2', False))
        rf_on   = bool(targets.get('rf', False))

        # ✅ 어떤 폴링이라도 실제로 켜야 할 때 + 자동연결 허용 + 공정 실행 중일 때만 자동 기동
        if (mfc_on or dcpl_on or rfpl_on or dc_on or dc2_on or rf_on) \
                and self._auto_connect_enabled \
                and self.process_controller.is_running:
            self._ensure_background_started()

        # ★ 챔버 공정에서 MFC 폴링을 켜는 시점에 mask reset
        #   (PC가 분리해놨을 수 있으므로 안전한 default 둘 다 True로 복귀.
        #    이로써 PC + 챔버 동시 실행 시 챔버의 R5/R60 폴링 보장)
        # ★ MFC 는 PC 런타임과 인스턴스를 공유할 수 있다 → 사용자 집합(runtime_state)로 소유권 관리.
        #   켤 때: 획득 → 마스크 원복 → 기동. 끌 때: 해제 후 마지막 사용자였을 때만 폴링 중단.
        _mfc_key = mfc_resource_key(self.mfc)
        _mfc_owner = f"chamber{self.ch}"
        if mfc_on:
            with contextlib.suppress(Exception):
                runtime_state.acquire_shared(_mfc_key, _mfc_owner)
            with contextlib.suppress(Exception):
                if hasattr(self.mfc, "set_poll_mask"):
                    self.mfc.set_poll_mask(gas=True, pressure=True)
            with contextlib.suppress(Exception):
                self.mfc.set_process_status(True)
        else:
            _left = 0
            with contextlib.suppress(Exception):
                _left = runtime_state.release_shared(_mfc_key, _mfc_owner)
            if _left == 0:
                with contextlib.suppress(Exception):
                    self.mfc.set_process_status(False)
            else:
                with contextlib.suppress(Exception):
                    self.append_log("MFC", f"{_mfc_key} 폴링 유지 — 사용 중: "
                                           f"{', '.join(sorted(runtime_state.shared_users(_mfc_key)))}")

        if self.dc_pulse:
            with contextlib.suppress(Exception):
                # ✅ True/False 모두 직접 전달(다른 장치들과 일관)
                self.dc_pulse.set_process_status(dcpl_on)

        if self.rf_pulse:
            with contextlib.suppress(Exception):
                self.rf_pulse.set_process_status(rfpl_on)

        if self.dc_power and hasattr(self.dc_power, "set_process_status"):
            with contextlib.suppress(Exception):
                self.dc_power.set_process_status(dc_on)

        if self.dc_power2 and hasattr(self.dc_power2, "set_process_status"):
            with contextlib.suppress(Exception):
                self.dc_power2.set_process_status(dc2_on)

        if self.rf_power and hasattr(self.rf_power, "set_process_status"):
            with contextlib.suppress(Exception):
                self.rf_power.set_process_status(rf_on)

    # ------------------------------------------------------------------
    # 로그
    def _cam_log(self, msg: str) -> None:
        """CameraRecorder(백그라운드 스레드) 메시지를 공정 로그 + 화면으로 보낸다.
        append_log가 내부 _soon으로 이미 스레드 마샬링하므로 직접 호출해도 안전하다."""
        self.append_log("CAM", msg)

    # ============================= 두께 모니터(2단계: 공정 연동) =============================
    _THK_GUNS = ("G1", "G2", "G3")

    def attach_thickness(self, svc) -> None:
        """main.py 가 두께 모니터 서비스를 붙인다. 상태 리스너로 공정 기록·Thickness 모드 종료 판정을 한다."""
        self._thickness = svc
        svc.add_listener(self._on_thickness_status)
        _p, warns = load_judge_params(self.cfg.mod)
        for w in warns:
            self.append_side_log("THICKNESS", f"⚠ 두께 판정 설정: {w}")

    def set_thickness_view(self, cb) -> None:
        """패널 진행 영역(종료 방식·목표·진행률·문구) 갱신 콜백 — cb(mode, target, pct, text)."""
        self._thk_view = cb

    def _thk_view_set(self, mode: str, target: str, pct, text: str) -> None:
        cb = getattr(self, "_thk_view", None)
        if cb is None:
            return
        try:
            cb(mode, target, pct, text)
        except Exception:
            pass

    def _thickness_supported(self) -> bool:
        """이 채널이 두께 모니터를 공정에 쓰는가 — SUPPORTS_THICKNESS=true 이고 서비스가 붙어 있음(모드 판정·ETA 하한 공용)."""
        if getattr(self, "_thickness", None) is None:
            return False
        try:
            return bool(self.cfg._get("SUPPORTS_THICKNESS", False))
        except Exception:
            return False

    def _thickness_start_plan(self, params) -> tuple[bool, str, str]:
        """시작 때 두께 모니터 사용 판정 — (Thickness 모드, 거절 코드, 거절 문구). 거절 없음이면 코드·문구는 "".
        use_thickness 켜짐인데 이 채널이 두께 모니터를 쓰지 않으면 시간으로 바꾸지 않고 거절한다(E849)."""
        supported = self._thickness_supported()
        if use_thickness_on((params or {}).get("use_thickness")) and not supported:
            try:
                cfg_on = bool(self.cfg._get("SUPPORTS_THICKNESS", False))
            except Exception:
                cfg_on = False
            if not cfg_on:
                msg = (f"CH{self.ch} 은 두께 모니터를 쓰지 않는 채널입니다(settings.json SUPPORTS_THICKNESS=false) — "
                       f"use_thickness 를 F(체크 해제)로 두면 시간으로 진행합니다")
            else:
                msg = (f"CH{self.ch} 두께 모니터 서비스가 시작되지 않았습니다(프로그램 시작 때 THICKNESS 로그 확인) — "
                       f"use_thickness 를 F(체크 해제)로 두면 시간으로 진행합니다")
            return False, "E849", msg
        return thickness_mode_of((params or {}).get("use_thickness"), supported), "", ""

    def _thickness_check_link(self) -> tuple[str, str]:
        """두께 모니터 통신·크리스탈·최근 값 점검 — (코드, 문구), 통과면 ("", ""). Thickness 모드 시작 전 점검과 Time 모드 기록 준비 공용."""
        svc = self._thickness
        jp, _w = load_judge_params(self.cfg.mod)
        st = svc.status() if svc is not None else {}
        ok_ts = st.get("ok_ts")
        fresh = ok_ts is not None and svc is not None and (svc.clock() - float(ok_ts)) <= jp.ready_fresh_s
        link = st.get("link_ok") if "link_ok" in st else fresh     # 통신(정상 프레임) — 값 유무와 무관
        age = "" if (svc is None or ok_ts is None) else f" (마지막 정상 값 {svc.clock() - float(ok_ts):.0f}초 전)"
        if svc is None or not st.get("connected") or not link:
            return "E840", f"두께 모니터 응답 없음 — 연결·최근 {jp.ready_fresh_s:g}초 안 정상 두께 값이 필요합니다{age}"
        if st.get("crystal_ok") is False:
            return "E841", "두께 모니터 XTAL FAIL(크리스탈 이상) — 크리스탈을 확인하십시오"
        if not fresh:
            return "E840", f"두께 값 없음(통신은 정상) — 최근 {jp.ready_fresh_s:g}초 안 정상 두께 값이 필요합니다{age}"
        return "", ""

    def _thickness_check_basic(self, params) -> tuple[str, str]:
        """Chuck 이동 전 점검 — (코드, 문구), 통과면 ("", "")."""
        code, msg = self._thickness_check_link()
        if code:
            return code, msg
        dep, thk = params.get("dep_rate"), params.get("thickness")
        try:
            dep_v, thk_v = float(dep or 0), float(thk or 0)
        except Exception:
            dep_v, thk_v = 0.0, 0.0
        if dep_v <= 0 or thk_v <= 0:
            return "E842", f"Thickness 모드에는 dep_rate·thickness 가 0 보다 커야 합니다(dep_rate={dep}, thickness={thk})"
        guns = [g for g in self._THK_GUNS if params.get(f"use_{g.lower()}")]
        if len(guns) != 1:
            what = "co-sputter(" + "+".join(guns) + ")" if guns else "사용 건 없음"
            return "E843", f"Thickness 모드는 건 1개만 쓸 수 있습니다 — {what}"
        conflict = self.process_controller.thickness_mid_change_conflict(params)
        if conflict:
            return "E844", conflict
        return "", ""

    async def _thickness_time_prepare(self, params, chuck_ok: bool) -> None:
        """Time 모드(두께 모니터가 붙은 채널) — Thickness 모드와 같은 Factor 적용을 시도한다. 시작은 막지 않는다.
        성공: params["thickness_time_record"]=True → 컨트롤러가 Shutter Delay 뒤·Main Shutter 앞에 THICKNESS_ZERO 를 넣고,
              기록은 영점 기준점 기준(마지막 − 기준점) + Factor 열.
        실패·co-sputter·건 없음: 장비에 쓰지 않고 영점도 없음 — 기록은 지금처럼 차이(마지막 − 처음),
              사유는 THICKNESS 로그 1줄 + 이번 런 경고 + Fallback Reason 열(params["thickness_record_note"])."""
        params.pop("thickness_time_record", None)
        params.pop("thickness_record_note", None)
        reason = ""
        try:
            guns = [g for g in self._THK_GUNS if params.get(f"use_{g.lower()}")]
            if len(guns) != 1:
                reason = ("co-sputter(" + "+".join(guns) + ") — Factor 미적용") if guns else "사용 건 없음 — Factor 미적용"
            else:
                code, msg = self._thickness_check_link()
                if not code:
                    code, msg = await self._thickness_apply_material(params, chuck_ok, time_mode=True)
                if code:
                    reason = f"[{code}] {msg} — Factor 미적용"
        except Exception as e:
            reason = f"Factor 적용 예외({e!r}) — Factor 미적용"
        if reason:
            self._thk_pre = None
            params["thickness_record_note"] = reason
            self.append_log("THICKNESS", f"⚠ Time 모드 두께 기록 — {reason} → 영점 없이 메인 공정 구간 두께 차이로 기록")
            with contextlib.suppress(Exception):
                self._run_warnings.append(f"두께 기록: {reason}")
            return
        params["thickness_time_record"] = True

    async def _thickness_apply_material(self, params, chuck_ok: bool, *, time_mode: bool = False) -> tuple[str, str]:
        """Chuck 위치 확정 뒤 Factor 확인 → 장비에 density/Z/tooling 쓰기(되읽기 확인, 1회 재시도). (코드, 문구).
        time_mode=True(Time 모드 두께 기록) — 같은 동작, 로그 머리만 다르다(목표 없음). 실패 처리(차단 여부)는 호출부가 정한다."""
        svc = self._thickness
        chuck = str(params.get("chuck_position") or "").strip().lower()
        if not chuck_ok and self.plc:
            actual = await self._read_chuck_pos(self.ch)          # 이동 실패 — 레시피 값 대신 실제 위치
            if actual != chuck:
                self.append_log("THICKNESS", f"Chuck 이동 실패 — Factor 는 실제 위치 '{actual}' 기준")
            chuck = actual
        if chuck not in ("up", "mid", "down"):
            return "E845", f"Chuck 위치를 알 수 없어(값 '{chuck or '-'}') tooling 을 정할 수 없습니다"
        gun = [g for g in self._THK_GUNS if params.get(f"use_{g.lower()}")][0]
        fac = svc.factors
        where = f"(화면 [Factor 설정] 또는 {svc.cfg.factor_file})"

        def _rv(key):
            v = params.get(key)
            try:
                return None if v in (None, "") else float(v)
            except Exception:
                return None
        # 값별로 레시피 우선, 비우면 Factor 팝업(tooling = chuck×건, density·Z = 건 재료) — 각각 따로
        r_tool, r_dens, r_z = _rv("tooling"), _rv("density"), _rv("z_factor")
        missing: list[str] = []
        tooling = r_tool if r_tool is not None else fac.tooling_for(chuck, gun)
        if tooling is None:
            missing.append(f"tooling — 레시피 없음, Factor {chuck}×{gun} 미설정")
        mat, mat_err = None, ""
        if r_dens is None or r_z is None:                          # 재료는 레시피에 없는 값이 있을 때만 본다
            name = fac.material_name(gun)
            if not name:
                mat_err = f"Factor {gun} 재료 미선택"
            else:
                mat = svc.find_material(name)
                if mat is None:
                    mat_err = f"Factor {gun} 재료 '{name}' 가 재료 목록에 없음(화면 [Factor 설정] → [재료 목록 편집])"
        density = r_dens if r_dens is not None else (float(mat.density) if mat is not None else None)
        z_factor = r_z if r_z is not None else (float(mat.z_factor) if mat is not None else None)
        lack = [n for n, v in (("density", density), ("Z", z_factor)) if v is None]
        if lack:
            missing.append(f"{'·'.join(lack)} — 레시피 없음, {mat_err}")
        if missing:
            return "E845", f"Factor 미설정 — {' / '.join(missing)} {where}"
        src_t = "recipe" if r_tool is not None else "factor"
        src_d = "recipe" if r_dens is not None else "factor"
        src_z = "recipe" if r_z is not None else "factor"
        used_mat = mat if (src_d == "factor" or src_z == "factor") else None
        try:
            got = await svc.set_material(float(density), float(z_factor), float(tooling),
                                         material=used_mat.name if used_mat is not None else "")
        except Exception as e:
            return "E846", f"두께 모니터에 재료값을 쓰지 못함(되읽기 확인 실패 포함): {e}"
        factor_source = f"T:{src_t} D:{src_d} Z:{src_z}"
        recipe_used = [n for n, s in (("tooling", src_t), ("density", src_d), ("z_factor", src_z)) if s == "recipe"]
        params["thickness_factor_note"] = f"레시피 지정({', '.join(recipe_used)})" if recipe_used else ""
        self._thk_pre = {"chuck": chuck, "gun": gun, "tooling": got.get("tooling"), "density": got.get("density"),
                         "z_factor": got.get("z_factor"), "material": used_mat.name if used_mat is not None else "",
                         "factor_source": factor_source}

        def _src(s, factor_txt):
            return "(레시피)" if s == "recipe" else f"({factor_txt})"
        mat_txt = f"Factor {gun} {used_mat.symbol or used_mat.name}" if used_mat is not None else ""
        jp, _w = load_judge_params(self.cfg.mod)
        life = svc.status().get("life_pct")
        if life is not None and float(life) < jp.life_warn_pct:
            warn = f"크리스탈 수명 {float(life):.1f}% (경고 기준 {jp.life_warn_pct:g}% 미만) — 교체 준비"
            self.append_log("THICKNESS", f"⚠ {warn}")
            with contextlib.suppress(Exception):
                self._run_warnings.append(warn)
        head = "Time 모드(두께 기록) — " if time_mode else f"Thickness 모드 — 목표 {float(params.get('thickness')):g} nm · "
        self.append_log("THICKNESS", f"{head}{gun} · chuck {chuck} · "
                                     f"tooling {float(got.get('tooling')):g} % {_src(src_t, f'Factor {chuck}×{gun}')} · "
                                     f"density {float(got.get('density')):g} {_src(src_d, mat_txt)} · "
                                     f"Z {float(got.get('z_factor')):.3f} {_src(src_z, mat_txt)}")
        return "", ""

    async def _thickness_reject(self, params, code: str, msg: str) -> None:
        """Thickness 모드 시작 전 점검 실패 — Gate/Main Valve 점검과 같은 거부 흐름(장비 정리 → 오류 상태 → 예외)."""
        self.append_log("MAIN", f"[CH{self.ch}] 두께 모니터 점검 실패 [{code}] {msg} → 공정 시작 차단")
        if self.chat:
            with contextlib.suppress(Exception):
                _note = params.get("process_note") or params.get("Process_name") or "알 수 없음"
                self.chat.notify_error_event(f"CH{self.ch}", code, f"두께 모니터 점검 실패: {msg} → 공정 시작 차단 (공정: {_note})")
                self.chat.flush()
        self._auto_connect_enabled = False
        with contextlib.suppress(Exception):
            await self._stop_device_watchdogs(light=False)
        self._on_process_status_changed(False)
        with contextlib.suppress(Exception):
            runtime_state.set_error("chamber", self.ch, f"thickness check failed [{code}]: {msg}")
            runtime_state.mark_finished("chamber", self.ch)
        raise CodedRuntimeError(f"thickness check failed [{code}]: {msg}", code)

    async def _gas_step_reject(self, params, msg: str) -> None:
        """가스 단계 설정(PROCESS_GAS_STEP_LEVELS) 오류 — 두께 점검 실패와 같은 거부 흐름(장비 정리 → 오류 상태 → 예외, E211)."""
        code = "E211"
        self.append_log("MAIN", f"[CH{self.ch}] 가스 단계 설정 오류 [{code}] {msg} → 공정 시작 차단")
        if self.chat:
            with contextlib.suppress(Exception):
                _note = params.get("process_note") or params.get("Process_name") or "알 수 없음"
                self.chat.notify_error_event(f"CH{self.ch}", code, f"{msg} → 공정 시작 차단 (공정: {_note})")
                self.chat.flush()
        self._auto_connect_enabled = False
        with contextlib.suppress(Exception):
            await self._stop_device_watchdogs(light=False)
        self._on_process_status_changed(False)
        with contextlib.suppress(Exception):
            runtime_state.set_error("chamber", self.ch, f"gas step config error [{code}]: {msg}")
            runtime_state.mark_finished("chamber", self.ch)
        raise CodedRuntimeError(f"gas step config error [{code}]: {msg}", code)

    def _thk_run_started(self, params) -> None:
        """공정 시작 이벤트 — 이번 런 두께 기록 초기화(두께 모니터가 붙은 채널만)."""
        if getattr(self, "_thickness", None) is None:
            self._thk_rec = {}
            return
        thk_mode = bool((params or {}).get("thickness_mode"))
        time_rec = (not thk_mode) and bool((params or {}).get("thickness_time_record"))   # Time 모드 + Factor 적용 성공
        rec = {"end": END_THICKNESS if thk_mode else END_TIME, "mode": "Thickness" if thk_mode else "Time",
               "target": (params or {}).get("thickness") if thk_mode else None,
               "first": None, "last": None, "seq": None}
        if (thk_mode or time_rec) and isinstance(getattr(self, "_thk_pre", None), dict):
            rec.update(self._thk_pre)
        if time_rec:
            rec["time_record"] = True                   # 영점(THICKNESS_ZERO) 기준점으로 최종 두께
        elif not thk_mode and (params or {}).get("thickness_record_note"):
            rec["fallback_reason"] = str(params.get("thickness_record_note"))
        self._thk_rec = rec
        with contextlib.suppress(Exception):     # 연속 기록 CSV — 공정 중에만(Time·Thickness 모드 모두)
            p = params or {}
            self._thickness.set_recording(True, str(p.get("process_name") or p.get("Process_name")
                                                    or p.get("process_note") or "").strip())
        self._thk_last_judge = None
        if thk_mode:
            self._thk_view_set("Thickness", f"{float(rec['target']):.1f} nm", 0.0, "공정 시작 — 메인 공정 대기")
        else:
            self._thk_view_set("Time", "—", None, "Time 모드 공정(영점·Factor 적용 후 두께 기록)" if time_rec
                               else "Time 모드 공정(두께는 기록만)")

    def _on_thickness_status(self, st: dict) -> None:
        """두께 서비스 폴링마다 — 공정 기록(메인 공정 구간 두께 변화)과 Thickness 모드 종료 판정."""
        svc = getattr(self, "_thickness", None)
        if svc is None:
            return
        self._thk_record(st)
        j = getattr(self, "_thk_judge", None)
        if j is None:
            return
        try:
            ev = j.tick(st, svc.clock())
            if ev is not None:
                self._thk_apply_event(ev, j)
            if self._thk_judge is j or (ev is not None and ev.kind == "fallback"):
                text, pct = j.view(st, svc.clock())
                self.process_controller.set_thickness_state(text)
                self._thk_view_set("시간 대체" if j.mode == "fallback" else "Thickness",
                                   f"{j.target:.1f} nm", pct, text)
        except Exception as e:
            self._thk_judge_error(e, j)

    def _thk_record(self, st: dict) -> None:
        """메인 공정 구간(폴링 중) 새 두께 값의 처음·마지막 — Time 모드 기록(최종 두께·평균 증착률)용."""
        try:
            rec = getattr(self, "_thk_rec", None)
            if not rec or st.get("stale") or not getattr(self, "_proc_polling_active", False):
                return
            if not bool(getattr(self.process_controller, "is_running", False)):
                return
            seq, s = st.get("seq"), st.get("thickness_nm")
            if s is None or seq == rec.get("seq"):
                return
            rec["seq"] = seq
            pt = (float(s), float(self._thickness.clock()))
            if rec.get("first") is None:
                rec["first"] = pt
            rec["last"] = pt
        except Exception:
            pass

    def _thk_apply_event(self, ev, j) -> None:
        pc = self.process_controller
        if ev.kind == "done":
            self._thk_judge = None
            pc.on_thickness_done()
        elif ev.kind == "fallback":
            if ev.detail:
                self.append_log("THICKNESS", f"⚠ 두께 판정 예외 traceback:\n{ev.detail.rstrip()}")
            pc.on_thickness_fallback(float(ev.remaining_s or 0.0), ev.reason)
        elif ev.kind == "resume":
            pc.on_thickness_resume()

    def _thk_judge_error(self, e: Exception, j) -> None:
        """판정 호출부 예외 — 삼켜서 끝없이 기다리지 않게(_heater_judge_error 교훈) 곧바로 시간 대체로 전환한다. traceback 은 1번."""
        self._thk_judge = None
        tb = "".join(traceback.format_exception(type(e), e, e.__traceback__)).rstrip()
        self.append_log("THICKNESS", f"⚠ 두께 판정 예외 — 시간 대체로 전환: {tb}")
        try:
            rem = float(j.fallback_remaining_s())
        except Exception:
            rem = 0.0
        with contextlib.suppress(Exception):
            j.mode, j.permanent, j.fallback_reason = "fallback", True, f"판정 예외({e!r})"
            j.fallback_count += 1
        self.process_controller.on_thickness_fallback(rem, f"판정 예외({e!r})")

    def _thk_stop_oes(self) -> None:
        """Thickness 모드 메인 공정 끝(THICKNESS_WAIT 가 어떻게 끝나든) — 이번 런 OES 가 측정 중이면 멈춘다.
        정리 코드(_stop_device_watchdogs)와 같은 방식(stop flag 만 걸고 기다리지 않음). 워커는 CSV 저장 뒤 finished ok 를 보낸다."""
        oes = getattr(self, "oes", None)
        if not getattr(self, "_oes_active", False) or not oes or not hasattr(oes, "stop_measurement"):
            return
        self.append_log("OES", "OES 측정 종료 요청 — 메인 공정 끝(Thickness 모드)")
        self._spawn_detached(
            oes.stop_measurement(wait=False),
            store=False,
            name=f"Thickness.OESStop.CH{self.ch}.DETACHED",
        )

    def _thk_on_end(self, kind: str) -> Optional[str]:
        """THICKNESS_WAIT 끝 — 종료 방식 기록·경고 목록. 상한이면 '유효 x / 목표 y nm' 문구를 돌려준다
        (컨트롤러가 E848 실패 문구에 넣는다 — 경고 목록에는 넣지 않음)."""
        rec = getattr(self, "_thk_rec", None)
        if rec is None:
            return None
        j = getattr(self, "_thk_last_judge", None)
        rec["end"] = kind
        rec["wait_ended"] = True                     # 메인 공정(THICKNESS_WAIT)까지 갔다 — _thk_values 가 본다
        target = float(rec.get("target") or 0.0)
        eff = None
        if j is not None:
            eff = float(j.eff)
            rec["final_nm"] = eff
            rec["avg_rate"] = j.avg_rate()
            rec["jumps"] = int(j.jump_count)          # 큰 튐 횟수(기록만 — 판정에 쓰지 않음)
            rec["fallback_reason"] = j.fallback_reason
        eff_txt = "--" if eff is None else f"{eff:.1f}"
        what = f"유효 {eff_txt} / 목표 {target:.1f} nm"
        warn = None
        if kind == END_LIMIT:
            self.append_log("THICKNESS", f"⚠ 최대 시간 상한 도달 — {what} → 공정 실패(E848)")
        elif kind == END_FALLBACK:
            warn = f"시간 대체로 종료({rec.get('fallback_reason') or '-'}) — 마지막 확인 {what}"
            self.append_log("THICKNESS", warn)
        else:
            self.append_log("THICKNESS", f"메인 공정 종료 — 종료 방식 {kind}, {what}")
            if kind == END_THICKNESS and j is not None and j.fallback_count:
                warn = f"공정 중 시간 대체 {j.fallback_count}회({j.fallback_reason}) — 복귀 뒤 두께로 종료"
        if warn:
            with contextlib.suppress(Exception):
                self._run_warnings.append(warn)
        pct = (eff / target * 100.0) if (eff is not None and target > 0) else None
        self._thk_view_set(kind, f"{target:.1f} nm", pct, f"종료({kind}) — {eff_txt} nm")
        return what if kind == END_LIMIT else None

    def _thk_values(self) -> dict:
        """기록용 값 — 종료 방식·목표·최종 유효두께·평균 증착률·적용값·의심 횟수·전환 사유(없으면 None)."""
        rec = dict(getattr(self, "_thk_rec", None) or {})
        if not rec:
            return {}
        if rec.get("mode") == "Thickness" and not rec.get("wait_ended"):
            # 메인 공정 전에 끝남(Shutter Delay·영점 중 정지, IG 타임아웃 등) — 카드·Calib CSV 가 같은 값을 쓴다
            rec["end"] = END_ABORT
            rec["final_nm"] = None
            rec["avg_rate"] = None
            rec["before_main"] = True
            return rec
        if rec.get("mode") == "Time":
            f, l = rec.get("first"), rec.get("last")
            if f is None or l is None:
                if rec.get("time_record") or rec.get("fallback_reason"):   # Factor 열·사유는 남긴다
                    rec["end"] = END_TIME
                    return rec
                return {"end": END_TIME}
            base = rec.get("zero_base") if rec.get("time_record") else None
            final = (l[0] - float(base)) if base is not None else (l[0] - f[0])   # 영점 기준점이 있으면 기준점 기준
            span = l[1] - f[1]
            rec["final_nm"] = final
            rec["avg_rate"] = (final / span) if span > 0 else None
        return rec

    def _thk_finalize_record(self) -> None:
        if getattr(self, "_thickness", None) is None:
            return
        try:
            v = self._thk_values()
            self.data_logger.set_thickness_record(v)
            if v.get("end") == END_TIME:                 # 패널: 다음 공정 전까지 마지막 결과(Thickness 모드는 _thk_on_end 가 넣음)
                fin = v.get("final_nm")
                self._thk_view_set(END_TIME, "—", None, "종료(Time)" + (f" — {float(fin):.1f} nm" if fin is not None else ""))
            elif v.get("before_main"):                   # Thickness 모드인데 메인 공정 전에 끝남
                tgt = v.get("target")
                self._thk_view_set(END_ABORT, f"{float(tgt):.1f} nm" if tgt else "—", None,
                                   f"종료({END_ABORT}) — 메인 공정 전")
            if v.get("final_nm") is not None:
                ar = v.get("avg_rate")
                self.append_log("THICKNESS", f"두께 요약 — 종료 방식 {v.get('end')} · 최종 {float(v['final_nm']):.2f} nm"
                                             + (f" / 목표 {float(v['target']):g} nm" if v.get("target") else "")
                                             + (f" · 평균 {float(ar):.4f} nm/s" if ar is not None else "")
                                             + (f" · 큰 튐 {v.get('jumps')}회(기록만)" if v.get("jumps") else ""))
        except Exception as e:
            self.append_log("THICKNESS", f"⚠ 두께 기록 실패(무시): {e!r}")

    def _thk_stop_recording(self) -> None:
        svc = getattr(self, "_thickness", None)
        if svc is None:
            return
        with contextlib.suppress(Exception):
            svc.set_recording(False)

    def _thk_card_fields(self, payload: dict) -> None:
        if getattr(self, "_thickness", None) is None:
            return
        with contextlib.suppress(Exception):
            v = self._thk_values()
            if v.get("final_nm") is None and v.get("mode") != "Thickness":
                return
            payload.setdefault("thickness_end", str(v.get("end") or ""))
            fin = "--" if v.get("final_nm") is None else f"{float(v['final_nm']):.1f}"
            payload.setdefault("thickness_final", f"{fin} / {float(v['target']):g} nm" if v.get("target") else f"{fin} nm")
            if v.get("jumps"):
                payload.setdefault("thickness_jumps", f"{int(v['jumps'])}회(기록만)")

    # ============================= CH2 히터(2단계) =============================
    def attach_heater(self, svc) -> None:
        """main.py 가 CH2 히터 서비스를 붙인다. 상태 리스너로 공정 대기·감시를 돌린다."""
        if self.ch != 2:
            self.append_log("HEATER", f"CH{self.ch} 에는 히터를 붙이지 않습니다")
            return
        self._heater = svc
        svc.add_listener(self._on_heater_status)
        self.append_log("HEATER", "CH2 히터 공정 연동 준비(레시피 use_heater)")

    def _on_heater_status(self, st: dict) -> None:
        """히터 폴링마다 불린다 — 공정 기록(표본·상태 줄), 공정 대기 판정, 공정 중 이상 감시."""
        svc = self._heater
        if svc is None:
            return
        self._heater_record(st)
        job, watch = self._heater_job, self._heater_watch      # 판정 전 상태(판정 코드가 지우고 나서 예외가 날 수 있다)
        try:
            self._heater_judge(svc, st)
        except Exception as e:
            self._heater_judge_error(e, job, watch)

    def _heater_judge(self, svc, st: dict) -> None:
        """공정 대기 판정(도달·유지)과 공정 중 이상 감시 — _on_heater_status 가 폴링마다 부른다."""
        pc = self.process_controller
        trip = st.get("noresp")
        if trip and (self._heater_job is not None or self._heater_watch):
            # 히터 서비스가 출력 무응답·끊김으로 히터를 껐다 — 다음 폴링의 'RUN 꺼짐'(E830/E832 일반 문구)보다 먼저
            # 원인 문구로 공정을 멈춘다(EL-092). 대기·감시는 여기서 끝낸다(같은 사건으로 두 번 실패시키지 않음).
            self._heater_job = None
            self._heater_watch = False
            pc.on_heater_failed(f"공정 중 히터 {trip} — 공정을 중단합니다", code="E832")
            return
        job = self._heater_job
        if job is not None:
            kind, w = job
            r = w.tick(st, svc.profiler.is_active()) if kind == "wait" else w.tick(st, svc.hold_snapshot())
            if r is None:
                return
            self._heater_job = None
            ok, msg, code = r
            if ok:
                self.append_log("HEATER", msg)
                if kind == "wait":
                    self._heater_reached_card(w, st)
                (pc.on_heater_ready if kind == "wait" else pc.on_heater_hold_ok)()
                return
            if kind == "hold" and code == "E833":
                self._spawn_detached(self._heater_hold_failed(getattr(w, "fail_kind", ""), msg), name="HeaterHoldFail")
                return
            self._heater_watch = False
            pc.on_heater_failed(msg, code=code)
            return
        if self._heater_watch and (st.get("fault") or (not st.get("stale") and not st.get("run"))):
            self._heater_watch = False
            if st.get("fault"):
                why = "히터 이상(FAULT)"
            elif not st.get("itl"):
                why = f"히터 인터락 해제({itl_missing_text(st)})"
            else:
                why = "히터가 꺼짐(외부 OFF 또는 순간 인터락 해제)"
            pc.on_heater_failed(f"공정 중 {why} — 공정을 중단합니다", code="E832")

    def _heater_judge_error(self, e: Exception, job, watch: bool) -> None:
        """대기 판정·감시 코드의 예상 못 한 예외 — 그대로 두면 상태 리스너가 예외를 삼켜 폴링마다 같은 예외만 로그에 남고
        공정은 그 단계를 끝없이 기다린다(히터는 켜진 채 — 2026-10-26 검토: SOAK 중 넣은 예외로 4시간 대기·로그 14,400줄).
        대기·감시를 끝내고 공정을 실패시킨다 — 판정 전에 대기(도달·유지) 중이었으면 E830, 공정 중 감시였으면 E832.
        히터 정리는 공정 종료 후 러너가 한다."""
        self._heater_job = None
        self._heater_watch = False
        tb = "".join(traceback.format_exception(type(e), e, e.__traceback__)).rstrip()
        self.append_log("HEATER", f"⚠ 히터 공정 판정 예외{' — 공정을 중단합니다' if (job is not None or watch) else ''}: {tb}")
        if job is not None:
            self.process_controller.on_heater_failed(
                f"히터 {'도달' if job[0] == 'wait' else '유지'} 대기 판정 중 프로그램 오류({e!r}) — 공정을 중단합니다", code="E830")
        elif watch:
            self.process_controller.on_heater_failed(
                f"공정 중 히터 감시 중 프로그램 오류({e!r}) — 공정을 중단합니다", code="E832")

    def _heater_record(self, st: dict) -> None:
        """히터 상태를 공정 기록에 남긴다(공정 진행 중에만).
        - 메인 공정 구간(폴링 중): Calib CSV·엑셀 히터 열 표본 → DataLogger.log_heater
        - 공정 로그(.txt)가 열려 있고 히터가 운전 중: HEATER_RUN_LOG_PERIOD_S 마다 상태 한 줄"""
        try:
            if st.get("stale") or not bool(getattr(self.process_controller, "is_running", False)):
                return
            svc = self._heater
            run = bool(st.get("run"))
            if getattr(self, "_proc_polling_active", False):
                dl = getattr(self, "data_logger", None)
                if dl is not None:
                    pv = st.get("pv") if st.get("tc_ok") else None   # TC 이상·모듈 없음이면 PV 표본에서 뺀다
                    dl.log_heater(pv, svc.final_target(), st.get("mv"), run)   # SV = 최종 목표(램프 중간값이 아님)
            period = float(getattr(svc.cfg, "run_log_period_s", 0.0) or 0.0)
            if run and period > 0 and getattr(self, "_log_file_path", None):
                now = svc.clock()
                if now - float(getattr(self, "_heater_line_t", -1e9)) >= period:
                    self._heater_line_t = now
                    self.append_log("HEATER", self._heater_status_line(st))
        except Exception as e:
            if not getattr(self, "_heater_record_warned", False):
                self._heater_record_warned = True
                self.append_log("HEATER", f"⚠ 히터 공정 기록 실패(이후 생략): {e!r}")

    def _heater_status_line(self, st: dict) -> str:
        """공정 로그용 히터 상태 한 줄 — PV · SV(래더 램프) · 최종 목표 · 출력(패널 MV 막대와 같은 표기) · 모드 · 제어 주체."""
        from controller.heater_service import OWNER_LABEL    # 히터가 붙은 경우에만 불린다(패널·히터 로그와 같은 이름)
        svc = self._heater

        def f1(v) -> str:
            """소수 1자리(없으면 --.-)."""
            return "--.-" if v is None else f"{float(v):.1f}"

        def i0(v) -> str:
            """정수(없으면 -)."""
            return "-" if v is None else f"{int(v)}"
        pv = st.get("pv") if st.get("tc_ok") else None
        hs = svc.hold_snapshot()
        if hs.get("holding"):
            mode = f"유지(DAC 상한 {i0(hs.get('value'))})"
        elif svc.profiler.is_active():
            mode = "램프"
        else:
            mode = "제어"
        owner = OWNER_LABEL.get(str(svc.owner or ""), "-")
        return (f"히터 상태 — PV {f1(pv)}°C · SV {f1(st.get('sv_ramp'))}°C · 목표 {f1(svc.final_target())}°C · "
                f"MV {i0(st.get('mv'))}/{i0(st.get('mv_limit'))} · {mode} · {owner}")

    def _heater_log_summary(self) -> None:
        """공정이 끝날 때 히터 요약 한 줄(메인 공정 구간) — 히터가 붙어 있고(CH2·SUPPORTS_HEATER) 표본이 있을 때만."""
        if getattr(self, "_heater", None) is None:
            return
        with contextlib.suppress(Exception):
            txt = self.data_logger.heater_summary_text()
            if txt:
                self.append_log("HEATER", txt)

    async def _heater_hold_failed(self, kind: str, msg: str) -> None:
        """유지 모드 측정 실패 처리 — abort: E833 / 포기(출력 상한에 붙음): 경고 후 진행 / 시간 초과: 강제 진입 후 진행."""
        gen = self._heater_gen
        svc = self._heater
        pc = self.process_controller
        if svc is None:
            pc.on_heater_failed(msg, code="E833")
            return
        if svc.cfg.hold_fail_action == "abort":
            self._heater_watch = False
            pc.on_heater_failed(f"{msg} (HEATER_HOLD_FAIL_ACTION=abort)", code="E833")
            return
        if kind == "give_up":
            self.append_log("HEATER", f"⚠ {msg} — 출력이 이미 상한(D118={svc.status().get('mv_limit')})이라 "
                                      f"상한이 곧 출력 제한 역할을 합니다. 공정을 계속합니다(HEATER_MV_LIMIT 여유 확인)")
            pc.on_heater_hold_ok()
            return
        ok, why = await svc.force_hold(msg)
        if gen != self._heater_gen:
            return
        if ok:
            self.append_log("HEATER", f"⚠ {msg} → 유지 모드 강제 진입: {why}")
            pc.on_heater_hold_ok()
        else:
            self._heater_watch = False
            pc.on_heater_failed(f"{msg} — 강제 진입 실패: {why}", code="E833")

    def _next_queue_row_uses_heater(self) -> bool:
        """큐에서 다음 '공정' 행이 히터를 쓰는가 — delay 행은 건너뛰고, TEST 행은 안 쓰는 것으로 본다."""
        q = list(getattr(self, "process_queue", []) or [])
        i = int(getattr(self, "current_process_index", -1)) + 1
        while i < len(q):
            row = q[i] or {}
            if eta_delay_seconds(row) > 0:
                i += 1
                continue
            if str(row.get("#") or "").strip().lower() == "test":
                return False
            return str(row.get("use_heater", "") or "").strip().upper() in self._TF_TRUE_TOKENS
        return False

    def _heater_process_context(self) -> str:
        """히터 카드 부제 맥락 — 공정 "이름", 연속 실행이면 뒤에 " (현재/전체)"."""
        params = getattr(self.process_controller, "current_params", None) or {}
        name = str(params.get("process_note") or params.get("Process_name") or "").strip()
        ctx = f'공정 "{name}"'
        total = len(getattr(self, "process_queue", []) or [])
        if total > 1:
            ctx += f" ({int(getattr(self, 'current_process_index', -1)) + 1}/{total})"
        return ctx

    def _heater_reached_card(self, w, st: dict) -> None:
        """공정 소유 히터의 승온 대기 통과 → 히터 도달 카드 1장(수동 운전은 이 경로가 없다)."""
        svc = self._heater
        try:
            if svc is None or svc.owner != "process":
                return
            nxt = ""
            f = getattr(self.process_controller, "next_step_message", None)
            if callable(f):
                with contextlib.suppress(Exception):
                    nxt = str(f() or "")
            took = float(svc.clock()) - float(getattr(w, "t0", svc.clock()))
            hold = float(getattr(w, "hold_sec", 0.0) or 0.0)
            svc.notify_reached(getattr(w, "target", svc.final_target()), st.get("pv"), took, nxt,
                               soak_sec=hold, soak_pv=w.pv_range_text() if hold > 0 else "")
        except Exception as e:
            self.append_log("HEATER", f"⚠ 히터 도달 카드 실패: {e!r}")

    def _heater_process_end_reason(self, ok: bool, stopped: bool, detail: Optional[dict]) -> str:
        """공정 소유 히터를 공정이 끌 때의 종료 카드 사유 — 공정 결과(detail) 기준."""
        d = detail or {}
        result = str(d.get("result") or ("SUCCESS" if ok else ("STOP" if stopped else "FAIL"))).upper()
        if result == "SUCCESS":
            return "공정 종료"
        if result == "STOP":
            return "공정 중단 — 사용자 STOP" if getattr(self, "_heater_stop_user", True) else "공정 중단 — 원격 STOP"
        code = str(d.get("error_code") or "").strip().upper()
        if code:
            from errors.error_registry import get_error_title   # 히터 카드 사유에서만 쓴다
            return f"공정 중단 — 오류 ({code} {get_error_title(code)})"
        txt = " ".join(str(d.get("error_detail") or "").split())
        return "공정 중단 — 오류" + (f" ({txt[:40]})" if txt else "")

    async def _heater_after_row(self, *, ok: bool, stopped: bool, detail: Optional[dict] = None) -> None:
        """공정 1행이 끝난 뒤: 다음 공정도 히터를 쓰면 유지, 아니면 끈다."""
        svc = getattr(self, "_heater", None)
        if svc is None or svc.owner != "process":
            return
        if getattr(self, "_runner_queue_mode", False) and ok and not stopped and self._next_queue_row_uses_heater():
            self.append_log("HEATER", "다음 공정도 히터를 씀 → 히터 유지(다음 공정이 목표를 다시 설정)")
            return
        await self._heater_off_by_process(self._heater_process_end_reason(ok, stopped, detail))

    async def _heater_off_by_process(self, reason: str) -> None:
        svc = getattr(self, "_heater", None)
        if svc is None or svc.owner != "process":
            return
        if svc.status().get("run"):
            ok, why = await svc.turn_off(reason, owner="process")
            self.append_log("HEATER", f"공정이 히터를 끕니다 — {reason}" + ("" if ok else f" (실패: {why})"))
        else:
            svc.release("process")

    def append_log(self, source: str, msg: str) -> None:
        now_ui = datetime.now().strftime("%H:%M:%S")
        now_file = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        line_ui = f"[{now_ui}] [CH{self.ch}:{source}] {msg}"
        line_file = f"[{now_file}] [CH{self.ch}:{source}] {msg}\n"

        self._soon(self._enqueue_ui_log, line_ui)

        if not getattr(self, "_log_file_path", None):
            buf = getattr(self, "_prestart_buf", None)
            if buf is not None:
                self._soon(buf.append, line_file)
            # ✅ 프리버퍼는 공정이 시작되지 않으면 소멸하므로, SYSTEM 파일에도 남긴다
            #    (공정 시작 시 프리버퍼 flush 동작은 그대로 유지 — 일부 중복은 의도된 것)
            _system_log_append(f"CH{self.ch}:{source}", msg)
            return
        self._soon(self._log_enqueue_nowait, line_file)

    def append_side_log(self, source: str, msg: str) -> None:
        """화면 로그와 SYSTEM 일자 로그에만 남긴다 — 공정 로그 파일·프리스타트 버퍼에는 넣지 않는다.
        공정과 무관한 상시 장치(두께 모니터 1단계)의 연결·오류 문구가 공정 로그를 바꾸지 않게 할 때 쓴다."""
        now_ui = datetime.now().strftime("%H:%M:%S")
        self._soon(self._enqueue_ui_log, f"[{now_ui}] [CH{self.ch}:{source}] {msg}")
        _system_log_append(f"CH{self.ch}:{source}", msg)

    def append_log_no_system(self, source: str, msg: str) -> None:
        """화면 로그 + 진행 중이면 공정 로그(파일이 열렸으면 파일, 열리기 전이면 프리스타트 버퍼). SYSTEM 일자 로그에는 넣지 않는다.
        여러 런타임에 같은 줄을 보내면서 SYSTEM 로그에는 호출부가 1번만 남길 때 쓴다(메인 루프 멈춤 1줄 로그)."""
        now = datetime.now()
        self._soon(self._enqueue_ui_log, f"[{now.strftime('%H:%M:%S')}] [CH{self.ch}:{source}] {msg}")
        line_file = f"[{now.strftime('%Y-%m-%d %H:%M:%S')}] [CH{self.ch}:{source}] {msg}\n"
        if getattr(self, "_log_file_path", None):
            self._soon(self._log_enqueue_nowait, line_file)
            return
        # 시작은 했지만 공정 로그 파일이 아직 안 열린 구간(프리플라이트 등)이면 프리스타트 버퍼로 — 파일이 열릴 때
        # 그 공정 로그에 들어간다. 대기 중(is_busy 아님)에는 넣지 않는다(다음 공정 로그로 넘어가지 않게).
        busy = False
        with contextlib.suppress(Exception):
            busy = bool(self.is_busy)
        buf = getattr(self, "_prestart_buf", None)
        if busy and buf is not None:
            self._soon(buf.append, line_file)

    def _dl_fire_and_forget(self, fn, *args, **kwargs) -> None:
        """
        DataLogger처럼 NAS/파일 I/O 가능성이 있는 동기 함수를
        이벤트루프(=UI)에서 직접 돌리지 않기 위한 안전 래퍼.
        """
        async def _run():
            try:
                # ✅ blocking I/O는 thread로
                await asyncio.to_thread(fn, *args, **kwargs)
            except Exception:
                # DataLogger 실패는 공정을 죽이면 안 되므로 조용히 무시(필요 시 rate-limit 로그만)
                pass

        self._spawn_detached(_run(), name=f"DL.{getattr(fn, '__name__', 'call')}.CH{self.ch}")

    def _enqueue_ui_log(self, line: str) -> None:
        # UI 스레드에서 호출되도록 _soon을 통해 들어온다고 가정
        self._ui_log_buf.append(line)

    def _flush_ui_log_to_ui(self) -> None:
        w = getattr(self, "_w_log", None)
        if not w or not _qt_is_valid(w):
            self._w_log = None
            return
        if not self._ui_log_buf:
            return

        try:
            sb = w.verticalScrollBar()
        except Exception:
            return

        # ✅ 사용자가 이미 최하단을 보고 있을 때만 '바닥에 붙이는' 오토 스크롤 유지
        stick_to_bottom = True
        try:
            stick_to_bottom = (sb.value() >= (sb.maximum() - 2))
        except Exception:
            stick_to_bottom = True

        # 한 번에 몰아서 출력 (UI 작업 최소화)
        lines = []
        max_lines = 200  # 100~300 사이 추천
        while self._ui_log_buf and len(lines) < max_lines:
            s = self._ui_log_buf.popleft()
            if s is None:
                continue
            try:
                s = str(s)
            except Exception:
                continue
            s = s.rstrip("\r\n")
            if not s:
                continue
            lines.append(s)

        if not lines:
            return

        prefix = ""
        try:
            prefix = "" if w.document().isEmpty() else "\n"
        except Exception:
            prefix = "\n"

        text = prefix + "\n".join(lines)

        old_sb_val = None
        if not stick_to_bottom:
            with contextlib.suppress(Exception):
                old_sb_val = sb.value()

        # ✅ 여기서도 invalid/타이밍 이슈를 최대한 방어
        try:
            w.moveCursor(QTextCursor.MoveOperation.End)
            w.insertPlainText(text)
        except Exception:
            return

        if old_sb_val is not None:
            with contextlib.suppress(Exception):
                sb.setValue(old_sb_val)
            return

        if not getattr(self, "_log_autoscroll_pending", False):
            self._log_autoscroll_pending = True

            def _scroll_bottom():
                self._log_autoscroll_pending = False
                ww = getattr(self, "_w_log", None)
                if not ww or not _qt_is_valid(ww):
                    self._w_log = None
                    return
                with contextlib.suppress(Exception):
                    sbb = ww.verticalScrollBar()
                    sbb.setValue(sbb.maximum())
                    ww.ensureCursorVisible()

            QTimer.singleShot(0, _scroll_bottom)

    def _ensure_log_dir(self, root: Path) -> Path:
        nas_path = Path(root)
        try:
            nas_path.mkdir(parents=True, exist_ok=True)
        except Exception:
            w = getattr(self, "_w_log", None)
            if w and _qt_is_valid(w):
                with contextlib.suppress(Exception):
                    w.appendPlainText(
                        f"[Logger] NAS 폴더 접근 실패 → 실제 기록 시 CH{self.ch} 로컬 폴백 예정: {self._local_log_dir}"
                    )
        return nas_path

    def _open_run_log(self, params: Mapping[str, Any]) -> None:
        now_local = datetime.now()
        ts = now_local.strftime("%Y%m%d_%H%M%S")
        
        raw_name = str(params.get("process_note") or params.get("Process_name") or "").strip()
        if not raw_name:
            raw_name = "Untitled"
        
        safe_name = re.sub(r'[\\/:*?"<>|]+', "_", raw_name)
        safe_name = re.sub(r"\s+", " ", safe_name).strip()
        safe_name = safe_name.replace(" ", "_")
        safe_name = safe_name.strip(" .")
        safe_name = safe_name[:60] if safe_name else "Untitled"
        
        # ✅ NAS path.exists()는 동기지만, 호출하는 곳에서 이미 executor 안에 있다면 OK
        # 여기서 더 안전하게: 마이크로초까지 timestamp를 넣어 충돌 가능성 최소화
        ts_ms = now_local.strftime("%Y%m%d_%H%M%S_%f")[:-3]  # ms 단위
        base = (self._log_dir / f"CH{self.ch}_{safe_name}_{ts_ms}").with_suffix(".txt")
        
        # ✅ 즉시 사용 (path.exists() 루프 제거 — 충돌 확률 거의 0)
        self._log_file_path = base
        
        if not self._log_writer_task or self._log_writer_task.done():
            self._set_task_later("_log_writer_task", self._log_writer_loop, name=f"LogWriter.CH{self.ch}")
        
        name = (params.get("process_note") or params.get("Process_name") or f"Run CH{self.ch}")

        # ✅ 헤더도 큐로 기록(순서 보장)
        self._log_enqueue_nowait("# ==== Sputter Run ====\n")
        self._log_enqueue_nowait(f"# started_at = {datetime.now().isoformat()}\n")
        self._log_enqueue_nowait(f"# chamber = CH{self.ch}\n")
        self._log_enqueue_nowait(f"# process_name = {name}\n")
        # ✅ 이 런이 어디서 시작됐는지 (host / ui / presputter)
        with contextlib.suppress(Exception):
            _org = str(getattr(self, "_run_origin", "") or "ui")
            self._log_enqueue_nowait(f"# origin = {_org}\n")
            if _org == "host":
                _m = dict(getattr(self, "_run_origin_meta", None) or {})
                self._log_enqueue_nowait(
                    f"# request_id = {_m.get('request_id', '')} peer = {_m.get('peer', '')}\n"
                )
        if "process_time" in params:
            self._log_enqueue_nowait(f"# time_min = {float(params.get('process_time', 0) or 0):.2f}\n")
        self._log_enqueue_nowait("# ============================\n")

        # ✅ pre-start 버퍼도 헤더 뒤로 밀어 넣기
        with contextlib.suppress(Exception):
            for line in list(self._prestart_buf):
                self._log_enqueue_nowait(line)
            self._prestart_buf.clear()

        self.append_log("Logger", f"새 로그 파일 시작: {base.name}")

    async def _ig_cancel_for_cleanup(self):
        """정리 경로의 IG cancel — reason 을 지원하면 'cleanup' 라벨을 쓴다(사용자 STOP 과 구분)."""
        try:
            return await self.ig.cancel_wait(reason="cleanup")
        except TypeError:
            return await self.ig.cancel_wait()

    async def _settle_run_log_before_footer(self) -> None:
        """END 를 넣기 전에 늦게 올라오는 장치 상태 줄이 큐에 들어올 시간을 준다.
        런 로그가 없으면 즉시 반환. 취소되면 END 는 넣고(_close_run_log) 취소를 전파한다."""
        if not getattr(self, "_log_file_path", None):
            return
        try:
            for _ in range(3):
                await asyncio.sleep(0)
            await asyncio.sleep(_RUN_LOG_FOOTER_SETTLE_S)
            for _ in range(3):
                await asyncio.sleep(0)
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                self._close_run_log()
            raise
        except Exception:
            pass

    def _close_run_log(self) -> None:
        """종료 마커만 큐에 넣고, 실제 flush/close는 _shutdown_log_writer()에서 처리."""
        # ★ 이미 정리되어 path가 없으면 END 마커 중복 enqueue 금지
        #   (cleanup 후 _clear_queue_and_reset_ui가 또 호출되는 경로에서
        #    fallback 폴더에 'END만 있는 drain 파일'이 생기는 문제 차단)
        if not getattr(self, "_log_file_path", None):
            return
        with contextlib.suppress(Exception):
            self._log_enqueue_nowait("# ==== END ====\n")

    def _log_enqueue_nowait(self, line: str | None) -> None:
        try:
            self._log_q.put_nowait(line)
        except asyncio.QueueFull:
            with contextlib.suppress(Exception):
                _ = self._log_q.get_nowait()
                self._log_q.put_nowait(line)

    def _log_write_sync(self, path: Path, text: str) -> None:
        """
        ✅ keep-handle 방식 (util/log_hub.py의 SessionTextAppender 사용)
        - path가 바뀌면: close → open 교체
        - 같은 path면: 파일 핸들 유지한 채 write + flush
        """
        self._run_log_appender.set_primary_path(path)
        self._run_log_appender.write(text)

    async def _log_writer_loop(self):
        try:
            while True:
                # ✅ 폴링(get_nowait+sleep) 대신 “대기”로 CPU 절약 + 안정성↑
                line = await self._log_q.get()

                # ✅ 한 번에 배치로 모아서 write 횟수/flush 횟수 줄이기
                batch = [line]
                for _ in range(300):  # 배치 크기(원하면 조절)
                    try:
                        batch.append(self._log_q.get_nowait())
                    except asyncio.QueueEmpty:
                        break

                text = "".join(batch)

                # ✅ 파일 경로가 없으면 버림(또는 prestart_buf로 보내도 됨)
                if not self._log_file_path:
                    continue

                # ✅ open/write/flush는 무조건 스레드로
                try:
                    loop = asyncio.get_running_loop()

                    # SessionTextAppender가 내부에서
                    # 1) NAS 기록
                    # 2) 실패 시 self._local_log_dir 로 자동 폴백
                    # 을 처리하므로, 여기서는 "직접 로컬 파일 쓰기"를 하지 않는다.
                    # ✅ writer 가 cancel 돼도 '이미 꺼낸 묶음' 은 끝까지 기록한다.
                    #    (기존엔 wait_for 취소가 executor 작업까지 취소해 END 가 버려졌다)
                    fut = loop.run_in_executor(
                        self._log_io_exec,
                        self._log_write_sync,
                        self._log_file_path,
                        text,
                    )
                    fut.add_done_callback(
                        lambda f: None if f.cancelled() else f.exception()
                    )
                    try:
                        await asyncio.wait_for(asyncio.shield(fut), timeout=5.0)
                    except asyncio.TimeoutError:
                        fut.cancel()
                        raise

                    # ✅ SessionTextAppender가 이번 write에서 fallback으로 전환됐는지 1회 알림
                    try:
                        switched = await loop.run_in_executor(
                            self._log_io_exec,
                            self._run_log_appender.consume_switched_flag,
                        )
                        if switched:
                            cur_path = getattr(self._run_log_appender, "current_path", None)
                            self._soon(
                                self._enqueue_ui_log,
                                f"[{datetime.now().strftime('%H:%M:%S')}] [CH{self.ch}:Logger] 세션 로그를 로컬 폴백으로 전환: {cur_path}"
                            )
                    except Exception:
                        pass

                except Exception as e:
                    # ✅ 여기서 정상 run 파일명으로 직접 로컬 append 하지 않는다.
                    #    그렇게 하면 '부분 로그', 'end만 있는 로그', '중복 로그'가 생긴다.
                    try:
                        local_dir = self._local_log_dir
                        local_dir.mkdir(parents=True, exist_ok=True)
                        emergency_path = local_dir / f"CH{self.ch}_{datetime.now():%Y%m%d_%H%M%S}_writer_pending.txt"

                        # 사유는 정의할 때 값으로 잡는다 — except 블록이 먼저 끝나면(취소 등) e 가 지워져
                        # 이미 실행 중인 스레드가 이 줄에서 NameError 로 멈추고 묶음 로그가 빠진다.
                        def _write_emergency(reason: str = repr(e)) -> None:
                            with open(emergency_path, "a", encoding="utf-8", newline="") as fp:
                                fp.write("# [log-writer pending]\n")
                                if self._log_file_path:
                                    fp.write(f"# source_path = {self._log_file_path}\n")
                                fp.write(f"# reason = {reason}\n")
                                fp.write(text)

                        await loop.run_in_executor(self._log_io_exec, _write_emergency)

                        self._soon(
                            self._enqueue_ui_log,
                            f"[{datetime.now().strftime('%H:%M:%S')}] [CH{self.ch}:Logger] 세션 로그 긴급 보관 파일 생성: {emergency_path}"
                        )
                    except Exception:
                        pass

        except asyncio.CancelledError:
            pass

    async def _shutdown_log_writer(self, path_override: Path | None = None):
        """
        - 로그 writer task를 종료
        - 큐에 남은 로그를 최종 기록
        - keep-handle(appender) 핸들을 확실히 close
        """
        async with self._log_shutdown_lock:
            loop = asyncio.get_running_loop()
            path = path_override if path_override is not None else self._log_file_path

            try:
                # 1) writer task 종료
                t = getattr(self, "_log_writer_task", None)
                self._log_writer_task = None
                if t:
                    t.cancel()
                    with contextlib.suppress(Exception):
                        await asyncio.wait_for(asyncio.gather(t, return_exceptions=True), timeout=3.0)

                # 2) 큐 drain
                drained: list[str] = []
                q = getattr(self, "_log_q", None)
                if q is not None:
                    while True:
                        try:
                            drained.append(q.get_nowait())
                        except asyncio.QueueEmpty:
                            break

                # 3) 남은 로그 최종 기록
                if drained:
                    text = "".join(drained)

                    def _write_local_drain() -> None:
                        local_dir = self._local_log_dir
                        local_dir.mkdir(parents=True, exist_ok=True)
                        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
                        drain_path = local_dir / f"CH{self.ch}_{ts}_shutdown_drain.txt"
                        with open(drain_path, "a", encoding="utf-8", newline="") as fp:
                            fp.write(text)

                    if path:
                        try:
                            await asyncio.wait_for(
                                loop.run_in_executor(self._log_io_exec, self._log_write_sync, path, text),
                                timeout=6.0
                            )
                        except Exception as e:
                            # 사유는 정의할 때 값으로 잡는다 — 아래 2초 대기가 먼저 끝나면 e 가 지워져
                            # 실행 중인 스레드가 마지막 줄에서 NameError 로 멈춘다.
                            def _write_local_same_name(reason: str = repr(e)) -> None:
                                local_dir = self._local_log_dir
                                local_dir.mkdir(parents=True, exist_ok=True)

                                target = local_dir / Path(path).name
                                with open(target, "a", encoding="utf-8", newline="") as fp:
                                    fp.write(text)
                                with open(target, "a", encoding="utf-8", newline="") as fp:
                                    fp.write(f"# [shutdown] final flush failed: {reason}\n")

                            with contextlib.suppress(Exception):
                                await asyncio.wait_for(
                                    loop.run_in_executor(self._log_io_exec, _write_local_same_name),
                                    timeout=2.0
                                )

                            w = getattr(self, "_w_log", None)
                            if w and _qt_is_valid(w):
                                with contextlib.suppress(Exception):
                                    w.appendPlainText(f"[Logger] ⚠ final flush failed → local fallback (reason={e!r})")
                    else:
                        # ★ path가 없는 시점에 drained가 END 마커 하나뿐이면
                        #   의미 있는 데이터가 없으므로 fallback drain 파일을 만들지 않는다.
                        meaningful = any(
                            line and line.strip() and "==== END ====" not in line
                            for line in drained
                        )
                        if not meaningful:
                            pass  # skip drain 파일 생성
                        else:
                            with contextlib.suppress(Exception):
                                await asyncio.wait_for(
                                    loop.run_in_executor(self._log_io_exec, _write_local_drain),
                                    timeout=2.0
                                )

                # 4) keep-handle 닫기
                app = getattr(self, "_run_log_appender", None)
                if app is not None:
                    with contextlib.suppress(Exception):
                        await asyncio.wait_for(loop.run_in_executor(self._log_io_exec, app.close), timeout=2.0)

            finally:
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(
                        loop.run_in_executor(self._log_io_exec, self._run_log_appender.close),
                        timeout=2.0,
                    )

                self._log_file_path = None

                while True:
                    try:
                        self._log_q.get_nowait()
                    except asyncio.QueueEmpty:
                        break

    # ================== 호스트 요청 공정 로그 ==================
    #  origin=="host" 인 런만 기록한다(UI 버튼 / UI 파일 / Pre-Sputter 는 제외).
    #  요청 1건 = CSV 1줄이므로, 다중 행 레시피도 큐 전체가 끝나야 한 줄로 확정한다.
    @staticmethod
    def _hostlog():
        return _get_host_log() if _get_host_log is not None else None

    def _host_run_begin(self, origin: str, origin_meta: Optional[dict]) -> None:
        """러너가 요청을 수락한 시점(=_runner_put) 에 호출. host 가 아니면 기록하지 않는다."""
        try:
            # ✅ 이전 런이 finalize 를 거치지 않고 남아 있으면(비정상 경로) 먼저 닫는다.
            #    그대로 두면 open 에 영원히 남아 재시작 시 '중단(재시작)' 으로만 정리된다.
            _prev = getattr(self, "_host_run", None)
            if isinstance(_prev, dict) and str(_prev.get("key") or ""):
                with contextlib.suppress(Exception):
                    _hl = self._hostlog()
                    if _hl is not None:
                        _hl.finalize(str(_prev["key"]), "미확인",
                                     "다음 요청 수락 전 종료 미확인", datetime.now())
                self._host_run = None

            self._run_origin = str(origin or "ui")
            self._run_origin_meta = dict(origin_meta or {})
            if self._run_origin != "host":
                self._host_run = None
                return
            key = str(self._run_origin_meta.get("key") or "")
            hl = self._hostlog()
            if hl is not None and key:
                hl.mark_owned(key)
            self._host_run = {
                "key": key, "started": False, "log_files": [],
                "last_row": None, "explicit": None,
            }
        except Exception:
            self._host_run = None

    def _host_run_mark_started(self) -> None:
        """start_process 가 예외 없이 호출된 직후 1회. 2번째 행부터는 로그파일만 추가."""
        hr = getattr(self, "_host_run", None)
        if not isinstance(hr, dict):
            return
        hl = self._hostlog()
        key = str(hr.get("key") or "")
        if hl is None or not key:
            return
        lf = ""
        with contextlib.suppress(Exception):
            _p = getattr(self, "_log_file_path", None)
            lf = os.path.basename(str(_p)) if _p else ""

        if not hr.get("started"):
            hr["started"] = True
            if lf:
                hr["log_files"] = [lf]
            hl.mark_started(key, datetime.now(), log_file=lf or None)
        else:
            if lf:
                files = list(hr.get("log_files") or [])
                if lf not in files:
                    files.append(lf)
                    hr["log_files"] = files
                    hl.update(key, log_files=files)

    def _host_run_key(self) -> str:
        hr = getattr(self, "_host_run", None)
        return str((hr or {}).get("key") or "")

    def _host_run_set_explicit(self, result: str, reason: str = "") -> None:
        """러너 종료 지점에서 결과를 못박는다(_clear_queue_and_reset_ui 직전 호출)."""
        try:
            hr = getattr(self, "_host_run", None)
            if isinstance(hr, dict) and hr.get("explicit") is None:
                hr["explicit"] = (str(result), str(reason or ""))
        except Exception:
            pass

    def _host_run_finalize(self) -> None:
        """런 종료 — 결과 1줄을 확정한다. finalize 가 멱등이라 중복 호출은 안전하다."""
        try:
            hr = getattr(self, "_host_run", None)
            if not isinstance(hr, dict):
                return
            key = str(hr.get("key") or "")
            hl = self._hostlog()
            self._host_run = None
            self._run_origin = None
            if hl is None or not key:
                return

            exp = hr.get("explicit")
            if exp:
                result, reason = exp[0], exp[1]
            else:
                lr = hr.get("last_row")
                if isinstance(lr, dict):
                    if lr.get("stopped"):
                        result, reason = _R_STOP, (lr.get("reason") or "사용자 STOP")
                    elif lr.get("ok"):
                        result, reason = _R_OK, ""
                    else:
                        result, reason = _R_FAIL, (lr.get("reason") or "")
                elif not hr.get("started"):
                    # 시작조차 하지 않고 큐가 끝났다 = 대기 행만 있는 레시피
                    result, reason = _R_OK, "공정 행 없음(대기만)"
                else:
                    result, reason = _R_UNK, "종료 경로 미확인"

            with contextlib.suppress(Exception):
                hl.finalize(key, result, reason, datetime.now())
        except Exception:
            with contextlib.suppress(Exception):
                self._host_run = None
                self._run_origin = None

    def _clear_queue_and_reset_ui(self) -> None:
        # ✅ 호스트 요청 공정이면 여기서 1줄 확정 (멱등)
        with contextlib.suppress(Exception):
            self._host_run_finalize()

        # ✅ CH2 히터 안전망: 큐가 끝났는데 공정이 히터를 쥐고 있으면 끈다(실패·정지·검증 실패·시작 실패 경로 공통)
        with contextlib.suppress(Exception):
            _hs = getattr(self, "_heater", None)
            if _hs is not None and getattr(_hs, "owner", None) == "process":
                self._spawn_detached(self._heater_off_by_process("공정 큐 종료"), name="HeaterQueueEnd")

        # 전역 runtime_state로 종료 시각을 기록하므로 로컬 타임스탬프는 불필요
        # ★ 추가: 남아 있을 수 있는 카운트다운 태스크 정리
        #self._cancel_delay_task()

        # 1) 리스트 공정 인덱스/큐 초기화
        self.current_process_index = -1
        
        # ★ 핵심: 리스트 공정 큐까지 비워서 다음 Start는 단일 공정(UI 기반)으로만 동작하게
        try:
            if hasattr(self, "process_queue"):
                # 남아 있는 CSV 공정 리스트 제거
                self.process_queue.clear()
        except Exception:
            # 혹시 구조가 꼬여 있어도 다음 런에 영향 없도록 빈 리스트로 강제 재설정
            self.process_queue = []
    
        # 2) UI 리셋
        self._reset_ui_after_process()

        # 3) 로그 파일 / 로그 writer 정리
        shutdown_path = self._log_file_path

        with contextlib.suppress(Exception):
            self._close_run_log()

        with contextlib.suppress(Exception):
            self._spawn_detached(self._shutdown_log_writer(path_override=shutdown_path))

        # 4) 프리스타트 버퍼 정리 (한 번만 호출해도 충분)
        with contextlib.suppress(Exception):
            self._prestart_buf.clear()

        # 5) 종료 관련 내부 플래그
        # - cleanup 타임아웃이면 Start를 막아야 안전(“정리 덜 끝났는데 idle” 방지)
        if not getattr(self, "_cleanup_timed_out", False):
            self._pending_device_cleanup = False
        else:
            self.append_log("MAIN", "⚠ cleanup timeout 상태 유지: Start 제한 유지")

    # ------------------------------------------------------------------
    # 기본 UI값/리셋
    def _set_default_ui_values(self) -> None:
        _set = self._set
        
        _set("integrationTime_edit", "")
        _set("workingPressure_edit", "2")
        _set("arFlow_edit", "20")
        _set("o2Flow_edit", "0")
        _set("n2Flow_edit", "0")
        _set("dcPower_edit", "130")
        _set("dcPower2_edit", "0")

        # DC-Pulse (라디오는 전용 세터: exclusive 그룹 해제 트릭 필요)
        self._set_pulse_radio("dcPulsePower_radio", False)
        _set("dcPulsePower_edit", "200")
        _set("dcPulseFreq_edit", "")
        _set("dcPulseDutyCycle_edit", "")

        # RF-Pulse (라디오는 전용 세터)
        self._set_pulse_radio("rfPulsePower_radio", False)
        _set("rfPulsePower_edit", "100")
        _set("rfPulseFreq_edit", "")
        _set("rfPulseDutyCycle_edit", "")

        # RF-Power
        _set("rfPower_checkbox", False)
        _set("rfPower_edit", "0")

        # 두께 모니터 사용(use_thickness) — 기본 미사용(공정이 끝나면 다시 해제)
        _set("useThickness_checkbox", False)

        # ← 추가: 챔버별 기본 체크
        try:
            if self.ch == 1:
                _set("integrationTime_edit", "RF pulse_pre_30min")  # ★ 추가: Process Name (위젯은 alias로 intergrationTime_edit으로 매핑됨)
                _set("basePressure_edit", "5e-6")             # 5.00E-06
                _set("workingPressure_edit", "5")             # 5 mTorr
                _set("arFlow_edit", "20")                     # 20 sccm
                _set("Ar_checkbox", True)
                _set("rfPulsePower_radio", True)           # CH1: RF Pulse 사용 (기본)
                _set("dcPulsePower_radio", False)
                _set("dcPower_checkbox", False)
                _set("dcPower_edit", "0")                     # RF Pulse 운전이므로 DC=0
                _set("rfPulsePower_edit", "250")              # 250 W (CH1은 dcPulsePower_edit로 alias됨)
                _set("rfPulseFreq_edit", "20")                # 20 kHz
                _set("rfPulseDutyCycle_edit", "80")           # 80 %
                _set("G1_checkbox", True)                     # gun1 사용
                _set("mainShutter_checkbox", True)            # ★ 추가: main_shutter=T
                _set("shutterDelay_edit", "5")                # 5 초
                _set("processTime_edit", "25")                # ★ 변경: 주석 해제, 25분 기본값
                self._pt_auto_text = "25"                     # 프로그램이 넣은 값 — Dep.Rate·Thickness 를 넣으면 계산값으로 바뀐다
            elif self.ch == 2:
                _set("basePressure_edit", "9e-6")
                _set("G2_checkbox", True)             # CH2: G2 사용
                _set("Ar_checkbox", True)             # CH2: Ar 가스
                _set("dcPower_checkbox", True)        # CH2: DC Power 사용
                _set("dcPower2_checkbox", False)      # DC2는 기본 미사용
                _set("dcPower2_edit", "0")
                _set("dcPulsePower_radio", False)
                _set("shutterDelay_edit", "5")
                #_set("processTime_edit", "25")
        except Exception:
            pass

        # ✅ 시작 직후부터 라디오 배타 처리 + 라벨 전환이 동작하도록 연결
        with contextlib.suppress(Exception):
            self._bind_pulse_selector_signals()

        self._apply_ui_lockouts()

    def _apply_ui_lockouts(self) -> None:
        """챔버별로 선택/입력을 막아야 하는 UI를 비활성화한다."""
        if not getattr(self, "ui", None):
            return

        def _raw(leaf: str):
            return getattr(self.ui, f"{self.prefix}{leaf}", None)

        def _disable(leaf: str):
            w = _raw(leaf)
            if w is None:
                return
            try:
                w.setEnabled(False)
            except Exception:
                pass

        # ✅ CH2에서도 RF-Pulse 가능
        #    단, 입력칸(rfPulse*_edit)은 DC-Pulse와 공유하므로:
        #    - RF 미지원이어도 DC-Pulse를 지원하면 입력칸은 살리고 RF 라디오만 비활성화
        #    - RF/DC 둘 다 미지원일 때만 입력칸까지 비활성화
        if (self.ch == 2) and (not self.supports_rf_pulse):
            _disable("rfPulsePower_radio")
            if not self.supports_dc_pulse:
                for leaf in ("rfPulsePower_edit", "rfPulseFreq_edit", "rfPulseDutyCycle_edit"):
                    _disable(leaf)
        if (self.ch == 2) and (not self.supports_dc_pulse):
            _disable("dcPulsePower_radio")
        # ✅ DC2 폐지 — D/A CH3 는 CH2 히터 출력으로 바뀌었다. DC2 미지원이면 체크박스·입력칸을 막는다
        if (self.ch == 2) and (not self.supports_dc_cont2):
            for leaf in ("dcPower2_checkbox", "dcPower2_edit"):
                _disable(leaf)
                w = _raw(leaf)
                if w is not None:
                    with contextlib.suppress(Exception):
                        w.setToolTip("DC2 미사용 — D/A CH3 는 CH2 히터 출력")

    def _reset_ui_after_process(self):
        self._set_default_ui_values()

        # ✅ 타겟명 초기화 (공통 leaf 사용 → CH1은 단일 위젯으로 alias 매핑됨)
        for leaf in ("g1Target_name", "g2Target_name", "g3Target_name"):
            # CH1에선 세 leaf가 모두 같은 'gunTarget_name'으로 alias 되지만, 같은 위젯을 여러 번 비워도 무해
            self._set(leaf, "")

        for name in (
            "G1_checkbox","G2_checkbox","G3_checkbox","Ar_checkbox","O2_checkbox","N2_checkbox",
            "mainShutter_checkbox","dcPulsePower_radio","rfPulsePower_radio","dcPower_checkbox","dcPower2_checkbox","powerSelect_checkbox",
        ):
            w = self._u(name)
            if w is not None:
                with contextlib.suppress(Exception):
                    w.setChecked(False)
        
        # ← 추가: 챔버별 기본 체크 복원
        try:
            if self.ch == 1:
                self._u("Ar_checkbox") and self._u("Ar_checkbox").setChecked(True)
                self._u("rfPulsePower_radio") and self._u("rfPulsePower_radio").setChecked(True)
                self._u("G1_checkbox") and self._u("G1_checkbox").setChecked(True)
                self._u("mainShutter_checkbox") and self._u("mainShutter_checkbox").setChecked(True)  # ★ 추가
            elif self.ch == 2:
                self._u("G2_checkbox") and self._u("G2_checkbox").setChecked(True)
                self._u("Ar_checkbox") and self._u("Ar_checkbox").setChecked(True)
                self._u("dcPower_checkbox") and self._u("dcPower_checkbox").setChecked(True)
        except Exception:
            pass

        _s = self._u("processState_edit")
        if _s: _s.setPlainText("대기 중")

        # ★ DC 표시 버퍼 초기화 (다음 공정에서 미사용 유닛이 '-' 로 나오도록)
        self._dc_disp = {1: None, 2: None}

        for leaf in ("Power_edit","Voltage_edit","Current_edit","forP_edit","refP_edit"):
            w = self._u(leaf)
            if w: w.setPlainText("")

        self._on_process_status_changed(False)
        with contextlib.suppress(Exception):
            self.graph.reset()

        # ✅ 공정 종료 후 타겟 초기화됐으므로 DB에서 재로드
        asyncio.ensure_future(self._load_gun_targets())

    # ======= 서버 통신 api =======
    def _host_report_start(self, ok: bool, reason: str = "") -> None:
        fut = getattr(self, "_host_start_future", None)
        if fut is not None and not fut.done():
            fut.set_result((bool(ok), str(reason)))

    # ─────────────────────────────────────────────────────
    # Pre-Sputter 큐 격리용 공개 API
    #   사용자가 UI에 열어둔 레시피 큐가 Pre-Sputter 예약 시각에
    #   본 공정으로 실행되는 것을 막기 위해 임시 보관/복구한다.
    # ─────────────────────────────────────────────────────
    def snapshot_recipe_queue(self) -> tuple[list, int]:
        """현재 로드된 레시피 큐와 인덱스를 백업하고 큐를 비운다."""
        q = list(getattr(self, "process_queue", []) or [])
        idx = int(getattr(self, "current_process_index", -1))
        try:
            if hasattr(self, "process_queue"):
                self.process_queue.clear()
            else:
                self.process_queue = []
        except Exception:
            self.process_queue = []
        self.current_process_index = -1
        if q:
            self.append_log("MAIN", f"[CH{self.ch}] 레시피 큐 {len(q)}건 임시 보관 (Pre-Sputter)")
        return (q, idx)

    def restore_recipe_queue(self, snap: tuple[list, int]) -> None:
        """snapshot_recipe_queue()로 백업한 큐를 되돌린다."""
        try:
            q, idx = snap
        except Exception:
            return
        if not q:
            return
        # ★ 공정이 아직 살아 있으면(프리플라이트/Chuck 이동/큐 행 사이 포함)
        #   복구하지 않는다. 실행 중인 큐를 사용자 레시피로 덮어쓰면 Runner가
        #   엉뚱한 행을 본 공정으로 돌리게 되므로, 보관분을 버리는 쪽이 안전하다.
        if self.is_busy:
            self.append_log("MAIN",
                f"[CH{self.ch}] 공정 진행 중 → 레시피 큐 복구 생략(실행 큐 보호). "
                f"보관분 {len(q)}건은 파기됨 — 필요 시 파일을 다시 여십시오.")
            return
        self.process_queue = list(q)
        self.current_process_index = int(idx)
        with contextlib.suppress(Exception):
            self._update_ui_from_params(self.process_queue[0])
        self.append_log("MAIN", f"[CH{self.ch}] 레시피 큐 {len(q)}건 복구 완료")

    async def start_with_recipe_string(self, recipe: str, *,
                                       origin: str = "host",
                                       origin_meta: Optional[dict] = None) -> None:
        """
        Host 진입점(서버/원격 호출용):
        - UI Start 버튼과 동일한 시작 경로(_handle_start_clicked)를 사용한다.
        - 실제 프리플라이트/시작/정리/다음 공정 진행은 Runner(ChamberRuntime 내부)가 담당한다.
        - 여기서는 '시작 가드 통과 여부(=프리플라이트 진입/거절)' 결과만 Future로 짧게 대기한다.
        """
        loop = asyncio.get_running_loop()
        self._host_start_future = loop.create_future()

        s = (recipe or "").strip()
        if not s:
            # 현재 UI 값으로 단발 시작 (버튼과 동일 경로)
            self._handle_start_clicked(False, origin=origin, origin_meta=origin_meta)
        elif s.lower().endswith((".csv", ".xlsx")):
            # ✅ 동기 NAS 호출을 executor로 분리 (asyncio loop block 방지)
            loop = asyncio.get_running_loop()
            
            def _load_csv_sync(path: str):
                if not os.path.exists(path):
                    raise CodedRuntimeError(f"레시피 파일을 찾을 수 없습니다: {path}", "E207")
                rows = []
                row_nos: list[int] = []      # 각 행의 원래 행 번호(헤더=1행)
                blank = 0

                def _push(row: dict, lineno: int):
                    name = (str(row.get('Process_name') or row.get('#') or '').strip()
                            or f"공정 {len(rows)+1}")
                    row['Process_name'] = name
                    rows.append(row)
                    row_nos.append(int(lineno))

                if path.lower().endswith(".xlsx"):
                    # ✅ 로봇 경로 시작도 UI 로더와 동일하게 xlsx 지원
                    from openpyxl import load_workbook
                    wb = load_workbook(path, read_only=True, data_only=True)
                    try:
                        ws = wb.worksheets[0]
                        it = ws.iter_rows(values_only=True)
                        header = [str(h).strip() if h is not None else "" for h in next(it, [])]
                        for lineno, vals in enumerate(it, start=2):
                            row = {}
                            empty = True
                            for h, v in zip(header, vals):
                                if not h:
                                    continue
                                sv = "" if v is None else str(v).strip()
                                if sv:
                                    empty = False
                                row[h] = sv
                            if not empty:
                                _push(row, lineno)
                    finally:
                        wb.close()
                else:
                    with open(path, mode='r', encoding='utf-8-sig', newline='') as csvfile:
                        reader = csv.DictReader(csvfile)
                        for lineno, row in enumerate(reader, start=2):
                            # ✅ 쉼표만 있는 행(모든 칸이 빈 행)은 공정이 아니다
                            if _is_blank_recipe_row(row):
                                blank += 1
                                continue
                            _push(row, lineno)
                return rows, row_nos, blank
            
            try:
                # NAS open + read를 NAS 전용 실행기(util/nas_io.py)에서 실행, 30초 timeout.
                # NasIO 가 모두 막혀 있으면(NAS 응답 없음) 즉시 NasBusyError(TimeoutError 하위) → 아래 E227 과 같은 응답
                rows, _row_nos, _blank = await nas_io.run_nas(_load_csv_sync, s, timeout=30.0)
            except asyncio.TimeoutError:
                raise CodedRuntimeError(f"CSV 로드 30초 timeout (NAS 응답 지연): {s}", "E227")
            except RuntimeError:
                raise
            except Exception as e:
                # 인코딩(엑셀 기본 'CSV' 저장은 CP949)·파일 잠김·손상 등 — 예전에는 분류 없이 E110(핸들러 내부 예외)으로 나갔다
                raise CodedRuntimeError(
                    f"레시피 파일을 읽지 못했습니다({type(e).__name__}: {e}) — 엑셀에서 'CSV UTF-8(쉼표로 분리)' 로 "
                    f"저장했는지, 다른 프로그램에서 열려 있지 않은지 확인하십시오: {s}", "E209") from e
            
            if _blank:
                self.append_log("File", f"빈 행 {_blank}개 건너뜀 (모든 칸이 빈 행)")

            _raw_errs = self._validate_raw_rows(list(rows or []), row_numbers=_row_nos)
            if _raw_errs:
                raise RuntimeError(
                    f"레시피 오류 {len(_raw_errs)}건:\n - " + "\n - ".join(_raw_errs)
                )

            # ✅ 호스트 요청 공정 로그: 레시피 정보 갱신(검증 통과 직후)
            if origin == "host":
                with contextlib.suppress(Exception):
                    hl = self._hostlog()
                    _key = str((origin_meta or {}).get("key") or "")
                    if hl is not None and _key:
                        hl.update(
                            _key,
                            recipe_name=os.path.basename(s),
                            row_count=len(rows),
                            process_names=" / ".join(
                                str(r.get("Process_name", "") or "").strip() for r in rows
                            ),
                        )

            self.process_queue = [cast(RawParams, r) for r in rows]
            self.current_process_index = -1
            if not self.process_queue:
                raise CodedRuntimeError("CSV에 공정 데이터가 없습니다.", "E208")
            self._update_ui_from_params(self.process_queue[0])
            self.append_log("File", f"CSV 로드 완료: {s} (총 {len(self.process_queue)}개)")

            self._handle_start_clicked(False, origin=origin, origin_meta=origin_meta)
        else:
            raise CodedRuntimeError("지원하지 않는 레시피 형식입니다. CSV/XLSX 파일 경로만 허용됩니다.", "E209")

        # ✅ 시작 가드(=프리플라이트 진입/거절) 결과만 짧게 대기
        host_start_wait_timeout_s = float(
            self.cfg._get("CHAMBER_HOST_START_WAIT_TIMEOUT_S", 10.0)
        )

        try:
            ok, reason = await asyncio.wait_for(
                self._host_start_future,
                timeout=host_start_wait_timeout_s,
            )
        except asyncio.TimeoutError:
            raise RuntimeError(
                f"preflight timeout ({host_start_wait_timeout_s:.1f}s) "
                "(start guard 또는 내부 대기로 인해 프리플라이트 미도달)"
            )
        finally:
            self._host_start_future = None

        if not ok:
            raise RuntimeError(reason)
        # ok면 그대로 반환 (공정은 내부에서 계속 진행)

    # ------------------------------------------------------------------
    # 유틸
    # ------------------------------------------------------------------
    def _parse_duration_seconds(self, s: str) -> float:
        """
        '10s', '1m', '1h30m', '2h' 형태 문자열을 초 단위로 변환.
        """
        if not s:
            return 0.0
        s = s.replace(" ", "").lower()
        pattern = r"(?:(\d+(?:\.\d+)?)h)?(?:(\d+(?:\.\d+)?)m)?(?:(\d+(?:\.\d+)?)s)?"
        m = re.match(pattern, s)
        if not m:
            try:
                return float(s) * 60.0  # 단위 없으면 분으로 처리
            except Exception:
                return 0.0
        h = float(m.group(1) or 0)
        m_ = float(m.group(2) or 0)
        s_ = float(m.group(3) or 0)
        return h * 3600 + m_ * 60 + s_

    def _spawn_detached(
        self,
        coro: Coroutine[Any, Any, Any],
        *,
        store: bool = False,
        name: str | None = None,
    ) -> asyncio.Task | None:
        """
        ✅ 개선점
        - 같은 이벤트루프 스레드에서 호출되면 즉시 create_task() 해서 Task를 반환
        - 다른 스레드면 call_soon_threadsafe로 예약하고 None 반환
        - create_task 실패/태스크 예외는 반드시 로그로 남김
        """
        loop = self._loop

        def _attach_done_log(t: asyncio.Task) -> None:
            def _done(task: asyncio.Task) -> None:
                if task.cancelled():
                    return
                try:
                    exc = task.exception()
                except Exception as e:
                    self.append_log(f"Task{self.ch}", f"[{name or 'task'}] exception() failed: {e!r}")
                    return
                if exc:
                    tb = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__)).rstrip()
                    self.append_log(f"Task{self.ch}", f"[{name or 'task'}] crashed:\n{tb}")

            def _done_and_forget(task: asyncio.Task) -> None:
                try:
                    _done(task)
                finally:
                    # ✅ 완료된 Task 를 _bg_tasks 에 남겨두면 예외/트레이스백/프레임을 붙잡아 무한 누적된다
                    #    (plasma_cleaning_runtime 과 동일하게 완료 즉시 제거)
                    with contextlib.suppress(ValueError, AttributeError, Exception):
                        self._bg_tasks.remove(task)
            t.add_done_callback(_done_and_forget)

        def _create_here() -> asyncio.Task | None:
            try:
                t = loop.create_task(coro, name=name)
            except Exception as e:
                with contextlib.suppress(Exception):
                    coro.close()
                tb = "".join(traceback.format_exception(type(e), e, e.__traceback__)).rstrip()
                self.append_log(f"Task{self.ch}", f"[{name or 'task'}] create_task failed:\n{tb}")
                return None

            _attach_done_log(t)
            if store:
                with contextlib.suppress(Exception):
                    self._bg_tasks.append(t)
            return t

        # 같은 루프면 즉시 생성
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None

        if running is loop:
            return _create_here()

        # 다른 스레드면 예약(반환 없음)
        def _create_later() -> None:
            _create_here()

        with contextlib.suppress(Exception):
            loop.call_soon_threadsafe(_create_later)
        return None

    def _set_task_later(
        self,
        attr_name: str,
        coro_factory: Callable[[], Coroutine[Any, Any, Any]],
        *,
        name: str | None = None
    ) -> None:
        """UI/다른 스레드 어디서든 안전하게 task를 만들고, 중복 생성을 방지한다."""
        loop = self._loop

        def _create_and_set():
            # ✅ 추가: 예약 실행 시점에 이미 살아있으면 중복 생성 금지
            exist = getattr(self, attr_name, None)
            if isinstance(exist, asyncio.Task) and (not exist.done()):
                return

            # ✅ 추가: 코루틴은 loop 컨텍스트에서 생성
            try:
                coro = coro_factory()
            except Exception as e:
                tb = "".join(traceback.format_exception(type(e), e, e.__traceback__)).rstrip()
                self.append_log("Task", f"[{name or attr_name}] coro_factory failed:\n{tb}")
                setattr(self, attr_name, None)
                return

            try:
                t = loop.create_task(coro, name=name)
            except Exception as e:
                with contextlib.suppress(Exception):
                    coro.close()
                tb = "".join(traceback.format_exception(type(e), e, e.__traceback__)).rstrip()
                self.append_log("Task", f"[{name or attr_name}] create_task failed:\n{tb}")

                if attr_name in ("_log_writer_task",):
                    with contextlib.suppress(Exception):
                        self._set_state_text("내부 오류: 태스크 생성 실패(로그 확인)")
                    with contextlib.suppress(Exception):
                        self._post_critical(
                            "내부 오류",
                            "백그라운드 작업 생성에 실패했습니다.\n"
                            "프로그램이 멈춘 것처럼 보일 수 있습니다.\n\n"
                            "자세한 내용은 로그 파일(또는 터미널)을 확인해주세요.",
                        )
                setattr(self, attr_name, None)
                return

            setattr(self, attr_name, t)

            def _done(task: asyncio.Task):
                if task.cancelled():
                    return
                try:
                    exc = task.exception()
                except Exception as e2:
                    self.append_log("Task", f"[{name or attr_name}] exception() failed: {e2!r}")
                    return
                if exc:
                    tb2 = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__)).rstrip()
                    self.append_log("Task", f"[{name or attr_name}] crashed:\n{tb2}")

                with contextlib.suppress(Exception):
                    if getattr(self, attr_name, None) is task:
                        setattr(self, attr_name, None)

            t.add_done_callback(_done)

        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None

        if running is loop:
            loop.call_soon(_create_and_set)
        else:
            loop.call_soon_threadsafe(_create_and_set)

    def _loop_from_anywhere(self) -> asyncio.AbstractEventLoop:
        try: return asyncio.get_running_loop()
        except RuntimeError: return self._loop

    def _soon(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> None:
        def _safe():
            try:
                # ✅ 종료 중이면 예약된 콜백도 실행하지 않음
                if getattr(self, "_shutting_down", False):
                    return
                fn(*args, **kwargs)
            except Exception as e:
                tb = ''.join(traceback.format_exception(type(e), e, e.__traceback__)).rstrip()
                self.append_log(f"CB{self.ch}", f"callback failed:\n{tb}")

        loop = getattr(self, "_loop", None)
        if loop is None:
            return

        # ✅ 종료 중이면 새 콜백 예약 자체를 막음
        if getattr(self, "_shutting_down", False):
            return

        with contextlib.suppress(Exception):
            if loop.is_closed():
                return

        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None

        try:
            if running is loop:
                loop.call_soon(_safe)
            else:
                loop.call_soon_threadsafe(_safe)
        except RuntimeError:
            # loop 종료 직전이면 조용히 무시
            pass

    def _is_dev_connected(self, dev: object) -> bool:
        try:
            v = getattr(dev, "is_connected", None)
            if callable(v): return bool(v())
            if isinstance(v, bool): return v
        except Exception:
            pass
        try: return bool(getattr(dev, "_connected", False))
        except Exception: return False

    async def _preflight_progress_log(self, need: list[tuple[str, object]], stop_evt: asyncio.Event) -> None:
        """프리플라이트 진행 상황을 1초 간격으로 계속 로그에 남긴다.

        기존 구현은 wait_for(timeout=1.0)에서 TimeoutError가 한 번 발생하면 함수가 종료되어
        '연결 대기 중' 로그가 1회만 남고 이후 진행 상황이 보이지 않는 문제가 있었다.
        """
        try:
            while not stop_evt.is_set():
                missing = [name for name, dev in need if not self._is_dev_connected(dev)]
                txt = ", ".join(missing) if missing else "모두 연결됨"
                self.append_log("MAIN", f"연결 대기 중: {txt}")

                try:
                    await asyncio.wait_for(stop_evt.wait(), timeout=1.0)
                except asyncio.TimeoutError:
                    continue
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.append_log("MAIN", f"프리플라이트 진행 로그 예외: {e!r}")

    # --- UI 위젯 접근/부모/다이얼로그 관리 -----------------------------------
    def _alias_leaf(self, leaf: str) -> str:
        """CH1의 UI 위젯 이름과 공통 이름을 매핑.
        주의: 실제 속성 접근은 getattr(self.ui, f"{self.prefix}{name}") 이므로,
        여기서는 prefix(예: 'ch1_')를 절대 포함하지 않는다.
        """
        if self.ch != 1:
            return leaf
        return {
            "integrationTime_edit": "intergrationTime_edit",

            # CH1은 단일 타겟 위젯: ch1_gunTarget_name
            "g1Target_name": "gunTarget_name",
            "g2Target_name": "gunTarget_name",
            "g3Target_name": "gunTarget_name",

            # ✅ CH1: Pulse 입력(Edit/Freq/Duty)은 1세트를 공용(dcPulse*)으로 유지한다.
            #    - RF/DC 선택은 라디오(rfPulsePower_radio / dcPulsePower_radio)로 처리
            #    - 따라서 edit/freq/duty만 rfPulse* → dcPulse*로 alias 한다.
            "rfPulsePower_edit": "dcPulsePower_edit",
            "rfPulseFreq_edit": "dcPulseFreq_edit",
            "rfPulseDutyCycle_edit": "dcPulseDutyCycle_edit",
            # ✅ 공유 입력칸 라벨(선택에 따라 문구 전환)
            "rfPulseDutyCycle_label": "dcPulseDutyCycle_label",

        }.get(leaf, leaf)

    def _u(self, name: str) -> Any | None:
        """prefix+name 위젯을 가져온다. 없으면 None."""
        name = self._alias_leaf(name)
        if not getattr(self, "ui", None):
            return None

        w = getattr(self.ui, f"{self.prefix}{name}", None)
        if w is None:
            return None
        if not _qt_is_valid(w):
            return None
        return w

    def _parent_widget(self) -> Any | None:
        """메시지/파일 다이얼로그의 합리적 부모 위젯을 찾는다."""
        for leaf in ("Start_button", "Stop_button", "processState_edit", "logMessage_edit"):
            w = self._u(leaf)
            if w is not None:
                try:
                    return w.window()
                except Exception:
                    return w
        return None

    async def _aopen_file(self, caption="CSV 선택", start_dir="", 
                        name_filter="CSV Files (*.csv);;All Files (*.*)") -> str:
        if not self._has_ui():
            self.append_log("File", "headless: 파일 선택 UI 생략"); return ""

        # ✅ 공용 파일 열기(util/file_pick.py): 기본은 별도 프로세스 창(메인 루프가 NAS 폴더 확인에 막히지 않음 —
        #    12/16 대책), 설정 false 면 예전 메인 프로세스 내 비동기 창. 드래그 앤 드롭 끔·ReadOnly·비네이티브는 공통.
        #    같은 창이 이미 떠 있으면 None.
        return await pick_open_file(self._parent_widget() or None, caption, start_dir, name_filter,
                                    log=lambda m: self.append_log("File", m))

    def _ensure_msgbox_store(self):
        if not hasattr(self, "_msg_boxes"):
            self._msg_boxes = []

    # 동시에 떠 있을 수 있는 팝업 최대 개수
    _POPUP_MAX_OPEN = 5

    def _popup_should_show(self, title: str, text: str, *, bypass_cap: bool = False) -> bool:
        """이미 같은 (제목, 본문) 창이 떠 있거나 상한을 넘으면 False(로그만 남김).
        판정은 (title, text) 완전 일치 — 서로 다른 오류가 묶이지 않도록.
        bypass_cap=True: 사용자 확인이 반드시 필요한 팝업 → 상한으로 버리지 않는다."""
        self._ensure_msgbox_store()
        key = (str(title), str(text))
        for b in list(self._msg_boxes):
            if getattr(b, "_popup_key", None) == key:
                # ★ 확인이 필요한 팝업(bypass_cap)은, 기존 창이 같은 해제 책임을
                #    지고 있을 때만 억제한다. 아니면 새 창을 띄워 해제 경로를 보장.
                if bypass_cap and not getattr(b, "_popup_clears_idle", False):
                    break
                self.append_log("UI", f"(중복 억제) {title}: {text}")
                return False
        if not bypass_cap and len(self._msg_boxes) >= self._POPUP_MAX_OPEN:
            self.append_log("UI", f"(팝업 상한 초과) {title}: {text}")
            return False
        return True

    def _post_warning(self, title: str, text: str, auto_close_ms: int = 5000) -> None:
        if not self._has_ui():
            self.append_log("WARN", f"{title}: {text}"); return

        if not self._popup_should_show(title, text):
            return

        self._ensure_msgbox_store()
        box = QMessageBox(self._parent_widget() or None)
        box._popup_key = (str(title), str(text))
        box.setWindowTitle(title)
        box.setText(text)
        box.setIcon(QMessageBox.Warning)
        box.setStandardButtons(QMessageBox.Ok)
        box.setWindowModality(Qt.WindowModality.WindowModal)
        box.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose, True)

        self._msg_boxes.append(box)
        def _cleanup(_res: int):
            with contextlib.suppress(ValueError):
                self._msg_boxes.remove(box)
            box.deleteLater()
        box.finished.connect(_cleanup)

        # ✅ 기본 5초 자동 닫힘
        attach_autoclose(box, ms=auto_close_ms)

        box.open()

    def _post_critical(self, title: str, text: str, *, clear_status_to_idle: bool = False) -> None:
        if not self._has_ui():
            self.append_log("ERROR", f"{title}: {text}"); return

        if not self._popup_should_show(title, text, bypass_cap=bool(clear_status_to_idle)):
            return

        self._ensure_msgbox_store()
        box = QMessageBox(self._parent_widget() or None)
        box._popup_key = (str(title), str(text))
        box._popup_clears_idle = bool(clear_status_to_idle)
        box.setWindowTitle(title)
        box.setText(text)
        box.setIcon(QMessageBox.Critical)
        box.setStandardButtons(QMessageBox.Ok)
        box.setWindowModality(Qt.WindowModality.WindowModal)
        box.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose, True)

        self._msg_boxes.append(box)
        def _cleanup(_res: int):
            with contextlib.suppress(ValueError):
                self._msg_boxes.remove(box)
            box.deleteLater()
        box.finished.connect(_cleanup)

        if clear_status_to_idle:
            def _ack_to_idle(_res: int):
                # 팝업이 닫히면 idle 로 (확인/X/ESC 무관 — X 로 닫아 플래그가 남던 문제)
                with contextlib.suppress(Exception):
                    runtime_state.clear_error("chamber", self.ch)
            box.finished.connect(_ack_to_idle)

        box.open()

    def _has_ui(self) -> bool:
        try:
            return QApplication.instance() is not None and self._parent_widget() is not None
        except Exception:
            return False
        
    def _format_card_payload_for_chat(self, p: dict) -> dict:
        """
        구글챗 카드에 보내기 전에 보기 좋게 정리:
        - CH1: 단일 타겟 위젯(ch1_gunTarget_name) 반영, G2/G3 제거
        - 파워: 사용하지 않는 종류는 키 자체를 제거(카드에 안 보이게)
        """
        q = dict(p)

        # 기본 헤더 타이틀이 없으면 CHx Sputter로 보정
        q.setdefault("prefix", f"CH{self.ch} Sputter")

        # ── 1) CH1은 건 1개만 노출 ─────────────────────────────────────────────
        if self.ch == 1:
            # NormParams 쪽(G1_target_name/ G1 Target)과 UI 위젯(ch1_gunTarget_name) 모두 커버
            name = (q.get("G1_target_name")
                    or q.get("G1 Target")
                    or q.get("ch1_gunTarget_name")  # ← 보강: 실제 UI 필드명
                    or "").strip()
            if name:
                q["use_g1"] = True
                q["G1_target_name"] = name
            # G2/G3 관련 키 제거
            for key in ("use_g2", "use_g3",
                        "G2_target_name", "G3_target_name",
                        "G2 Target", "G3 Target"):
                q.pop(key, None)

        # ── 2) 파워는 '사용 중'인 것만 노출 ─────────────────────────────────────
        def _drop(keys: tuple[str, ...]):
            for k in keys:
                q.pop(k, None)

        if not bool(q.get("use_dc_pulse", False)):
            _drop(("dc_pulse_power", "dc_pulse_freq", "dc_pulse_off_time",
                   "dc_pulse_duty", "dc_pulse_duty_cycle"))
        if not bool(q.get("use_rf_pulse", False)):
            _drop(("rf_pulse_power", "rf_pulse_freq", "rf_pulse_duty", "rf_pulse_duty_cycle"))
        if not bool(q.get("use_dc_power", False)):
            _drop(("dc_power",))
        if not bool(q.get("use_dc_power2", False)):
            _drop(("dc_power2",))
        if not bool(q.get("use_rf_power", False)):
            _drop(("rf_power",))

        return q
        
    # ============================= PLC 로그 소유 관리 =============================
    def set_plc_log_owner(self, owns: bool) -> None:
        """이 런타임이 PLC 로그의 현재 소유자인지 토글"""
        prev = getattr(self, "_owns_plc", False)
        self._owns_plc = bool(owns)

    def set_main_done_callback(self, callback: Callable) -> None:
        """Main Process 완료 시 main.py의 pending_log 조회용 콜백 설정."""
        self._main_done_callback = callback
    # ============================= PLC 로그 소유 관리 =============================

    # ============================= 입력값 검증 헬퍼 =============================
    # _normalize_params_for_process 가 실제로 파싱하는 컬럼 목록
    #  - float: fget / _float_from_keys / fget_deprate 대상
    #  - int  : iget / _opt_int_from_keys 대상
    #  - T/F  : tf 대상
    _RAW_FLOAT_KEYS = (
        "base_pressure", "working_pressure", "process_time", "shutter_delay",
        "thickness", "dep_rate", "dep.rate",
        "dc_power", "dc_power2", "rf_power",
        "dc_pulse_power", "rf_pulse_power",
        "Ar_flow", "O2_flow", "N2_flow",
        "change_power_value",
        # RF(CESAR)는 kHz 실수 허용(0.5kHz=500Hz) — 사양 3-5
        "rf_pulse_freq",
        # CH2 히터(2단계)
        "heater_temp", "heater_ramp", "heater_soak",
        # 두께 모니터 재료값(Thickness 모드) — 범위는 _RAW_RANGE_KEYS
        "tooling", "density", "z_factor",
    )
    # 숫자 범위 검사(빈 칸은 합법) — 이름: (최소, 최대, 단위). 두께 모니터가 받는 범위(STM-100)
    _RAW_RANGE_KEYS = {
        "tooling":  (10.0, 399.0, "%"),
        "density":  (0.5, 99.99, "g/cm3"),
        "z_factor": (0.1, 9.999, ""),
    }
    _RAW_INT_KEYS = (
        "integration_time",
        "dc_pulse_freq", "dc_pulse_duty_cycle",
        "rf_pulse_duty_cycle",
    )
    # Off Time 컬럼: 공란=유지 / "DC"=DC 모드 / 숫자=µs (매뉴얼 p.50)
    _RAW_OFF_TIME_KEYS = ("dc_pulse_off_time",)
    _RAW_TF_KEYS = (
        "gun1", "gun2", "gun3",
        "use_dc_pulse", "use_rf_pulse",
        "use_rf_power", "use_dc_power", "use_dc_power2",
        "Ar", "O2", "N2",
        "main_shutter", "power_select",
        "use_heater", "use_thickness",
    )
    # tf() 가 True 로 인정하는 값 + 명시적 False 값 (그 외는 오탈자로 간주)
    _TF_TRUE_TOKENS = ("T", "TRUE", "1", "Y", "YES")
    _TF_FALSE_TOKENS = ("F", "FALSE", "0", "N", "NO")
    # 열거형 컬럼: 허용값(소문자) 목록
    _RAW_ENUM_KEYS = {"chuck_position": ("up", "mid", "down")}
    # 기간 표기 컬럼 (controller/process_controller.py _parse_duration_seconds 와 동일 규칙)
    _RAW_DURATION_KEYS = ("power_change_time",)
    _DURATION_NUM_RE = re.compile(r"\d+(?:\.\d+)?")
    _DURATION_HMS_RE = re.compile(
        r"(?:(\d+(?:\.\d+)?)h)?(?:(\d+(?:\.\d+)?)m)?(?:(\d+(?:\.\d+)?)s)?"
    )

    @classmethod
    def _parse_duration_for_validate(cls, s: str) -> float:
        """_parse_duration_seconds(process_controller) 와 동일 규칙. 형식 불일치면 0.0"""
        s = (s or "").strip().lower()
        if not s:
            return 0.0
        if cls._DURATION_NUM_RE.fullmatch(s):
            return float(s)
        m = cls._DURATION_HMS_RE.fullmatch(s)
        if not m:
            return 0.0
        return float(
            float(m.group(1) or 0.0) * 3600.0
            + float(m.group(2) or 0.0) * 60.0
            + float(m.group(3) or 0.0)
        )

    def _validate_raw_rows(self, rows: list[dict],
                           *, row_numbers: Optional[Sequence[int]] = None) -> list[str]:
        """
        CSV/XLSX 로 읽은 원본 행을 파일 로드 시점에 전수 검증한다.
        - 빈 칸은 항상 합법(미지정)
        - 값이 있는데 해당 타입으로 변환이 안 되면 오류
        반환: 사람이 읽는 오류 메시지 목록 (최대 20건 + "... 외 N건")
        """
        errs: list[str] = []
        overflow = 0

        def _add(msg: str) -> None:
            nonlocal overflow
            if len(errs) < 20:
                errs.append(msg)
            else:
                overflow += 1

        for idx, row in enumerate(rows or []):
            if not isinstance(row, dict):
                continue
            # 헤더를 1행으로 보는 사람 기준 행 번호
            #  (로더가 빈 행을 건너뛴 경우 원래 행 번호를 받아 쓴다 — 번호가 어긋나지 않게)
            if row_numbers is not None and idx < len(row_numbers):
                lineno = int(row_numbers[idx])
            else:
                lineno = idx + 2
            name = str(row.get("Process_name", "") or "").strip()
            where = f"{lineno}행" + (f"('{name}')" if name else "")

            for key in self._RAW_FLOAT_KEYS:
                v = str(row.get(key, "") or "").strip()
                if v == "":
                    continue
                try:
                    fv = float(v)
                except Exception:
                    _add(f"{where} {key}='{v}' → 숫자가 아닙니다")
                    continue
                rng = self._RAW_RANGE_KEYS.get(key)
                if rng is not None and not (rng[0] <= fv <= rng[1]):
                    unit = f" {rng[2]}" if rng[2] else ""
                    _add(f"{where} {key}='{v}' → 범위 {rng[0]:g}~{rng[1]:g}{unit} 밖입니다")

            for key in self._RAW_INT_KEYS:
                v = str(row.get(key, "") or "").strip()
                if v == "":
                    continue
                try:
                    int(float(v))
                except Exception:
                    _add(f"{where} {key}='{v}' → 숫자가 아닙니다")

            for key in self._RAW_TF_KEYS:
                v = str(row.get(key, "") or "").strip()
                if v == "":
                    continue
                u = v.upper()
                if u not in self._TF_TRUE_TOKENS and u not in self._TF_FALSE_TOKENS:
                    _add(f"{where} {key}='{v}' → T/F 값이 아닙니다")

            for key, allowed in self._RAW_ENUM_KEYS.items():
                v = str(row.get(key, "") or "").strip()
                if v == "":
                    continue
                if v.lower() not in allowed:
                    _add(f"{where} {key}='{v}' → {'/'.join(allowed)} 중 하나여야 합니다")

            for key in self._RAW_OFF_TIME_KEYS:
                v = str(row.get(key, "") or "").strip()
                if v == "":
                    continue
                if v.upper() == "DC":
                    continue
                try:
                    float(v)
                except Exception:
                    _add(f"{where} {key}='{v}' → 숫자(µs) 또는 DC 여야 합니다")

            for key in self._RAW_DURATION_KEYS:
                v = str(row.get(key, "") or "").strip()
                if v == "":
                    continue
                if self._parse_duration_for_validate(v) <= 0.0:
                    _add(f"{where} {key}='{v}' → 기간 형식이 아닙니다 (예: 30s, 5m, 1h30m)")

            # 중간 파워 변경은 두 칸이 모두 있어야 동작한다
            _cpv = str(row.get("change_power_value", "") or "").strip()
            _pct = str(row.get("power_change_time", "") or "").strip()
            if bool(_cpv) != bool(_pct):
                _add(
                    f"{where} change_power_value 와 power_change_time 은 "
                    f"함께 입력해야 합니다 "
                    f"(현재: change_power_value='{_cpv}', power_change_time='{_pct}')"
                )

        if overflow > 0:
            errs.append(f"... 외 {overflow}건")
        return errs

    def _validate_rf_pulse_params(self, p: NormParams) -> list[str]:
        """RF Pulse(CESAR 1310) 주파수/듀티 검증. 주파수는 kHz 실수 허용."""
        errs: list[str] = []
        f = p.get("rf_pulse_freq")
        d = p.get("rf_pulse_duty")
        if f is not None:
            _fmax = self._rfp_freq_max_khz()
            if not (0.001 <= float(f) <= _fmax):
                errs.append(
                    f"RF Pulse Freq {float(f):g}kHz 는 허용 범위 0.001~{_fmax:g}kHz 밖입니다 "
                    "(CESAR 사양 3-5: 1Hz~30kHz — 초과 시 W40으로 출력 차단)"
                )
        if d is not None and not (1 <= d <= 99):
            errs.append("RF Pulse Duty(%)는 1..99")
        return errs

    def _validate_dc_pulse_params(self, p: NormParams) -> list[str]:
        """DC Pulse(EnerPulse EP5) 주파수/Off Time 검증.

        ⚠ 장비 파라미터는 Freq(kHz)와 Off Time(us) 뿐이며 듀티 개념이 없다(매뉴얼 p.29/p.60).
           Off Time 상한은 주파수 종속(p.13 그림3: min(10.0, 400/f)).
        """
        errs: list[str] = []
        f = p.get("dc_pulse_freq")
        if f is not None and not (20 <= f <= 150):
            errs.append("DC Pulse Freq(kHz)는 20..150")

        off = p.get("dc_pulse_off_time")
        if off is None:
            return errs                      # 공란 = 장비 현재값 유지
        if isinstance(off, str):
            if off.strip().upper() != "DC":
                errs.append(f"DC Pulse Off Time '{off}' 은 숫자(µs) 또는 DC 여야 합니다")
            return errs                      # "DC" 는 통과

        try:
            off_v = float(off)
        except Exception:
            errs.append(f"DC Pulse Off Time '{off}' 은 숫자(µs) 또는 DC 여야 합니다")
            return errs

        _max = _dcp_max_off(float(f)) if f else 10.0
        if off_v < 1.0:
            errs.append(f"DC Pulse Off Time {off_v:.1f}µs 는 최소 1.0µs 미만입니다 (매뉴얼 p.12/13)")
        elif off_v > _max:
            _fx = f"{float(f):g}kHz" if f else "(주파수 미지정 → 절대 상한)"
            errs.append(
                f"DC Pulse Off Time {off_v:.1f}µs 는 {_fx} 상한 {_max:.1f}µs 초과"
                "(매뉴얼 p.13 그림3)"
            )
        return errs

    def _validate_norm_params(self, p: NormParams) -> list[str]:
        errs: list[str] = []

        # TEST MODE 행은 장비를 쓰지 않으므로(DELAY 만) 가스·건·파워·히터 검사를 하지 않는다
        if bool(p.get("test_mode", False)):
            return errs

        # 공통: 가스/유량
        if not (p.get("use_ar") or p.get("use_o2") or p.get("use_n2")):
            errs.append("가스를 하나 이상 선택해야 합니다.")

        # 🔧 None / "None" / 빈 문자열 등을 0으로 처리
        for k in ("ar_flow", "o2_flow", "n2_flow"):
            raw = p.get(k, 0)

            # None, "", "None" → 0 으로 간주
            if raw is None:
                v = 0.0
            else:
                s = str(raw).strip()
                if s == "" or s.upper() == "NONE":
                    v = 0.0
                else:
                    try:
                        v = float(s)
                    except (TypeError, ValueError):
                        # 이상한 값이면 0으로 처리하고, 에러 리스트에만 남김 (선택)
                        v = 0.0
                        errs.append(f"{k} 값이 숫자가 아니라 0으로 처리(raw={raw!r}).")

            if v < 0:
                errs.append(f"{k}는 음수 불가")

            # 이후에서 확실히 float 로 쓰도록 p에 다시 넣어줌
            p[k] = v

        # ✅ RF/DC Pulse 동시 사용 금지 (같은 시리얼 포트 + 입력칸 공유)
        #    파일 레시피 / 로봇(host) 경로도 여기서 막힌다.
        if bool(p.get("use_rf_pulse")) and bool(p.get("use_dc_pulse")):
            errs.append("RF Pulse와 DC Pulse는 동시에 사용할 수 없습니다 (같은 시리얼 포트)")

        if self.ch == 1:
            use_rf = bool(p.get("use_rf_pulse"))
            use_dc = bool(p.get("use_dc_pulse"))

            if not (use_rf or use_dc):
                errs.append("CH1은 RF Pulse 또는 DC Pulse 중 하나를 반드시 선택해야 합니다.")

            if use_rf:
                if p.get("rf_pulse_power", 0) <= 0:
                    errs.append("RF Pulse Target Power(W)는 0보다 커야 합니다.")
                errs.extend(self._validate_rf_pulse_params(p))

            if use_dc:
                if p.get("dc_pulse_power", 0) <= 0:
                    errs.append("DC Pulse Target Power(W)는 0보다 커야 합니다.")
                errs.extend(self._validate_dc_pulse_params(p))

        else:
            checked = int(p.get("use_g1", False)) + int(p.get("use_g2", False)) + int(p.get("use_g3", False))
            if checked == 0:
                errs.append("G1~G3 중 1개 이상 선택")

            use_rf_pulse = bool(p.get("use_rf_pulse"))
            use_dc_pulse = bool(p.get("use_dc_pulse"))

            if use_rf_pulse:
                if not self.supports_rf_pulse:
                    errs.append("이 챔버는 RF-Pulse를 지원하지 않습니다.")
                else:
                    if p.get("rf_pulse_power", 0) <= 0:
                        errs.append("RF Pulse Target Power(W)는 0보다 커야 합니다.")
                    errs.extend(self._validate_rf_pulse_params(p))

            # ✅ CH2 에도 DC Pulse 검증을 추가한다(기존에는 없었다)
            if use_dc_pulse:
                if not self.supports_dc_pulse:
                    errs.append("이 챔버는 DC-Pulse를 지원하지 않습니다.")
                else:
                    if p.get("dc_pulse_power", 0) <= 0:
                        errs.append("DC Pulse Target Power(W)는 0보다 커야 합니다.")
                    errs.extend(self._validate_dc_pulse_params(p))

            # RF 연속 + RF Pulse 동시 사용 금지 (기준은 process_controller 의 req_rf_cont 와 같다)
            if use_rf_pulse and bool(p.get("use_rf_power")) and float(p.get("rf_power", 0) or 0) > 0:
                errs.append("RF Power와 RF Pulse는 동시에 사용할 수 없습니다")

            # CH2는 (연속 DC/RF) 또는 (Pulse DC/RF) 중 하나 이상은 필요
            if not (p.get("use_dc_power") or p.get("use_dc_power2") or p.get("use_rf_power") or use_dc_pulse or use_rf_pulse):
                errs.append("CH2는 DC1/DC2/RF Power 또는 DC/RF Pulse 중 하나 이상 선택 필요")

            if p.get("use_dc_power") and p.get("dc_power", 0) < 0:
                errs.append("DC Target Power(W)는 0 이상이어야 합니다.")
            if p.get("use_dc_power2") and p.get("dc_power2", 0) < 0:
                errs.append("DC2 Target Power(W)는 0 이상이어야 합니다.")
            # ✅ DC2 폐지(D/A CH3 = CH2 히터 출력) — 파일 레시피·로봇 경로 모두 여기서 막힌다
            if p.get("use_dc_power2") and not self.supports_dc_cont2:
                errs.append("DC2 Power 는 사용할 수 없습니다(DC2 폐지)")

        # ✅ CH2 히터(2단계)
        if p.get("use_heater"):
            svc = getattr(self, "_heater", None)
            if self.ch != 2:
                errs.append("CH1 에는 히터가 없습니다 (use_heater=T)")
            elif svc is None:
                errs.append("히터 기능이 꺼져 있어 use_heater=T 공정을 실행할 수 없습니다 "
                            "(settings.json ch2 SUPPORTS_HEATER=false 또는 히터 초기화 실패)")
            else:
                c = svc.cfg
                lim = min(float(c.max_temp), float(c.sv_limit_c))
                t = p.get("heater_temp")
                if t is None or not (0.0 < float(t) <= lim):
                    errs.append(f"heater_temp 는 0 초과 {lim:g}°C 이하여야 합니다 (현재 {t})")
                r = p.get("heater_ramp")
                if r is not None and not (0.0 < float(r) <= HEATER_RAMP_MAX_C_PER_MIN):
                    errs.append(f"heater_ramp 는 0 초과 {HEATER_RAMP_MAX_C_PER_MIN:g}°C/min 이하여야 합니다 (현재 {r})")
                sk = p.get("heater_soak")
                if sk is not None and not (0.0 <= float(sk) <= HEATER_SOAK_MAX_MIN):
                    errs.append(f"heater_soak 는 0~{HEATER_SOAK_MAX_MIN:g}분이어야 합니다 (현재 {sk})")

        return errs
    # ============================= 입력값 검증 헬퍼 =============================  

    # Gun Target 자동 불러오기 (재고 DB 연동)
    async def _load_gun_targets(self) -> None:
        """
        재고 DB에서 타겟 정보 불러와 UI 입력칸에 자동 입력.
        실패 시 UI 로그에 기록 — 메인 공정에 영향 없음.
        사용자가 칸을 직접 수정하면 그 값이 공정에 사용됨.
        """
        try:
            from util.inventory_client import fetch_gun_targets
            targets = await fetch_gun_targets(self.ch)
        except Exception as e:
            self.append_log("TARGET", f"[CH{self.ch}] 타겟 정보 불러오기 실패: {e!r}")
            return

        if self.ch == 1:
            w = self._u("gunTarget_name")
            if w and not w.toPlainText().strip():
                val = targets.get("G1 Target", "")
                w.setPlainText(val)
                w.setToolTip(val)

        elif self.ch == 2:
            for gun_num in (1, 2, 3):
                w = self._u(f"g{gun_num}Target_name")
                if w and not w.toPlainText().strip():
                    val = targets.get(f"G{gun_num} Target", "")
                    w.setPlainText(val)
                    w.setToolTip(val)
