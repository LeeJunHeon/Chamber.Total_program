# controller/data_logger.py
import csv
import os
import re
import asyncio
import threading
import contextlib
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Callable

from PySide6.QtCore import QObject, Slot
from util.log_hub import FixedCsvDictAppender
from lib import config_common as cfgc

# CH2 히터 열 — 메인 공정 구간(폴링 중)의 표본으로 채운다. CH1 파일에는 넣지 않는다(맨 뒤에 붙임).
HEATER_COLUMNS: List[str] = ["Heater: SV", "Heater: PV Avg", "Heater: PV Min", "Heater: PV Max", "Heater: MV Avg"]
# 두께 모니터 열 — SUPPORTS_THICKNESS=true 채널 파일에만(맨 뒤에 붙임). Time 모드도 두께 모니터 값이 있으면 최종 두께·평균 증착률을 채운다
# (Factor 적용 성공 런은 영점 기준점 기준 + Tooling·Density·Z·Material·Factor Source, 실패·co-sputter 는 차이 + Fallback Reason).
THICKNESS_COLUMNS: List[str] = [
    "Thickness: End Mode", "Thickness: Target nm", "Thickness: Final nm", "Thickness: Avg Rate nm/s",
    "Thickness: Tooling %", "Thickness: Density", "Thickness: Z", "Thickness: Chuck", "Thickness: Gun",
    "Thickness: Fallback Reason", "Thickness: Jump Count", "Thickness: Material", "Thickness: Factor Source",
]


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


class DataLogger(QObject):
    """
    CH별로 공정 요약 데이터를 CSV에 1행 기록.
    - 두 채널 모두 같은 디렉토리(csv_dir)에 저장, 파일명만 Ch{ch}_log.csv로 구분
    - 파일이 없으면 자동 생성 + 헤더 기록
    - 최종 파일 쓰기는 asyncio.to_thread로 오프로딩(프리징 완화)
    """
    def __init__(
        self,
        parent: Optional[QObject] = None,
        *,
        ch: int,
        csv_dir: Optional[Path] = None,
        log_func: Optional[Callable[[str], None]] = None,  # ← 로그 콜백 추가
        thickness_columns: bool = False,                    # 두께 모니터 열(SUPPORTS_THICKNESS=true 채널)
        defer_fs_init: bool = False,                        # True: G: 폴더·머리글 확인을 NasIO 에서(메인 스레드 X)
    ):
        super().__init__(parent)
        self._ch = int(ch)  # ← 추가: 폴백 경로명/파일명에 사용
        self._log_func = log_func              # CH 로그로 넘길 콜백

        # NAS UNC 직접 쓰기 → Google Drive 동기화 폴더로 변경 (UI hang 방지)
        self._nas_dir = Path(csv_dir) if csv_dir else Path(
            getattr(cfgc, "SPUTTER_CALIB_DB_DIR",
                    r"G:\공유 드라이브\VanaM_Sputter\Sputter\Calib\Database")
        )
        
        self._local_dir = Path(
            getattr(
                cfgc,
                f"LOCAL_FALLBACK_CH{self._ch}_DIR",
                _fallback_log_root() / f"CH{self._ch}",
            )
        )

        self._csv_write_lock = threading.Lock()
        self._fs_init_lock = threading.Lock()
        self._fs_init_done = False

        # 기본 log_file 은 항상 NAS 경로로 유지
        self.log_file = self._nas_dir / f"Ch{self._ch}_log.csv"

        # 수집 버퍼
        self.process_params: Dict = {}
        self.ig_pressure_readings: List[float] = []
        # Base Pressure 기록값 — 순서에 의존하지 않게 루프에서 바로 저장(ig_pressure_readings 는 to_thread 로 쌓여 순서 보장 없음)
        self.ig_base_final: Optional[float] = None   # 유지 측정 최종값(base_reached 이벤트의 pressure)
        self.ig_last_pressure: Optional[float] = None  # 마지막으로 읽은 IG 값(이벤트 순서 그대로)

        self.dc_power_readings: List[float] = []
        self.dc_voltage_readings: List[float] = []
        self.dc_current_readings: List[float] = []

        self.dc2_power_readings: List[float] = []
        self.dc2_voltage_readings: List[float] = []
        self.dc2_current_readings: List[float] = []

        # DC Pulse 폴링값(평균용)
        self.dc_pulse_power_readings: List[float] = []
        self.dc_pulse_voltage_readings: List[float] = []
        self.dc_pulse_current_readings: List[float] = []

        self.rf_for_p_readings: List[float] = []
        self.rf_ref_p_readings: List[float] = []

        # RF Pulse 폴링값
        self.rf_pulse_for_p_readings: List[float] = []
        self.rf_pulse_ref_p_readings: List[float] = []

        self.mfc_flow_readings: Dict[str, List[float]] = {"Ar": [], "O2": [], "N2": []}
        self.mfc_pressure_readings: List[float] = []

        # CH2 히터 표본(메인 공정 구간) — PV 는 TC 정상일 때, SV·MV 는 히터 운전 중일 때만
        self.heater_pv_readings: List[float] = []
        self.heater_mv_readings: List[float] = []
        self.heater_sv: Optional[float] = None

        # 두께 모니터 기록(런타임이 공정 종료 때 넣는다)
        self._thk_cols = bool(thickness_columns)
        self.thickness_record: Dict = {}

        # ✅ Main Shutter 기준 수집 제어
        self._shutter_open: bool = False

        # ✅ 세션 시작 시각 저장용(내부에서 캡처)
        self._session_started_at: Optional[datetime] = None

        # 최종 헤더
        self.header: List[str] = [
            "Timestamp", "Process Name", "Result", "Base Pressure",
            "Main Shutter", "Shutter Delay", "Integration Time", "Power Select",
            "G1 Target", "G2 Target", "G3 Target",
            "Ar flow", "O2 flow", "N2 flow",
            "Working Pressure", "Process Time",
            "RF: For.P", "RF: Ref. P",
            "DC: V", "DC: I", "DC: P",
            "DC2: V", "DC2: I", "DC2: P",
            "RF Pulse: P", "RF Pulse: Freq", "RF Pulse: Duty Cycle",
            "DC Pulse: P", "DC Pulse: V", "DC Pulse: I", "DC Pulse: Freq", "DC Pulse: Duty Cycle",
            "DC Pulse: Off Time",
            "RF Pulse: For.P", "RF Pulse: Ref.P", "Chuck Position",
        ]
        if self._ch == 2:
            self.header.extend(HEATER_COLUMNS)
        if self._thk_cols:
            self.header.extend(THICKNESS_COLUMNS)

        # CSV writer (NAS 본파일 + pending 파일). 열 순서는 _init_fs() 가 실제 파일 머리글로 맞춘다.
        self._fields: List[str] = list(self.header)
        self._nas_app = FixedCsvDictAppender(self.log_file, self._fields, encoding="utf-8-sig")
        self._pending_app: Optional[FixedCsvDictAppender] = None

        # G:(구글 드라이브)·NAS 폴더 생성·머리글 업그레이드·머리글 읽기.
        # defer_fs_init=True(장비 프로그램): NAS 전용 실행기(util/nas_io.py)에서 — 예전에는 ChamberRuntime 생성(=기동)
        #   중 메인 스레드에서 돌아, 드라이브가 응답하지 않으면 기동이 그만큼 멈췄다(12/16 점검). 첫 기록(_write_row_sync,
        #   작업 스레드)은 끝날 때까지 기다린 뒤 쓰므로 열 순서·업그레이드 결과는 예전과 같다.
        if defer_fs_init:
            try:
                from util import nas_io
                nas_io.submit(self._init_fs, pool=nas_io.POOL_GDRIVE)   # G: 묶음(NAS 레시피 읽기와 한도 분리)
            except Exception:
                # NasIO 를 쓸 수 없으면(포화 등) 데몬 스레드 1개로 — 어느 쪽이든 첫 기록 때 끝난 것을 보장한다
                with contextlib.suppress(Exception):
                    threading.Thread(target=self._init_fs, name=f"DataLoggerInit.CH{self._ch}", daemon=True).start()
        else:
            self._init_fs()

        # 파일은 기록할 때만 열고 쓴 뒤 바로 닫는다(_release_after_write). 시작부터 열어 두면 구글 드라이브(G:)가
        # 프로그램을 끌 때까지 이 파일을 올리지 않아 NAS·다른 PC 에 새 행이 보이지 않는다
        # (2026-10 확인 — 6월 NAS→G: 경로 변경 뒤로는 재시작 때만 올라감).
        # 엑셀 등이 파일을 잡고 있어 쓰기가 실패하면 로컬 pending 에 쌓았다가 다음 기록 때 합친다.

    # ──────────────────────────────────────────────────────────────
    # 초기 헤더 정리
    # ──────────────────────────────────────────────────────────────
    def _init_fs(self) -> None:
        """폴더 생성 → 머리글 업그레이드 → 실제 머리글로 열 순서 결정. 한 번만 돈다(동시에 불리면 먼저 온 쪽을 기다림)."""
        with self._fs_init_lock:
            if self._fs_init_done:
                return
            ok = False
            try:
                # NAS 디렉터리 생성 시도 (실패해도 폴백하지 않고, 매번 기록 시마다 다시 시도)
                try:
                    self._nas_dir.mkdir(parents=True, exist_ok=True)
                except Exception as e:
                    if self._log_func:
                        self._log_func(
                            f"Sputter Calib CSV NAS 폴더 생성 실패(초기화) → 기록 시마다 NAS 재시도 예정: {e!r}"
                        )
                # 기존 파일이 있으면 헤더 업그레이드(있던 행 보존, 새 컬럼은 공란)
                self._ensure_header()
                # 업그레이드가 안 됐으면(다른 프로그램이 파일을 잡고 있는 등) 기존 머리글 순서로 기록 — 열이 어긋나지 않게
                fields = self._file_fields()
                if fields != self._fields:
                    with self._csv_write_lock:
                        self._fields = fields
                        with contextlib.suppress(Exception):
                            self._nas_app.close()
                        self._nas_app = FixedCsvDictAppender(self.log_file, self._fields, encoding="utf-8-sig")
                ok = True
            except Exception as e:
                # 실패하면 '끝남' 표시를 하지 않는다 → 다음 기록(_write_row_sync) 때 다시 시도
                if self._log_func:
                    with contextlib.suppress(Exception):
                        self._log_func(f"Sputter Calib CSV 초기화(머리글 확인) 실패 → 기록 때 다시 시도: {e!r}")
            finally:
                if ok:
                    self._fs_init_done = True

    def _dcp_off_time_text(self) -> str:
        """DC Pulse Off Time [µs] 표기.
        실측(dc_pulse_off_time_us) 우선 → 레시피 dc_pulse_off_time(숫자) → "DC" → 공란."""
        pp = self.process_params
        v = pp.get("dc_pulse_off_time_us", None)
        if v not in (None, ""):
            try:
                return f"{float(v):.1f}"
            except Exception:
                pass
        raw = pp.get("dc_pulse_off_time", None)
        if raw in (None, ""):
            return ""
        if isinstance(raw, str):
            return "DC" if raw.strip().upper() == "DC" else ""
        try:
            return f"{float(raw):.1f}"
        except Exception:
            return ""

    def _file_fields(self) -> List[str]:
        """기록에 쓸 열 순서 = 실제 파일 머리글. 파일이 없거나 머리글을 못 읽으면 self.header.
        머리글 업그레이드가 실패해 파일이 옛 머리글이면 그 순서를 쓴다(새 열 값은 버려지고 다음 시작 때 다시 업그레이드)."""
        try:
            if self.log_file.exists() and self.log_file.stat().st_size > 0:
                with open(self.log_file, "r", encoding="utf-8-sig", newline="") as rf:
                    existing = next(csv.reader(rf), [])
                if existing and existing != self.header:
                    if self._log_func:
                        self._log_func(f"Sputter Calib CSV 머리글 갱신 실패 — 기존 열 순서로 기록합니다"
                                       f"(새 열은 다음 시작 때 추가): {self.log_file}")
                    return list(existing)
        except Exception:
            pass
        return list(self.header)

    def _ensure_header(self) -> None:
        """기존 CSV가 구헤더면 새 헤더로 업그레이드(기존 행 보존, 새 컬럼 공란)."""
        if not self.log_file.exists():
            return  # 없으면 첫 기록 때 새로 헤더 씀

        try:
            with open(self.log_file, "r", encoding="utf-8-sig", newline="") as rf:
                reader = csv.reader(rf)
                existing_header = next(reader, [])
        except Exception:
            # 읽기 실패시 건드리지 않음
            return

        if existing_header == self.header:
            return

        temp_path = self.log_file.with_suffix(".tmp")
        try:
            # 구헤더로 전체 읽기
            with open(self.log_file, "r", encoding="utf-8-sig", newline="") as rf:
                old_reader = csv.DictReader(rf)
                rows = list(old_reader)

            # 새 헤더로 임시 파일 작성
            with open(temp_path, "w", encoding="utf-8-sig", newline="") as wf:
                new_writer = csv.DictWriter(wf, fieldnames=self.header)
                new_writer.writeheader()
                for row in rows:
                    new_row = {h: row.get(h, "") for h in self.header}

                    # ✅ 구헤더("Process Note") 값을 신헤더("Process Name")으로 이관
                    if not new_row.get("Process Name"):
                        pn = row.get("Process Name") or row.get("Process Note") or ""
                        new_row["Process Name"] = pn

                    # Result는 구파일엔 없었으니 기본은 빈칸(유지)
                    new_writer.writerow(new_row)

            # 원자적 교체
            os.replace(temp_path, self.log_file)
        except Exception:
            try:
                if temp_path.exists():
                    temp_path.unlink()
            except Exception:
                pass

    # ──────────────────────────────────────────────────────────────
    # 세션 시작/수집 슬롯
    # ──────────────────────────────────────────────────────────────
    @Slot(dict)
    def start_new_log_session(self, params: dict) -> None:
        """새로운 공정 시작 시 데이터 저장소 초기화."""
        self.process_params = params.copy()

        # ✅ 우선순위: t0_wall → started_at → now()  (모두 tz 없이 취급)
        sa = self.process_params.get("t0_wall") or self.process_params.get("started_at")

        # ✅ 런타임에서 넘겨준 시작시각이 있으면 우선 사용, 없으면 now()
        if isinstance(sa, datetime):
            self._session_started_at = sa
        elif isinstance(sa, str):
            try:
                self._session_started_at = datetime.fromisoformat(sa)
            except Exception:
                self._session_started_at = datetime.now()
        elif isinstance(sa, (int, float)):
            self._session_started_at = datetime.fromtimestamp(float(sa))
        else:
            self._session_started_at = datetime.now()

        self.ig_pressure_readings.clear()
        self.ig_base_final = None
        self.ig_last_pressure = None

        self.dc_power_readings.clear()
        self.dc_voltage_readings.clear()
        self.dc_current_readings.clear()
        self.dc2_power_readings.clear()
        self.dc2_voltage_readings.clear()
        self.dc2_current_readings.clear()

        self.dc_pulse_power_readings.clear()
        self.dc_pulse_voltage_readings.clear()
        self.dc_pulse_current_readings.clear()

        self.rf_for_p_readings.clear()
        self.rf_ref_p_readings.clear()

        self.rf_pulse_for_p_readings.clear()
        self.rf_pulse_ref_p_readings.clear()
        self._clear_heater()
        self.thickness_record = {}

        for gas in self.mfc_flow_readings:
            self.mfc_flow_readings[gas].clear()
        self.mfc_pressure_readings.clear()
        self._shutter_open = False
        
        # use_ms=False면 처음부터 수집 활성화
        if not params.get("use_ms", False):
            self._shutter_open = True

    @Slot(object)
    def log_ig_pressure(self, pressure: object) -> None:
        try:
            if isinstance(pressure, (int, float)):
                self.ig_pressure_readings.append(float(pressure)); return
            m = re.search(r"([-+]?\d+(?:\.\d+)?)", str(pressure))
            if m:
                self.ig_pressure_readings.append(float(m.group(1)))
        except Exception:
            pass

    def note_ig_pressure(self, pressure: float) -> None:
        """IG 압력 이벤트 순서 그대로 '마지막으로 읽은 값'을 기억한다(루프에서 바로 호출 — 가벼운 대입만)."""
        try:
            self.ig_last_pressure = float(pressure)
        except (TypeError, ValueError):
            pass

    def set_ig_base_final(self, pressure: float) -> None:
        """유지 측정 최종값(base_reached 의 pressure)을 Base Pressure 로 저장한다."""
        try:
            self.ig_base_final = float(pressure)
        except (TypeError, ValueError):
            pass

    def resolve_base_pressure(self) -> Optional[float]:
        """기록할 Base Pressure: 유지 측정 최종값 → 마지막으로 읽은 값 → None(호출부가 레시피 값을 씀)."""
        if self.ig_base_final is not None:
            return self.ig_base_final
        if self.ig_last_pressure is not None:
            return self.ig_last_pressure
        if self.ig_pressure_readings:          # 이벤트 기록 없이 log_ig_pressure 만 불린 경우(문자열 등) — 마지막 추가값
            return self.ig_pressure_readings[-1]
        return None

    def notify_shutter_open(self) -> None:
        """Main Shutter 열릴 때 모든 버퍼 초기화 후 수집 시작."""
        self.dc_power_readings.clear()
        self.dc_voltage_readings.clear()
        self.dc_current_readings.clear()
        self.dc2_power_readings.clear()
        self.dc2_voltage_readings.clear()
        self.dc2_current_readings.clear()
        self.dc_pulse_power_readings.clear()
        self.dc_pulse_voltage_readings.clear()
        self.dc_pulse_current_readings.clear()
        self.rf_for_p_readings.clear()
        self.rf_ref_p_readings.clear()
        self.rf_pulse_for_p_readings.clear()
        self.rf_pulse_ref_p_readings.clear()
        for gas in self.mfc_flow_readings:
            self.mfc_flow_readings[gas].clear()
        self.mfc_pressure_readings.clear()
        self._clear_heater()
        self._shutter_open = True

    def notify_shutter_close(self) -> None:
        """Main Shutter 닫힐 때 수집 중단."""
        self._shutter_open = False

    @Slot(float, float, float)
    def log_dc_power(self, power: float, voltage: float, current: float) -> None:
        if not self._shutter_open:
            return
        
        self.dc_power_readings.append(float(power))
        self.dc_voltage_readings.append(float(voltage))
        self.dc_current_readings.append(float(current))

    @Slot(float, float, float)
    def log_dc2_power(self, power: float, voltage: float, current: float) -> None:
        if not self._shutter_open:
            return

        self.dc2_power_readings.append(float(power))
        self.dc2_voltage_readings.append(float(voltage))
        self.dc2_current_readings.append(float(current))

    @Slot(float, float, float)
    def log_dcpulse_power(self, power: float, voltage: float, current: float) -> None:
        if not self._shutter_open:
            return
        
        self.dc_pulse_power_readings.append(float(power))
        self.dc_pulse_voltage_readings.append(float(voltage))
        self.dc_pulse_current_readings.append(float(current))

    @Slot(float, float)
    def log_rf_power(self, for_p: float, ref_p: float) -> None:
        if not self._shutter_open:
            return

        self.rf_for_p_readings.append(float(for_p))
        self.rf_ref_p_readings.append(float(ref_p))

    @Slot(float, float)
    def log_rfpulse_power(self, for_p: float, ref_p: float) -> None:
        if not self._shutter_open:
            return

        self.rf_pulse_for_p_readings.append(float(for_p))
        self.rf_pulse_ref_p_readings.append(float(ref_p))

    @Slot(str, float)
    def log_mfc_flow(self, gas_name: str, flow_value: float) -> None:
        if not self._shutter_open:
            return

        key = {"AR": "Ar", "O2": "O2", "N2": "N2"}.get(gas_name.strip().upper())
        if key:
            self.mfc_flow_readings[key].append(float(flow_value))

    @Slot(object)
    def log_mfc_pressure(self, pressure: object) -> None:
        """
        MFC 압력 신호를 수신.
        - 문자열 'V+100.00', '100.00', 'P=100.00' 등 → 숫자만 추출
        - 숫자형(float/int)도 그대로 수집
        """
        if not self._shutter_open:
            return
    
        try:
            if isinstance(pressure, (int, float)):
                self.mfc_pressure_readings.append(float(pressure))
                return
            s = str(pressure)
            m = re.search(r"([-+]?\d+(?:\.\d+)?)", s)
            if m:
                self.mfc_pressure_readings.append(float(m.group(1)))
        except Exception:
            pass

    # ── CH2 히터 ──
    def _clear_heater(self) -> None:
        """히터 표본 비우기(세션 시작·셔터 열림 때 — 다른 값들과 같은 구간)."""
        self.heater_pv_readings.clear()
        self.heater_mv_readings.clear()
        self.heater_sv = None

    def log_heater(self, pv: Optional[float], sv: Optional[float], mv: Optional[float], running: bool) -> None:
        """히터 표본 1개. 런타임이 메인 공정 폴링 중에만 부른다(셔터 닫힘이면 버림).
        pv 는 TC 정상일 때만 값(아니면 None), sv·mv 는 히터가 운전 중일 때만 모은다."""
        if not self._shutter_open:
            return
        try:
            if pv is not None:
                self.heater_pv_readings.append(float(pv))
            if running:
                if mv is not None:
                    self.heater_mv_readings.append(float(mv))
                if sv is not None:
                    self.heater_sv = float(sv)
        except (TypeError, ValueError):
            pass

    def set_thickness_record(self, rec: Optional[Dict]) -> None:
        """두께 기록 — end(종료 방식), target, final_nm, avg_rate, tooling, density, z_factor, chuck, gun, fallback_reason, jumps(큰 튐 횟수, 기록만), material(재료 이름)."""
        self.thickness_record = dict(rec or {})

    def heater_stats(self) -> Optional[Dict[str, Optional[float]]]:
        """메인 공정 구간 히터 요약 {sv, pv_avg, pv_min, pv_max, mv_avg, n}. 표본이 없으면 None."""
        pv, mv = self.heater_pv_readings, self.heater_mv_readings
        if not pv and not mv:
            return None
        return {
            "sv": self.heater_sv,
            "pv_avg": (sum(pv) / len(pv)) if pv else None,
            "pv_min": min(pv) if pv else None,
            "pv_max": max(pv) if pv else None,
            "mv_avg": (sum(mv) / len(mv)) if mv else None,
            "n": float(len(pv)),
        }

    def heater_summary_text(self) -> str:
        """공정 로그용 한 줄 — Calib CSV·엑셀 히터 열과 같은 값. 표본이 없으면 빈 문자열."""
        s = self.heater_stats()
        if not s:
            return ""
        parts = [f"목표 {s['sv']:.1f}°C" if s["sv"] is not None else "히터 꺼짐"]
        if s["pv_avg"] is not None:
            parts.append(f"PV 평균 {s['pv_avg']:.1f}°C (최소 {s['pv_min']:.1f} · 최대 {s['pv_max']:.1f})")
        if s["mv_avg"] is not None:
            parts.append(f"MV 평균 {s['mv_avg']:.0f}")
        parts.append(f"표본 {int(s['n'] or 0)}개")
        return "히터 요약(메인 공정 구간) — " + " · ".join(parts)

    # ──────────────────────────────────────────────────────────────
    # 종료/기록
    # ──────────────────────────────────────────────────────────────
    @Slot(object)
    def finalize_and_write_log(self, was_successful: Optional[bool] = True) -> None:
        """공정 종료 시 평균 계산 후 CSV 1행을 백그라운드에서 기록."""
        # ✅ None은 호출부가 '기록 스킵' 의도로 준 경우만 스킵
        if was_successful is None:
            return

        # 평균치 헬퍼
        def _avg(seq: List[float]) -> float:
            return (sum(seq) / len(seq)) if seq else 0.0

        # IG: 유지 측정 최종값 → 마지막으로 읽은 값 → 레시피 값
        _bp = self.resolve_base_pressure()
        base_pressure = _bp if _bp is not None \
                else float(self.process_params.get("base_pressure", 0.0))

        # 사용 플래그
        use_rf = bool(self.process_params.get("use_rf_power", False))
        use_dc = bool(self.process_params.get("use_dc_power", False))
        use_dc2 = bool(self.process_params.get("use_dc_power2", False))
        use_rfp = bool(self.process_params.get("use_rf_pulse", False))
        use_dcp = bool(self.process_params.get("use_dc_pulse", False))  # ← 추가

        # RF Pulse 설정
        rfp_p = self.process_params.get("rf_pulse_power", None)
        rfp_f = self.process_params.get("rf_pulse_freq", None)
        rfp_d = self.process_params.get("rf_pulse_duty", None)

        # DC Pulse 설정(있다면 setpoint 기록용)
        dcp_p = self.process_params.get("dc_pulse_power", None)         # ← 추가
        dcp_f = self.process_params.get("dc_pulse_freq", None)          # ← 추가
        dcp_d = self.process_params.get("dc_pulse_duty", None)          # ← 추가

        # ✅ 세션 시작시각을 우선 사용 (없으면 안전하게 now)
        ts0 = self._session_started_at or datetime.now()

        # ★ 여기서부터: 메인 셔터 / 셔터 딜레이 / Integration / 파워 셀렉트 값 꺼내기
        use_ms = bool(self.process_params.get("use_ms", False))
        use_ps = bool(self.process_params.get("use_power_select", False))

        sd = self.process_params.get("shutter_delay", None)
        it = self.process_params.get("integration_time", None)

        # ✅ Process Name: 다양한 키 호환 (기존 process_note/Process_name도 받아줌)
        proc_name = (
            self.process_params.get("process_name")
            or self.process_params.get("Process_name")
            or self.process_params.get("process_note")
            or ""
        )
        proc_name = str(proc_name)

        # ✅ Result: SUCCESS / FAIL / STOP
        stopped = bool(self.process_params.get("stopped", False))
        if bool(was_successful):
            result = "SUCCESS"
        else:
            result = "STOP" if stopped else "FAIL"

        # 기록 데이터(문자열로 포맷)
        log_data: Dict[str, str] = {
            "Timestamp": ts0.strftime("%Y-%m-%d %H:%M:%S"),
            "Process Name": proc_name,
            "Result": result,
            "Base Pressure": f"{base_pressure:.2e}",

            "Main Shutter": "T" if use_ms else "F",
            "Shutter Delay": f"{float(sd):.3f}" if sd not in (None, "") else "",
            "Integration Time": str(int(it)) if it not in (None, "") else "",
            "Power Select": "T" if use_ps else "F",

            "G1 Target": str(self.process_params.get("G1 Target", "")),
            "G2 Target": str(self.process_params.get("G2 Target", "")),
            "G3 Target": str(self.process_params.get("G3 Target", "")),
            "Ar flow": f"{_avg(self.mfc_flow_readings['Ar']):.2f}",
            "O2 flow": f"{_avg(self.mfc_flow_readings['O2']):.2f}",
            "N2 flow": f"{_avg(self.mfc_flow_readings['N2']):.2f}",
            "Working Pressure": f"{_avg(self.mfc_pressure_readings):.4f}",
            "Process Time": str(self.process_params.get("process_time", 0.0)),

            # 일반 RF
            "RF: For.P": f"{_avg(self.rf_for_p_readings):.2f}" if (use_rf and self.rf_for_p_readings) else "",
            "RF: Ref. P": f"{_avg(self.rf_ref_p_readings):.2f}" if (use_rf and self.rf_ref_p_readings) else "",

            # DC
            "DC: V": f"{_avg(self.dc_voltage_readings):.2f}" if (use_dc and self.dc_voltage_readings) else "",
            "DC: I": f"{_avg(self.dc_current_readings):.2f}" if (use_dc and self.dc_current_readings) else "",
            "DC: P": f"{_avg(self.dc_power_readings):.2f}"   if (use_dc and self.dc_power_readings) else "",

            # DC2
            "DC2: V": f"{_avg(self.dc2_voltage_readings):.2f}" if (use_dc2 and self.dc2_voltage_readings) else "",
            "DC2: I": f"{_avg(self.dc2_current_readings):.2f}" if (use_dc2 and self.dc2_current_readings) else "",
            "DC2: P": f"{_avg(self.dc2_power_readings):.2f}"   if (use_dc2 and self.dc2_power_readings) else "",

            # RF Pulse 설정값
            "RF Pulse: P":          (f"{float(rfp_p):.2f}" if (use_rfp and rfp_p not in (None, "")) else ""),
            "RF Pulse: Freq":       (str(int(rfp_f))        if (use_rfp and rfp_f not in (None, "")) else ""),
            "RF Pulse: Duty Cycle": (str(int(rfp_d))        if (use_rfp and rfp_d not in (None, "")) else ""),

            # DC Pulse 측정 평균(없으면 setpoint로 보강)
            "DC Pulse: P": (
                f"{_avg(self.dc_pulse_power_readings):.2f}" if (use_dcp and self.dc_pulse_power_readings)
                else (f"{float(dcp_p):.2f}" if (use_dcp and dcp_p not in (None, "")) else "")
            ),
            "DC Pulse: V": f"{_avg(self.dc_pulse_voltage_readings):.2f}" if (use_dcp and self.dc_pulse_voltage_readings) else "",
            "DC Pulse: I": f"{_avg(self.dc_pulse_current_readings):.2f}" if (use_dcp and self.dc_pulse_current_readings) else "",
            "DC Pulse: Freq":       (str(int(dcp_f))        if (use_dcp and dcp_f not in (None, "")) else ""),
            "DC Pulse: Duty Cycle": (str(int(dcp_d))        if (use_dcp and dcp_d not in (None, "")) else ""),
            # ⚠ EnerPulse EP5 장비 파라미터는 Off Time(us) — 듀티는 파생값(매뉴얼 p.29/p.60)
            "DC Pulse: Off Time":   (self._dcp_off_time_text() if use_dcp else ""),

            # RF Pulse 폴링 평균
            "RF Pulse: For.P": f"{_avg(self.rf_pulse_for_p_readings):.2f}" if (use_rfp and self.rf_pulse_for_p_readings) else "",
            "RF Pulse: Ref.P": f"{_avg(self.rf_pulse_ref_p_readings):.2f}"  if (use_rfp and self.rf_pulse_ref_p_readings) else "",

            # ★ 맨 뒤 컬럼에 기록 (레시피에 없으면 빈 문자열)
            "Chuck Position": str(self.process_params.get("chuck_position") or ""),
        }

        # CH2 히터(메인 공정 구간 표본) — 표본이 없으면 공란
        if self._ch == 2:
            hs = self.heater_stats() or {}

            def _hf(key: str, fmt: str) -> str:
                """요약 값 문자열(없으면 공란)."""
                v = hs.get(key)
                return fmt.format(v) if v is not None else ""
            log_data.update({
                "Heater: SV": _hf("sv", "{:.1f}"),
                "Heater: PV Avg": _hf("pv_avg", "{:.1f}"),
                "Heater: PV Min": _hf("pv_min", "{:.1f}"),
                "Heater: PV Max": _hf("pv_max", "{:.1f}"),
                "Heater: MV Avg": _hf("mv_avg", "{:.0f}"),
            })

        # 두께 모니터 — 기록이 없으면 공란
        if self._thk_cols:
            tr = self.thickness_record or {}

            def _tf(key: str, fmt: str) -> str:
                v = tr.get(key)
                if v in (None, ""):
                    return ""
                try:
                    return fmt.format(float(v))
                except Exception:
                    return ""
            log_data.update({
                "Thickness: End Mode": str(tr.get("end") or ""),
                "Thickness: Target nm": _tf("target", "{:g}"),
                "Thickness: Final nm": _tf("final_nm", "{:.2f}"),
                "Thickness: Avg Rate nm/s": _tf("avg_rate", "{:.4f}"),
                "Thickness: Tooling %": _tf("tooling", "{:g}"),
                "Thickness: Density": _tf("density", "{:g}"),
                "Thickness: Z": _tf("z_factor", "{:g}"),
                "Thickness: Chuck": str(tr.get("chuck") or ""),
                "Thickness: Gun": str(tr.get("gun") or ""),
                "Thickness: Fallback Reason": str(tr.get("fallback_reason") or ""),
                "Thickness: Jump Count": str(int(tr["jumps"])) if tr.get("jumps") is not None else "",
                "Thickness: Material": str(tr.get("material") or ""),
                "Thickness: Factor Source": str(tr.get("factor_source") or ""),
            })

        # 비동기 백그라운드 파일쓰기로 프리징 최소화
        try:
            asyncio.get_running_loop().create_task(self._write_row_async(log_data))
        except RuntimeError:
            # 이벤트 루프가 없으면 동기 기록
            self._write_row_sync(log_data)

    async def _write_row_async(self, log_data: Dict[str, str]) -> None:
        # G:/NAS 쓰기 — NAS 전용 실행기(PLC I/O 가 쓰는 기본 실행기 AppIO 와 분리). 기다림 상한 없음(예전과 같음).
        # NasIO 가 모두 막혀 있으면(즉시 NasBusyError) 이 행을 버리지 않도록 예전 경로(기본 실행기)로 쓴다.
        from util import nas_io
        await nas_io.run_nas_or_default(self._write_row_sync, log_data)

    def _flush_pending_to_nas(self, nas_file: Path, pending_file: Path) -> None:
        if not pending_file.exists():
            return

        # pending writer가 열려 있으면 닫아서(Windows 공유/삭제 이슈 방지) 읽기 가능하게
        if self._pending_app is not None:
            try:
                self._pending_app.close()
            except Exception:
                pass
            self._pending_app = None

        # pending이 비었으면 지움
        try:
            if pending_file.stat().st_size == 0:
                pending_file.unlink(missing_ok=True)
                return
        except Exception:
            return

        # NAS appender 열기 시도 (열려있으면 skip)
        try:
            self._nas_app.open()
        except Exception:
            # NAS가 아직 잠겨있으면 다음 기회로
            return

        # pending -> NAS 병합
        with open(pending_file, "r", encoding="utf-8-sig", newline="") as rf:
            reader = csv.DictReader(rf)
            for row in reader:
                self._nas_app.append_row({h: row.get(h, "") for h in self.header})

        pending_file.unlink(missing_ok=True)

        if self._log_func:
            self._log_func(f"Sputter Calib CSV pending → NAS 병합 완료 → {nas_file}")

    def _write_row_sync(self, log_data: Dict[str, str]) -> None:
        """
        - 매 기록 시도마다:
        1) pending이 있으면 NAS로 먼저 병합
        2) 이번 최신 행을 NAS에 기록 시도
        3) NAS가 잠겨 있으면 이번 행을 pending에 적재(유실 방지)
        4) 끝나면(성공·실패 모두) 파일을 닫는다 — 열어 두면 G: 가 올리지 않는다
        """
        # 지연 초기화(defer_fs_init)가 아직 안 끝났으면 여기(작업 스레드)서 끝낸다 — 같은 락이라 진행 중이면 기다림
        if not self._fs_init_done:
            self._init_fs()
        with self._csv_write_lock, self._release_after_write():
            nas_file = self.log_file

            # ✅ 여기서 로컬 mkdir 하지 않음 (NAS 정상일 때 빈 폴더 생성 방지)
            pending_file = self._local_dir / f"Ch{self._ch}_pending.csv"

            # 1) pending 먼저 NAS로 병합(가능하면)
            try:
                self._flush_pending_to_nas(nas_file, pending_file)
            except Exception as e:
                self._nas_app.close()
                if self._log_func:
                    self._log_func(f"Sputter Calib CSV pending 병합 실패(다음에 재시도): {e!r}")

            # 2) 이번 최신 행 NAS 기록
            try:
                self._nas_app.open()
                self._nas_app.append_row(log_data)
                self._session_started_at = None
                if self._log_func:
                    self._log_func(f"Sputter Calib CSV 1행 기록 완료 (NAS) → {nas_file}")
                return
            except Exception as e:
                self._nas_app.close()
                # SMB 세션 타임아웃 대응: 핸들 해제 후 1회 재시도
                try:
                    self._nas_app.open()
                    self._nas_app.append_row(log_data)
                    self._session_started_at = None
                    if self._log_func:
                        self._log_func(f"Sputter Calib CSV NAS 재시도 성공 → {nas_file}")
                    return
                except Exception:
                    pass
                if self._log_func:
                    self._log_func(f"Sputter Calib CSV NAS 기록 실패 → pending 적재: {e!r}")

            # 3) NAS 실패면 pending에 적재
            try:
                p = self._get_pending_app()
                p.append_row(log_data)
                self._session_started_at = None
                if self._log_func:
                    self._log_func(f"Sputter Calib CSV pending 적재 완료 → {pending_file}")
            except Exception as e2:
                if self._log_func:
                    self._log_func(f"Sputter Calib CSV pending 적재마저 실패: {e2!r}")

    def _get_pending_app(self) -> FixedCsvDictAppender:
        if self._pending_app is None:
            pending_path = self._local_dir / f"Ch{self._ch}_pending.csv"
            self._pending_app = FixedCsvDictAppender(pending_path, self.header, encoding="utf-8-sig")
            self._pending_app.open()  # NAS 실패한 “그 순간”에만 로컬 폴더/파일 생성
        return self._pending_app

    @contextlib.contextmanager
    def _release_after_write(self):
        """기록 한 번이 끝나면(성공·실패 모두) 본파일·pending 파일을 닫는다.
        구글 드라이브(G:)는 열려 있는 파일을 닫힐 때까지 올리지 않으므로, 열어 두면 NAS·다른 PC 에 새 행이 안 보인다."""
        try:
            yield
        finally:
            self._nas_app.close()
            if self._pending_app is not None:
                self._pending_app.close()
                self._pending_app = None
