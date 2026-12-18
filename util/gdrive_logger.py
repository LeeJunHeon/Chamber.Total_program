# util/gdrive_logger.py
"""
Google Drive 공정 로그 저장 모듈

동작:
- 공정 종료 시 G:/공유 드라이브/VanaM_Sputter/Process_log/CH{n}.xlsx 에 행 append
- 파워 소스가 여러 개면 파워별로 행 분리, 나머지 데이터는 동일하게 채움
- 파일 없으면 헤더/스타일 포함 신규 생성
- 이상치 셀 자동 강조 (Arc, Ref.p, Base Pressure, SP vs Avg 10% 초과)
- Arc 임계값 이상 시 Google Chat 알림 (공정당 1회)
- 메인 공정과 완전 독립: 예외 절대 전파 안 함, 실패 시 로컬 fallback
"""

import asyncio
import threading
import contextlib
import urllib.request
import json
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Any, Tuple
from functools import partial

from concurrent.futures import ThreadPoolExecutor
from openpyxl import Workbook, load_workbook
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.utils import get_column_letter

# ── 설정 기본값 (config_common.py 에서 오버라이드) ──────────────
_DEFAULT_GDRIVE_DIR     = Path("G:/공유 드라이브/VanaM_Sputter/Process_log")
_DEFAULT_ARC_THRESH     = 5
_DEFAULT_REFP_WARN_W    = 20.0
# [수정 3] SP vs Avg 편차 강조 기준 (비율)
_SP_DIFF_RATIO          = 0.10   # 10% 이상 편차 시 강조

# ── 색상 ────────────────────────────────────────────────────────
_T = {
    "기본 정보"       : ("1C2833", "2C3E50", "ABB2B9"),
    "Plasma Cleaning" : ("2E4057", "4A6278", "BDC3C7"),
    "Main Process"    : ("2E4057", "4A6278", "BDC3C7"),  # ← 엑셀 포맷과 동일하게 변경
    "Heater"          : ("4E342E", "6D4C41", "D7CCC8"),  # CH2 히터(맨 뒤 그룹)
    "Thickness"       : ("004D40", "00695C", "B2DFDB"),  # 두께 모니터(히터 그룹 다음, SUPPORTS_THICKNESS 채널만)
}
_WHITE    = "FFFFFF"
_ROW_ODD  = "FFFFFF"
_ROW_EVEN = "F2F3F4"
_WARN_ARC = "FADBD8"   # 이상치 — 빨강으로 통일
_FG       = "1C2833"

# ── Main Process 시트 컬럼 정의 ─────────────────────────────────
_COLS_MAIN: List[Tuple] = [
    # 기본 정보 (13개, A~M)
    ("날짜",           "YYYY-MM-DD HH:MM:SS", 19, "기본 정보",    "timestamp"),
    ("담당자",         "",              8,  "기본 정보",    "operator"),
    ("Process Name",   "",             16,  "기본 정보",    "process_name"),
    ("비고",           "",             18,  "기본 정보",    "note"),
    ("기판",           "",             12,  "기본 정보",    "substrate"),
    ("Main Shutter",   "T/F",           9,  "기본 정보",    "main_shutter"),
    ("Power Select",   "T/F",           9,  "기본 정보",    "power_select"),
    ("G1 Target",      "",              9,  "기본 정보",    "G1 Target"),
    ("G2 Target",      "",              9,  "기본 정보",    "G2 Target"),
    ("G3 Target",      "",              9,  "기본 정보",    "G3 Target"),
    ("Dep.rate",       "nm/s",         10,  "기본 정보",    "dep_rate"),
    ("Thickness",      "nm",            9,  "기본 정보",    "thickness"),
    ("Chuck",          "up/mid/down",  11,  "기본 정보",    "chuck_position"),
    # Main Process (25개, N~AL)
    ("Shutter Delay",  "min",           8,  "Main Process", "shutter_delay"),
    ("Process Time",   "min",           8,  "Main Process", "process_time"),
    ("Base Pressure",  "Torr",         12,  "Main Process", "base_pressure"),
    ("SP Ar",          "sccm",          8,  "Main Process", "sp_ar"),
    ("Avg Ar",         "sccm",          8,  "Main Process", "avg_ar"),
    ("SP N2",          "sccm",          8,  "Main Process", "sp_n2"),
    ("Avg N2",         "sccm",          8,  "Main Process", "avg_n2"),
    ("SP O2",          "sccm",          8,  "Main Process", "sp_o2"),
    ("Avg O2",         "sccm",          8,  "Main Process", "avg_o2"),
    ("SP Pressure",    "mTorr",         9,  "Main Process", "sp_pressure"),
    ("Avg Pressure",   "mTorr",         9,  "Main Process", "avg_pressure"),
    ("Power Source",   "DC/RF/DCPulse/RFPulse", 19, "Main Process", "power_source"),
    ("SP Power",       "W",             8,  "Main Process", "sp_power"),
    ("Avg Power",      "W",             9,  "Main Process", "avg_power"),
    ("Avg For.p",      "W",             9,  "Main Process", "avg_forp"),
    ("Avg Ref.p",      "W",             9,  "Main Process", "avg_refp"),
    ("Avg Load",       "a.u.",          8,  "Main Process", "avg_load"),
    ("Avg Tune",       "a.u.",          8,  "Main Process", "avg_tune"),
    ("Avg Voltage",    "V",             9,  "Main Process", "avg_voltage"),
    ("Avg Current",    "A",             9,  "Main Process", "avg_current"),
    ("Duty Cycle",     "%",             8,  "Main Process", "duty_cycle"),
    ("Frequency",      "kHz",           8,  "Main Process", "frequency"),
    ("Off Time",       "μs",            8,  "Main Process", "off_time"),
    ("Soft Arc",       "count",         8,  "Main Process", "soft_arc"),
    ("Hard Arc",       "count",         8,  "Main Process", "hard_arc"),
]

# ── Plasma Cleaning 시트 컬럼 정의 ──────────────────────────────
_COLS_PC: List[Tuple] = [
    # 기본 정보 (5개 — Main Shutter/Power Select/Gun/Chuck 없음)
    ("날짜",           "YYYY-MM-DD HH:MM:SS", 19, "기본 정보",       "timestamp"),
    ("담당자",         "",              8,  "기본 정보",       "operator"),
    ("Process Name",   "",             16,  "기본 정보",       "process_name"),
    ("비고",           "",             18,  "기본 정보",       "note"),
    ("기판",           "",             12,  "기본 정보",       "substrate"),
    # Plasma Cleaning (11개)
    ("Time",           "min",           7,  "Plasma Cleaning", "pc_time"),
    ("Base Pressure",  "Torr",         12,  "Plasma Cleaning", "pc_base_pressure"),
    ("SP Ar",          "sccm",          8,  "Plasma Cleaning", "pc_sp_ar"),
    ("Avg Ar",         "sccm",          8,  "Plasma Cleaning", "pc_avg_ar"),
    ("SP Pressure",    "mTorr",         9,  "Plasma Cleaning", "pc_sp_pressure"),
    ("Avg Pressure",   "mTorr",         9,  "Plasma Cleaning", "pc_avg_pressure"),
    ("SP Power",       "W",             8,  "Plasma Cleaning", "pc_sp_power"),
    ("Avg For.p",      "W",             9,  "Plasma Cleaning", "pc_avg_forp"),
    ("Avg Ref.p",      "W",             9,  "Plasma Cleaning", "pc_avg_refp"),
    ("Avg Load",       "a.u.",          8,  "Plasma Cleaning", "pc_avg_load"),
    ("Avg Tune",       "a.u.",          8,  "Plasma Cleaning", "pc_avg_tune"),
]

# ── CH2 히터 열 (Main Process 시트 맨 뒤, CH2 파일에만) ───────────
#   값은 메인 공정 구간(폴링 중) 표본 — DataLogger.heater_stats(). 히터를 안 쓴 공정은 공란.
#   엑셀은 열 번호로 쓰므로 반드시 맨 뒤에 붙인다(중간에 넣으면 기존 행과 어긋남).
_COLS_HEATER: List[Tuple] = [
    ("SP Temp",        "°C",            8,  "Heater",       "heater_sv"),
    ("Avg Temp",       "°C",            8,  "Heater",       "heater_pv_avg"),
    ("Min Temp",       "°C",            8,  "Heater",       "heater_pv_min"),
    ("Max Temp",       "°C",            8,  "Heater",       "heater_pv_max"),
    ("Avg DAC",        "count",         8,  "Heater",       "heater_mv_avg"),
]
_COLS_MAIN_CH2: List[Tuple] = _COLS_MAIN + _COLS_HEATER

# ── 두께 모니터 열 (Main Process 시트 맨 뒤 — 히터 그룹 다음, SUPPORTS_THICKNESS=true 채널 파일에만) ──
#   값은 DataLogger.thickness_record(공정 종료 때 런타임이 넣음). 열 번호로 쓰므로 반드시 맨 뒤에 붙인다.
#   "Dep.rate"/"Thickness"(기본 정보)는 레시피 값, "Process Time" 은 실제 진행 시간 그대로.
_COLS_THICKNESS: List[Tuple] = [
    ("End Mode",       "",              9,  "Thickness",    "thk_end"),
    ("Target",         "nm",            8,  "Thickness",    "thk_target"),
    ("Final",          "nm",            8,  "Thickness",    "thk_final"),
    ("Avg Rate",       "nm/s",          9,  "Thickness",    "thk_avg_rate"),
    ("Tooling",        "%",             8,  "Thickness",    "thk_tooling"),
    ("Density",        "g/cm3",         8,  "Thickness",    "thk_density"),
    ("Z",              "",              7,  "Thickness",    "thk_z"),
    ("Fallback Reason", "",            18,  "Thickness",    "thk_fallback_reason"),
    ("Jump Count",     "회",            8,  "Thickness",    "thk_jump_count"),
    ("Material",       "",             16,  "Thickness",    "thk_material"),
    ("Factor Source",  "",             20,  "Thickness",    "thk_factor_source"),
]


def _group_index(cols: List[Tuple]) -> Tuple[Dict[str, List[int]], set]:
    """열 정의 → (그룹별 열 번호, 그룹 시작 열 번호 집합)."""
    grp_cols: Dict[str, List[int]] = {}
    for ci, (*_, grp, _key) in enumerate(cols, 1):
        grp_cols.setdefault(grp, []).append(ci)
    return grp_cols, {c[0] for c in grp_cols.values()}


# 시트별 그룹 인덱스 계산
_GRP_COLS_MAIN: Dict[str, List[int]] = {}
for _ci, (*_, _grp, _key) in enumerate(_COLS_MAIN, 1):
    _GRP_COLS_MAIN.setdefault(_grp, []).append(_ci)
_GRP_STARTS_MAIN = {cols[0] for cols in _GRP_COLS_MAIN.values()}
_GRP_COLS_MAIN_CH2, _GRP_STARTS_MAIN_CH2 = _group_index(_COLS_MAIN_CH2)


def _main_cols(ch: int, thickness: bool = False) -> Tuple[List[Tuple], Dict[str, List[int]], set]:
    """Main Process 시트 열 정의 — CH2 는 히터 열 포함, CH1 은 그대로. thickness(SUPPORTS_THICKNESS 채널)면 맨 뒤에 두께 열."""
    if int(ch) == 2:
        base = (_COLS_MAIN_CH2, _GRP_COLS_MAIN_CH2, _GRP_STARTS_MAIN_CH2)
    else:
        base = (_COLS_MAIN, _GRP_COLS_MAIN, _GRP_STARTS_MAIN)
    if not thickness:
        return base
    cols = base[0] + _COLS_THICKNESS
    grp_cols, grp_starts = _group_index(cols)
    return cols, grp_cols, grp_starts


_GRP_COLS_PC: Dict[str, List[int]] = {}
for _ci, (*_, _grp, _key) in enumerate(_COLS_PC, 1):
    _GRP_COLS_PC.setdefault(_grp, []).append(_ci)
_GRP_STARTS_PC = {cols[0] for cols in _GRP_COLS_PC.values()}

# ── 내부 락 ──────────────────────────────────────────────────────
_write_lock = threading.Lock()


# ════════════════════════════════════════════════════════════════
# 스타일 헬퍼
# ════════════════════════════════════════════════════════════════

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


def _dcp_off_time_value(pp: dict):
    """DC Pulse Off Time [µs] 값. 실측(dc_pulse_off_time_us) 우선, 없으면 레시피 값.
    "DC" 모드나 미지정은 None."""
    v = pp.get("dc_pulse_off_time_us", None)
    if v not in (None, ""):
        try:
            return float(v)
        except Exception:
            pass
    raw = pp.get("dc_pulse_off_time", None)
    if raw in (None, "") or isinstance(raw, str):
        return None
    try:
        return float(raw)
    except Exception:
        return None


def _cs(ws, r: int, c: int, val=None, bg: Optional[str] = None,
        fg: str = _FG, bold: bool = False, size: int = 9,
        ha: str = "center", wrap: bool = False,
        nf: Optional[str] = None, italic: bool = False):
    cell = ws.cell(row=r, column=c)
    cell.value = val
    cell.font = Font(name="Arial", bold=bold, size=size,
                     color=fg, italic=italic)
    cell.alignment = Alignment(horizontal=ha, vertical="center",
                                wrap_text=wrap)
    if bg:
        cell.fill = PatternFill("solid", fgColor=bg)
    if nf:
        cell.number_format = nf
    return cell


def _build_headers(ws, cols: List[Tuple], grp_cols: Dict, grp_starts: set) -> None:
    """Row 1 그룹 / Row 2 컬럼명 / Row 3 단위 헤더 생성."""
    thin  = Side(style="thin",   color="E0E0E0")
    thick = Side(style="medium", color="FFFFFF")

    for grp, gcols in grp_cols.items():
        c1, c2 = gcols[0], gcols[-1]
        bg = _T[grp][0]
        if c1 < c2:
            ws.merge_cells(
                f"{get_column_letter(c1)}1:{get_column_letter(c2)}1")
        cell = ws.cell(row=1, column=c1)
        cell.value = grp
        cell.font = Font(name="Arial", bold=True, size=9, color=_WHITE)
        cell.fill = PatternFill("solid", fgColor=bg)
        cell.alignment = Alignment(horizontal="center", vertical="center")
        for c in gcols[1:]:
            with contextlib.suppress(AttributeError):
                ws.cell(row=1, column=c).fill = \
                    PatternFill("solid", fgColor=bg)
    ws.row_dimensions[1].height = 16

    for ci, (name, unit, width, grp, _) in enumerate(cols, 1):
        ws.column_dimensions[get_column_letter(ci)].width = width
        _cs(ws, 2, ci, name, bg=_T[grp][1], fg=_WHITE,
            bold=True, size=9, wrap=True)
        _cs(ws, 3, ci, unit or "", bg=_T[grp][2], fg="4A4A4A",
            size=8, italic=True)
    ws.row_dimensions[2].height = 32
    ws.row_dimensions[3].height = 13

    for r in range(1, 4):
        for ci in range(1, len(cols) + 1):
            left = thick if ci in grp_starts else thin
            ws.cell(row=r, column=ci).border = Border(
                left=left, right=thin, top=thin, bottom=thin)


def _extend_headers(ws, cols: List[Tuple], grp_cols: Dict, grp_starts: set) -> int:
    """기존 시트에 새로 생긴 뒤쪽 열의 머리글(1~3행)을 채운다. 채운 열 수를 돌려준다.
    2행 머리글이 cols 의 앞부분과 똑같고 그 뒤가 비어 있을 때만 — 앞부분이 다르면(옛 배치·손으로 고친 파일)
    새 열을 엉뚱한 자리에 만들지 않도록 건드리지 않는다. 데이터 행은 손대지 않는다."""
    names = [c[0] for c in cols]
    have: List[str] = []
    for ci in range(1, len(names) + 1):
        v = ws.cell(row=2, column=ci).value
        if v is None or str(v).strip() == "":
            break
        have.append(str(v).strip())
    n = len(have)
    if n == 0 or n >= len(names) or have != names[:n]:
        return 0
    if any(ws.cell(row=2, column=ci).value not in (None, "") for ci in range(n + 1, len(names) + 1)):
        return 0

    thin = Side(style="thin", color="E0E0E0")
    thick = Side(style="medium", color="FFFFFF")
    new_cols = range(n + 1, len(names) + 1)
    for grp, gcols in grp_cols.items():
        part = [c for c in gcols if c > n]
        if not part:
            continue
        bg = _T[grp][0]
        if part == gcols and len(gcols) > 1:          # 새 열로만 된 그룹 → 1행 병합
            ws.merge_cells(f"{get_column_letter(gcols[0])}1:{get_column_letter(gcols[-1])}1")
        if part[0] == gcols[0]:
            cell = ws.cell(row=1, column=gcols[0])
            cell.value = grp
            cell.font = Font(name="Arial", bold=True, size=9, color=_WHITE)
            cell.alignment = Alignment(horizontal="center", vertical="center")
        for c in part:
            with contextlib.suppress(AttributeError):
                ws.cell(row=1, column=c).fill = PatternFill("solid", fgColor=bg)
    for ci in new_cols:
        name, unit, width, grp, _ = cols[ci - 1]
        ws.column_dimensions[get_column_letter(ci)].width = width
        _cs(ws, 2, ci, name, bg=_T[grp][1], fg=_WHITE, bold=True, size=9, wrap=True)
        _cs(ws, 3, ci, unit or "", bg=_T[grp][2], fg="4A4A4A", size=8, italic=True)
        for r in range(1, 4):
            left = thick if ci in grp_starts else thin
            with contextlib.suppress(AttributeError):
                ws.cell(row=r, column=ci).border = Border(left=left, right=thin, top=thin, bottom=thin)
    return len(new_cols)


def _get_or_create_wb(path: Path, sheet_name: str,
                       cols: List[Tuple], grp_cols: Dict, grp_starts: set):
    """파일 열기(기존) 또는 신규 생성. 시트명 기준으로 시트 선택. (wb, ws) 반환."""
    if path.exists():
        try:
            wb = load_workbook(str(path))
            if sheet_name in wb.sheetnames:
                ws = wb[sheet_name]
                _extend_headers(ws, cols, grp_cols, grp_starts)   # 새 열(예: CH2 히터)이 생겼으면 머리글만 채움
            else:
                # 파일은 있는데 해당 시트가 없으면 새로 추가
                ws = wb.create_sheet(sheet_name)
                ws.sheet_view.showGridLines = False
                ws.freeze_panes = "A4"
                _build_headers(ws, cols, grp_cols, grp_starts)
            return wb, ws
        except Exception:
            broken = path.with_suffix(".broken.xlsx")
            with contextlib.suppress(Exception):
                path.rename(broken)

    wb = Workbook()
    ws = wb.active
    ws.title = sheet_name
    ws.sheet_view.showGridLines = False
    ws.freeze_panes = "A4"
    _build_headers(ws, cols, grp_cols, grp_starts)
    return wb, ws


def _next_data_row(ws) -> int:
    """다음 빈 데이터 행 번호 반환 (헤더 3행 다음부터).

    [수정] ws.max_row는 서식(폰트/배경색)만 있고 값이 없는 phantom row도
    포함하므로 그대로 사용하면 데이터가 수백 행 아래로 밀린다.
    바닥에서 위로 스캔해 실제 값이 있는 마지막 행을 찾아 +1을 반환한다.
    """
    for r in range(ws.max_row, 3, -1):
        if any(cell.value is not None for cell in ws[r]):
            return r + 1
    return 4


# [수정 3] SP vs Avg 비교 쌍 정의
_SP_AVG_PAIRS = {
    # Main Process 시트
    "avg_ar"         : "sp_ar",
    "avg_n2"         : "sp_n2",
    "avg_o2"         : "sp_o2",
    "avg_pressure"   : "sp_pressure",
    "avg_forp"       : "sp_power",
    "avg_power"      : "sp_power",
    # Plasma Cleaning 시트 — PC 컬럼도 편차 하이라이트
    "pc_avg_ar"      : "pc_sp_ar",
    "pc_avg_pressure": "pc_sp_pressure",
    "pc_avg_forp"    : "pc_sp_power",
}


def _cell_bg(key: str, value: Any, row_bg: str,
             arc_thresh: int, refp_warn: float,
             data: Dict[str, Any]) -> str:
    """
    이상치 여부로 배경색 결정 (빨강으로 통일).
    - Arc 누적 >= arc_thresh → 빨강
    - SP vs Avg 10% 초과 편차 → 빨강
    """
    # Arc 누적 임계값 이상
    if key in ("soft_arc", "hard_arc"):
        if isinstance(value, (int, float)) and value >= arc_thresh:
            return _WARN_ARC

    # SP vs Avg 편차 (10% 초과 시 강조)
    if key in _SP_AVG_PAIRS:
        sp_key = _SP_AVG_PAIRS[key]
        sp_val = data.get(sp_key)
        if (isinstance(value, (int, float))
                and isinstance(sp_val, (int, float))
                and sp_val > 0):
            if abs(value - sp_val) / sp_val > _SP_DIFF_RATIO:
                return _WARN_ARC

    return row_bg


def _write_data_row(ws, row_num: int, data: Dict[str, Any],
                    arc_thresh: int, refp_warn: float,
                    cols: List[Tuple]) -> None:
    """데이터 딕셔너리를 ws의 row_num 행에 기록.

    [수정] 모든 값이 None인 빈 행에는 서식도 적용하지 않는다.
    서식만 적용된 행(phantom row)은 ws.max_row에 카운트되어
    _next_data_row()가 잘못된 행 번호를 반환하는 원인이 된다.
    """
    # 실제 쓸 값이 하나도 없으면 phantom row 방지를 위해 아무것도 하지 않음
    values = {key: data.get(key) for _, __, ___, ____, key in cols}
    if not any(v is not None and v != "" for v in values.values()):
        return

    thin = Side(style="thin", color="CCCCCC")
    brd  = Border(left=thin, right=thin, top=thin, bottom=thin)
    row_bg = _ROW_ODD if row_num % 2 == 0 else _ROW_EVEN
    # 컬럼 인덱스(ci)가 아닌 key 기반으로 왼쪽 정렬 결정.
    # _write_data_row()는 Main Process / Plasma Cleaning 시트 양쪽에서 호출되므로
    # ci 기준은 시트마다 컬럼 구조가 달라 부작용 발생.
    _LEFT_KEYS = {
        "process_name",  # Process Name (양 시트)
        "note",          # 비고 (양 시트)
        "substrate",     # 기판 (양 시트)
        "G1 Target",     # G1 Target (Main Process만)
        "G2 Target",     # G2 Target (Main Process만)
        "G3 Target",     # G3 Target (Main Process만)
    }

    for ci, (_, __, ___, ____, key) in enumerate(cols, 1):
        value = values[key]
        if value == "":
            value = None

        # [수정 3] data 딕셔너리 전달
        bg = _cell_bg(key, value, row_bg, arc_thresh, refp_warn, data)

        cell = ws.cell(row=row_num, column=ci)
        cell.value = value
        cell.font = Font(name="Arial", size=9, color=_FG)
        cell.fill = PatternFill("solid", fgColor=bg)
        cell.border = brd
        cell.alignment = Alignment(
            horizontal="left" if key in _LEFT_KEYS else "center",
            vertical="center")

        if key == "timestamp" and isinstance(value, datetime):
            cell.number_format = "YYYY-MM-DD HH:MM:SS"
        if key in ("base_pressure", "pc_base_pressure") \
                and isinstance(value, (int, float)):
            cell.number_format = "0.00E+00"

    ws.row_dimensions[row_num].height = 18


# ════════════════════════════════════════════════════════════════
# 알림
# ════════════════════════════════════════════════════════════════

def _send_arc_chat(ch: int, process_name: str,
                   soft: int, hard: int,
                   webhook_url: str) -> None:
    """Google Chat Arc 경고 알림 (엑셀 저장 스레드에서 불림).
    CHAT_OUTBOX_ENABLED=True(기본)면 util/chat_outbox 보관함에 넣기만 한다(스레드 안전, 즉시 반환 —
    실패 시 보관·재전송, DEV_MODE 차단). False 면 예전처럼 이 스레드에서 직접 POST."""
    if not webhook_url:
        return
    payload = {
        "text": (
            f"⚠️ *CH{ch} Arc 경고*\n"
            f"공정: `{process_name}`\n"
            f"Soft Arc: {soft}회 / Hard Arc: {hard}회 "
            f"(합계 {soft + hard}회)"
        )
    }
    try:
        from util import chat_outbox as _outbox
        if _outbox.enabled():
            _outbox.enqueue(webhook_url, payload, source=f"GDrive_CH{ch}")
            return
    except Exception:
        pass
    with contextlib.suppress(Exception):
        body = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            webhook_url,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        urllib.request.urlopen(req, timeout=5)


# ════════════════════════════════════════════════════════════════
# 동기 저장 (스레드에서 실행)
# ════════════════════════════════════════════════════════════════

def _save_sync(
    ch: int,
    rows: List[Dict[str, Any]],
    log_dir: Path,
    arc_thresh: int,
    refp_warn: float,
    arc_alert_sent: bool,
    webhook_url: str,
    local_fallback_dir: Path,
    sheet_name: str,
    cols: List[Tuple],
    grp_cols: Dict,
    grp_starts: set,
) -> bool:
    """
    실제 Excel 저장. sheet_name 기준으로 해당 시트에 기록.
    반환값: 이번 호출에서 Arc 알림을 발송했으면 True.
    """
    def _do_save(target: Path) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        with _write_lock:
            wb, ws = _get_or_create_wb(target, sheet_name, cols, grp_cols, grp_starts)
            row_num = _next_data_row(ws)
            for row_data in rows:
                _write_data_row(ws, row_num, row_data, arc_thresh, refp_warn, cols)
                row_num += 1
            wb.save(str(target))

    main_path = log_dir / f"CH{ch}.xlsx"
    try:
        _do_save(main_path)
    except Exception:
        with contextlib.suppress(Exception):
            fb_path = local_fallback_dir / f"CH{ch}_pending.xlsx"
            _do_save(fb_path)

    # ✅ Arc는 DC Pulse 행에만 실리므로 전 행 최대값으로 판정(행 순서 의존 제거)
    soft = max((int(r.get("soft_arc") or 0) for r in rows), default=0)
    hard = max((int(r.get("hard_arc") or 0) for r in rows), default=0)
    if (soft + hard) >= arc_thresh and not arc_alert_sent and webhook_url:
        with contextlib.suppress(Exception):
            _send_arc_chat(
                ch,
                str(rows[0].get("process_name", "")),
                soft, hard, webhook_url,
            )
        return True

    return False


# ════════════════════════════════════════════════════════════════
# 데이터 빌드 헬퍼
# ════════════════════════════════════════════════════════════════

def _avg(seq: list) -> Optional[float]:
    """리스트 평균. 빈 리스트면 None."""
    if not seq:
        return None
    return round(sum(seq) / len(seq), 4)


def _build_data(
    ch: int,
    data_logger,
    operator: str,
    substrate: str,
    note: str,
    pc_params: Optional[Dict],
) -> List[Dict[str, Any]]:   # [수정 4] 반환 타입: 단일 dict → 리스트
    """
    DataLogger 인스턴스에서 Excel 행 데이터 생성.
    [수정 4] 파워 소스가 여러 개면 파워별 행 분리, 나머지 데이터 동일하게 복사.
    """
    dl = data_logger
    pp = dl.process_params

    # 타임스탬프
    ts = getattr(dl, "_session_started_at", None) or datetime.now()

    # Base Pressure: 유지 측정 최종값 → 마지막으로 읽은 IG 값 → 레시피 값 (DataLogger CSV 와 같은 값)
    base_pres = None
    _resolve = getattr(dl, "resolve_base_pressure", None)
    if callable(_resolve):
        base_pres = _resolve()
    elif getattr(dl, "ig_pressure_readings", []):
        base_pres = dl.ig_pressure_readings[-1]
    if base_pres is None:
        base_pres = pp.get("base_pressure")

    # ── 공통 데이터 (파워 소스와 무관한 모든 필드) ──────────────
    base_data: Dict[str, Any] = {
        # 기본 정보
        "timestamp"      : ts,
        "operator"       : operator or pp.get("operator", ""),
        "process_name"   : (pp.get("process_name")
                            or pp.get("Process_name", "")),
        "note"           : note,
        "substrate"      : substrate,
        "main_shutter"   : "T" if pp.get("use_ms") else "F",
        "power_select"   : "T" if pp.get("use_power_select") else "F",
        # CH1은 G1 건 하나만 사용 → G2/G3 강제 공백
        "G1 Target"      : pp.get("G1 Target", ""),
        "G2 Target"      : pp.get("G2 Target", "") if ch != 1 else "",
        "G3 Target"      : pp.get("G3 Target", "") if ch != 1 else "",
        "chuck_position" : pp.get("chuck_position", ""),
        # Main Process — 가스/압력 (파워와 무관)
        "shutter_delay"  : pp.get("shutter_delay"),
        "process_time"   : pp.get("process_time"),
        "dep_rate"       : pp.get("dep_rate"),
        "thickness"      : pp.get("thickness"),
        "base_pressure"  : base_pres,
        # [수정 2] 실제 TypedDict 키명으로 수정: Ar_flow(대문자), N2_flow, O2_flow
        "sp_ar"          : pp.get("Ar_flow") or pp.get("ar_flow"),
        "sp_n2"          : pp.get("N2_flow") or pp.get("n2_flow"),
        "sp_o2"          : pp.get("O2_flow") or pp.get("o2_flow"),
        "sp_pressure"    : pp.get("working_pressure") or pp.get("sp_pressure"),
        "avg_ar"         : _avg(dl.mfc_flow_readings.get("Ar", [])),
        "avg_n2"         : _avg(dl.mfc_flow_readings.get("N2", [])),
        "avg_o2"         : _avg(dl.mfc_flow_readings.get("O2", [])),
        "avg_pressure"   : _avg(dl.mfc_pressure_readings),
        # Arc — 실측값은 DC Pulse 행(power_rows)에만 기록, 나머지 행은 공란
        "soft_arc"       : None,
        "hard_arc"       : None,
    }

    # CH2 히터(메인 공정 구간 표본) — CH1 열 목록에는 이 키가 없어서 쓰이지 않는다
    hs: Dict[str, Any] = {}
    with contextlib.suppress(Exception):
        hs = dl.heater_stats() or {}

    def _r(key: str, nd: int):
        """요약 값 반올림(없으면 None → 빈 칸)."""
        v = hs.get(key)
        return None if v is None else round(float(v), nd)
    # 두께 모니터(공정 종료 때 런타임이 넣은 기록) — 두께 열이 없는 파일에는 쓰이지 않는다
    tr: Dict[str, Any] = dict(getattr(dl, "thickness_record", None) or {})

    def _t(key: str, nd: Optional[int]):
        v = tr.get(key)
        if v in (None, ""):
            return None
        if nd is None:
            return str(v)
        try:
            return round(float(v), nd)
        except Exception:
            return None
    base_data.update({
        "thk_end"            : _t("end", None),
        "thk_target"         : _t("target", 2),
        "thk_final"          : _t("final_nm", 2),
        "thk_avg_rate"       : _t("avg_rate", 4),
        "thk_tooling"        : _t("tooling", 1),
        "thk_density"        : _t("density", 3),
        "thk_z"              : _t("z_factor", 3),
        "thk_fallback_reason": _t("fallback_reason", None),
        "thk_jump_count"     : (int(tr["jumps"]) if tr.get("jumps") is not None else None),
        "thk_material"       : _t("material", None),
        "thk_factor_source"  : _t("factor_source", None),
    })
    base_data.update({
        "heater_sv"      : _r("sv", 1),
        "heater_pv_avg"  : _r("pv_avg", 1),
        "heater_pv_min"  : _r("pv_min", 1),
        "heater_pv_max"  : _r("pv_max", 1),
        "heater_mv_avg"  : _r("mv_avg", 0),
    })

    # ── [수정 4] 파워 소스별 행 분리 ────────────────────────────
    power_rows = []

    if pp.get("use_dc_pulse"):
        power_rows.append({
            "power_source" : "DC Pulse",
            "sp_power"     : pp.get("dc_pulse_power"),
            "avg_power"    : _avg(getattr(dl, "dc_pulse_power_readings", [])),
            "avg_forp"     : None,   # ← DC Pulse는 Forward Power 없음
            "avg_refp"     : None,
            "avg_load"     : None,
            "avg_tune"     : None,
            "avg_voltage"  : _avg(getattr(dl, "dc_pulse_voltage_readings", [])),
            "avg_current"  : _avg(getattr(dl, "dc_pulse_current_readings", [])),
            # [수정 2] dc_pulse_duty_cycle (TypedDict 실제 키명)
            "duty_cycle"   : pp.get("dc_pulse_duty_cycle") or pp.get("dc_pulse_duty"),
            "frequency"    : pp.get("dc_pulse_freq"),
            # 실측이 없으면 레시피 값으로 대체 ("DC"/None 이면 None)
            "off_time"     : _dcp_off_time_value(pp),
            # ✅ Arc 실측(런 종료 시 드라이버 arc_counts에서 채집) — DC Pulse 행 전용
            "soft_arc"     : int(pp.get("soft_arc_count") or 0),
            "hard_arc"     : int(pp.get("hard_arc_count") or 0),
        })
    if pp.get("use_dc_power"):
        power_rows.append({
            "power_source" : "DC",
            "sp_power"     : pp.get("dc_power"),
            "avg_power"    : _avg(getattr(dl, "dc_power_readings", [])),
            "avg_forp"     : None,
            "avg_refp"     : None,
            "avg_load"     : None,
            "avg_tune"     : None,
            "avg_voltage"  : _avg(getattr(dl, "dc_voltage_readings", [])),
            "avg_current"  : _avg(getattr(dl, "dc_current_readings", [])),
            "duty_cycle"   : None,
            "frequency"    : None,
            "off_time"     : None,
        })

    # DC2 연속 — DC1과 독립 행 (elif 체인 밖: DC1과 동시 사용 시 두 행 모두 기록)
    if pp.get("use_dc_power2"):
        power_rows.append({
            "power_source" : "DC2",
            "sp_power"     : pp.get("dc_power2"),
            "avg_power"    : _avg(getattr(dl, "dc2_power_readings", [])),
            "avg_forp"     : None,
            "avg_refp"     : None,
            "avg_load"     : None,
            "avg_tune"     : None,
            "avg_voltage"  : _avg(getattr(dl, "dc2_voltage_readings", [])),
            "avg_current"  : _avg(getattr(dl, "dc2_current_readings", [])),
            "duty_cycle"   : None,
            "frequency"    : None,
            "off_time"     : None,
        })

    if pp.get("use_rf_pulse"):
        power_rows.append({
            "power_source" : "RF Pulse",
            "sp_power"     : pp.get("rf_pulse_power"),
            "avg_forp"     : _avg(getattr(dl, "rf_pulse_for_p_readings", [])),
            "avg_refp"     : _avg(getattr(dl, "rf_pulse_ref_p_readings", [])),
            "avg_load"     : _avg(getattr(dl, "rf_load_readings", [])),
            "avg_tune"     : _avg(getattr(dl, "rf_tune_readings", [])),
            "avg_voltage"  : None,
            "avg_current"  : None,
            # [수정 2] rf_pulse_duty_cycle (TypedDict 실제 키명)
            "duty_cycle"   : pp.get("rf_pulse_duty_cycle") or pp.get("rf_pulse_duty"),
            "frequency"    : pp.get("rf_pulse_freq"),
            "off_time"     : pp.get("rf_pulse_off_time_us"),
        })
    if pp.get("use_rf_power"):
        power_rows.append({
            "power_source" : "RF",
            "sp_power"     : pp.get("rf_power"),
            "avg_forp"     : _avg(getattr(dl, "rf_for_p_readings", [])),
            "avg_refp"     : _avg(getattr(dl, "rf_ref_p_readings", [])),
            "avg_load"     : _avg(getattr(dl, "rf_load_readings", [])),
            "avg_tune"     : _avg(getattr(dl, "rf_tune_readings", [])),
            "avg_voltage"  : None,
            "avg_current"  : None,
            "duty_cycle"   : None,
            "frequency"    : None,
            "off_time"     : None,
        })

    # 파워 소스가 없으면 base_data 그대로 1행
    if not power_rows:
        return [base_data]

    # 파워별로 base_data 복사 후 파워 필드만 덮어쓰기
    result = []
    for pr in power_rows:
        row = dict(base_data)
        row.update(pr)
        result.append(row)
    return result


# ════════════════════════════════════════════════════════════════
# PC 단독 행 저장 (Plasma Cleaning 데이터만 있을 때)
# ════════════════════════════════════════════════════════════════

def _build_pc_only_data(pc_params: Dict[str, Any]) -> List[Dict[str, Any]]:
    """PC 데이터만으로 1개 행 생성 — Plasma Cleaning 시트 전용."""
    _pc = pc_params or {}
    row: Dict[str, Any] = {
        # 기본 정보 (5개만 — Plasma Cleaning 시트 스펙)
        "timestamp"       : datetime.now(),
        "operator"        : "",
        "process_name"    : _pc.get("process_name", "Plasma Cleaning"),
        "note"            : "",
        "substrate"       : "",
        # Plasma Cleaning
        "pc_time"         : _pc.get("time"),
        "pc_base_pressure": _pc.get("base_pressure"),
        "pc_sp_ar"        : _pc.get("sp_ar"),
        "pc_avg_ar"       : _pc.get("avg_ar"),
        "pc_sp_pressure"  : _pc.get("sp_pressure"),
        "pc_avg_pressure" : _pc.get("avg_pressure"),
        "pc_sp_power"     : _pc.get("sp_power"),
        "pc_avg_forp"     : _pc.get("avg_forp"),
        "pc_avg_refp"     : _pc.get("avg_refp"),
        "pc_avg_load"     : _pc.get("avg_load"),
        "pc_avg_tune"     : _pc.get("avg_tune"),
    }
    return [row]

def save_pc_only(
    ch: int,
    pc_params: Dict[str, Any],
    log_dir: Path,
    arc_thresh: int = _DEFAULT_ARC_THRESH,
    refp_warn: float = _DEFAULT_REFP_WARN_W,
) -> None:
    """PC 완료 시 Plasma Cleaning 시트에 1행 저장.
    plasma_cleaning_runtime에서 공정 종료 시 직접 1회 호출 — 중복 방지 로직 불필요.
    """
    try:
        rows = _build_pc_only_data(pc_params)
        fb_dir = log_dir / "LocalFallback"
        _save_sync(
            ch, rows, log_dir,
            arc_thresh, refp_warn,
            False, "",
            fb_dir,
            "Plasma Cleaning", _COLS_PC, _GRP_COLS_PC, _GRP_STARTS_PC,
        )
    except Exception as e:
        with contextlib.suppress(Exception):
            import logging
            logging.getLogger(__name__).warning("GDrive save_pc_only 실패: %s", e)


# ════════════════════════════════════════════════════════════════
# 공개 API
# ════════════════════════════════════════════════════════════════

# G: 드라이브 엑셀 로드/저장 전용 풀(1워커). asyncio.to_thread 가 쓰는 기본 풀과 분리한다.
_GDRIVE_EXEC = ThreadPoolExecutor(max_workers=1, thread_name_prefix="GDriveIO")


async def save_process_log(
    ch: int,
    data_logger,
    *,
    operator:         str = "",
    substrate:        str = "",
    note:             str = "",
    pc_params:        Optional[Dict] = None,
    log_dir:          Optional[Path] = None,
    arc_alert_sent:   bool = False,
    webhook_url:      str = "",
    local_fallback:   Optional[Path] = None,
    arc_thresh:       int = _DEFAULT_ARC_THRESH,
    refp_warn:        float = _DEFAULT_REFP_WARN_W,
) -> bool:
    """
    비동기 진입점 — chamber_runtime.py 에서 asyncio.create_task() 로 호출.
    메인 공정에 영향 없음: 모든 예외를 내부에서 처리.
    반환값: 이번 호출에서 Arc 알림 발송 여부.
    """
    # ✅ 개발자 모드: 구글드라이브 시트 기록 전체 생략
    try:
        from lib import config_common as _cc
        if getattr(_cc, "DEV_MODE", False):
            return False
    except Exception:
        pass

    # [수정] 예외를 전파하지 않음 — GDrive 저장 실패가 메인 공정에 영향을 주면 안 됨
    try:
        rows = _build_data(ch, data_logger, operator, substrate,
                           note, pc_params)
    except Exception as e:
        with contextlib.suppress(Exception):
            import logging
            logging.getLogger(__name__).warning("GDrive _build_data 실패: %s", e)
        return False

    target_dir = log_dir or _DEFAULT_GDRIVE_DIR
    fb_dir     = local_fallback or _fallback_log_root()

    loop = asyncio.get_event_loop()
    try:
        sent = await loop.run_in_executor(
            _GDRIVE_EXEC,    # 전용 1워커 풀 — 수 초~수십 초짜리 엑셀 로드/저장이 기본 풀(PLC I/O 공유)을 막지 않게
            partial(
                _save_sync,
                ch, rows, target_dir,
                arc_thresh, refp_warn,
                arc_alert_sent, webhook_url,
                fb_dir,
                "Main Process", *_main_cols(ch, bool(getattr(data_logger, "_thk_cols", False))),
            ),
        )
        return sent
    except Exception as e:
        with contextlib.suppress(Exception):
            import logging
            logging.getLogger(__name__).warning("GDrive _save_sync 실패: %s", e)
        return False