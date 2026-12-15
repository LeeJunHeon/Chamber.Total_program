"""use_thickness — 두께 모니터로 끝낼지(Thickness 모드)를 레시피 열로 명시한다(v1 main f602691 tests/test_use_thickness.py 를
v2 로 옮김). 모드 판정·시작 판정(E849)·정규화·원본 검증·ETA·오류 정의, 그리고 실제 시험대에서 E849 시작 거절.

v1 의 화면 시험(Process Time 자동 계산·체크박스·패널·main 등록)은 v2 에 Qt 화면이 없어 해당 없음 — 웹 레시피 편집기 몫.
"""
from __future__ import annotations

import types

import pytest

from v2.ch12 import process_steps as ps
from v2.ch12.errors import get_error_definition
from v2.ch12.eta import eta_row_min_seconds
from v2.ch12.recipe import TEMPLATE_COLUMNS, normalize_row
from v2.ch12.recipe_check import check_raw_rows
from v2.ch12.thickness import start_plan_reject
from v2.ch12.thickness_judge import thickness_mode_of, use_thickness_on
from v2.tests import proc_rig as R


# ═══════════════════════ 모드 판정 ═══════════════════════
@pytest.mark.parametrize("v, supported, want", [
    ("T", True, True), (True, True, True), ("F", True, False), ("", True, False), (None, True, False),
    ("T", False, False), ("t", True, True), ("yes", True, True), (False, True, False), ("100", True, False),
])
def test_thickness_mode_of(v, supported, want):
    assert thickness_mode_of(v, supported) is want
    assert use_thickness_on(v) is (v in ("T", True, "t", "yes"))


ETA_ROW = {"shutter_delay": "1", "process_time": "", "thickness": "100", "dep_rate": "0.05"}


def test_eta_row_min_seconds_uses_use_thickness():
    assert eta_row_min_seconds(dict(ETA_ROW), True) == pytest.approx(2060.0)            # 열 없음 → 시간
    assert eta_row_min_seconds(dict(ETA_ROW, use_thickness="T"), True) == 60.0         # shutter_delay 만
    assert eta_row_min_seconds(dict(ETA_ROW, use_thickness="T"), False) == pytest.approx(2060.0)
    assert eta_row_min_seconds(dict(ETA_ROW, use_thickness="F"), True) == pytest.approx(2060.0)


# ═══════════════════════ 시작 판정(v1 _thickness_start_plan) ═══════════════════════
def _plan(p, ch=2, cfg_on=True, svc=True):
    """v1 은 (mode, code, msg) — v2 는 모드 = thickness_mode_of, 거절 = start_plan_reject."""
    s = types.SimpleNamespace(supported=cfg_on) if svc else None
    supported = s is not None and s.supported
    code, msg = start_plan_reject(ch, p, s, cfg_on)
    return (thickness_mode_of(p.get("use_thickness"), supported) if not code else False), code, msg


@pytest.mark.parametrize("ut", ["T", True, "TRUE"])
def test_plan_supported_and_on(ut):
    assert _plan({"use_thickness": ut, "thickness": 100.0}) == (True, "", "")


@pytest.mark.parametrize("p", [{"use_thickness": "F", "thickness": 100.0}, {"use_thickness": "", "thickness": 100.0},
                               {"use_thickness": False, "thickness": 100.0}, {"thickness": 100.0}, {}])
def test_plan_supported_but_off_is_time(p):
    assert _plan(p) == (False, "", "")


def test_plan_rejects_unsupported_channel_e849():
    mode, code, msg = _plan({"use_thickness": "T"}, ch=1, cfg_on=False, svc=False)
    assert (mode, code) == (False, "E849")
    assert "SUPPORTS_THICKNESS" in msg and "use_thickness" in msg and "CH1" in msg and "시간으로 진행" in msg
    mode2, code2, msg2 = _plan({"use_thickness": True}, ch=2, cfg_on=True, svc=False)
    assert (mode2, code2) == (False, "E849")
    assert msg2 != msg and "서비스" in msg2 and "THICKNESS 로그" in msg2 and "use_thickness" in msg2 and "시간으로 진행" in msg2


@pytest.mark.parametrize("cfg_on, svc", [(False, False), (True, False)])
@pytest.mark.parametrize("ut", ["F", "", None])
def test_plan_unsupported_and_off_no_reject(cfg_on, svc, ut):
    p = {"thickness": 100.0} if ut is None else {"use_thickness": ut, "thickness": 100.0}
    assert _plan(p, cfg_on=cfg_on, svc=svc) == (False, "", "")


# ═══════════════════════ 정규화·원본 검증 ═══════════════════════
CAPS2 = ps.Caps(dc=True, dc2=False, rf=True, dcp=True, rfp=True)


def _row(**kw):
    row = {h: "" for h in TEMPLATE_COLUMNS if h != "use_thickness"}       # 열 없음(기존 레시피)
    row.update({"#": "1", "Process_name": "t", "base_pressure": "7e-6", "working_pressure": "5",
                "shutter_delay": "5", "gun1": "T", "Ar": "T", "Ar_flow": "20",
                "use_dc_pulse": "T", "dc_pulse_power": "80"})
    row.update(kw)
    return row


def test_normalize_use_thickness():
    n = normalize_row(_row(dep_rate="0.05", thickness="100"), 2, CAPS2)
    assert n["use_thickness"] is False and n["process_time"] == pytest.approx(33.333, abs=1e-3)
    n = normalize_row(_row(use_thickness="T", dep_rate="0.05", thickness="100"), 2, CAPS2)
    assert n["use_thickness"] is True and n["process_time"] == pytest.approx(33.333, abs=1e-3)
    n = normalize_row(_row(use_thickness="F", process_time="10", dep_rate="0.05", thickness="100"), 2, CAPS2)
    assert n["use_thickness"] is False and n["process_time"] == 10.0            # 입력한 process_time 우선
    n = normalize_row(_row(use_thickness="", process_time="10"), 2, CAPS2)
    assert n["use_thickness"] is False and n["process_time"] == 10.0


def test_validate_raw_rows_use_thickness():
    ok = {"Process_name": "t", "thickness": "100"}
    for v in ("T", "F", "", "t", "true"):
        assert check_raw_rows([dict(ok, use_thickness=v)]) == [], v
    errs = check_raw_rows([dict(ok, use_thickness="TT")])
    assert len(errs) == 1 and "use_thickness='TT' → T/F 값이 아닙니다" in errs[0]


def test_template_column_after_process_time():
    i = TEMPLATE_COLUMNS.index("process_time")
    assert TEMPLATE_COLUMNS[i + 1] == "use_thickness"


# ═══════════════════════ 오류 정의 ═══════════════════════
def test_e849_registered():
    d = get_error_definition("E849")
    assert d.code == "E849" and d.title == "Thickness 모드를 쓸 수 없는 채널"
    assert d.category == "THICKNESS" and d.client_action == "STOP" and d.severity == "ERROR"
    assert "SUPPORTS_THICKNESS" in d.cause and "use_thickness" in d.fix


# ═══════════════════════ 실제 시험대: 두께 모니터 없는 채널 ═══════════════════════
def _ch1_params(ut):
    return dict(base_pressure=1e-5, working_pressure=3, process_time=0.2, shutter_delay=0.0, use_ar=True, ar_flow=20,
                use_rf_pulse=True, rf_pulse_power=120, rf_pulse_freq=0.5, rf_pulse_duty=40, use_ms=True,
                use_thickness=ut, thickness=100.0, dep_rate=0.05)


def test_engine_unsupported_channel_e849_rejects_start(tmp_path):
    rig = R.make(tmp_path, chambers=("ch1",))
    e = rig.eng["ch1"]
    R.run(rig, R.idle(e), hooks=[R.at(2, lambda: e.start(params=_ch1_params(True), owner="local"))])
    assert R.ends(e) == [("error", "E849")] and e.error == "E849"
    assert R.has_log(e, "[CH1] 두께 모니터 점검 실패 [E849] CH1 은 두께 모니터를 쓰지 않는 채널입니다")
    assert R.has_log(e, "→ 공정 시작 차단")
    assert not rig.sims["plc"].coil("MAIN_1_GAS_SW")


def test_engine_unsupported_channel_off_runs_by_time(tmp_path):
    rig = R.make(tmp_path, chambers=("ch1",))
    e = rig.eng["ch1"]
    R.run(rig, R.idle(e), hooks=[R.at(2, lambda: e.start(params=_ch1_params(False), owner="local"))])
    assert R.ends(e) == [("done", None)]
    assert not R.has_log(e, "E849")
