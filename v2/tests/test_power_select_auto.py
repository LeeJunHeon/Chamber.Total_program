"""PROCESS_POWER_SELECT_AUTO_ENABLED — 공정 시퀀스의 SW_POWER_SELECT 자동 제어 on/off(v1 main da1986e
tests/test_power_select_auto.py 를 v2 로 옮김).

true(기본): 지금과 같다(골든 시퀀스 그대로 — test_process_steps_golden 이 확인).
false: 시작(RF 연속 전 OFF · CH2 RF Pulse 전 ON)·종료(CH2 RF Pulse 뒤 OFF)·긴급 정지(즉시 OFF)에서 SW_POWER_SELECT 단계를
만들지 않는다. SW_RF_SELECT(레시피 Power Select 칸)와 7초 안정화 대기는 그대로. 꺼짐 로그는 시퀀스마다 한 번.
v2 키는 CH1_/CH2_PROCESS_POWER_SELECT_AUTO_ENABLED(v1 은 채널 설정 모듈 값 — settings.json "ch2" 구역).
v1 의 옛 exe·워커 설정 검사 시험은 v2 에 해당 없음(설정 묶음 하나, 워커 키 목록 없음).
"""
from __future__ import annotations

import json

import pytest

from v2.ch12 import process_steps as ps
from v2.ch12.blocks import expand, template_blocks
from v2.ch12.process_sequence import build_sequence
from v2.tests import proc_rig as R
from v2.tests.test_process_steps_golden import V1_CASES, _golden_caps
from v2.tools import convert_v1_config as C

OFF_LOG = "Power Select 자동 제어 꺼짐(설정) — SW_POWER_SELECT 를 바꾸지 않음"


def _cfg(ch, auto):
    return {} if auto is None else {f"CH{ch}_PROCESS_POWER_SELECT_AUTO_ENABLED": auto}


def _seq(ch, params, auto=None):
    log: list = []
    rows = ps.to_golden(build_sequence(dict(params), ch, _cfg(ch, auto), caps=_golden_caps(ch), log=log))
    return rows, [m for _s, m in log]


def _is_ps(row):
    return "SW_POWER_SELECT" in row[3]


def _is_rf_sel(row):
    return "SW_RF_SELECT" in row[3]


def test_log_text_is_v1():
    assert ps.PS_AUTO_OFF_LOG == OFF_LOG


@pytest.mark.parametrize("name", list(V1_CASES))
def test_true_is_same_as_without_key(name):
    ch, p = V1_CASES[name]
    base, base_logs = _seq(ch, p)
    on, on_logs = _seq(ch, p, auto=True)
    assert on == base and OFF_LOG not in on_logs and OFF_LOG not in base_logs


@pytest.mark.parametrize("name", list(V1_CASES))
def test_false_only_removes_power_select_steps(name):
    ch, p = V1_CASES[name]
    base, _ = _seq(ch, p)
    off, logs = _seq(ch, p, auto=False)
    assert off == [r for r in base if not _is_ps(r)]                 # 다른 단계·순서·문구는 그대로
    assert not any(_is_ps(r) for r in off)
    assert [r for r in off if _is_rf_sel(r)] == [r for r in base if _is_rf_sel(r)]
    assert logs.count(OFF_LOG) == (1 if any(_is_ps(r) for r in base) else 0)


@pytest.mark.parametrize("name", list(V1_CASES))
def test_template_blocks_same_rule(name):
    """웹·목록 경로(템플릿 블록 → 펼치기)도 같은 스텝·같은 로그 한 번."""
    ch, p = V1_CASES[name]
    caps = _golden_caps(ch)
    blocks, log = template_blocks(dict(p), ch, _cfg(ch, False), caps=caps)
    steps, _ = expand(blocks, _cfg(ch, False), ch, caps=caps)
    off, logs = _seq(ch, p, auto=False)
    assert ps.to_golden(steps) == off
    assert [m for _s, m in log].count(OFF_LOG) == logs.count(OFF_LOG)


def test_rf_cont_recipe_false():
    base, _ = _seq(*V1_CASES["ch2_dc_rf_boost"])
    off, logs = _seq(*V1_CASES["ch2_dc_rf_boost"], auto=False)
    assert ["PLC_CMD", "Power Select OFF (SW_POWER_SELECT)"] in [r[:2] for r in base]
    assert not any(_is_ps(r) for r in off) and logs.count(OFF_LOG) == 1


def test_rf_pulse_recipe_ch2_false_keeps_rf_select_and_settle():
    base, _ = _seq(*V1_CASES["ch2_rfp_ps"])
    off, _ = _seq(*V1_CASES["ch2_rfp_ps"], auto=False)
    msgs_base = [r[1] for r in base]
    assert "Power Select ON (SW_POWER_SELECT)" in msgs_base and "Power Select OFF (SW_POWER_SELECT)" in msgs_base
    msgs = [r[1] for r in off]
    assert "Power_select: Power Select ON (SW_RF_SELECT)" in msgs and "Power Select 안정화 대기 (7초)" in msgs
    assert not any("SW_POWER_SELECT" in m for m in msgs)


def test_ch1_key_does_not_touch_ch2():
    base, _ = _seq(*V1_CASES["ch2_rfp_ps"])
    rows = ps.to_golden(build_sequence(dict(V1_CASES["ch2_rfp_ps"][1]), 2, _cfg(1, False), caps=_golden_caps(2)))
    assert rows == base


def _shut_emer(auto):
    caps = _golden_caps(2)
    sc = ps.step_cfg(_cfg(2, auto), 2)
    log_s: list = []                       # 시퀀스마다 새 목록(v1 은 시퀀스를 만들 때 _ps_off_logged=False)
    log_e: list = []
    shut = ps.to_golden(ps.shutdown_steps(sc, ps.uses_from_params({}, caps, sc), force_all=True, log=log_s))
    emer = ps.to_golden(ps.emergency_steps(sc, ps.uses_from_params(dict(V1_CASES["ch2_rfp_ps"][1]), caps, sc), log=log_e))
    return shut, emer, [m for _s, m in log_s + log_e]


def test_shutdown_force_all_and_emergency_false():
    shut, emer, logs0 = _shut_emer(None)
    assert any(_is_ps(r) for r in shut) and ["PLC_CMD", "[긴급] Power Select 즉시 OFF"] in [r[:2] for r in emer]
    assert OFF_LOG not in logs0
    shut_off, emer_off, logs = _shut_emer(False)
    assert shut_off == [r for r in shut if not _is_ps(r)] and emer_off == [r for r in emer if not _is_ps(r)]
    assert logs.count(OFF_LOG) == 2                                   # 시퀀스마다 한 번


# ═══════════════════════ v1 settings.json → v2 설정 ═══════════════════════
def _conv(tmp_path, settings):
    root = tmp_path / "v1"
    (root / "config").mkdir(parents=True)
    (root / "config" / "settings.json").write_text(json.dumps(settings), encoding="utf-8")
    return C.convert(root / "config" / "settings.json", root)


def test_settings_ch2_false_changes_ch2_sequence(tmp_path):
    res = _conv(tmp_path, {"ch2": {"PROCESS_POWER_SELECT_AUTO_ENABLED": False}})
    assert res.ok, res.errors
    assert res.values["CH2_PROCESS_POWER_SELECT_AUTO_ENABLED"] is False
    rows = ps.to_golden(build_sequence(dict(V1_CASES["ch2_rfp_ps"][1]), 2, res.values, caps=_golden_caps(2)))
    assert not any(_is_ps(r) for r in rows) and any(_is_rf_sel(r) for r in rows)


def test_settings_in_common_only_is_refused(tmp_path):
    """v1 은 common 구역에만 넣으면 CH2 공정에 반영되지 않았다(채널 모듈이 import 때 common 값을 복사) — v2 변환 도구는
    효과 없는 값을 조용히 받지 않고 오류로 알린다(채널 전용 키, 담당 조각 없음)."""
    res = _conv(tmp_path, {"common": {"PROCESS_POWER_SELECT_AUTO_ENABLED": False}})
    assert not res.ok
    assert any("common.PROCESS_POWER_SELECT_AUTO_ENABLED" in e for e in res.errors), res.errors


# ═══════════════════════ 실제 시험대: STOP 정지 순서 ═══════════════════════
@pytest.mark.parametrize("auto", [True, False])
def test_engine_stop_ch2_rf_pulse(tmp_path, auto):
    rig = R.make(tmp_path, cfg=_cfg(2, auto), chambers=("ch2",))
    e = rig.eng["ch2"]
    s = rig.sims["plc"]
    seen = []
    params = dict(base_pressure=1e-5, working_pressure=5, process_time=2.0, shutter_delay=0.1, use_ar=True, ar_flow=20,
                  use_rf_pulse=True, rf_pulse_power=100, rf_pulse_freq=1.0, rf_pulse_duty=50, use_g1=True, use_ms=True)
    main = lambda: e.cur_inst is not None and e.cur_inst.type == "main" and e.runner.cd is not None   # noqa: E731
    R.run(rig, R.idle(e), hooks=[R.at(2, lambda: e.start(params=params, owner="local")),
                                 lambda *a: seen.append(s.coil("SW_POWER_SELECT")),
                                 R.when(main, lambda: e.stop(source="local"))])
    assert R.ends(e) == [("aborted", "USER_STOP")]
    lines = R.logs(e)
    ps_lines = [l for l in lines if "(SW_POWER_SELECT)" in l]
    if auto:
        assert any(seen) and not s.coil("SW_POWER_SELECT")
        assert any("Power Select ON (SW_POWER_SELECT)" in l for l in ps_lines)
        assert any("[종료절차" in l and "Power Select OFF (SW_POWER_SELECT)" in l for l in ps_lines)
        assert not R.has_log(e, OFF_LOG)
    else:
        assert not any(seen) and ps_lines == []
        assert sum(OFF_LOG in l for l in lines) == 2                   # 시작 시퀀스 한 번 + STOP 종료 절차 한 번
