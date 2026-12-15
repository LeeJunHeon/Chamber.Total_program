"""CH2 파워 조합 규칙(v1 main fb7069b·13640f5 tests/test_power_combo_rules.py 를 v2 로 옮김).

- 건 3개 허용(0개만 거부), RF 연속 + RF Pulse 동시 사용 거부, RF 연속을 가장 먼저(parallel=False) 켠다.
- 종료 절차: RF 연속 끄기는 파워 끄기 중 가장 나중(RF Pulse Off·Power Select OFF 뒤), 가스 Flow Off 바로 앞.
시퀀스는 process_sequence.build_sequence(v1 _create_process_sequence)와 blocks.template_blocks → expand 둘 다 본다.
검증은 recipe_check.check_norm_params(v1 _validate_norm_params) — 지원 플래그는 v1 시험의 ChamberRuntime 스텁과 같게.
"""
from __future__ import annotations

import itertools
import json

import pytest

from v2.ch12 import process_steps as ps
from v2.ch12.blocks import expand, template_blocks
from v2.ch12.params import table
from v2.ch12.process_sequence import build_sequence
from v2.ch12.recipe_check import check_norm_params
from v2.tests.test_process_steps_golden import V1_CASES, V1_MAIN, _golden_caps

_POWER = ("RF_POWER_SET", "DC_POWER_SET", "DC2_POWER_SET", "DC_PULSE_START", "RF_PULSE_START")
_MSG_GUN = "G1~G3 중 1개 이상 선택"
_MSG_RF_BOTH = "RF Power와 RF Pulse는 동시에 사용할 수 없습니다"
_MSG_PULSE_BOTH = "RF Pulse와 DC Pulse는 동시에 사용할 수 없습니다 (같은 시리얼 포트)"

_BASE = dict(base_pressure=7e-6, working_pressure=2.0, process_time=10, shutter_delay=5,
             use_ar=True, ar_flow=20, use_ms=True, use_g1=True)
_RF = dict(use_rf_power=True, rf_power=150)
_DC1 = dict(use_dc_power=True, dc_power=100)
_DCP = dict(use_dc_pulse=True, dc_pulse_power=80, dc_pulse_freq=20, dc_pulse_off_time=10.0)
_RFP = dict(use_rf_pulse=True, rf_pulse_power=100, rf_pulse_freq=1.0, rf_pulse_duty=50)


def _j(x):
    return json.loads(json.dumps(x, ensure_ascii=False))


def _seq(ch, **p):
    """v1 _pc(ch)._create_process_sequence(p) — 템플릿 블록 경로도 같은 스텝이어야 한다."""
    caps = _golden_caps(ch)
    steps = build_sequence(dict(p), ch, {}, caps=caps)
    blocks, _ = template_blocks(dict(p), ch, {}, caps=caps)
    via_blocks, _ = expand(blocks, {}, ch, caps=caps)
    assert ps.to_golden(via_blocks) == ps.to_golden(steps), p
    return steps


def _power_order(seq):
    return [s.action for s in seq if s.action in _POWER]


def _p(*parts):
    p = dict(_BASE)
    for d in parts:
        p.update(d)
    return p


# ───────────────────────── 시퀀스: 켜는 순서 ─────────────────────────
def test_three_guns_three_powers_order():
    seq = _seq(2, **_BASE, **_RF, **_DC1, **_DCP, use_g2=True, use_g3=True)
    msgs = [s.message for s in seq]
    names = [s.action for s in seq]
    i = msgs.index("Gun Shutter G1 열기")
    assert msgs[i:i + 4] == ["Gun Shutter G1 열기", "Gun Shutter G2 열기", "Gun Shutter G3 열기",
                             "Power Select OFF (SW_POWER_SELECT)"]
    assert names[i + 4:i + 7] == ["RF_POWER_SET", "DC_POWER_SET", "DC_PULSE_START"]
    assert msgs[i + 7].startswith("목표 압력(SP2)")
    assert seq[i + 4].parallel is False


@pytest.mark.parametrize("parts, expect", [
    ((_RF, _DC1), ["RF_POWER_SET", "DC_POWER_SET"]),
    ((_RF, _DCP), ["RF_POWER_SET", "DC_PULSE_START"]),
    ((_RF, _DC1, _DCP), ["RF_POWER_SET", "DC_POWER_SET", "DC_PULSE_START"]),
    ((_DC1, _DCP), ["DC_POWER_SET", "DC_PULSE_START"]),
    ((_DC1, _RFP), ["DC_POWER_SET", "RF_PULSE_START"]),
    ((_RF,), ["RF_POWER_SET"]),
    ((_DC1,), ["DC_POWER_SET"]),
    ((_DCP,), ["DC_PULSE_START"]),
    ((_RFP,), ["RF_PULSE_START"]),
])
def test_ch2_power_on_order(parts, expect):
    seq = _seq(2, **_p(*parts))
    assert _power_order(seq) == expect
    for s in seq:
        if s.action == "RF_POWER_SET":
            assert s.parallel is False


def test_no_adjacent_parallel_in_allowed_combos():
    """검증을 통과하는 조합 전부(RF 연속+RF Pulse, RF Pulse+DC Pulse 제외)에서 parallel 단계가 붙지 않는다."""
    n = 0
    for use in itertools.product((False, True), repeat=4):
        rf, dc1, dcp, rfp = use
        if not any(use) or (rf and rfp) or (rfp and dcp):
            continue
        p = _p(*(d for on, d in zip(use, (_RF, _DC1, _DCP, _RFP)) if on))
        for extra in ({}, {"use_power_select": True}, {"working_pressure": 60}):
            seq = _seq(2, **dict(p, **extra))
            flags = [bool(s.parallel) for s in seq]
            assert not any(a and b for a, b in zip(flags, flags[1:])), (use, extra)
            n += 1
    assert n == 27


def test_ch1_power_order_unchanged():
    golden = json.loads((V1_MAIN / "tests" / "data" / "process_sequences_golden.json").read_text(encoding="utf-8"))
    for name, expect in (("ch1_rfp", ["RF_PULSE_START"]), ("ch1_dcp_change_sd", ["DC_PULSE_START"])):
        ch, p = V1_CASES[name]
        seq = _seq(ch, **p)
        assert _power_order(seq) == expect
        assert _j(ps.to_golden(seq)) == golden[name]
        # CH1 은 RF 연속 미지원 — use_rf_power 가 남아 있어도 시퀀스가 같다
        assert ps.to_golden(_seq(ch, **dict(p, use_rf_power=True, rf_power=150))) == ps.to_golden(seq)


# ───────────────────────── 검증: check_norm_params ─────────────────────────
_CFG = {d.key: d.default for d in table().params}


def _caps(ch=2):
    """v1 시험의 ChamberRuntime 스텁 — DC 연속 T, DC2 F, RF 연속 CH2 만, 펄스 둘 다."""
    return ps.Caps(dc=True, dc2=False, rf=ch == 2, dcp=True, rfp=True)


def _params(**kw):
    p = {"use_ar": True, "ar_flow": 10.0, "use_o2": False, "o2_flow": 0, "use_n2": False, "n2_flow": 0,
         "use_g1": False, "use_g2": False, "use_g3": False,
         "use_dc_power": False, "dc_power": 0.0, "use_dc_power2": False, "dc_power2": 0.0,
         "use_rf_power": False, "rf_power": 0.0, "use_dc_pulse": False, "use_rf_pulse": False}
    p.update(kw)
    return p


def _errs(ch=2, **kw):
    return check_norm_params(_params(**kw), ch, _caps(ch), _CFG)


def test_ch2_three_guns_three_powers_ok():
    assert _errs(use_g1=True, use_g2=True, use_g3=True, **_RF, **_DC1, **_DCP) == []


def test_ch2_gun_count():
    assert _errs(**_DC1) == [_MSG_GUN]
    assert _errs(use_g2=True, **_DC1) == []
    assert _errs(use_g1=True, use_g3=True, **_DC1) == []
    assert _errs(use_g1=True, use_g2=True, use_g3=True, **_DC1) == []


def test_ch2_rf_cont_and_rf_pulse_rejected():
    assert _errs(use_g1=True, **_RF, **_RFP) == [_MSG_RF_BOTH]
    # use_rf_power=T 여도 0 W 면 RF 연속을 쓰지 않는 것으로 본다(통과)
    assert _errs(use_g1=True, use_rf_power=True, rf_power=0, **_RFP) == []
    assert _errs(use_g1=True, **_RF) == []
    assert _errs(use_g1=True, **_RFP) == []


def test_ch2_rf_pulse_and_dc_pulse_message_kept():
    errs = _errs(use_g1=True, **_RFP, **_DCP)
    assert _MSG_PULSE_BOTH in errs and _MSG_RF_BOTH not in errs


def test_ch1_rf_power_flag_not_rejected():
    assert _errs(ch=1, **_RF, **_RFP) == []


# ───────────────────────── 종료 절차: RF 연속을 가장 나중에 끈다(13640f5) ─────────────────────────
_OFF = ("DC_POWER_STOP", "DC2_POWER_STOP", "RF_POWER_STOP", "DC_PULSE_STOP", "RF_PULSE_STOP")


def _shutdown_part(seq):
    """시퀀스에서 마지막 'Main Shutter 닫기 (항상)' 이후(그 단계 포함) 구간."""
    msgs = [s.message for s in seq]
    i = len(msgs) - 1 - msgs[::-1].index("Main Shutter 닫기 (항상)")
    return seq[i:]


def _off_order(steps):
    return [s.action for s in steps if s.action in _OFF]


_ALLOWED_OFF = [
    ((_RF, _DC1), ["DC_POWER_STOP", "RF_POWER_STOP"]),
    ((_RF, _DCP), ["DC_PULSE_STOP", "RF_POWER_STOP"]),
    ((_RF, _DC1, _DCP), ["DC_POWER_STOP", "DC_PULSE_STOP", "RF_POWER_STOP"]),
    ((_DC1, _DCP), ["DC_POWER_STOP", "DC_PULSE_STOP"]),
    ((_DC1, _RFP), ["DC_POWER_STOP", "RF_PULSE_STOP"]),
    ((_RF,), ["RF_POWER_STOP"]),
    ((_DC1,), ["DC_POWER_STOP"]),
    ((_DCP,), ["DC_PULSE_STOP"]),
    ((_RFP,), ["RF_PULSE_STOP"]),
]


@pytest.mark.parametrize("parts, expect", _ALLOWED_OFF)
def test_ch2_power_off_order(parts, expect):
    sd = _shutdown_part(_seq(2, **_p(*parts)))
    assert _off_order(sd) == expect
    names = [s.action for s in sd]
    if "RF_POWER_STOP" in names:
        i = names.index("RF_POWER_STOP")
        assert not any(n in _OFF for n in names[i + 1:])               # 전원 OFF 중 마지막
        nxt = sd[i + 1]
        assert nxt.action == "MFC_CMD" and nxt.params[0] == "FLOW_OFF"
        assert nxt.message == "Ch1(AR) Flow Off"


def test_three_guns_three_powers_shutdown_order():
    sd = _shutdown_part(_seq(2, **_BASE, **_RF, **_DC1, **_DCP, use_g2=True, use_g3=True))
    assert [s.message for s in sd[:9]] == [
        "Main Shutter 닫기 (항상)", "DC1 Power Off", "DC Pulse Off", "RF Power Off", "Ch1(AR) Flow Off",
        "전체 MFC Valve Open", "Gun Shutter G1 닫기", "Gun Shutter G2 닫기", "Gun Shutter G3 닫기",
    ]


def test_force_all_shutdown_order():
    caps = _golden_caps(2)
    sc = ps.step_cfg({}, 2)
    sd = ps.shutdown_steps(sc, ps.uses_from_params(dict(_BASE), caps, sc), force_all=True)
    assert [s.message for s in sd[:8]] == [
        "Main Shutter 닫기 (항상)", "DC1 Power Off", "DC2 Power Off", "DC Pulse Off", "RF Pulse Off",
        "Power Select OFF (SW_POWER_SELECT)", "RF Power Off", "Ch1(AR) Flow Off",
    ]


def test_emergency_order_unchanged():
    """긴급 종료는 13640f5 가 바꾸지 않았다 — RF 연속 즉시 차단이 RF Pulse 앞, DC Pulse 는 펄스 뒤."""
    caps = _golden_caps(2)
    sc = ps.step_cfg({}, 2)
    em = ps.emergency_steps(sc, ps.uses_from_params(_p(_RF, _DC1, _DCP), caps, sc))
    assert [s.action for s in em if s.action in _OFF] == ["DC_POWER_STOP", "RF_POWER_STOP", "DC_PULSE_STOP"]
    assert all(s.no_wait for s in em)
