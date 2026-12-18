# -*- coding: utf-8 -*-
"""테스트 공용: AsyncIG.wait_for_base_pressure 를 가짜 서버로 돌려 '명령·이벤트·status 순서' 기록을 만든다.

hold_s=0 경로가 수정 전(f130633)과 같은지 비교하는 데 쓴다.
기준 파일 tests/data/ig_base_wait_hold0_trace.json 은 f130633 의 device/ig.py 로 이 함수를 돌려 만든 것이다
(만드는 법: python tests/ig_trace.py <수정 전 ig.py 경로> > tests/data/ig_base_wait_hold0_trace.json).
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import sys

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)
_TESTS = os.path.dirname(os.path.abspath(__file__))
if _TESTS not in sys.path:
    sys.path.insert(0, _TESTS)

from ig_fake import FakeIGServer, drain_events, fast_cfg  # noqa: E402

# (이름, RDI 스크립트, 목표, 설정 덮어쓰기)
SCENARIOS = [
    ("reach_after_3", ["5.0x10e-5", "3.0x10e-5", "9.0x10e-6"], 1e-5, {}),
    ("ig_off_then_reach", ["5.0x10e-5", "IG OFF", "9.0x10e-6"], 1e-5, {}),
    ("no_reply_then_reach", ["5.0x10e-5", None, "8.0x10e-6"], 1e-5, {}),
    ("parse_fail_then_reach", ["5.0x10e-5", "garbage", "8.0x10e-6"], 1e-5, {}),
    ("timeout_fail", [], 1e-9, {"IG_WAIT_TIMEOUT": 0.6}),
]

_PORT_RE = re.compile(r"127\.0\.0\.1:\d+")
_NUM_ABSORB = re.compile(r"이전 늦은 응답 \d+개 흡수")


def _norm(msg: str) -> str:
    """실행마다 달라지는 부분(포트)만 지운다."""
    msg = _PORT_RE.sub("127.0.0.1:PORT", msg or "")
    return _NUM_ABSORB.sub("이전 늦은 응답 N개 흡수", msg)


async def run_scenario(ig_cls, script, target, over, **wait_kw) -> dict:
    """한 시나리오를 돌려 {'cmds':[...], 'events':[...], 'result':bool} 을 돌려준다."""
    srv = await FakeIGServer(script=list(script)).start()
    ig = ig_cls(host="127.0.0.1", port=srv.port, cfg=fast_cfg(**over))
    evs: list = []
    stop = asyncio.Event()
    pump = asyncio.create_task(drain_events(ig, evs, stop))
    await asyncio.sleep(0.05)
    try:
        ok = await asyncio.wait_for(ig.wait_for_base_pressure(target, interval_ms=50, **wait_kw), 30)
        await asyncio.sleep(0.6)   # 도달 뒤 백그라운드 cleanup(SIG 0·연결 종료) 끝날 시간
    finally:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(ig.cleanup(), 5)
        await asyncio.sleep(0.1)
        stop.set()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(pump, 2)
        await srv.stop()
    events = []
    for e in evs:
        events.append([e.kind, _norm(e.message) if e.message else None, e.pressure])
    return {"cmds": srv.lines, "events": events, "result": bool(ok)}


# 결과가 실제 시간에 따라 폴링 횟수만 달라지는 시나리오 — 반복 구간을 1번으로 접어서 비교한다
_TIME_DEPENDENT = {"timeout_fail"}


def _collapse(seq: list) -> list:
    """연속해서 되풀이되는 블록(길이 1~4)을 한 번으로 접는다(폴링 횟수 차이만 없앤다)."""
    out = list(seq)
    changed = True
    while changed:
        changed = False
        for n in (4, 3, 2, 1):
            i = 0
            while i + 2 * n <= len(out):
                if out[i:i + n] == out[i + n:i + 2 * n]:
                    del out[i + n:i + 2 * n]
                    changed = True
                else:
                    i += 1
    return out


async def run_all(ig_cls) -> dict:
    """모든 시나리오 결과(시간 의존 시나리오는 반복 구간을 접은 형태)."""
    out = {}
    for name, script, target, over in SCENARIOS:
        r = await run_scenario(ig_cls, script, target, over)
        if name in _TIME_DEPENDENT:
            r = {"cmds": _collapse(r["cmds"]), "events": _collapse(r["events"]), "result": r["result"]}
        out[name] = r
    return out


if __name__ == "__main__":
    import importlib.util
    path = sys.argv[1]
    spec = importlib.util.spec_from_file_location("ig_old_for_trace", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    res = asyncio.run(run_all(mod.AsyncIG))
    sys.stdout.reconfigure(encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=1))
