# -*- coding: utf-8 -*-
"""NAS 전용 실행기(util/nas_io.py)와 로봇 경로 — 2026-12-16 16:09 메인 루프 32초 정지(히터 워치독 트립) 대책.

1) 포화(모든 NasIO 가 네트워크에서 막힘) → 줄 세우지 않고 즉시 NasBusyError("NAS 응답 없음"), TimeoutError 하위
2) 포화 중에도 기본 실행기(PLC I/O 가 쓰는 asyncio.to_thread)·루프는 계속 돈다, 풀리면 다시 쓸 수 있다
3) timeout 은 기다리기만 멈춘다 — 막힌 호출은 끝날 때까지 점유로 센다
4) 로봇 GET_RECIPE: 평소 응답 형식 그대로, NasIO 포화 시 타임아웃과 같은 응답(E227)을 즉시
5) 로봇 START_SPUTTER(CSV)·Plasma Cleaning 시작(CSV): NasIO 포화 시 기존 E227 과 같은 응답, 평소 성공 응답 그대로
6) 파일 선택 헬퍼가 떠 있는 동안 로봇 요청(GET_RECIPE)이 즉시 응답된다
7) DataLogger(defer_fs_init=True): 생성 중 G: 접근 없음, 첫 기록 때 머리글 업그레이드·열 순서가 예전과 같다
장치·네트워크 접근 없음.
"""
import os
import sys
import time
import asyncio
import threading
import contextlib

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _ROOT)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
with contextlib.suppress(Exception):
    sys.stdout.reconfigure(encoding="utf-8")

import pytest                                                        # noqa: E402
from util import nas_io                                              # noqa: E402
from host.handlers import HostHandlers                               # noqa: E402
import host.handlers as HH                                           # noqa: E402
from test_recipe_error_codes import (_mk_ch, _mk_pc, _ctx, _write,    # noqa: E402
                                     CH_HEADER, CH_ROW, PC_HEADER, PC_ROW)


@contextlib.contextmanager
def _saturated(n=2):
    """NasIO 상한을 n 으로 줄이고 n 개를 '네트워크에서 막힌' 상태로 만든다."""
    nas_io._set_workers_for_tests(n)
    gate = threading.Event()
    futs = [nas_io.submit(gate.wait, 30) for _ in range(n)]
    try:
        assert nas_io.inflight() == n
        yield gate
    finally:
        gate.set()
        for f in futs:
            f.result(timeout=5)
        nas_io._set_workers_for_tests(None)


# ───────────────────────── 1·2 ─────────────────────────
def test_1_2_saturation_fails_fast_and_default_executor_unaffected():
    async def _main():
        with _saturated(2):
            t0 = time.monotonic()
            with pytest.raises(nas_io.NasBusyError) as ei:
                await nas_io.run_nas(lambda: 1, timeout=30.0)
            assert time.monotonic() - t0 < 0.1                    # 줄 세우지 않고 즉시
            assert isinstance(ei.value, TimeoutError) and isinstance(ei.value, asyncio.TimeoutError)
            assert "NAS 응답 없음" in str(ei.value)
            # PLC I/O 가 쓰는 기본 실행기·루프는 영향 없음
            t0 = time.monotonic()
            vals = await asyncio.gather(*(asyncio.to_thread(lambda i=i: i * 2) for i in range(8)))
            assert vals == [i * 2 for i in range(8)] and time.monotonic() - t0 < 0.5
            assert all(not t.name.startswith("NasIO") for t in threading.enumerate()
                       if t.name.startswith("asyncio"))
        # 풀리면 다시 쓸 수 있다
        assert await nas_io.run_nas(lambda: "ok", timeout=5.0) == "ok"
        assert nas_io.inflight() == 0

    asyncio.run(_main())


# ───────────────────────── 3 ─────────────────────────
def test_3_timeout_keeps_slot_until_call_returns():
    nas_io._set_workers_for_tests(1)
    gate = threading.Event()
    try:
        async def _main():
            with pytest.raises(asyncio.TimeoutError):
                await nas_io.run_nas(gate.wait, 30, timeout=0.1)
            assert nas_io.inflight() == 1                         # 막힌 호출은 아직 점유
            with pytest.raises(nas_io.NasBusyError):
                await nas_io.run_nas(lambda: 1)
            gate.set()
            for _ in range(100):
                if nas_io.inflight() == 0:
                    break
                await asyncio.sleep(0.02)
            assert await nas_io.run_nas(lambda: 7) == 7
            # fn 의 예외는 그대로
            with pytest.raises(ZeroDivisionError):
                await nas_io.run_nas(lambda: 1 / 0)
            assert nas_io.inflight() == 0
        asyncio.run(_main())
    finally:
        gate.set()
        nas_io._set_workers_for_tests(None)


def test_3b_run_nas_or_default_falls_back_when_saturated():
    async def _main():
        with _saturated(1):
            assert await nas_io.run_nas_or_default(lambda a, b: a + b, 2, 3) == 5   # 버리지 않고 기본 실행기로
        name = await nas_io.run_nas_or_default(lambda: threading.current_thread().name)
        assert name.startswith("NasIO")
    asyncio.run(_main())


# ───────────────────────── 4 ─────────────────────────
def _recipe_root(tmp_path):
    d = tmp_path / "Recipe" / "CH1"
    d.mkdir(parents=True)
    for n in ("b.csv", "A.xlsx", "c.txt", "d.CSV"):
        (d / n).write_text("x", encoding="utf-8")
    (d / "sub.csv").mkdir()                                       # 폴더는 제외
    return tmp_path / "Recipe"


def test_4_get_recipe_same_response_and_busy_is_e227(tmp_path, monkeypatch):
    root = _recipe_root(tmp_path)
    monkeypatch.setattr(HH.cfg, "ROBOT_RECIPE_ROOT_DIR", str(root), raising=False)
    monkeypatch.setattr(HH.cfg, "RECIPE_SCAN_TIMEOUT_S", 0.3, raising=False)

    async def _main():
        h = HostHandlers(_ctx())
        ok = await h.get_recipe({"folder": "ch1"})
        with _saturated(2):
            t0 = time.monotonic()
            busy = await h.get_recipe({"folder": "CH1"})
            busy_dt = time.monotonic() - t0
        # 진짜 타임아웃 응답(스캔이 오래 걸림)과 비교
        real_scandir = os.scandir

        def _slow_scandir(p):
            time.sleep(1.0)
            return real_scandir(p)
        monkeypatch.setattr(HH.os, "scandir", _slow_scandir)
        slow = await h.get_recipe({"folder": "CH1"})
        bad = await h.get_recipe({"folder": "XX"})
        return ok, busy, busy_dt, slow, bad

    ok, busy, busy_dt, slow, bad = asyncio.run(_main())
    assert ok == {"result": "success", "message": "OK", "base_dir": str(root), "folder": "CH1",
                  "files": ["A.xlsx", "b.csv", "d.CSV"], "count": 3}
    assert busy["result"] == "fail" and busy["error_code"] == "E227"
    assert busy_dt < 0.2                                          # 포화면 기다리지 않는다
    assert {k: v for k, v in busy.items()} == {k: v for k, v in slow.items()}   # 타임아웃과 같은 응답
    assert bad["error_code"] == "E226"
    time.sleep(1.1)                                               # 느린 스캔 스레드가 끝나게


# ───────────────────────── 5 ─────────────────────────
def _sputter(h_ctx_ch, path):
    async def go():
        c = h_ctx_ch
        c._runner_state = "IDLE"
        h = HostHandlers(_ctx(ch1=c))

        async def _gate(ch):
            return {"state": "closed"}

        async def _mv(ch):
            return {"state": "open", "sw": True, "interlock": True}
        h._read_gate_state = _gate
        h._read_main_valve_state = _mv
        return await h._start_sputter_impl({"ch": 1, "recipe": path})
    return go


def test_5_start_paths_same_responses(tmp_path):
    ch_ok = _write(tmp_path / "ok.csv", CH_HEADER + "\r\n" + CH_ROW + "\r\n")
    pc_ok = _write(tmp_path / "pc.csv", PC_HEADER + "\r\n" + PC_ROW + "\r\n")

    res_ok = asyncio.run(_sputter(_mk_ch(), ch_ok)())
    assert res_ok["result"] == "success", res_ok

    async def _busy_sputter():
        with _saturated(2):
            return await _sputter(_mk_ch(), ch_ok)()
    res_busy = asyncio.run(_busy_sputter())
    assert res_busy["result"] == "fail" and res_busy["error_code"] == "E227", res_busy
    assert res_busy["client_action"] == "RETRY"
    assert res_busy["detail"] == f"CSV 로드 30초 timeout (NAS 응답 지연): {ch_ok}", res_busy

    async def _pc(saturate):
        h = HostHandlers(_ctx(pc=_mk_pc()))
        if not saturate:
            return await h._start_plasma_cleaning_impl({"recipe": pc_ok})
        with _saturated(2):
            return await h._start_plasma_cleaning_impl({"recipe": pc_ok})
    assert asyncio.run(_pc(False))["result"] == "success"
    pc_busy = asyncio.run(_pc(True))
    assert pc_busy["result"] == "fail" and pc_busy["error_code"] == "E227", pc_busy
    assert pc_busy["detail"] == f"CSV 로드 30초 timeout (NAS 응답 지연): {pc_ok}", pc_busy


# ───────────────────────── 6 ─────────────────────────
def test_6_robot_request_answers_while_file_picker_open(tmp_path, monkeypatch):
    import util.file_pick as fp
    root = _recipe_root(tmp_path)
    monkeypatch.setattr(HH.cfg, "ROBOT_RECIPE_ROOT_DIR", str(root), raising=False)
    monkeypatch.setattr(fp, "process_mode_enabled", lambda: True)
    monkeypatch.setattr(fp, "_result_dir", lambda: str(tmp_path / "r"))
    # 3초 동안 떠 있다가 결과 없이 끝나는 헬퍼(사람이 창을 보고 있는 상태)
    monkeypatch.setattr(fp, "_helper_base_command",
                        lambda: [sys.executable, "-c", "import time; time.sleep(3)"])

    async def _main():
        h = HostHandlers(_ctx())
        t = asyncio.ensure_future(fp.pick_open_file(None, "CH1 프로세스 리스트 파일 선택", r"\\NO_SUCH_NAS\share"))
        await asyncio.sleep(0.3)
        assert fp.is_picker_open("CH1 프로세스 리스트 파일 선택")
        lat = []
        for _ in range(5):
            t0 = time.monotonic()
            r = await h.get_recipe({"folder": "CH1"})
            lat.append(time.monotonic() - t0)
            assert r["result"] == "success"
            await asyncio.sleep(0.1)
        assert fp.is_picker_open("CH1 프로세스 리스트 파일 선택")   # 여전히 창이 떠 있는 동안
        res = await t
        return lat, res

    try:
        lat, res = asyncio.run(_main())
    finally:
        fp.shutdown_file_pickers()
    assert max(lat) < 0.5, lat
    assert res == ""


# ───────────────────────── 7 ─────────────────────────
def test_7_data_logger_deferred_fs_init(tmp_path, monkeypatch):
    from controller.data_logger import DataLogger
    d = tmp_path / "calib"
    d.mkdir()
    old = DataLogger(ch=1, csv_dir=d).header[:-3]                 # 옛 머리글(열 3개 적음)
    f = d / "Ch1_log.csv"
    f.write_text(",".join(old) + "\n" + ",".join(["2026-01-01"] + [""] * (len(old) - 1)) + "\n",
                 encoding="utf-8-sig")

    # 생성 중(=메인 스레드)에는 파일 시스템을 건드리지 않는다: NasIO 를 막아 두고 생성 → 머리글 그대로
    nas_io._set_workers_for_tests(1)
    gate = threading.Event()
    block = nas_io.submit(gate.wait, 30)
    try:
        main_tid = threading.get_ident()
        touched = []
        import controller.data_logger as DL
        real_ensure = DL.DataLogger._ensure_header

        def _spy(self):
            touched.append(threading.get_ident())
            return real_ensure(self)
        monkeypatch.setattr(DL.DataLogger, "_ensure_header", _spy)
        dl = DataLogger(ch=1, csv_dir=d, defer_fs_init=True)      # NasIO 포화 → 데몬 스레드로 넘어간다
        for _ in range(250):
            if dl._fs_init_done:
                break
            time.sleep(0.02)
        assert touched and main_tid not in touched
    finally:
        gate.set()
        block.result(timeout=5)
        nas_io._set_workers_for_tests(None)

    # 첫 기록: 업그레이드된 새 머리글 순서로 기록(예전 동기 초기화와 같은 결과)
    dl2 = DataLogger(ch=1, csv_dir=d, defer_fs_init=True)
    dl2._write_row_sync({h: ("X" if h == "Process Name" else "") for h in dl2.header})
    lines = f.read_text(encoding="utf-8-sig").splitlines()
    assert lines[0] == ",".join(dl2.header)
    assert lines[-1].split(",")[1] == "X" and len(lines) == 3


# ───────────────────────── 8 ─────────────────────────
def test_8_gdrive_stall_does_not_block_nas_recipe_reads(tmp_path):
    """G:(구글 드라이브) 쓰기가 한도만큼 막혀 있어도 NAS 레시피 읽기(로봇 START·GET_RECIPE)는 거절되지 않는다(리뷰 지적)."""
    nas_io._set_workers_for_tests(2)
    gate = threading.Event()
    stuck = [nas_io.submit(gate.wait, 30, pool=nas_io.POOL_GDRIVE) for _ in range(2)]
    try:
        assert nas_io.inflight(nas_io.POOL_GDRIVE) == 2 and nas_io.inflight(nas_io.POOL_NAS) == 0
        ch_ok = _write(tmp_path / "ok.csv", CH_HEADER + "\r\n" + CH_ROW + "\r\n")
        res = asyncio.run(_sputter(_mk_ch(), ch_ok)())
        assert res["result"] == "success", res
        with pytest.raises(nas_io.NasBusyError):
            nas_io.submit(lambda: 1, pool=nas_io.POOL_GDRIVE)
    finally:
        gate.set()
        for f in stuck:
            f.result(timeout=5)
        nas_io._set_workers_for_tests(None)
