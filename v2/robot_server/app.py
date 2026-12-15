"""로봇 서버 조립·실행 — python -m v2.robot_server [--config 파일] [--host H] [--port P] [--api-port N] [--log-root D] [--fake-api].

설정: --config 는 JSON 파일(평평한 {키: 값} 이나 v2 설정 저장소의 config_active.json({"values": {...}}) 둘 다 받는다).
로봇 서버는 자기 키(v2/ch12/params/robot.py PARAMS·SHARED_USES)만 읽는다. 명령줄 값이 파일 값보다 우선.
--sim: v1 이 켜진 PC 에서 함께 띄우는 시험용 — 127.0.0.1:HOST_SERVER_SIM_PORT(기본 50170)만 듣고(v1 의 0.0.0.0:50070 은 열지 않는다),
  로그·캐시는 C:\\CH12_v2\\sim_out 아래(sim_guard — 검사에 걸리면 종료 코드 2). --port 가 50070 이면 거부.
--fake-api: 127.0.0.1:ROBOT_API_PORT 에 가짜 내부 API(모든 명령 success)를 같이 띄운다(sim·수동 점검용).
종료: Ctrl+C(콘솔 닫기) → 서버 닫기('Host closed') → 로그 flush. 종료 코드 0.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Any, Optional, Sequence

from v2.ch12.params.robot import robot_cfg
from v2.common.netbind import PortBusy
from v2.robot_server.cache import ReplyCache
from v2.robot_server.forward import Forwarder
from v2.robot_server.log import CommandCsv, ServerLog
from v2.robot_server.server import RobotServer


def load_cfg(path: Optional[str]) -> dict:
    if not path:
        return {}
    obj = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    if isinstance(obj, dict) and isinstance(obj.get("values"), dict):
        obj = obj["values"]
    if not isinstance(obj, dict):
        raise ValueError(f"설정 파일 형식 오류: {path}")
    return obj


def build(cfg: dict, *, log: Optional[ServerLog] = None, now: Any = None) -> tuple:
    """(RobotServer, ServerLog) — 시험도 같은 조립을 쓴다."""
    c = robot_cfg(cfg)
    root = Path(c["LOG_ROOT_DIR"]) if c["LOG_ROOT_DIR"] else None
    fb = Path(c["LOCAL_FALLBACK_SERVER_DIR"]) if c["LOCAL_FALLBACK_SERVER_DIR"] else None
    slog = log or ServerLog(root, fb, echo=bool(c["ROBOT_LOG_ECHO"]))
    cache = ReplyCache(Path(c["ROBOT_CACHE_PATH"]) if c["ROBOT_CACHE_PATH"] else None,
                       status_max_age_s=c["ROBOT_STATUS_CACHE_MAX_AGE_S"])
    kw = {} if now is None else {"now": now}
    srv = RobotServer(str(c["HOST_SERVER_HOST"]), int(c["HOST_SERVER_PORT"]), Forwarder(c), slog,
                      csv=CommandCsv(root, fb), cache=cache, **kw)
    if cache.load_error:
        slog.log("NET", f"[WARN] robot reply cache unreadable (ignored): {cache.load_error}")
    return srv, slog


async def _run(cfg: dict, fake_api: bool) -> int:
    """v1 main._boot_host(1841-1894): 성공이면 'Host started on {HOST}:{PORT}'(server.py 줄 뒤 한 줄 더), 바인드 실패면
    'Host start failed: {e!r}'. v1 은 호스트 없이 메인이 계속 돌았다 — v2 로봇 서버는 따로 도는 프로그램이라 종료 코드 1 로 끝낸다."""
    srv, slog = build(cfg)
    slog.start()
    fake = None
    if fake_api:
        from v2.robot_server.fake_api import FakeApi
        fake = FakeApi(port=int(robot_cfg(cfg)["ROBOT_API_PORT"])).start()
    started = False
    try:
        try:
            await srv.start()
        except Exception as e:
            # 로그 줄은 v1 그대로('Host start failed: OSError(..)'), 콘솔에는 어느 포트를 왜 못 열었는지(netbind PortBusy — D428)
            slog.log("NET", f"Host start failed: {(e.cause if isinstance(e, PortBusy) and e.cause else e)!r}")
            if isinstance(e, PortBusy):
                print(f"[중지] {e}", file=sys.stderr, flush=True)
            return 1
        started = True
        slog.log("NET", f"Host started on {srv.host}:{srv.port}")
        await asyncio.Event().wait()
        return 0
    finally:
        if started:
            await srv.aclose()
        if fake is not None:
            fake.stop()
        slog.close()


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m v2.robot_server", description="CH1&2 로봇 서버(v2)")
    ap.add_argument("--config")
    ap.add_argument("--host")
    ap.add_argument("--port", type=int)
    ap.add_argument("--api-port", type=int)
    ap.add_argument("--log-root")
    ap.add_argument("--fake-api", action="store_true")
    ap.add_argument("--sim", action="store_true")
    a = ap.parse_args(argv)
    cfg = load_cfg(a.config)
    for k, v in (("HOST_SERVER_HOST", a.host), ("HOST_SERVER_PORT", a.port), ("ROBOT_API_PORT", a.api_port),
                 ("LOG_ROOT_DIR", a.log_root)):
        if v is not None:
            cfg[k] = v
    if a.sim:
        from v2.common import winpaths
        from v2.ch12 import sim_guard
        asked = {k: v for k, v in (("HOST_SERVER_HOST", a.host), ("HOST_SERVER_PORT", a.port)) if v is not None}   # 명령줄 요청은 검사로 거른다(조용히 고치지 않음). 설정 파일의 host·port 는 sim 값이 이긴다
        cfg["RUN_MODE"] = "sim"
        sim_guard.enforce(cfg)                          # 쓰는 곳 sim_out·host 127.0.0.1·port = HOST_SERVER_SIM_PORT
        cfg.update(asked)
        winpaths.map_values(cfg)
        bad = sim_guard.check(cfg)
        if bad:
            print("[중지] sim 격리 검사 실패 — 시작 거부:", flush=True)
            for b in bad:
                print(f"  - {b}", flush=True)
            return 2
        sim_guard.apply_env()
        from v2.common.winproc import lower_priority      # sim 은 v1 운영보다 뒤(윈도우 BelowNormal — D429)
        line = lower_priority()
        if line:
            print(line, flush=True)
    try:
        code = asyncio.run(_run(cfg, a.fake_api))
    except KeyboardInterrupt:
        code = 0
    if code == 0:
        print("정상 종료. 이 창을 닫아도 됩니다", flush=True)   # 끝 줄 — sim cmd 는 새 cmd /k 창(D430)
    return code


if __name__ == "__main__":
    sys.exit(main())
