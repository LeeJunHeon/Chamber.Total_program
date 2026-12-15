"""챔버12 v2 실행 프로그램 — python -m v2.ch12 [--config-dir C:\\CH12_v2\\config] (챔버K v2/chk/app.py 와 같은 순서).

시작 순서
  1 설정 읽기(system.new_store = ConfigStore — config_active·config_prev·local_override·config_history 가 --config-dir 에).
    RUN_MODE 는 설정에서만(기본 sim, prod 는 local_override.json 에 명시). 설정을 쓸 수 없으면 시작 거부(종료 코드 2).
    파라미터 표를 만들 수 없을 때(params.ParamsError — 조각 import 실패·키 중복)도 2.
    웹 연결 정책(uplink_wanted): prod·bench 는 연결, sim 은 UPLINK_IN_SIM 일 때만 — 이때 EQUIPMENT_ID 가 -SIM 으로 끝나야 한다
    (CH12-SIM — 아니면 시작 거부, 종료 코드 2: 진짜 장비 기록과 섞이지 않게).
  2 한 번만 실행: 127.0.0.1:LOCAL_HMI_PORT 를 바인드해 둔다(local_server.bind_socket) — 실패 = 이미 실행 중 → 알리고 끝(종료 코드 3).
    장비 포트를 열기 전에. 로컬 서버(attach_server)가 이 소켓을 이어받는다(두 번 바인드하지 않음).
  3 로그(LOCAL_DATA_DIR\\logs\\ch12_v2.log 회전 로그 — 콘솔에는 시작 줄·경고·오류만. DEBUG_PRINT(v1 같은 이름, 운영값 false)를
    켜면 장비 이벤트(info)도 콘솔에 '[출처][종류] 내용' — v1 드라이버 debug_print 줄 대응, _debug_event).
  4 조립(system.Ch12System — sim: 시뮬레이터(sim.rig.make_sims·sim_transports, OES·RGA 워커는 --fake), bench·prod: TCP
    (system.tcp_transports)) → 장비 메시지 허브(hub.attach — 이벤트·1초 행 구독, 첫 메시지 hello)·설정 적용(config_apply.attach)
    → 엔진 조립(assembly.build — 공정·PC·TSP·히터·두께·프리스퍼터·안전·명령 처리 core·로봇 RobotOps·내부 명령 API)
    → 웹 연결(start_uplink) → worker 시작 → tick 스레드 → 로컬 서버(attach_server — /api/v1·v2/hmi).
    bench·prod 에서 장비가 없으면 죽지 않고 worker 재연결로 계속(링크 끊김). 조립·시작 중 예외 = 종료 코드 4(감시 프로그램이 다시 켠다).
  5 웹 연결(uplink — 계약은 common.messages): 정책이 연결이면 UPLINK_URL·UPLINK_TOKEN(local_override.json 의 비밀값)으로.
    UPLINK_URL 이 비면 경고만(웹 연결 없이 운전). 주소는 호스트만 콘솔·로그에, 토큰은 어디에도. http 주소면 경고 한 번.
    worker 시작 전에 붙는다(hello·장비 연결 이벤트부터 받게). 웹이 끊겨도 공정·안전은 노트북에서 그대로.
  저널·이어가기(start_journal — 조립 뒤·웹 연결 전): resume.attach 가 옛 저널을 읽고(공정 중이던 부분은 판단 전까지 덮어쓰지
    않음·재시작 횟수 +1·히터 넘겨받기·로봇 명령 id 기억 되살림) 1초 저널을 켠다. 웹 명령 id 기억(uplink.from_state)은 웹 연결을
    만든 뒤·uplink.start 전에 넣는다(journal.bind_commands — 그 사이에 온 같은 명령을 다시 실행하지 않게). 이어가기/PROGRAM_RESTART
    판단은 시작 뒤 별도 스레드(resume — 1초 행 몇 개를 다시 읽은 뒤).
  의도적 종료(install_console_handlers — run 이 신호 처리기와 함께 설치): 정상 종료(Ctrl+C 를 받아들였을 때·SIGTERM)와 윈도우 콘솔
    창 닫기·로그오프·윈도우 종료(winshell — SetConsoleCtrlHandler·숨은 창 WM_ENDSESSION)에서 resume.intentional_exit(저널 '의도적
    종료' 먼저 → 공정 붙잡기 → 파워 출력만 끔 — safety S32).
버전은 .git 의 HEAD·ref 파일을 읽어서(git 명령을 실행하지 않음), 못 읽으면 unknown.

종료(종료 코드 0)
- Ctrl+C(SIGINT·SIGBREAK): 엔진이 busy(공정·정지 순서 등 — v1 main.py closeEvent 조건)면 거부하고 계속 실행(콘솔에 이유).
  아니면 정상 종료: tick 멈춤 → 포트 닫기 → 기록·출력 flush → 허브 닫기 → 웹 연결 정지(남은 메시지는 보관함 — 다음 시작 때
  올림) → 로컬 서버 정지.
- 종료 신호(SIGTERM — 감시 프로그램·서비스 정지): 거부하지 않는다(정상 종료와 같은 순서). 공정 중이면 먼저 파워 출력만 끈다
  (resume.intentional_exit → safety.power_off_only — 챔버K 결정 4, S32). 콘솔 닫기·로그오프(winshell)도 같은 함수.
- 정리(_teardown): 시작 도중 실패해도 저널 쓰기 스레드·재시작 판단 스레드까지 멈춘다(남는 스레드 없음).
"""
from __future__ import annotations

import argparse
import logging
import os
import logging.handlers
import signal
import socket
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional
from urllib.parse import urlsplit

from v2.common import winpaths, winproc
from v2.common.clock import RealClock
from v2.common.config_store import ConfigError
from v2.common.mode import RunMode, policy, resolve_mode
from v2.ch12 import sim_guard
from v2.ch12.local_server import LocalServer, bind_socket
from v2.ch12.system import APP_RETENTION, TRANSIENT_KINDS, Ch12System, new_store, tcp_transports

PROGRAM = "ch12-v2"
DEFAULT_CONFIG_DIR = r"C:\CH12_v2\config"
LOG_MAX_BYTES = 5_000_000
LOG_BACKUPS = 10
EXIT_OK, EXIT_CONFIG, EXIT_RUNNING, EXIT_START = 0, 2, 3, 4
REFUSE_BUSY = "공정 중 — 노트북 화면·웹에서 STOP 먼저"
CONSOLE_EXIT_BUDGET_S = 5.0     # 창 닫기는 약 5초 안에 끝나야 한다 — 의도적 종료(safety.FORCE_DEADLINE_S 4 s) + 끝 표시 여유(B, 챔버K 와 같게)
CLOSE_LINE = "정상 종료. 이 창을 닫아도 됩니다"        # 끝 줄(종료 코드 0) — sim cmd 는 새 cmd /k 창이라 창이 남는다(D430)
RUNNING_LINE = "실행 중 — 멈추려면 Ctrl+C"
SIM_ID_SUFFIX = "-SIM"               # UPLINK_IN_SIM 일 때 장비 ID 끝
REPO_HMI_DIR = Path(__file__).resolve().parents[1] / "hmi"   # LOCAL_HMI_STATIC_DIR 이 비면 — 이 저장소의 v2/hmi


EXIT_BLOCK_LOG = "프로그램 종료 차단: 실행 중 공정 = "     # v1 main.py:1497 WARN/EXIT 로그 머리


def debug_line(e) -> str:
    """DEBUG_PRINT 콘솔 한 줄 — v1 print(f"[MFC][status] {msg}") 모양: '[출처][종류] 내용'(사유·코드가 있으면 뒤에)."""
    tail = " ".join(x for x in (e.code, e.reason) if x)
    return f"[{e.source}][{e.kind}] {e.detail}" + (f" ({tail})" if tail else "")


def active_run_labels(s) -> Optional[List[str]]:
    """v1 _active_run_labels(main.py:1137-1168) — 'CH1 Sputter'·'CH2 Sputter'(proc.chN.is_running)·'Plasma Cleaning (CHn)'·'TSP'
    (run_state.is_running). 엔진 표가 없으면 None."""
    engines = getattr(s, "engines", None)
    if not isinstance(engines, dict):
        return None
    out: List[str] = []
    for ch in ("ch1", "ch2"):
        e = engines.get(f"proc.{ch}")
        try:
            if e is not None and bool(getattr(e, "is_running", False)):
                out.append(f"{ch.upper()} Sputter")
        except Exception:
            pass
    rs = getattr(s, "run_state", None)
    if rs is not None:
        try:
            for n in (1, 2):
                if rs.is_running("pc", n):
                    out.append(f"Plasma Cleaning (CH{n})")
            if rs.is_running("tsp"):
                out.append("TSP")
        except Exception:
            pass
    return list(dict.fromkeys(out))


def repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


VERSION_FILE = "VERSION"     # 꾸러미(python -m v2.tools.pack)가 zip 맨 위(v2 폴더 옆)에 넣는 '브랜치@커밋7'(D429)


def git_version(root: Optional[Path] = None) -> str:
    """.git 의 HEAD·ref 파일만 읽는다(git 명령 없음). 브랜치@SHA7, 분리 HEAD 면 SHA7.
    .git 이 없으면(꾸러미 zip 을 푼 폴더 — 장비 노트북) 맨 위 VERSION 첫 줄, 그것도 없으면 unknown(D429)."""
    r = root or repo_root()
    v = _git_head_version(r)
    if v != "unknown":
        return v
    try:
        line = (r / VERSION_FILE).read_text(encoding="utf-8-sig").splitlines()[0].strip()
    except (OSError, IndexError, UnicodeDecodeError):
        return "unknown"
    return line or "unknown"


def _git_head_version(root: Path) -> str:
    try:
        g = root / ".git"
        if g.is_file():
            g = (g.parent / g.read_text(encoding="utf-8").split(":", 1)[1].strip()).resolve()
        head = (g / "HEAD").read_text(encoding="utf-8").strip()
        if not head.startswith("ref:"):
            return head[:7]
        ref = head.split(":", 1)[1].strip()
        f = g / ref
        sha = f.read_text(encoding="utf-8").strip() if f.is_file() else None
        if sha is None and (g / "packed-refs").is_file():
            for line in (g / "packed-refs").read_text(encoding="utf-8").splitlines():
                if line.endswith(" " + ref):
                    sha = line.split(" ", 1)[0]
        branch = ref[len("refs/heads/"):] if ref.startswith("refs/heads/") else ref
        return f"{branch}@{sha[:7]}" if sha else f"{branch}@unknown"
    except (OSError, IndexError, ValueError):
        return "unknown"


class App:
    def __init__(self, config_dir: str = DEFAULT_CONFIG_DIR, print_fn: Callable[[str], None] = print, clock=None) -> None:
        # 리눅스·맥에서 윈도우 경로(기본값 'C:\\CH12_v2\\config' 등)는 홈 아래로 바꿔 쓴다(winpaths — 윈도우에서는 그대로)
        cd = winpaths.runtime_path(str(config_dir))
        self._winpath_keys: List[str] = ["--config-dir"] if cd != str(config_dir) else []
        self.config_dir = Path(cd)
        self.say = print_fn
        self.clock = clock or RealClock()
        self.store = None
        self.cfg: Dict[str, Any] = {}
        self.system: Optional[Ch12System] = None
        self.sims = None
        self.instance_sock: Optional[socket.socket] = None
        self.log = logging.getLogger("ch12")
        self._log_handlers: List[logging.Handler] = []
        self._tick_thread: Optional[threading.Thread] = None
        self._done = threading.Event()
        self._signals: List[str] = []
        self.version = git_version()
        self.hub = None
        self.server: Optional[LocalServer] = None
        self.uplink = None
        self.assembly = None
        self.beacon = None
        self.keep_awake = None
        self.journal = None
        self.resumer = None
        self._resume_thread: Optional[threading.Thread] = None
        self.require_sim = False                                   # --sim: 설정이 sim 이 아니면 거부
        # 시스템 로그(ERROR\CH_1_2_program_YYYYMMDD.log·faulthandler·전역 예외 훅 — outputs/app_log). 실행 프로그램(main)만 켠다:
        # 시험이 App 을 만들 때 전역 훅·신호 처리기를 바꾸지 않게
        self.app_logging = False
        self._exit_done = False                                    # 의도적 종료 처리를 이미 함(종료 줄 한 번 — D429)
        self._exit_started = False                                 # 의도적 종료 처리 중(S32 사건 줄은 파일에만 — D429)
        self._before_uplink_start: List[Callable[[], None]] = []    # 웹 연결을 만든 뒤·시작하기 전(명령을 받기 전)에 부를 것

    # ───────── 1 설정 ─────────
    def load_config(self) -> bool:
        from v2.ch12.params import ParamsError
        try:
            self.store = new_store(self.config_dir)
            self.cfg = dict(self.store.load())
            resolve_mode(self.cfg.get("RUN_MODE"))
        except (ConfigError, ValueError, ParamsError) as e:
            self.say(f"[중지] 설정을 쓸 수 없음 — 시작 거부: {e}")
            return False
        sim = RunMode(self.cfg["RUN_MODE"]) is RunMode.SIM
        if self.require_sim and not sim:
            self.say(f"[중지] --sim 인데 설정 RUN_MODE 가 {self.cfg['RUN_MODE']} — 시작 거부(sim 설정 폴더에서만 sim 을 띄운다)")
            return False
        if sim:        # v1 과 함께 켜도 운영에 닿지 않게(sim_guard) — 모든 쓰는 곳을 C:\CH12_v2\sim_out 아래로 강제(설정값과 무관)
            sim_guard.enforce(self.cfg)
        # 실행 값만 바꾼다(self.cfg 는 복사본 — 저장된 설정·웹에 보이는 설정 값은 그대로). 윈도우에서는 아무것도 안 함
        self._winpath_keys += winpaths.map_values(self.cfg)
        if sim:
            bad = sim_guard.check(self.cfg, self.config_dir)
            if bad:
                self.say("[중지] sim 격리 검사 실패 — 시작 거부(운영 v1 파일·NAS·포트를 건드릴 수 있음):")
                for b in bad:
                    self.say(f"  - {b}")
                return False
            sim_guard.apply_env()
        if (self.uplink_wanted() and RunMode(self.cfg["RUN_MODE"]) is RunMode.SIM
                and not str(self.cfg["EQUIPMENT_ID"]).endswith(SIM_ID_SUFFIX)):
            self.say(f"[중지] UPLINK_IN_SIM(sim 웹 연결)인데 EQUIPMENT_ID {self.cfg['EQUIPMENT_ID']} 가 {SIM_ID_SUFFIX} 으로 끝나지 않음 "
                     "— 진짜 장비 기록과 섞이지 않게 시작 거부")
            return False
        return True

    def uplink_wanted(self) -> bool:
        """웹 연결 정책 — prod·bench 는 연결, sim 은 UPLINK_IN_SIM 일 때만."""
        mode = RunMode(self.cfg["RUN_MODE"])
        return bool(policy(mode).uplink or (mode is RunMode.SIM and self.cfg.get("UPLINK_IN_SIM")))

    @property
    def hmi_dir(self) -> Path:
        """로컬 화면 파일 폴더 — LOCAL_HMI_STATIC_DIR, 비면 이 저장소의 v2/hmi."""
        v = str(self.cfg.get("LOCAL_HMI_STATIC_DIR") or "")
        return Path(v) if v else REPO_HMI_DIR

    # ───────── 2 한 번만 실행 ─────────
    def bind_instance(self) -> bool:
        port = int(self.cfg["LOCAL_HMI_PORT"])
        try:
            s = bind_socket(port)
        except OSError as e:
            self.say(f"[중지] 127.0.0.1:{port} 를 열 수 없음 — 이미 실행 중일 수 있습니다(장비 포트는 열지 않고 끝냅니다): {e}")
            return False
        self.instance_sock = s
        return True

    # ───────── 3 로그 ─────────
    @property
    def data_dir(self) -> Path:
        return Path(self.cfg["LOCAL_DATA_DIR"])

    def setup_logging(self) -> None:
        logs = self.data_dir / "logs"
        logs.mkdir(parents=True, exist_ok=True)
        self.log.setLevel(logging.INFO)
        self.log.propagate = False
        fh = logging.handlers.RotatingFileHandler(logs / "ch12_v2.log", maxBytes=LOG_MAX_BYTES, backupCount=LOG_BACKUPS,
                                                  encoding="utf-8")
        fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        say = self.say

        class _Console(logging.Handler):                  # 콘솔은 경고·오류만(시작 줄은 따로)
            def emit(self, rec):
                if getattr(rec, "console_done", False):   # 이미 콘솔에 찍은 줄(warn_once) — 두 번 찍지 않음(D429)
                    return
                try:
                    say(f"[{rec.levelname}] {rec.getMessage()}")
                except Exception:
                    pass
        for h in (fh, _Console(logging.WARNING)):
            self.log.addHandler(h)
            self._log_handlers.append(h)

    def setup_app_logging(self) -> None:
        """프로그램 시작 때 시스템 로그(v1 util/app_logging.setup_app_logging 대응) — 미처리 예외·스레드 예외·faulthandler 를
        ERROR 폴더 하루 1개 파일로. 실패해도 시작은 막지 않는다(콘솔에 한 줄)."""
        if not self.app_logging:
            return
        from v2.ch12.outputs import app_log
        try:
            app_log.setup_app_logging(self.cfg)
        except Exception as e:
            self.say(f"[경고] 시스템 로그(ERROR 폴더)를 시작하지 못함 — 계속 실행: {e!r}")

    def warn_once(self, console_text: str, fmt: str, *args: Any) -> None:
        """콘솔에 console_text 한 번 + 파일 WARNING(콘솔 경고 처리기는 건너뜀 — '[WARNING] …' 로 두 번 찍지 않게, D429)."""
        self.say(console_text)
        self.log.warning(fmt, *args, extra={"console_done": True})

    def _start_lines(self) -> List[str]:
        c, st = self.cfg, self.store
        mode = RunMode(c["RUN_MODE"])
        nas = c.get("NAS_COPY_DIR") if policy(mode).nas_copy and c.get("NAS_COPY_DIR") else "사용하지 않음"     # N(챔버K 말) — 예전 '끔'
        iso = [f"sim 격리 — 모든 출력은 {sim_guard.sim_out()} 아래 · 127.0.0.1 만 · 로봇 서버 시험 포트 {c.get('HOST_SERVER_PORT')}"] \
            if mode is RunMode.SIM else []
        return iso + [f"챔버12 v2 — 모드 {mode.value} · 장비 {c['EQUIPMENT_ID']} · 버전 {self.version}",
                f"설정 버전 {st.version}({st.source}) · 설정 폴더 {self.config_dir}",
                f"1초 기록 {self.data_dir} · 로그 {self.data_dir / 'logs'} · v1 기록 {c['LOG_ROOT_DIR']} · NAS 사본 {nas}",
                f"노트북 화면 http://127.0.0.1:{c['LOCAL_HMI_PORT']}/ · 화면 파일 {self.hmi_dir}",
                f"웹 연결 {self._uplink_line()}"]

    def _uplink_line(self) -> str:
        if not self.uplink_wanted():
            return "사용하지 않음(sim)"
        url = str(self.cfg.get("UPLINK_URL") or "")
        if not url:
            return "주소 없음 — 연결하지 않음"
        u = urlsplit(url)
        return f"{u.hostname}({u.scheme})"                   # 호스트만 — 경로·토큰은 쓰지 않는다

    # ───────── 4 조립·시작 ─────────
    def build(self) -> Ch12System:
        mode = RunMode(self.cfg["RUN_MODE"])
        cam = None
        if mode is RunMode.SIM:
            from v2.ch12.sim.camera_sim import SimCamera
            from v2.ch12.sim.rig import make_sims, sim_transports
            _, self.sims = make_sims(self.clock.monotonic(), self.cfg, log_keep=APP_RETENTION.sim_log)
            tr = sim_transports(self.clock, self.sims)
            cam = SimCamera()
        else:
            tr = tcp_transports(self.clock, self.cfg)
        self.system = Ch12System(self.clock, self.cfg, self.data_dir, tr, mode=mode.value, store=self.store,
                                 retention=APP_RETENTION, nas_dir=self.cfg.get("NAS_COPY_DIR") or None, links=True,
                                 camera_backend=cam, program=PROGRAM, version=self.version)
        self.system.event_listeners.append(self._log_event)
        self.system.event_listeners.append(self._debug_event)
        from v2.ch12 import config_apply, hub
        from v2.ch12.assembly import build as build_engines
        self.hub = hub.attach(self.system)                 # 이벤트·1초 행 → 장비 메시지(로컬 화면·웹)
        config_apply.attach(self.system)                   # CONFIG_APPLY·CONFIG_ROLLBACK·idle 키 적용
        # 엔진 전부·안전·명령 처리(core — system.command)·로봇(RobotOps·내부 명령 API 127.0.0.1:ROBOT_API_PORT) — 시험대
        # (sim.rig.Ch12FullRig)와 같은 조립. sim 은 v1 엑셀 메인 사본(NAS)을 기록 폴더 아래로.
        xl = self.data_dir / "gdrive_main" if mode is RunMode.SIM else None
        self.assembly = build_engines(self.system, excel_main_dir=xl)
        self.hub.hello()                                   # 첫 메시지(장비 연결 이벤트보다 먼저)
        return self.system

    def _log_event(self, e) -> None:
        lv = {"error": logging.ERROR, "warn": logging.WARNING}.get(e.level, logging.INFO)
        # 의도적 종료 중 S32 'POWER_OFF_ONLY 의도적 종료(…) — 파워 출력만 끔' 은 파일에만 — 콘솔은 결과 한 줄(의도적 종료(…) — S32 …)
        # 이 같은 일을 이미 알린다(예전에는 두 줄, D429). 웹·로컬 명령 POWER_OFF_ONLY 는 그대로 콘솔에도
        quiet = self._exit_started and e.kind == "fired" and (e.code or e.reason) == "POWER_OFF_ONLY"
        self.log.log(lv, "%s %s %s", e.source, (e.code or e.reason or e.kind), e.detail, extra={"console_done": quiet})

    def _debug_event(self, e) -> None:
        """DEBUG_PRINT(v1 common.DEBUG_PRINT, 운영값 false): 켜면 장비 이벤트를 콘솔에 한 줄씩 — v1 드라이버가 debug_print 일 때
        _emit_status·_dbg 에서 찍던 print(f"[MFC][status] {msg}")·print(f"[{src}] {msg}") 대응(device/mfc.py:2175-2177·2219-2221,
        dc_power.py:568-570, rf_power.py:941-943, dc_pulse.py:3037-3039·3130-3132, rf_pulse.py:763-766·1872-1874·1904-1906).
        v2 는 장비 이벤트(조립이 장비를 만들 때 연 이벤트 길 — system.device_sources)를 '[출처][종류] 내용'으로. 경고·오류는 늘 콘솔에
        나가므로(로그 처리기) 여기서는 info 만, 화면 전용(스펙트럼)은 빼고. 설정은 바로 반영(apply LIVE — 매번 읽는다)."""
        s = self.system
        if s is None or not s.cfg.get("DEBUG_PRINT") or e.source not in s.device_sources:
            return
        if e.level in ("warn", "error") or e.kind in TRANSIENT_KINDS:
            return
        try:
            self.say(debug_line(e))
        except Exception:
            pass

    def start(self) -> int:
        """1~4 단계. 0 이면 실행 중(run 으로 기다림), 아니면 종료 코드."""
        if not self.load_config():
            return EXIT_CONFIG
        if not self.bind_instance():
            return EXIT_RUNNING
        try:
            self.setup_app_logging()
            self.setup_logging()
            for line in self._start_lines():
                self.say(line)
                self.log.info(line)
            if RunMode(self.cfg["RUN_MODE"]) is RunMode.SIM:   # sim 은 v1 운영보다 뒤(윈도우 BelowNormal — 워커를 띄우기 전, D429)
                line = winproc.lower_priority()
                if line:
                    self.say(line)
                    self.log.info(line)
            if self._winpath_keys:                         # 윈도우가 아닌 곳에서 윈도우 경로를 바꿔 썼으면 한 줄
                line = winpaths.note(self._winpath_keys)
                self.say(line)
                self.log.info(line)
            for n in self.store.notes:
                self.say(f"설정: {n}")
                self.log.info("설정: %s", n)
            s = self.build()
            self.start_journal(s)
            self.start_uplink(s)
            ok = s.start(ready_timeout_s=10.0)
            msg = "장비 연결: " + ", ".join(f"{k} {'준비' if w.ready else '연결 안 됨(재시도 중)'}"
                                         for k, w in s.workers.items() if s.enabled[k])
            if ok:
                self.say(msg)
                self.log.info(msg)
            else:
                self.warn_once(msg, "%s", msg)
            self._tick_thread = self.clock.start_thread(s.loop.run, "tick")
            self.start_health(s)
            self.start_keep_awake(s)
            self.attach_server(s)
            self.say(RUNNING_LINE)
        except Exception as e:
            self.say(f"[중지] 시작 실패: {e!r}")
            self.log.exception("시작 실패")
            self._teardown()
            return EXIT_START
        return EXIT_OK

    def start_journal(self, s: Ch12System) -> None:
        """5단계 저널·이어가기(journal.py·resume.py) — 조립 뒤·worker 시작 전: 옛 저널을 읽고(공정 중이었던 부분은 판단 전까지
        덮어쓰지 않음·재시작 횟수 +1·히터 넘겨받기·명령 id 기억 되살림) 1초 저널을 켠다. 판단은 시작 뒤 별도 스레드
        (1초 행 몇 개를 다시 읽은 뒤 — 이어가기 또는 PROGRAM_RESTART 안전 정지). 웹 명령 기억은 웹 연결을 만든 뒤·
        uplink.start 전에 넣는다(_before_uplink_start)."""
        from v2.ch12 import resume as RS
        say = lambda m: self.warn_once(f"[재시작] {m}", "재시작: %s", m)   # noqa: E731 — 콘솔 한 번(D429)
        self.journal, self.resumer = RS.attach(s, log=say)
        for part, d in self.resumer.active.items():
            say(f"지난 실행의 {part} 공정(run {d.get('run_id')})이 저널에 '공정 중' — 장비를 다시 읽고 이어가기/안전 정지 판단")
        self._before_uplink_start.append(self.journal.bind_commands)   # 웹 명령 id 기억 — uplink.start(명령 받기) 전에
        th = threading.Thread(target=lambda: (s.clock.wait_until(None, lambda: s.started or self._done.is_set()),
                                              None if self._done.is_set() else self.resumer.run()),
                              name="resume", daemon=True)
        self._resume_thread = th
        th.start()

    def start_health(self, s: Ch12System) -> None:
        """감시 프로그램 아래(환경 변수 CH12_HEARTBEAT_FILE)에서만 — 건강 확인 파일·멈춤 덤프(health_beacon, D408)."""
        hb = os.environ.get("CH12_HEARTBEAT_FILE")
        if not hb:
            return
        from v2.ch12.health_beacon import HealthBeacon
        dump = os.environ.get("CH12_HANG_DUMP_FILE")
        core = getattr(self.assembly, "core", None)
        self.beacon = HealthBeacon(s.cfg, lambda: s.loop.rows, getattr(core, "_lock", None), Path(hb), Path(dump) if dump else None)
        self.beacon.start()

    def start_keep_awake(self, s: Ch12System) -> None:
        """윈도우 절전 막기(G — keep_awake.py). 윈도우가 아니면 아무것도 하지 않는다. 종료(_teardown) 때 같은 스레드가 푼다.
        W: 절전 막기는 덮개 닫기·전원 버튼 절전을 막지 못해 전원 설정을 읽기만 하고(check_power), 위험하면 시작 줄 한 줄 + 경고 사건 1번."""
        from v2.ch12.keep_awake import KeepAwake, check_power, windows_api
        self.keep_awake = KeepAwake(s.cfg, s.busy, lambda kind, detail: s.emit("selfwatch", kind, detail, level="info"),
                                    api=windows_api())
        self.keep_awake.start()
        check_power(self.power_reader(), lambda line: self.warn_once(line, "%s", line),
                    lambda msg, _data: s.emit("selfwatch", "power_settings", msg, level="warn", code="POWER_SETTINGS"),
                    lambda msg: s.emit("selfwatch", "power_settings_unread", msg))       # U: 못 읽음 — 상세 사건만(info)

    def power_reader(self):
        """윈도우 전원 설정 읽기 함수(W) — 윈도우가 아니면 None. 시험은 이 메서드를 가짜로 바꾼다."""
        from v2.ch12.keep_awake import windows_power
        return windows_power()

    def start_uplink(self, s: Ch12System) -> None:
        """웹 연결 — 정책이 연결일 때만(prod·bench, sim 은 UPLINK_IN_SIM). 실패해도 웹 없이 운전(공정·안전은 그대로)."""
        if not self.uplink_wanted():
            return
        url = str(self.cfg.get("UPLINK_URL") or "")
        if not url:
            self.log.warning("웹 연결: UPLINK_URL 이 비어 있음 — 웹 연결 없이 운전(local_override.json 에 넣고 다시 시작)")
            return
        if urlsplit(url).scheme != "https":
            self.log.warning("웹 연결: 주소가 https 가 아님(%s) — 암호화·인증서 확인 없음, 시험용으로만", urlsplit(url).hostname)
        from v2.ch12.uplink import Uplink
        try:
            up = Uplink(s, url, str(self.cfg.get("UPLINK_TOKEN") or ""), self.data_dir)
        except Exception as e:                             # 보관함 폴더를 못 쓰는 등 — 웹 없이 운전
            self.log.warning("웹 연결 준비 실패 — 웹 연결 없이 운전: %s", type(e).__name__)
            return
        self.uplink = s.uplink = up
        for f in list(self._before_uplink_start):         # 저널의 명령 id 기억을 먼저 넣는다(재시작 뒤 같은 명령이 SSE 로 바로 와도
            try:                                           # 다시 실행하지 않게 — start 뒤에 넣으면 그 사이가 빈다)
                f()
            except Exception as e:
                self.log.warning("웹 연결 시작 전 준비 실패: %r", e)
        up.start()

    def attach_server(self, s: Ch12System) -> None:
        """로컬 서버 — 2단계에서 잡아 둔 소켓을 이어받아 /api/v1·v2/hmi 를 연다."""
        sock, self.instance_sock = self.instance_sock, None
        self.server = LocalServer(int(self.cfg["LOCAL_HMI_PORT"]), str(self.hmi_dir), sock=sock)
        self.server.attach(s)
        self.server.start()

    def install_console_handlers(self) -> None:
        """의도적 종료(5단계 — resume.intentional_exit: 저널 표시(메모리) → 공정 중단 PROGRAM_EXIT → 파워만 끔 → 저널 표시 쓰기).
        - 정상 종료 경로(Ctrl+C 를 받아들였을 때·SIGTERM — 리눅스·윈도우 같음): shutdown 앞에 끼운다(종료 코드 0).
        - 윈도우 콘솔 창 닫기·로그오프·윈도우 종료(winshell — SetConsoleCtrlHandler·숨은 창 WM_ENDSESSION): 처리기 스레드에서
          같은 처리 → 기록 flush → os._exit(0)(감시 프로그램이 다시 켜지 않음 — 창 닫기는 약 5초 안에 끝나야 한다)."""
        import os
        from v2.ch12 import resume as RS
        from v2.ch12 import winshell
        def note(m: str) -> None:
            """안내(감시 창 준비·user32·의도적 종료 결과) — 콘솔 한 번(INFO 라 [WARNING] 없음)·파일 INFO(D429).
            예전에는 say + log.warning 이라 콘솔 경고 처리기가 '[WARNING] …' 를 한 번 더 찍었다."""
            self.say(m)
            self.log.info("%s", m)

        def warn(m: str) -> None:
            """실패 — 콘솔 경고 처리기가 '[WARNING] …' 한 번(처리기가 아직 없으면 직접)·파일 WARNING."""
            if not self._log_handlers:
                self.say(f"[WARNING] {m}")
            self.log.warning("%s", m)

        def exit_now(why: str):
            s = self.system
            if s is None:
                return None
            self._exit_started = True
            res = RS.intentional_exit(s, getattr(self, "journal", None), why, log=note)
            if res is not None:
                self._exit_done = True                     # 원래 shutdown 의 SIGTERM 파워만 끄기를 두 번 하지 않게
            return res
        orig_shutdown = self.shutdown

        def shutdown(why: str = "SIGINT") -> None:
            exit_now(why)
            orig_shutdown(why)
            j = getattr(self, "journal", None)
            if j is not None:
                j.stop()
            if getattr(self, "shell", None) is not None:
                self.shell.stop()
        self.shutdown = shutdown

        def on_console(why: str) -> None:
            t0 = time.monotonic()
            exit_now(why)
            s = self.system
            try:
                if s is not None and s.recorder is not None:
                    s.recorder.flush(0.5)
                if self.uplink is not None:                # 창 닫기도 끝 표시(B) — 남은 시간 안에서만(윈도우가 곧 끝낸다)
                    left = CONSOLE_EXIT_BUDGET_S - (time.monotonic() - t0)
                    if left > 0.3:
                        self.uplink.bye(timeout=min(1.0, left))
                for h in self._log_handlers:
                    h.flush()
            finally:
                os._exit(EXIT_OK)
        self.shell = winshell.install(on_console, note, warn)

    # ───────── 실행 ─────────
    def run(self) -> int:
        code = self.start()
        if code != EXIT_OK:
            return code
        self.install_handlers()
        while not self._done.is_set():
            try:
                time.sleep(0.2)
            except KeyboardInterrupt:                      # 처리기 설치 전에 온 Ctrl+C
                self._signals.append("SIGINT")
            while self._signals:
                sig = self._signals.pop(0)
                if sig == "SIGTERM" or self.on_ctrl_c() == "exit":
                    self.shutdown(sig)
                    return EXIT_OK
        return EXIT_OK

    def install_handlers(self) -> None:
        # 시스템 로그가 켜졌으면 받은 신호를 거기에도 남긴다(app_log 의 신호 처리기를 이 처리기가 바꾸므로 — v1 신호 기록 유지)
        from v2.ch12.outputs.app_log import system_logger
        syslog = system_logger() if self.app_logging else None

        def note(name: str, num) -> None:
            if syslog is not None:
                try:
                    syslog.critical("PROCESS SIGNAL RECEIVED: %s (%s)", name, num)
                except Exception:
                    pass

        def on_int(num, frame):
            note("SIGINT", num)
            self._signals.append("SIGINT")

        def on_term(num, frame):
            note("SIGTERM", num)
            self._signals.append("SIGTERM")
        signal.signal(signal.SIGINT, on_int)
        if hasattr(signal, "SIGBREAK"):
            signal.signal(signal.SIGBREAK, on_int)
        signal.signal(signal.SIGTERM, on_term)
        self.install_console_handlers()

    def exit_check(self) -> tuple:
        """("refuse", 이유) / ("ok", ""). 조립된 시스템이면 v1 closeEvent 판단 그대로(main.py:1120-1168·1487-1526 — UI-042):
        실행 중 목록 'CH1 Sputter'·'CH2 Sputter'(엔진 is_running — 프로세스 컨트롤러 기준)·'Plasma Cleaning (CHn)'·'TSP'(run_state)
        가 있으면 거부. 프리플라이트·척 이동·큐 행 사이처럼 busy 만 참인 구간은 막지 않는다(알려진 이상 동작 UI-148 — D120 v1 그대로).
        엔진 표(engines)가 없는 시스템은 busy() 로."""
        s = self.system
        if s is None:
            return "ok", ""
        labels = active_run_labels(s)
        if labels is None:
            return ("refuse", REFUSE_BUSY) if s.busy() else ("ok", "")
        if labels:
            return "refuse", f"{EXIT_BLOCK_LOG}{', '.join(labels)} — {REFUSE_BUSY}"
        return "ok", ""

    def on_ctrl_c(self) -> str:
        kind, msg = self.exit_check()
        if kind == "refuse":
            self.warn_once(f"[종료 거부] {msg}", "종료 거부: %s", msg)
            if self.system is not None and (getattr(self.system, "cfg", None) or {}).get("LOG_ROOT_DIR"):
                # v1 종료 차단 때 덤프 1회(close_blocked_while_running — main.py:1500-1505). 기록 폴더가 정해진 조립에서만
                from v2.ch12.runtime_dump_hook import dump_close_blocked
                dump_close_blocked(self.system)
            return "refused"
        return "exit"

    def shutdown(self, why: str = "SIGINT") -> None:
        self.say(f"종료 중({why}) — 포트 닫기·기록 정리")
        self.log.info("정상 종료 시작(%s)", why)
        s = self.system
        if why == "SIGTERM" and not self._exit_done and s is not None and s.busy() and getattr(s, "safety", None) is not None:
            self._exit_started = True
            res = s.safety.power_off_only("PROGRAM_EXIT")      # 의도적 종료 — 파워 출력만(챔버K 결정 4, safety S32)
            self.log.warning("의도적 종료(%s) — 파워만 끄기: %s", why, res)
        self._teardown()
        self.say("종료")

    def _teardown(self) -> None:
        self._done.set()
        if getattr(self, "beacon", None) is not None:
            self.beacon.stop()
        if getattr(self, "keep_awake", None) is not None:
            self.keep_awake.stop()                         # 절전 막기 풀기(걸었던 스레드가 푼다)
        s = self.system
        if s is not None and (s.started or self.assembly is not None):
            s.stop()                                       # tick 멈춤 → 엔진 close(로봇 API·저널 등) → worker 정지 → 출력·기록 flush
                                                           # (시작 도중 실패해도 — 조립이 띄운 스레드가 남지 않게)
        if self._tick_thread is not None:
            self._tick_thread.join(3.0)
        if self.journal is not None:                       # 시작 전에 실패했으면 조립 정지(엔진 close)가 저널을 멈추지 않는다
            self.journal.stop()                            # (이미 멈췄으면 남은 것만 — 두 번 불러도 됨)
        if self._resume_thread is not None:
            if s is not None:
                s.clock.notify()                           # 재시작 판단 스레드가 '시작됨 또는 끝냄'을 다시 보게
            self._resume_thread.join(3.0)
        if self.hub is not None:
            self.hub.close()                               # 소비자(로컬 화면 SSE·웹 연결) 끝
        if self.uplink is not None:
            self.uplink.stop()                             # 남은 메시지는 보관함에(다음 시작 때 올림)
            self.uplink.bye()                              # 끝 표시(B — 챔버K W-25 C1) — 웹이 주인 자리를 바로 비운다(다시 켜면 바로 받음)
        if self.server is not None:
            self.server.stop()
        if self.instance_sock is not None:
            try:
                self.instance_sock.close()
            except OSError:
                pass
            self.instance_sock = None
        for h in self._log_handlers:
            h.flush()
            self.log.removeHandler(h)
            h.close()
        self._log_handlers = []


def main(argv=None) -> int:
    for st in (sys.stdout, sys.stderr):
        try:
            st.reconfigure(errors="replace")
        except Exception:
            pass
    ap = argparse.ArgumentParser(prog="python -m v2.ch12", description="챔버12 v2 실행 프로그램")
    ap.add_argument("--config-dir", default=DEFAULT_CONFIG_DIR,
                    help="config_active.json·config_prev.json·local_override.json·config_history.jsonl 폴더")
    ap.add_argument("--sim", action="store_true",
                    help="v1 이 켜진 PC 에서 함께 띄우는 sim — 설정 폴더 기본값 C:\\CH12_v2\\sim_config, RUN_MODE 는 sim 이어야 함(아니면 거부)")
    a = ap.parse_args(argv)
    cd = a.config_dir
    if a.sim and cd == DEFAULT_CONFIG_DIR:
        cd = sim_guard._join(sim_guard.sim_base(), "sim_config")
    app = App(cd, print_fn=lambda s: print(s, flush=True))
    app.require_sim = bool(a.sim)
    app.app_logging = True
    code = app.run()
    if code == EXIT_OK:
        print(CLOSE_LINE, flush=True)
    return code
