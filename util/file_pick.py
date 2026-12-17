# util/file_pick.py
# -*- coding: utf-8 -*-
"""비동기(qasync) 파일 열기 다이얼로그 — 레시피 파일 선택 공용.

쓰는 곳: main.py(Pre-Sputter 레시피), runtime/chamber_runtime.py·runtime/plasma_cleaning_runtime.py(_aopen_file).

배경 — 2026-10-12 00:26:52 프로그램 종료(Qt6Gui.dll+0x431326 = QDrag::dragCursor 첫 줄, 접근 위반):
  Qt 자체(비네이티브) QFileDialog 는 파일 목록·상세 트리가 InternalMove, 사이드바가 DragDrop 이고 모델도 쓰기 가능이다.
  파일을 더블클릭할 때 마우스가 조금만 움직여도 드래그가 시작되는데, 드래그가 도는 동안에도 qasync 콜백이 돌아
  선택 처리와 창 삭제(WA_DeleteOnClose·finished 안 deleteLater·대기 뒤 close+deleteLater)가 실행됐다.
  창(= 드래그를 시작한 뷰의 부모)이 지워지면 QDrag 도 함께 지워지고, Qt(Windows) GiveFeedback 이
  null 검사 없이 currentDrag()->dragCursor() 를 불러 종료된다. Qt 6.9.1 ~ dev 브랜치 모두 같은 코드라
  Qt 를 올려도 해결되지 않는다 → 이쪽에서 막는다.

원칙
  1) 창 안의 드래그 앤 드롭을 전부 끈다(파일 목록·상세 트리·사이드바). ReadOnly 로 열어
     이름 바꾸기·삭제·새 폴더·끌어 옮기기(NAS 레시피 파일 이동)도 막는다. 파일 선택 동작은 그대로다.
  2) 창 삭제 경로는 하나다. finished 처리 안에서는 결과만 읽고 지우지 않으며 WA_DeleteOnClose 도 쓰지 않는다.
     결과를 받은 뒤 숨기고, 마우스 버튼이 모두 떨어진 다음 deleteLater 를 한 번만 부른다.
  3) 네이티브 다이얼로그 우회(Windows 쉘/COM 으로 UI 가 멈추는 문제)·WindowModal·시작 폴더 50ms 지연 적용은 그대로다.

배경 2 — 2026-12-16 16:09:45~16:10:19 메인 루프 약 32~38초 정지 → CH2 히터 워치독(D114) 갱신 끊김 → WD_ERR 래치·히터 정지:
  그 시각 공정 리스트 파일 창을 여러 번 열었고, 창의 시작 폴더가 NAS UNC(마지막 폴더 또는 PROCESS_LIST_START_DIR)였다.
  NAS 가 응답하지 않자 Qt 가 메인 스레드(= Qt + asyncio 장비 제어 루프)에서 폴더 확인(setDirectory·QFileSystemModel)을
  하다가 윈도우 네트워크 타임아웃만큼 막혔다. 창 생성·폐기 때도 몇 초씩 막혔다(첫 취소 직후 히터 CSV 3초 공백).

  → 파일 창을 별도 프로세스(같은 실행 파일을 "--pick-file" 모드로 한 번 더 실행)에서 띄운다(FILE_PICKER_PROCESS_ENABLED,
    기본 true). 메인 프로세스는 QFileDialog 를 만들지 않고 시작 폴더 확인 같은 파일 시스템 호출도 하지 않는다(문자열만 넘김).
    헬퍼가 NAS 에서 막혀도 그 프로세스만 멈춘다.
  - 결과는 stdout 이 아니라 로컬 임시 폴더의 결과 파일(JSON {"path", "status": ok|cancel|error, "error"})로 받는다
    (--noconsole 빌드에는 stdout 이 없을 수 있음). 헬퍼가 tmp 에 쓰고 os.replace 로 원자적으로 바꾼다.
  - 메인 쪽 대기는 subprocess.Popen + asyncio 타이머로 0.1초마다 poll()(대기 없는 상태 확인)만 한다. QProcess 시그널은
    qasync 가 Qt 이벤트를 넘겨줘야 오는데, 중첩 이벤트 루프(모달 창 등) 안에서 시그널·정리 순서를 따로 맞춰야 하고
    전용 스레드 Popen.wait 는 스레드 하나를 상한 시간(기본 600초)까지 붙잡는다. poll() 방식은 스레드도 Qt 시그널도
    쓰지 않아 메인 스레드를 막을 일이 없고, 종료·상한 시간·코루틴 취소 처리가 한 곳(finally)에 모인다.
  - 같은 호출부(caption 기준)에서 창이 이미 떠 있으면 새로 띄우지 않고 None 을 돌려준다(호출부는 아무것도 하지 않음).
  - FILE_PICKER_TIMEOUT_S(기본 600초) 안에 결과가 없으면 헬퍼를 끝내고 취소로 처리. 헬퍼가 비정상 종료해도 취소.
    메인 프로그램 종료 때 떠 있는 헬퍼는 모두 끝낸다(shutdown_file_pickers, atexit 에도 등록).
"""
from __future__ import annotations

import asyncio
import atexit
import contextlib
import json
import os
import subprocess
import sys
import tempfile
import uuid
from typing import Any, Callable, Dict, List, Optional

from PySide6.QtCore import Qt, QTimer
from PySide6.QtGui import QGuiApplication
from PySide6.QtWidgets import QAbstractItemView, QDialog, QFileDialog, QWidget

try:
    from shiboken6 import isValid as _qt_is_valid
except Exception:  # pragma: no cover
    def _qt_is_valid(obj: Any) -> bool:
        return obj is not None


# 결과를 받은 뒤 마우스 버튼이 눌려 있으면 이 간격으로 다시 확인한다.
DISPOSE_POLL_MS = 200
# 이만큼 기다려도 버튼이 눌려 있으면 지우지 않고 숨긴 채로 둔다(부모가 정리할 때 함께 정리됨).
DISPOSE_MAX_WAIT_MS = 10 * 60 * 1000


def _mouse_buttons_down() -> bool:
    """Qt 가 아는 마우스 버튼 상태 — 하나라도 눌려 있으면 True. (테스트에서 바꿔 끼울 수 있게 함수로 둔다)"""
    try:
        return QGuiApplication.mouseButtons() != Qt.MouseButton.NoButton
    except Exception:
        return False


def _disable_drag_drop(dlg: QFileDialog) -> None:
    """다이얼로그 안 모든 아이템 뷰(파일 목록·상세 트리·사이드바 등)의 드래그 앤 드롭을 끈다.
    ※ DontUseNativeDialog 를 켠 뒤(=위젯이 만들어진 뒤)에 불러야 한다."""
    for view in dlg.findChildren(QAbstractItemView):
        with contextlib.suppress(Exception):
            view.setDragDropMode(QAbstractItemView.DragDropMode.NoDragDrop)
            view.setDragEnabled(False)
            view.setAcceptDrops(False)
            vp = view.viewport()
            if vp is not None:
                vp.setAcceptDrops(False)


def _dispose_when_idle(dlg: QFileDialog) -> None:
    """유일한 삭제 경로: 숨기고, 마우스 버튼이 모두 떨어진 뒤 deleteLater 1회."""
    if not _qt_is_valid(dlg):
        return
    with contextlib.suppress(Exception):
        if dlg.isVisible():
            dlg.hide()  # WA_DeleteOnClose 를 쓰지 않으므로 close() 대신 hide()
    waited = 0

    def _try_delete() -> None:
        nonlocal waited
        if not _qt_is_valid(dlg):
            return
        if _mouse_buttons_down():
            waited += DISPOSE_POLL_MS
            if waited < DISPOSE_MAX_WAIT_MS:
                QTimer.singleShot(DISPOSE_POLL_MS, _try_delete)
            return
        with contextlib.suppress(Exception):
            dlg.deleteLater()

    # 지금 이 자리(코루틴 재개 지점)에서 바로 지우지 않고 이벤트 루프로 넘긴다.
    QTimer.singleShot(0, _try_delete)


def _new_safe_dialog(parent: Optional[QWidget], caption: str, name_filter: str,
                     directory: str = "") -> QFileDialog:
    """안전 옵션을 적용한 QFileDialog 하나 — 메인 프로세스 내 방식(설정 false)과 헬퍼 프로세스가 같이 쓴다.
    비네이티브·ReadOnly·드래그 앤 드롭 끔(2026-10-12 크래시 대책)."""
    dlg = QFileDialog(parent, caption, directory, name_filter)
    dlg.setFileMode(QFileDialog.FileMode.ExistingFile)
    # 순서 중요: 비네이티브로 먼저 바꿔야 위젯·모델이 만들어져 ReadOnly 가 모델에 적용되고 뷰를 찾을 수 있다.
    dlg.setOption(QFileDialog.Option.DontUseNativeDialog, True)  # Windows 쉘/COM 우회(UI 멈춤 방지)
    dlg.setOption(QFileDialog.Option.ReadOnly, True)             # 이름 바꾸기·삭제·새 폴더·끌어 옮기기 차단
    _disable_drag_drop(dlg)
    return dlg


async def _pick_in_process(parent: Optional[QWidget], caption: str, start_dir: str = "",
                           name_filter: str = "All Files (*)") -> str:
    """(FILE_PICKER_PROCESS_ENABLED=false 일 때) 예전 방식 그대로 — 메인 프로세스 안 비동기 창.
    기존 파일 1개를 고른다. 취소하면 ""."""
    dlg = _new_safe_dialog(parent, caption, name_filter)
    dlg.setWindowModality(Qt.WindowModality.WindowModal)

    loop = asyncio.get_running_loop()
    fut: asyncio.Future[str] = loop.create_future()

    def _on_finished(result: int) -> None:
        # 결과만 읽는다 — 여기서 창을 닫거나 지우지 않는다(드래그·중첩 루프 안에서 불릴 수 있음).
        if fut.done():
            return
        path = ""
        with contextlib.suppress(Exception):
            if int(result) == int(QDialog.DialogCode.Accepted):
                files = dlg.selectedFiles()
                if files:
                    path = str(files[0])
        fut.set_result(path)

    dlg.finished.connect(_on_finished)
    dlg.open()
    _disable_drag_drop(dlg)  # 열린 뒤 한 번 더(늦게 만들어지는 뷰가 있어도 빠지지 않게 — 중복 호출 무해)
    if start_dir:
        QTimer.singleShot(50, lambda: dlg.setDirectory(start_dir) if _qt_is_valid(dlg) else None)

    try:
        return await fut
    finally:
        # 취소(CancelledError)여도 같은 경로로 정리한다.
        with contextlib.suppress(Exception):
            dlg.finished.disconnect(_on_finished)
        _dispose_when_idle(dlg)


# ═════════════════════════════════════════════════════════════════════════
#  별도 프로세스 방식 (FILE_PICKER_PROCESS_ENABLED=true, 기본)
# ═════════════════════════════════════════════════════════════════════════
PICK_FILE_FLAG = "--pick-file"
_POLL_S = 0.1                       # 헬퍼 종료 확인 간격(poll 은 기다리지 않는 상태 확인)
_DEFAULT_TIMEOUT_S = 600.0

# caption → 떠 있는 헬퍼(Popen). 중복 열기 판정·종료 시 정리에 쓴다(메인 스레드에서만 만진다).
_ACTIVE: Dict[str, "subprocess.Popen"] = {}
_UNREAPED: set = set()     # kill 했지만 아직 종료 코드를 거두지 못한 헬퍼
_atexit_registered = False


def _cfg(key: str, default: Any) -> Any:
    """설정은 실행 시점에 cfgc 에서 읽는다(헬퍼 모드에서는 이 함수를 부르지 않는다 — 설정 로드 없음)."""
    try:
        from lib import config_common as cfgc
        return getattr(cfgc, key, default)
    except Exception:
        return default


def process_mode_enabled() -> bool:
    try:
        return bool(_cfg("FILE_PICKER_PROCESS_ENABLED", True))
    except Exception:
        return True


def _timeout_s() -> float:
    try:
        v = float(_cfg("FILE_PICKER_TIMEOUT_S", _DEFAULT_TIMEOUT_S))
        return v if v > 0 else _DEFAULT_TIMEOUT_S
    except Exception:
        return _DEFAULT_TIMEOUT_S


def _helper_base_command() -> List[str]:
    """같은 실행 파일을 다시 실행하는 명령. frozen(PyInstaller) 이면 exe 자신, 개발 실행이면 python + main.py.
    (테스트에서 바꿔 끼울 수 있게 함수로 둔다)"""
    if getattr(sys, "frozen", False):
        return [sys.executable]
    main_py = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "main.py")
    return [sys.executable, main_py]


def _result_dir() -> str:
    """로컬 임시 폴더(%TEMP%) — 네트워크 경로가 아니다."""
    return os.path.join(tempfile.gettempdir(), "ch12_file_pick")


def _parent_geometry(parent: Optional[QWidget]) -> str:
    """메인 창 위치·크기 "x,y,w,h" (헬퍼가 그 가운데에 창을 띄운다). 못 구하면 ""."""
    try:
        if parent is None or not _qt_is_valid(parent):
            return ""
        win = parent.window()
        g = win.frameGeometry()
        if g.width() <= 0 or g.height() <= 0:
            return ""
        return f"{g.x()},{g.y()},{g.width()},{g.height()}"
    except Exception:
        return ""


def _emit(log: Optional[Callable[[str], None]], msg: str) -> None:
    try:
        if log is not None:
            log(msg)
            return
    except Exception:
        pass
    with contextlib.suppress(Exception):
        import logging
        logging.getLogger("file_pick").warning(msg)


def _kill(proc: "subprocess.Popen") -> None:
    with contextlib.suppress(Exception):
        if proc.poll() is None:
            proc.kill()
    _reap_later(proc)


def _reap_later(proc: "subprocess.Popen") -> None:
    """끝낸 헬퍼를 회수(poll 로 종료 코드 수거)한다 — 안 하면 Popen 이 GC 될 때 'subprocess … is still running'
    ResourceWarning 이 나고 프로세스 핸들이 남는다. 루프가 돌면 0.1초 간격 poll(메인 스레드를 막지 않음, 최대 5초),
    루프가 없으면(atexit) 최대 2초 wait."""
    try:
        if proc.poll() is not None:
            return
    except Exception:
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    if loop is None:
        with contextlib.suppress(Exception):
            proc.wait(timeout=2)
        return
    _UNREAPED.add(proc)        # 회수 전까지 참조를 들고 있는다(GC 경고 방지). 루프가 먼저 끝나면 shutdown 에서 마저 회수
    left = [50]

    def _check() -> None:
        try:
            if proc.poll() is None and left[0] > 0:
                left[0] -= 1
                loop.call_later(0.1, _check)
                return
        except Exception:
            pass
        if proc.returncode is not None:
            _UNREAPED.discard(proc)
    loop.call_later(0.1, _check)


def _remove_quiet(path: str) -> None:
    for p in (path, path + ".tmp", path + ".err"):
        with contextlib.suppress(Exception):
            os.remove(p)


def _read_result(path: str) -> "tuple[Optional[dict], str]":
    """(결과, 실패 사유). 파일이 없으면 (None, "")."""
    try:
        with open(path, "r", encoding="utf-8") as f:
            d = json.load(f)
        return (d, "") if isinstance(d, dict) else (None, "결과 형식 오류")
    except FileNotFoundError:
        return None, ""
    except Exception as e:
        return None, repr(e)


def _err_tail(path: str, limit: int = 300) -> str:
    """헬퍼 stderr(로컬 %TEMP% 파일)의 마지막 부분 — 비정상 종료 원인 로그용."""
    try:
        with open(path, "rb") as f:
            data = f.read()[-4000:]
        try:
            raw = data.decode("utf-8")
        except UnicodeDecodeError:              # 리다이렉트된 stderr 는 시스템 인코딩(cp949)일 수 있다
            import locale
            raw = data.decode(locale.getpreferredencoding(False) or "mbcs", "replace")
        txt = raw.strip().replace("\r", "").splitlines()
        return (" | ".join(txt[-3:]))[-limit:]
    except Exception:
        return ""


def is_picker_open(caption: str) -> bool:
    proc = _ACTIVE.get(caption)
    return proc is not None and proc.poll() is None


def shutdown_file_pickers() -> None:
    """메인 프로그램 종료 시 — 떠 있는 헬퍼를 모두 끝낸다. 예외를 내지 않는다."""
    for key, proc in list(_ACTIVE.items()):
        _kill(proc)
        _ACTIVE.pop(key, None)
    # 루프가 돌고 있으면(앱 종료 정리 중 — 히터 워치독 등 장비 루프가 아직 살아 있음) 기다리지 않고 poll 만 한다.
    # 루프가 없을 때(atexit)만 잠깐 기다린다.
    try:
        asyncio.get_running_loop()
        can_wait = False
    except RuntimeError:
        can_wait = True
    for proc in list(_UNREAPED):
        try:
            if proc.poll() is None and can_wait:
                proc.wait(timeout=1)
        except Exception:
            pass
        if proc.returncode is not None:
            _UNREAPED.discard(proc)


def _ensure_atexit() -> None:
    global _atexit_registered
    if not _atexit_registered:
        _atexit_registered = True
        with contextlib.suppress(Exception):
            atexit.register(shutdown_file_pickers)


def _allow_foreground() -> None:
    """Windows: 새 프로세스가 창을 맨 앞으로 가져올 수 있게 허용(ASFW_ANY). 실패해도 무시."""
    if os.name != "nt":
        return
    with contextlib.suppress(Exception):
        import ctypes
        ctypes.windll.user32.AllowSetForegroundWindow(-1)


async def _pick_via_process(parent: Optional[QWidget], caption: str, start_dir: str,
                            name_filter: str, log: Optional[Callable[[str], None]]) -> Optional[str]:
    if is_picker_open(caption):
        _emit(log, "이미 파일 선택 창이 열려 있습니다")
        return None
    _ACTIVE.pop(caption, None)
    _ensure_atexit()

    timeout_s = _timeout_s()
    rdir = _result_dir()
    result_path = os.path.join(rdir, f"pick_{os.getpid()}_{uuid.uuid4().hex}.json")
    # 값은 "--옵션=값" 한 토큰으로 넘긴다 — 최대화된 창의 위치 "-8,-8,1936,1056" 처럼 '-' 로 시작하는 값을
    # argparse 가 옵션으로 읽어 헬퍼가 창도 띄우지 못하고 끝나는 일을 막는다.
    cmd = _helper_base_command() + [
        PICK_FILE_FLAG,
        f"--caption={caption or ''}",
        f"--start-dir={start_dir or ''}",
        f"--filter={name_filter or 'All Files (*)'}",
        f"--result={result_path}",
        f"--geometry={_parent_geometry(parent)}",
        f"--parent-pid={os.getpid()}",
        f"--timeout={timeout_s:g}",
    ]

    _emit(log, "파일 선택 창 여는 중")
    try:
        os.makedirs(rdir, exist_ok=True)            # 로컬 %TEMP% — 네트워크 경로 아님
        _allow_foreground()
        err_f = open(result_path + ".err", "wb")   # 헬퍼 stderr(비정상 종료 원인) — 로컬 %TEMP%
        kw: Dict[str, Any] = dict(stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                  stderr=err_f, close_fds=True)
        if os.name == "nt":
            # 개발 실행(python.exe)일 때 콘솔 창이 뜨지 않게. GUI exe(--noconsole)에는 영향 없음.
            kw["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        try:
            proc = subprocess.Popen(cmd, **kw)
        finally:
            err_f.close()                          # 자식이 핸들을 물려받았으므로 여기서는 닫는다
    except Exception as e:
        _emit(log, f"파일 선택 창을 열지 못했습니다: {e!r}")
        _remove_quiet(result_path)
        return ""

    _ACTIVE[caption] = proc
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    try:
        # 결과 파일(원자적으로 생김)이 보이면 프로세스가 끝나기를 기다리지 않고 바로 읽는다 — 헬퍼 종료 단계가
        # 늦어도(Qt 파일 정보 스레드가 네트워크 드라이브 조회 중이면 ExitProcess 가 수 초 걸림) 선택은 바로 적용된다.
        # 결과 폴더는 로컬 %TEMP% 라 이 확인은 메인 스레드를 막지 않는다.
        while proc.poll() is None and not os.path.exists(result_path):
            if loop.time() >= deadline:
                _kill(proc)
                _emit(log, f"파일 선택 창이 {timeout_s:g}초 동안 응답이 없어 닫았습니다 → 취소로 처리")
                return ""
            await asyncio.sleep(_POLL_S)

        res, why = _read_result(result_path)
        for _ in range(5):                          # 백신 검사 등으로 잠깐 열리지 않는 경우
            if res is not None or not why:
                break
            await asyncio.sleep(0.1)
            res, why = _read_result(result_path)
        if res is None:
            if why:
                _emit(log, f"파일 선택 결과를 읽지 못했습니다({why}) → 취소로 처리")
            else:
                tail = _err_tail(result_path + ".err")
                _emit(log, f"파일 선택 창이 결과 없이 종료됨(종료 코드 {proc.returncode})"
                           f"{' — ' + tail if tail else ''} → 취소로 처리")
            return ""
        status = str(res.get("status") or "")
        if status == "ok":
            return str(res.get("path") or "")
        if status == "error":
            _emit(log, f"파일 선택 창 오류: {res.get('error') or '?'} → 취소로 처리")
        return ""
    finally:
        # 정상 종료·상한 시간·코루틴 취소(CancelledError) 모두 여기서 정리
        _kill(proc)
        if _ACTIVE.get(caption) is proc:
            _ACTIVE.pop(caption, None)
        _remove_quiet(result_path)


async def pick_open_file(parent: Optional[QWidget], caption: str, start_dir: str = "",
                         name_filter: str = "All Files (*)", *,
                         log: Optional[Callable[[str], None]] = None) -> Optional[str]:
    """기존 파일 1개를 고른다.
    - 선택: 경로 문자열 / 취소·오류·상한 시간 초과: "" (호출부는 기존처럼 빈 문자열 = 변경 없음)
    - 같은 caption 의 창이 이미 떠 있음(프로세스 방식): None — 호출부는 아무것도 하지 않는다("파일 선택 취소" 로그도 없음)
    log: 상태 로그 콜백("파일 선택 창 여는 중" 등). 없으면 logging 으로 남긴다."""
    if process_mode_enabled():
        return await _pick_via_process(parent, caption, start_dir, name_filter, log)
    return await _pick_in_process(parent, caption, start_dir, name_filter)


# ═════════════════════════════════════════════════════════════════════════
#  헬퍼 프로세스 쪽 (main.py 맨 위에서 "--pick-file" 이면 바로 여기로 온다)
#  설정 로드·로그 파일·장비·서버·카메라 초기화 없이 QApplication 하나와 파일 창만 띄운다.
# ═════════════════════════════════════════════════════════════════════════
def _write_result_atomic(path: str, data: dict) -> None:
    if not path:
        return
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)
    os.replace(tmp, path)


START_DIR_CHECK_S = 3.0
START_DIR_TIMEOUT_SUFFIX = " — 시작 폴더 응답 없음"
START_DIR_MISSING_SUFFIX = " — 시작 폴더 없음"


def _isdir_with_timeout(path: str, timeout_s: float) -> Optional[bool]:
    """os.path.isdir 를 데몬 스레드에서 돌려 timeout_s 만 기다린다. True/False = 확인 결과, None = 시간 초과."""
    import threading
    box: Dict[str, bool] = {}
    done = threading.Event()

    def _run() -> None:
        try:
            box["v"] = bool(os.path.isdir(path))
        except Exception:
            box["v"] = False
        finally:
            done.set()

    threading.Thread(target=_run, name="PickStartDirCheck", daemon=True).start()
    if not done.wait(max(0.0, float(timeout_s))):
        return None
    return box.get("v", False)


def hard_exit(rc: int) -> None:
    """헬퍼 종료 — 결과 파일을 쓴 뒤 정리 단계 없이 즉시 끝낸다.
    Windows 에서 os._exit(=ExitProcess)는 DLL 정리 중 Qt 파일 정보 스레드(드라이브·네트워크 드라이브 조회)를 기다려
    수 초~수십 초 걸릴 수 있다(개발 PC 실측 os._exit 10.2초 / TerminateProcess 1.4초). 결과는 이미 기록·교체됐으므로
    TerminateProcess 로 끝낸다. 실패하면 os._exit."""
    with contextlib.suppress(Exception):
        sys.stdout.flush()
        sys.stderr.flush()
    if os.name == "nt":
        with contextlib.suppress(Exception):
            import ctypes
            k32 = ctypes.windll.kernel32
            k32.GetCurrentProcess.restype = ctypes.c_void_p
            k32.TerminateProcess.argtypes = [ctypes.c_void_p, ctypes.c_uint]
            k32.TerminateProcess(k32.GetCurrentProcess(), int(rc) & 0xFFFFFFFF)
    os._exit(int(rc))


def _parent_alive(pid: int) -> bool:
    """부모(메인 프로그램)가 살아 있는지. Windows 는 OpenProcess+WaitForSingleObject(0) — os.kill(pid, 0) 은
    Windows 에서 TerminateProcess 가 되므로 쓰지 않는다. 판단할 수 없으면 True."""
    if pid <= 0:
        return True
    if os.name != "nt":
        try:
            os.kill(pid, 0)
            return True
        except ProcessLookupError:
            return False
        except Exception:
            return True
    try:
        import ctypes
        k32 = ctypes.windll.kernel32
        k32.OpenProcess.restype = ctypes.c_void_p
        k32.WaitForSingleObject.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
        k32.CloseHandle.argtypes = [ctypes.c_void_p]
        SYNCHRONIZE = 0x00100000
        h = k32.OpenProcess(SYNCHRONIZE, False, int(pid))
        if not h:
            return False
        try:
            return k32.WaitForSingleObject(h, 0) != 0     # 0 = WAIT_OBJECT_0 = 종료됨
        finally:
            k32.CloseHandle(h)
    except Exception:
        return True


def _parse_helper_args(argv: List[str]) -> Any:
    import argparse
    ap = argparse.ArgumentParser(prog="pick-file", add_help=False)
    ap.add_argument(PICK_FILE_FLAG, dest="pick_file", action="store_true")
    ap.add_argument("--caption", default="")
    ap.add_argument("--start-dir", dest="start_dir", default="")
    ap.add_argument("--filter", dest="name_filter", default="All Files (*)")
    ap.add_argument("--result", default="")
    ap.add_argument("--geometry", default="")
    ap.add_argument("--parent-pid", dest="parent_pid", type=int, default=0)
    ap.add_argument("--timeout", type=float, default=_DEFAULT_TIMEOUT_S)
    args, _unknown = ap.parse_known_args(argv)
    return args


def _result_path_from_argv(argv: List[str]) -> str:
    """인자 해석이 실패해도 오류 결과를 쓸 수 있게 --result 만 따로 찾는다."""
    for i, a in enumerate(argv):
        if a.startswith("--result="):
            return a.split("=", 1)[1]
        if a == "--result" and i + 1 < len(argv):
            return argv[i + 1]
    return ""


def run_pick_file_mode(argv: List[str]) -> int:
    """헬퍼 프로세스 본체. 결과 파일을 쓰고 끝낸다. 반환값은 종료 코드(0 = 결과 기록함)."""
    result_path = _result_path_from_argv(argv)
    try:
        args = _parse_helper_args(argv)
        result_path = args.result
        from PySide6.QtCore import QRect
        from PySide6.QtWidgets import QApplication

        app = QApplication.instance() or QApplication([sys.argv[0] if sys.argv else "pick-file"])
        title = args.caption or "파일 선택"
        # 시작 폴더 — 확인은 데몬 스레드에서 최대 START_DIR_CHECK_S(3초)만 기다린다. NAS 가 응답하지 않으면
        # 확인 한 번이 수십 초 걸려 창이 그동안 뜨지 않고, 다시 누르면 "이미 파일 선택 창이 열려 있습니다" 만 나온다.
        # 확인 못 하면 로컬 홈 폴더로 연다 — 빈 문자열로 두면 Qt 가 저장해 둔 마지막 방문 폴더(대개 NAS)로 가서 또 막힌다.
        # 막힌 확인 스레드는 데몬이라 hard_exit(TerminateProcess) 때 함께 끝난다.
        sd = args.start_dir or ""
        directory = ""
        if sd:
            ok = _isdir_with_timeout(sd, START_DIR_CHECK_S)
            if ok:
                directory = sd
            else:
                from PySide6.QtCore import QDir
                directory = QDir.homePath()
                title += START_DIR_TIMEOUT_SUFFIX if ok is None else START_DIR_MISSING_SUFFIX
        dlg = _new_safe_dialog(None, title, args.name_filter or "All Files (*)", directory)
        dlg.setWindowModality(Qt.WindowModality.ApplicationModal)
        # 메인 창(다른 프로세스) 뒤로 숨어 버리면 다시 찾기 어렵다 → 맨 위에 둔다
        dlg.setWindowFlag(Qt.WindowType.WindowStaysOnTopHint, True)

        # 메인 창 가운데
        dlg.resize(860, 540)
        with contextlib.suppress(Exception):
            if args.geometry:
                x, y, w, h = (int(float(v)) for v in args.geometry.split(","))
                r = QRect(x, y, w, h)
                dw, dh = min(860, max(480, w - 40)), min(540, max(320, h - 40))
                dlg.resize(dw, dh)
                dlg.move(r.center().x() - dw // 2, r.center().y() - dh // 2)

        # 상한 시간(메인도 같은 값으로 끝내지만, 메인이 죽은 경우를 위해 스스로도 닫는다)·부모 종료 감시
        if args.timeout and args.timeout > 0:
            QTimer.singleShot(int(args.timeout * 1000), dlg.reject)
        if args.parent_pid:
            watch = QTimer(dlg)
            watch.setInterval(2000)
            watch.timeout.connect(lambda: None if _parent_alive(args.parent_pid) else dlg.reject())
            watch.start()

        def _bring_front() -> None:
            with contextlib.suppress(Exception):
                dlg.raise_()
                dlg.activateWindow()

        QTimer.singleShot(0, _bring_front)
        _disable_drag_drop(dlg)
        rc = dlg.exec()
        _disable_drag_drop(dlg)
        path = ""
        if int(rc) == int(QDialog.DialogCode.Accepted):
            files = dlg.selectedFiles()
            if files:
                path = str(files[0])
        # 결과를 먼저 쓴다 — 창 정리 중에 무슨 일이 있어도 결과는 남는다
        _write_result_atomic(result_path, {"path": path, "status": "ok" if path else "cancel", "error": ""})
        with contextlib.suppress(Exception):
            dlg.hide()
        return 0
    except BaseException as e:  # noqa: BLE001 — argparse 의 SystemExit 포함, 헬퍼 쪽 예외는 결과 파일로 넘긴다
        with contextlib.suppress(Exception):
            _write_result_atomic(result_path, {"path": "", "status": "error", "error": repr(e)})
        return 2
