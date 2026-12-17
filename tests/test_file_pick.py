# -*- coding: utf-8 -*-
"""공용 비동기 파일 열기(util/file_pick.py) 검증 — 2026-10-12 00:26:52 크래시(Qt6Gui QDrag::dragCursor) 대책.
실제 QFileDialog(offscreen) + qasync 이벤트 루프로 돌린다. 네트워크·장치 접근 없음.

1) 비네이티브·ReadOnly·WindowModal, WA_DeleteOnClose 없음, 창 안 모든 아이템 뷰 드래그 앤 드롭 꺼짐
2) 선택(Accepted) → 경로 반환. 마우스 버튼이 눌린 동안에는 결과를 돌려준 뒤에도 지우지 않고(숨김),
   버튼이 떨어지면 그때 1회 삭제 — finished 처리·WA_DeleteOnClose 같은 다른 삭제 경로가 없다는 뜻
3) 취소(Rejected) → "" 반환 + 같은 경로로 삭제
4) 코루틴 취소(CancelledError) → 창 숨김 + 같은 경로로 삭제
5) ReadOnly 모델은 끌어 옮기기(MoveAction drop)를 거부 — 파일이 그대로 있다
6) 호출부 3곳(main.py Pre-Sputter, chamber/plasma_cleaning _aopen_file)이 공용 함수를 쓰고(함수 안에
   QFileDialog 생성·WA_DeleteOnClose 없음), 저장소에서 QFileDialog 를 직접 만드는 곳은 util/file_pick.py 뿐이다
7) 실제 호출부 3곳을 그대로 불러 선택 → 경로(Pre-Sputter 는 기존 후처리 순서 그대로), 취소 → 변경 없음
   (1~5·7 은 FILE_PICKER_PROCESS_ENABLED=false 일 때의 '예전 방식(메인 프로세스 내 창)' 검증)

2026-12-16 16:09 메인 루프 32초 정지(히터 워치독 트립) 대책 — 별도 프로세스 방식(기본):
8) 헬퍼 본체(run_pick_file_mode)가 같은 안전 옵션(비네이티브·ReadOnly·드래그 앤 드롭 끔)으로 창을 띄우고
   선택/취소를 결과 파일(JSON, 원자적 교체)로 돌려준다
9) 메인 쪽: 헬퍼 실행 → 정상 선택/취소/비정상 종료/상한 시간 초과 시 종료/중복 열기 무시/종료 시 정리
10) 헬퍼가 떠 있는 동안 메인 루프 지연 없음, 메인 프로세스에서 QFileDialog 를 만들지 않음, 시작 폴더 확인 안 함
11) 실제 main.py --pick-file 을 띄워 결과 파일 왕복(헬퍼 자체 상한 시간 → cancel)
12) 호출부 3곳이 프로세스 방식에서도 같은 결과(선택 → 경로, 취소 → 변경 없음, 이미 열림 → 아무것도 안 함)
13) 고른 뒤 적용 시점에 챔버/PC 가 공정 중이면 레시피를 덮어쓰지 않고 거절 로그
"""
import os
import sys
import ast
import asyncio
import contextlib
import subprocess
import tempfile
import textwrap
from pathlib import Path

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _ROOT)
os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
with contextlib.suppress(Exception):
    sys.stdout.reconfigure(encoding="utf-8")

import pytest                                                     # noqa: E402
from PySide6.QtCore import QMimeData, QTimer, QUrl, Qt            # noqa: E402
from PySide6.QtWidgets import (QAbstractItemView, QApplication,   # noqa: E402
                               QFileDialog, QFileSystemModel, QLineEdit, QWidget)
from shiboken6 import isValid                                     # noqa: E402

import util.file_pick as fp                                       # noqa: E402

_APP = QApplication.instance() or QApplication(sys.argv)


@pytest.fixture
def legacy(monkeypatch):
    """FILE_PICKER_PROCESS_ENABLED=false — 예전 메인 프로세스 내 창."""
    monkeypatch.setattr(fp, "process_mode_enabled", lambda: False)


def _run(coro_fn):
    """qasync 이벤트 루프(장비 프로그램과 같은 방식)로 코루틴 1개를 끝까지 돌린다."""
    import qasync
    loop = qasync.QEventLoop(_APP)
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(coro_fn())
    finally:
        asyncio.set_event_loop(None)
        with contextlib.suppress(Exception):
            loop.close()   # GC 때 닫히면 'Signal source has been deleted' 경고가 남으므로 여기서 닫는다


def _tmp_tree() -> Path:
    tmp = Path(tempfile.mkdtemp())
    (tmp / "a.csv").write_text("Process_name\nx\n", encoding="utf-8")
    (tmp / "sub").mkdir()
    return tmp


async def _wait_dialog(parent: QWidget, timeout_s: float = 5.0) -> QFileDialog:
    """parent 아래에서 '보이는' 파일 다이얼로그를 찾는다(앞서 숨겨져 삭제 대기 중인 창은 건너뜀)."""
    for _ in range(int(timeout_s / 0.02)):
        for dlg in parent.findChildren(QFileDialog):
            if isValid(dlg) and dlg.isVisible():
                return dlg
        await asyncio.sleep(0.02)
    raise AssertionError("다이얼로그가 열리지 않음")


async def _wait_until(pred, timeout_s: float = 5.0) -> bool:
    for _ in range(int(timeout_s / 0.02)):
        if pred():
            return True
        await asyncio.sleep(0.02)
    return pred()


# ───────────────────────── 1 ─────────────────────────
def test_1_dialog_flags_and_no_drag_drop(monkeypatch, legacy):
    monkeypatch.setattr(fp, "_mouse_buttons_down", lambda: False)
    tmp = _tmp_tree()
    parent = QWidget()
    seen = {}

    async def _main():
        t = asyncio.ensure_future(fp.pick_open_file(parent, "t", str(tmp), "CSV Files (*.csv)"))
        dlg = await _wait_dialog(parent)
        seen["native_off"] = dlg.testOption(QFileDialog.Option.DontUseNativeDialog)
        seen["readonly"] = dlg.testOption(QFileDialog.Option.ReadOnly)
        seen["model_ro"] = dlg.findChild(QFileSystemModel).isReadOnly()
        seen["delete_on_close"] = dlg.testAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        seen["modality"] = dlg.windowModality()
        seen["views"] = [(v.objectName(), v.dragDropMode(), v.dragEnabled(), v.acceptDrops(),
                          v.viewport().acceptDrops()) for v in dlg.findChildren(QAbstractItemView)]
        dlg.reject()
        return await t

    assert _run(_main) == ""
    assert seen["native_off"] is True
    assert seen["readonly"] is True and seen["model_ro"] is True
    assert seen["delete_on_close"] is False
    assert seen["modality"] == Qt.WindowModality.WindowModal
    names = {n for n, *_ in seen["views"]}
    assert {"listView", "treeView", "sidebar"} <= names          # 원래 드래그가 켜져 있던 뷰들
    for name, mode, drag, acc, vp_acc in seen["views"]:
        assert mode == QAbstractItemView.DragDropMode.NoDragDrop, name
        assert drag is False and acc is False and vp_acc is False, name


# ───────────────────────── 2 ─────────────────────────
def test_2_accept_returns_path_and_single_deferred_delete(monkeypatch, legacy):
    pressed = {"v": True}                                        # 버튼이 눌린 상태로 시작
    monkeypatch.setattr(fp, "_mouse_buttons_down", lambda: pressed["v"])
    monkeypatch.setattr(fp, "DISPOSE_POLL_MS", 50)
    tmp = _tmp_tree()
    parent = QWidget()
    seen = {}

    async def _main():
        t = asyncio.ensure_future(fp.pick_open_file(parent, "t", str(tmp), "CSV Files (*.csv)"))
        dlg = await _wait_dialog(parent)
        dlg.findChild(QLineEdit, "fileNameEdit").setText((tmp / "a.csv").as_posix())
        dlg.accept()
        seen["path"] = await t
        await asyncio.sleep(0.5)                                 # 버튼이 눌린 동안: 지우면 안 된다
        seen["alive_while_pressed"] = isValid(dlg)
        seen["hidden_while_pressed"] = isValid(dlg) and not dlg.isVisible()
        pressed["v"] = False                                     # 버튼이 떨어지면
        seen["deleted_after_release"] = await _wait_until(lambda: not isValid(dlg))

    _run(_main)
    assert seen["path"] and os.path.samefile(seen["path"], tmp / "a.csv")
    assert seen["alive_while_pressed"] is True                   # finished 안 삭제·WA_DeleteOnClose 경로 없음
    assert seen["hidden_while_pressed"] is True
    assert seen["deleted_after_release"] is True                 # 삭제 경로는 하나(버튼이 떨어진 뒤)


# ───────────────────────── 3 ─────────────────────────
def test_3_reject_returns_empty_and_deletes(monkeypatch, legacy):
    monkeypatch.setattr(fp, "_mouse_buttons_down", lambda: False)
    tmp = _tmp_tree()
    parent = QWidget()
    seen = {}

    async def _main():
        t = asyncio.ensure_future(fp.pick_open_file(parent, "t", str(tmp), "CSV Files (*.csv)"))
        dlg = await _wait_dialog(parent)
        dlg.reject()
        seen["path"] = await t
        seen["deleted"] = await _wait_until(lambda: not isValid(dlg))

    _run(_main)
    assert seen["path"] == ""
    assert seen["deleted"] is True


# ───────────────────────── 4 ─────────────────────────
def test_4_cancelled_task_hides_and_deletes(monkeypatch, legacy):
    monkeypatch.setattr(fp, "_mouse_buttons_down", lambda: False)
    tmp = _tmp_tree()
    parent = QWidget()
    seen = {}

    async def _main():
        t = asyncio.ensure_future(fp.pick_open_file(parent, "t", str(tmp), "CSV Files (*.csv)"))
        dlg = await _wait_dialog(parent)
        t.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t
        seen["cancelled"] = t.cancelled()
        seen["hidden"] = (not isValid(dlg)) or (not dlg.isVisible())
        seen["deleted"] = await _wait_until(lambda: not isValid(dlg))

    _run(_main)
    assert seen["cancelled"] is True
    assert seen["hidden"] is True
    assert seen["deleted"] is True


# ───────────────────────── 5 ─────────────────────────
def test_5_readonly_model_refuses_drag_move(monkeypatch, legacy):
    monkeypatch.setattr(fp, "_mouse_buttons_down", lambda: False)
    tmp = _tmp_tree()
    parent = QWidget()
    seen = {}

    async def _main():
        t = asyncio.ensure_future(fp.pick_open_file(parent, "t", str(tmp), "All Files (*)"))
        dlg = await _wait_dialog(parent)
        model = dlg.findChild(QFileSystemModel)
        sub = (tmp / "sub").as_posix()
        seen["sub_loaded"] = await _wait_until(lambda: model.index(sub).isValid())  # 폴더가 모델에 올라온 뒤 검사
        sub_idx = model.index(sub)
        mime = QMimeData()
        mime.setUrls([QUrl.fromLocalFile(str(tmp / "a.csv"))])
        seen["drop_ok"] = model.dropMimeData(mime, Qt.DropAction.MoveAction, -1, -1, sub_idx)
        seen["sub_flags_drop"] = bool(model.flags(sub_idx) & Qt.ItemFlag.ItemIsDropEnabled)
        dlg.reject()
        await t

    _run(_main)
    assert seen["sub_loaded"] is True
    assert seen["drop_ok"] is False
    assert seen["sub_flags_drop"] is False
    assert (tmp / "a.csv").exists() and not (tmp / "sub" / "a.csv").exists()


def _tracked_py(root: Path) -> list:
    """git 이 추적하는 .py 상대경로(가상환경·빌드 폴더 제외 효과). git 이 없으면 소스 폴더만 훑는다."""
    with contextlib.suppress(Exception):
        out = subprocess.run(["git", "ls-files", "-z", "--", "*.py"], cwd=str(root),
                             capture_output=True, timeout=30)
        if out.returncode == 0 and out.stdout:
            return [x for x in out.stdout.decode("utf-8", "replace").split("\0") if x]
    rels = ["main.py"]
    for d in ("apps", "controller", "device", "host", "lib", "runtime", "ui", "util"):
        rels += [p.relative_to(root).as_posix() for p in (root / d).rglob("*.py")]
    return rels


def _load_method(path: Path, cls: str, name: str, glb: dict):
    """클래스 메서드 하나의 '실제 소스'만 떼어 실행 가능한 함수로 만든다.
    (main.py 는 import 할 때 Windows 이벤트 루프 정책을 바꾸므로 테스트에서 import 하지 않는다)"""
    code = textwrap.dedent(_func_src(path, cls, name))
    ns = dict(glb)
    exec(compile(code, str(path), "exec"), ns)
    return ns[name]


# ───────────────────────── 6 ─────────────────────────
def _func_src(path: Path, cls: str, name: str) -> str:
    src = path.read_text(encoding="utf-8")
    tree = ast.parse(src)
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and node.name == cls:
            for f in node.body:
                if isinstance(f, (ast.FunctionDef, ast.AsyncFunctionDef)) and f.name == name:
                    return ast.get_source_segment(src, f)
    raise AssertionError(f"{path.name}: {cls}.{name} 없음")


def test_6_call_sites_use_shared_picker():
    root = Path(_ROOT)
    cases = [
        (root / "main.py", "MainWindow", "_pick_presputter_recipe"),
        (root / "runtime" / "chamber_runtime.py", "ChamberRuntime", "_aopen_file"),
        (root / "runtime" / "plasma_cleaning_runtime.py", "PlasmaCleaningRuntime", "_aopen_file"),
    ]
    for path, cls, name in cases:
        body = _func_src(path, cls, name)
        assert "await pick_open_file(" in body, (path.name, name)
        assert "QFileDialog(" not in body and "WA_DeleteOnClose" not in body, (path.name, name)
        assert "from util.file_pick import pick_open_file" in path.read_text(encoding="utf-8")

    # 저장소(git 이 추적하는 .py, tests 제외)에서 QFileDialog 를 직접 만드는 곳은 util/file_pick.py 하나뿐이다
    hits = []
    for rel in _tracked_py(root):
        if rel.startswith("tests/") or rel == "util/file_pick.py":
            continue
        s = (root / rel).read_text(encoding="utf-8", errors="replace")
        if "QFileDialog(" in s:
            hits.append(rel)
    assert hits == []


# ───────────────────────── 7 ─────────────────────────
def test_7_call_sites_behave_as_before(monkeypatch, legacy):
    """실제 호출부 3곳을 그대로 불러 선택·취소 결과가 기존과 같은지(선택 → 경로, 취소 → 변경 없음)."""
    monkeypatch.setattr(fp, "_mouse_buttons_down", lambda: False)
    from runtime.chamber_runtime import ChamberRuntime
    from runtime.plasma_cleaning_runtime import PlasmaCleaningRuntime
    pick_presputter = _load_method(Path(_ROOT) / "main.py", "MainWindow", "_pick_presputter_recipe",
                                   {"os": os, "pick_open_file": fp.pick_open_file})

    tmp = _tmp_tree()
    target = tmp / "a.csv"
    parent = QWidget()
    got, calls = {}, []

    async def _answer(where: QWidget, path=None):
        dlg = await _wait_dialog(where)
        if path is None:
            dlg.reject()
        else:
            dlg.findChild(QLineEdit, "fileNameEdit").setText(Path(path).as_posix())
            dlg.accept()

    class _RT:
        recipe_path = str(tmp / "old.csv")

        def set_recipe_path(self, p):
            calls.append(("set_recipe_path", p))

    async def _main():
        # 챔버 _aopen_file
        c = ChamberRuntime.__new__(ChamberRuntime)
        c._has_ui = lambda: True
        c._parent_widget = lambda: parent
        c.append_log = lambda *a, **k: None
        ans = asyncio.ensure_future(_answer(parent, target))
        got["chamber"] = await c._aopen_file(caption="t", start_dir=str(tmp),
                                            name_filter="CSV Files (*.csv);;All Files (*.*)")
        await ans

        # 플라즈마 클리닝 _aopen_file (취소)
        p = PlasmaCleaningRuntime.__new__(PlasmaCleaningRuntime)
        p._has_ui = lambda: True
        p._parent_widget = lambda: parent
        ans = asyncio.ensure_future(_answer(parent, None))
        got["pc_cancel"] = await p._aopen_file(caption="t", start_dir=str(tmp),
                                              name_filter="CSV Files (*.csv);;All Files (*)")
        await ans
        ans = asyncio.ensure_future(_answer(parent, target))
        got["pc"] = await p._aopen_file(caption="t", start_dir=str(tmp),
                                       name_filter="CSV Files (*.csv);;All Files (*)")
        await ans

        # main.py Pre-Sputter 레시피 — self 가 다이얼로그 부모이므로 QWidget 하나를 self 로 쓴다
        me = QWidget()
        me._update_presputter_recipe_cache = lambda ch, path: calls.append(("cache", ch, path))
        me._save_presputter_recipe_path = lambda ch, path: calls.append(("save", ch, path))
        me._broadcast_log = lambda src, msg: calls.append(("log", src, msg))
        me._refresh_presputter_ui = lambda: calls.append(("refresh",))
        ans = asyncio.ensure_future(_answer(me, None))                # 취소 → 아무것도 안 바뀜
        await pick_presputter(me, 2, _RT())
        await ans
        got["calls_after_cancel"] = list(calls)
        ans = asyncio.ensure_future(_answer(me, target))              # 선택 → 기존과 같은 후처리
        await pick_presputter(me, 2, _RT())
        await ans
        got["all_deleted"] = await _wait_until(
            lambda: not parent.findChildren(QFileDialog) and not me.findChildren(QFileDialog))

    _run(_main)
    assert got["chamber"] and os.path.samefile(got["chamber"], target)
    assert got["pc_cancel"] == "" and got["pc"] and os.path.samefile(got["pc"], target)
    assert got["calls_after_cancel"] == []
    names = [c[0] for c in calls]
    assert names == ["set_recipe_path", "cache", "save", "log", "refresh"]
    assert os.path.samefile(calls[0][1], target)
    assert calls[3][1] == "Auto" and calls[3][2].startswith("PreSputter CH2 레시피 지정: ")
    assert got["all_deleted"] is True


# ═════════════════════════ 별도 프로세스 방식 ═════════════════════════
import json                                                       # noqa: E402
import time                                                       # noqa: E402

# 가짜 헬퍼: 실제 헬퍼와 같은 인자를 받고, caption 으로 동작을 고른다.
#   ok:<경로> → 결과 ok / cancel → 결과 cancel / crash → 결과 없이 종료 코드 3 / hang → 계속 대기 /
#   slow:<초>:<경로> → 그만큼 기다린 뒤 ok
_FAKE_HELPER = r'''
import json, os, sys, time
a = sys.argv[1:]
def arg(name):
    for i, t in enumerate(a):
        if t.startswith(name + "="):
            return t.split("=", 1)[1]
        if t == name and i + 1 < len(a):
            return a[i + 1]
    return ""
cap, res = arg("--caption"), arg("--result")
with open(res + ".args.json", "w", encoding="utf-8") as f:
    json.dump(a, f, ensure_ascii=False)
def write(d):
    with open(res + ".tmp", "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False)
    os.replace(res + ".tmp", res)
if cap.startswith("ok:"):
    write({"path": cap[3:], "status": "ok", "error": ""})
elif cap == "cancel":
    write({"path": "", "status": "cancel", "error": ""})
elif cap == "crash":
    sys.exit(3)
elif cap == "hang":
    time.sleep(120)
elif cap.startswith("slow:"):
    _, sec, path = cap.split(":", 2)
    time.sleep(float(sec))
    write({"path": path, "status": "ok", "error": ""})
'''


@pytest.fixture
def fake_helper(monkeypatch, tmp_path):
    """프로세스 방식 + 가짜 헬퍼. 결과 폴더는 tmp_path(테스트 뒤 남은 헬퍼는 정리)."""
    script = tmp_path / "fake_helper.py"
    script.write_text(_FAKE_HELPER, encoding="utf-8")
    rdir = tmp_path / "results"
    monkeypatch.setattr(fp, "process_mode_enabled", lambda: True)
    monkeypatch.setattr(fp, "_helper_base_command", lambda: [sys.executable, str(script)])
    monkeypatch.setattr(fp, "_result_dir", lambda: str(rdir))
    yield rdir
    fp.shutdown_file_pickers()


def _no_qfiledialog(monkeypatch):
    """메인 프로세스에서 QFileDialog 를 만들면 실패하게 한다."""
    class _Boom:
        def __init__(self, *a, **k):
            raise AssertionError("메인 프로세스에서 QFileDialog 생성")
    monkeypatch.setattr(fp, "QFileDialog", _Boom)


def _run_plain(coro_fn):
    return _run(coro_fn)


# ───────────────────────── 8 ─────────────────────────
def test_8_helper_mode_uses_safe_dialog_and_writes_result(tmp_path):
    """헬퍼 본체를 이 프로세스에서 그대로 돌려 창 옵션과 결과 파일을 확인한다(창은 QTimer 로 조작)."""
    tdir = _tmp_tree()
    target = tdir / "a.csv"
    seen = {}

    def _drive(accept: bool):
        def _tick():
            dlg = next((w for w in QApplication.topLevelWidgets()
                        if isinstance(w, QFileDialog) and w.isVisible()), None)
            if dlg is None:
                return QTimer.singleShot(20, _tick)
            seen["native_off"] = dlg.testOption(QFileDialog.Option.DontUseNativeDialog)
            seen["readonly"] = dlg.testOption(QFileDialog.Option.ReadOnly)
            seen["model_ro"] = dlg.findChild(QFileSystemModel).isReadOnly()
            seen["on_top"] = bool(dlg.windowFlags() & Qt.WindowType.WindowStaysOnTopHint)
            seen["views"] = [(v.objectName(), v.dragDropMode(), v.dragEnabled(), v.acceptDrops(),
                              v.viewport().acceptDrops()) for v in dlg.findChildren(QAbstractItemView)]
            seen["dir"] = dlg.directory().absolutePath()
            if accept:
                dlg.findChild(QLineEdit, "fileNameEdit").setText(target.as_posix())
                dlg.accept()
            else:
                dlg.reject()
        QTimer.singleShot(20, _tick)

    out = tmp_path / "r.json"
    _drive(True)
    rc = fp.run_pick_file_mode([fp.PICK_FILE_FLAG, "--caption", "t", "--start-dir", str(tdir),
                                "--filter", "CSV Files (*.csv)", "--result", str(out),
                                "--geometry", "100,100,1200,800", "--timeout", "30"])
    assert rc == 0
    res = json.loads(out.read_text(encoding="utf-8"))
    assert res["status"] == "ok" and os.path.samefile(res["path"], target)
    assert not (tmp_path / "r.json.tmp").exists()                 # tmp → os.replace
    assert seen["native_off"] is True and seen["readonly"] is True and seen["model_ro"] is True
    assert seen["on_top"] is True
    assert os.path.samefile(seen["dir"], tdir)                    # 시작 폴더는 헬퍼가 적용
    assert {"listView", "treeView", "sidebar"} <= {n for n, *_ in seen["views"]}
    for name, mode, drag, acc, vp_acc in seen["views"]:
        assert mode == QAbstractItemView.DragDropMode.NoDragDrop, name
        assert drag is False and acc is False and vp_acc is False, name

    out2 = tmp_path / "r2.json"
    _drive(False)
    rc = fp.run_pick_file_mode([fp.PICK_FILE_FLAG, "--caption", "t", "--start-dir", str(tdir / "없는폴더"),
                                "--result", str(out2), "--timeout", "30"])
    assert rc == 0
    assert json.loads(out2.read_text(encoding="utf-8")) == {"path": "", "status": "cancel", "error": ""}


def test_8b_helper_accepts_negative_geometry_and_reports_bad_args(tmp_path):
    """최대화된 메인 창(-8,-8,…)·왼쪽/위 모니터의 음수 좌표에서도 헬퍼가 창을 띄운다(리뷰 지적 — 예전 형식이면
    argparse 가 값을 옵션으로 읽어 창도 못 띄우고 종료 코드 2). 인자 해석 실패는 오류 결과로 남긴다."""
    tdir = _tmp_tree()
    shown = {}

    def _tick():
        dlg = next((w for w in QApplication.topLevelWidgets()
                    if isinstance(w, QFileDialog) and w.isVisible()), None)
        if dlg is None:
            return QTimer.singleShot(20, _tick)
        shown["pos"] = (dlg.x(), dlg.y())
        dlg.reject()
    QTimer.singleShot(20, _tick)
    out = tmp_path / "neg.json"
    rc = fp.run_pick_file_mode([fp.PICK_FILE_FLAG, "--caption=-시작이 대시인 제목", f"--start-dir={tdir}",
                                "--geometry=-8,-8,1936,1056", f"--result={out}", "--timeout=30"])
    assert rc == 0 and shown
    assert json.loads(out.read_text(encoding="utf-8"))["status"] == "cancel"

    bad = tmp_path / "bad.json"
    rc = fp.run_pick_file_mode([fp.PICK_FILE_FLAG, f"--result={bad}", "--timeout=abc"])
    assert rc == 2
    res = json.loads(bad.read_text(encoding="utf-8"))
    assert res["status"] == "error" and "SystemExit" in res["error"]


# ───────────────────────── 9 ─────────────────────────
def test_9a_select_and_cancel(fake_helper, monkeypatch):
    _no_qfiledialog(monkeypatch)
    logs = []
    parent = QWidget()
    parent.setGeometry(100, 100, 800, 600)

    async def _main():
        a = await fp.pick_open_file(parent, "ok:\\\\NAS\\share\\레시피 1.csv", "\\\\NAS\\share\\",
                                    "CSV Files (*.csv);;All Files (*)", log=logs.append)
        b = await fp.pick_open_file(parent, "cancel", "", log=logs.append)
        return a, b

    a, b = _run(_main)
    assert a == "\\\\NAS\\share\\레시피 1.csv"
    assert b == ""
    assert logs == ["파일 선택 창 여는 중", "파일 선택 창 여는 중"]
    assert list(fake_helper.glob("*.json")) == [] or all(p.name.endswith(".args.json")
                                                         for p in fake_helper.glob("*.json"))
    # 인자는 "--옵션=값" 한 토큰씩, 문자열 그대로(끝 역슬래시·한글·세미콜론·괄호 포함) 전달된다
    all_args = [json.loads(p.read_text(encoding="utf-8")) for p in fake_helper.glob("*.args.json")]
    for args in all_args:
        assert args[0] == fp.PICK_FILE_FLAG
        assert all(t.startswith("--") and "=" in t for t in args[1:]), args
        got = dict(t[2:].split("=", 1) for t in args[1:])
        assert got["parent-pid"] == str(os.getpid()) and got["timeout"] == "600"
    starts = {dict(t[2:].split("=", 1) for t in a[1:])["start-dir"] for a in all_args}
    filters = {dict(t[2:].split("=", 1) for t in a[1:])["filter"] for a in all_args}
    geoms = {dict(t[2:].split("=", 1) for t in a[1:])["geometry"] for a in all_args}
    assert "\\\\NAS\\share\\" in starts
    assert "CSV Files (*.csv);;All Files (*)" in filters
    assert any(g.count(",") == 3 for g in geoms)


def test_9b_crash_is_cancel_with_log(fake_helper, monkeypatch):
    logs = []

    async def _main():
        return await fp.pick_open_file(None, "crash", "", log=logs.append)

    assert _run(_main) == ""
    assert logs[0] == "파일 선택 창 여는 중"
    assert logs[1] == "파일 선택 창이 결과 없이 종료됨(종료 코드 3) → 취소로 처리"

    # 헬퍼가 예외로 죽으면 stderr 마지막 줄이 로그에 남는다(원인 추적)
    monkeypatch.setattr(fp, "_helper_base_command",
                        lambda: [sys.executable, "-c", "raise RuntimeError('Qt 플랫폼 플러그인 없음')"])
    logs.clear()
    assert _run(_main) == ""
    assert logs[1].startswith("파일 선택 창이 결과 없이 종료됨(종료 코드 1) — ")
    assert "RuntimeError: Qt 플랫폼 플러그인 없음" in logs[1] and logs[1].endswith("→ 취소로 처리")
    assert list(fake_helper.glob("*.err")) == []                  # 정리됨


def test_9c_timeout_kills_helper(fake_helper, monkeypatch):
    from lib import config_common as cfgc
    monkeypatch.setattr(cfgc, "FILE_PICKER_TIMEOUT_S", 0.8, raising=False)
    logs, procs = [], []

    async def _main():
        t = asyncio.ensure_future(fp.pick_open_file(None, "hang", "", log=logs.append))
        await _wait_until(lambda: "hang" in fp._ACTIVE)
        procs.append(fp._ACTIVE["hang"])
        return await t

    t0 = time.monotonic()
    assert _run(_main) == ""
    assert time.monotonic() - t0 < 5.0
    assert procs[0].wait(timeout=5) is not None                   # 끝났다(종료됨)
    assert logs[-1] == "파일 선택 창이 0.8초 동안 응답이 없어 닫았습니다 → 취소로 처리"
    assert "hang" not in fp._ACTIVE


def test_9d_duplicate_open_is_ignored(fake_helper):
    logs = []
    got = {}

    async def _main():
        t1 = asyncio.ensure_future(fp.pick_open_file(None, "slow:1.0:C:/x/a.csv", "", log=logs.append))
        await _wait_until(lambda: fp.is_picker_open("slow:1.0:C:/x/a.csv"))
        got["dup"] = await fp.pick_open_file(None, "slow:1.0:C:/x/a.csv", "", log=logs.append)
        got["first"] = await t1
        got["after"] = await fp.pick_open_file(None, "cancel", "", log=logs.append)   # 다른 호출부는 영향 없음

    _run(_main)
    assert got["dup"] is None
    assert got["first"] == "C:/x/a.csv"
    assert got["after"] == ""
    assert logs.count("이미 파일 선택 창이 열려 있습니다") == 1
    assert logs.count("파일 선택 창 여는 중") == 2


def test_9e_shutdown_and_task_cancel_kill_helpers(fake_helper):
    procs = {}

    async def _main():
        t1 = asyncio.ensure_future(fp.pick_open_file(None, "hang", ""))
        t2 = asyncio.ensure_future(fp.pick_open_file(None, "slow:60:C:/a.csv", ""))
        await _wait_until(lambda: "hang" in fp._ACTIVE and "slow:60:C:/a.csv" in fp._ACTIVE)
        procs.update(fp._ACTIVE)
        fp.shutdown_file_pickers()                                # 메인 프로그램 종료 시 정리
        assert all(p.wait(timeout=5) is not None for p in procs.values())
        # 대기 중이던 코루틴은 '결과 없이 종료' → 취소로 끝난다
        r = await asyncio.wait_for(asyncio.gather(t1, t2), 5)
        assert r == ["", ""]
        # 코루틴 취소(CancelledError)도 헬퍼를 끝낸다
        t3 = asyncio.ensure_future(fp.pick_open_file(None, "hang", ""))
        await _wait_until(lambda: "hang" in fp._ACTIVE)
        p3 = fp._ACTIVE["hang"]
        t3.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t3
        assert p3.wait(timeout=5) is not None
        assert fp._ACTIVE == {}

    _run(_main)


# ───────────────────────── 10 ─────────────────────────
def test_10_loop_keeps_running_while_helper_open(fake_helper, monkeypatch):
    """헬퍼가 떠 있는 2초 동안 메인 루프 틱 간격이 벌어지지 않는다. 시작 폴더(존재하지 않는 UNC)도 건드리지 않는다."""
    _no_qfiledialog(monkeypatch)
    touched = []
    real_isdir, real_exists = os.path.isdir, os.path.exists
    monkeypatch.setattr(os.path, "isdir", lambda p: touched.append(p) or real_isdir(p))
    monkeypatch.setattr(os.path, "exists", lambda p: touched.append(p) or real_exists(p))
    gaps = []

    async def _main():
        t = asyncio.ensure_future(fp.pick_open_file(None, "slow:2.0:C:/x.csv", r"\\NO_SUCH_NAS_12345\share"))
        last = time.monotonic()
        while not t.done():
            await asyncio.sleep(0.02)
            now = time.monotonic()
            gaps.append(now - last)
            last = now
        return await t

    assert _run(_main) == "C:/x.csv"
    assert len(gaps) > 30
    assert max(gaps) < 0.3, max(gaps)
    assert not any("NO_SUCH_NAS" in str(p) for p in touched), touched


# ───────────────────────── 11 ─────────────────────────
def test_11_real_main_py_pick_file_round_trip(tmp_path):
    """실제 main.py --pick-file (개발 실행 방식 그대로). 헬퍼 자체 상한 시간(1.5초)으로 창이 닫혀 cancel 결과를 쓴다.
    무거운 초기화(설정 로드·로그 파일·장비) 전에 분기하므로 빨리 끝난다."""
    out = tmp_path / "r.json"
    env = dict(os.environ, QT_QPA_PLATFORM="offscreen")
    cmd = fp._helper_base_command() + [fp.PICK_FILE_FLAG, "--caption", "CH2 프로세스 리스트 파일 선택",
                                       "--start-dir", str(tmp_path), "--filter", "CSV Files (*.csv)",
                                       "--result", str(out), "--timeout", "1.5",
                                       "--parent-pid", str(os.getpid())]
    t0 = time.monotonic()
    p = subprocess.run(cmd, env=env, timeout=60, capture_output=True)
    assert p.returncode == 0, p.stderr.decode("utf-8", "replace")
    assert json.loads(out.read_text(encoding="utf-8")) == {"path": "", "status": "cancel", "error": ""}
    assert time.monotonic() - t0 < 30
    # 메인 프로그램 초기화 흔적(설정 검사 로그 등)이 stdout/stderr 에 없다
    assert b"settings.json" not in p.stdout + p.stderr


# ───────────────────────── 12 ─────────────────────────
def test_12_call_sites_in_process_mode(fake_helper, monkeypatch, tmp_path):
    _no_qfiledialog(monkeypatch)
    from runtime.chamber_runtime import ChamberRuntime
    from runtime.plasma_cleaning_runtime import PlasmaCleaningRuntime
    pick_presputter = _load_method(Path(_ROOT) / "main.py", "MainWindow", "_pick_presputter_recipe",
                                   {"os": os, "pick_open_file": fp.pick_open_file})
    target = "C:/recipes/a.csv"
    logs, calls = [], []

    class _RT:
        recipe_path = r"\\NAS\share\old.csv"

        def set_recipe_path(self, p):
            calls.append(("set_recipe_path", p))

    async def _main():
        c = ChamberRuntime.__new__(ChamberRuntime)
        c._has_ui = lambda: True
        c._parent_widget = lambda: None
        c.append_log = lambda s, m: logs.append((s, m))
        r1 = await c._aopen_file(caption=f"ok:{target}", start_dir="", name_filter="CSV Files (*.csv)")
        r2 = await c._aopen_file(caption="cancel", start_dir="", name_filter="CSV Files (*.csv)")

        p = PlasmaCleaningRuntime.__new__(PlasmaCleaningRuntime)
        p._has_ui = lambda: True
        p._parent_widget = lambda: None
        p.append_log = lambda s, m: logs.append((s, m))
        r3 = await p._aopen_file(caption=f"ok:{target}", start_dir="", name_filter="CSV Files (*.csv)")

        me = QWidget()
        me._update_presputter_recipe_cache = lambda ch, path: calls.append(("cache", ch, path))
        me._save_presputter_recipe_path = lambda ch, path: calls.append(("save", ch, path))
        me._broadcast_log = lambda src, msg: calls.append(("log", src, msg))
        me._refresh_presputter_ui = lambda: calls.append(("refresh",))
        monkeypatch.setattr(fp, "_helper_base_command",
                            lambda: [sys.executable, str(fake_helper.parent / "fake_helper.py"), "--caption", "cancel"])
        await pick_presputter(me, 2, _RT())                       # 헬퍼 취소 → 변경 없음(로그 '여는 중' 만)
        return r1, r2, r3

    r1, r2, r3 = _run(_main)
    assert r1 == target and r2 == "" and r3 == target
    assert ("File", "파일 선택 창 여는 중") in logs
    assert [c for c in calls if c[0] != "log"] == []
    assert calls == [("log", "Auto", "PreSputter CH2: 파일 선택 창 여는 중")]


# ───────────────────────── 13 ─────────────────────────
class _Cfg:
    def _get(self, name, default=None):
        return default


def _mk_chamber(tmp_path, picked):
    from runtime.chamber_runtime import ChamberRuntime
    c = ChamberRuntime.__new__(ChamberRuntime)
    c.ch = 2
    c.cfg = _Cfg()
    c.logs = []
    c.append_log = lambda s, m: c.logs.append((s, m))
    c._post_warning = lambda *a, **k: None
    c._update_ui_from_params = lambda p: None
    c.process_queue = [{"Process_name": "진행 중 공정"}]
    c.current_process_index = 0
    c._w_log = None
    c._last_process_list_dir = str(tmp_path)

    async def _aopen_file(*a, **k):
        return picked
    c._aopen_file = _aopen_file
    return c


def _recipe(tmp_path):
    p = tmp_path / "r.csv"
    p.write_text("Process_name,delay,shutter_delay,process_time,use_rf_pulse,rf_pulse_power,base_pressure,"
                 "working_pressure,Ar_flow\r\n공정A,,0,30,T,100,5e-6,3,20\r\n", encoding="utf-8-sig")
    return str(p)


def test_13a_chamber_busy_rejects_picked_recipe(tmp_path):
    path = _recipe(tmp_path)
    c = _mk_chamber(tmp_path, path)
    c._runner_state = "RUNNING"                                   # 창이 떠 있는 사이 로봇이 시작함
    asyncio.run(c._handle_process_list_clicked_async())
    assert c.process_queue == [{"Process_name": "진행 중 공정"}] and c.current_process_index == 0
    assert ("File", f"선택된 파일: {path}") in c.logs
    assert ("File", f"CH2 공정 진행 중이라 고른 레시피를 적용하지 않습니다: {path}") in c.logs

    # 읽는 동안 시작된 경우(적용 직전 재확인)
    from util import nas_io
    c2 = _mk_chamber(tmp_path, path)
    real = nas_io.run_nas

    async def _run_nas_then_busy(fn, *a, **k):
        r = await real(fn, *a, **k)
        c2._runner_cmd_start_enqueued = True
        return r
    import runtime.chamber_runtime as CR
    orig = CR.nas_io.run_nas
    CR.nas_io.run_nas = _run_nas_then_busy
    try:
        asyncio.run(c2._handle_process_list_clicked_async())
    finally:
        CR.nas_io.run_nas = orig
    assert c2.process_queue == [{"Process_name": "진행 중 공정"}]
    assert ("File", f"CH2 공정 진행 중이라 고른 레시피를 적용하지 않습니다: {path}") in c2.logs

    # 공정 중이 아니면 예전처럼 적용
    c3 = _mk_chamber(tmp_path, path)
    asyncio.run(c3._handle_process_list_clicked_async())
    assert [r["Process_name"] for r in c3.process_queue] == ["공정A"]
    assert ("File", "총 1개 공정 읽음.") in c3.logs


def test_13b_chamber_already_open_does_nothing(tmp_path):
    c = _mk_chamber(tmp_path, None)
    asyncio.run(c._handle_process_list_clicked_async())
    assert c.logs == []                                           # '파일 선택 취소' 도 남기지 않는다
    assert c.process_queue == [{"Process_name": "진행 중 공정"}]


def test_13c_pc_busy_rejects_picked_recipe(tmp_path, monkeypatch):
    from runtime.plasma_cleaning_runtime import PlasmaCleaningRuntime
    p = tmp_path / "pc.csv"
    p.write_text("#,time,rf_power,working_pressure,Ar_flow\r\nPC1,10m,100,3,20\r\n", encoding="utf-8-sig")
    monkeypatch.setattr(fp, "process_mode_enabled", lambda: True)

    def _mk(picked):
        pc = PlasmaCleaningRuntime.__new__(PlasmaCleaningRuntime)
        pc.logs, pc.applied = [], []
        pc.append_log = lambda s, m: pc.logs.append((s, m))
        pc._apply_recipe_row_to_ui = lambda row: pc.applied.append(row)
        pc._post_warning = lambda *a, **k: None
        pc._last_process_list_dir = r"\\NO_SUCH_NAS_12345\share"

        async def _aopen_file(*a, **k):
            pc.start_dir_seen = k.get("start_dir")
            return picked
        pc._aopen_file = _aopen_file
        return pc

    pc = _mk(str(p))
    pc._running = True
    asyncio.run(pc._handle_process_list_clicked_async())
    assert pc.applied == []
    assert ("File", f"Plasma Cleaning 진행 중이라 고른 레시피를 적용하지 않습니다: {p}") in pc.logs
    # 프로세스 방식이면 메인은 시작 폴더를 확인하지 않고 문자열 그대로 넘긴다
    assert pc.start_dir_seen == r"\\NO_SUCH_NAS_12345\share"
    assert not any("시작 폴더 없음" in m for _, m in pc.logs)

    pc2 = _mk(str(p))
    pc2._running = False
    asyncio.run(pc2._handle_process_list_clicked_async())
    assert len(pc2.applied) == 1 and pc2.applied[0]["#"] == "PC1"

    pc3 = _mk(None)                                               # 이미 열림 → 아무것도 안 함
    asyncio.run(pc3._handle_process_list_clicked_async())
    assert pc3.logs == [] and pc3.applied == []


# ───────────────────────── 14 ─────────────────────────
def test_14_unresponsive_start_dir_opens_quickly_with_marker(tmp_path, monkeypatch):
    """시작 폴더 확인이 3초 안에 끝나지 않으면(NAS 무응답) 기다리지 않고 로컬 홈 폴더로 창을 띄우고 제목에
    " — 시작 폴더 응답 없음" 을 붙인다. (예전: 확인이 끝날 때까지 수십 초 창이 안 떠서 다시 누르면 '이미 열려 있음')"""
    import threading
    real_isdir = os.path.isdir
    release = threading.Event()

    def _slow_isdir(p):
        if "NO_SUCH_NAS" in str(p):
            release.wait(30)               # 응답 없는 NAS 흉내
            return False
        return real_isdir(p)
    monkeypatch.setattr(os.path, "isdir", _slow_isdir)
    monkeypatch.setattr(fp, "START_DIR_CHECK_S", 0.5)
    seen = {}
    t0 = time.monotonic()

    def _tick():
        dlg = next((w for w in QApplication.topLevelWidgets()
                    if isinstance(w, QFileDialog) and w.isVisible()), None)
        if dlg is None:
            return QTimer.singleShot(20, _tick)
        seen["after"] = time.monotonic() - t0
        seen["title"] = dlg.windowTitle()
        seen["dir"] = dlg.directory().absolutePath()
        dlg.reject()
    QTimer.singleShot(20, _tick)
    out = tmp_path / "r.json"
    try:
        rc = fp.run_pick_file_mode([fp.PICK_FILE_FLAG, "--caption=CH1 프로세스 리스트 파일 선택",
                                    r"--start-dir=\\NO_SUCH_NAS_12345\share", f"--result={out}", "--timeout=30"])
    finally:
        release.set()
    assert rc == 0
    assert seen["after"] < 3.0, seen
    assert seen["title"] == "CH1 프로세스 리스트 파일 선택 — 시작 폴더 응답 없음"
    from PySide6.QtCore import QDir
    assert os.path.samefile(seen["dir"], QDir.homePath())          # Qt 마지막 방문 폴더(NAS)로 가지 않는다
    assert json.loads(out.read_text(encoding="utf-8"))["status"] == "cancel"

    # 없는 폴더(바로 실패)는 홈 폴더 + " — 시작 폴더 없음"
    seen.clear()
    QTimer.singleShot(20, _tick)
    rc = fp.run_pick_file_mode([fp.PICK_FILE_FLAG, "--caption=t", f"--start-dir={tmp_path / '없는폴더'}",
                                f"--result={tmp_path / 'r1.json'}", "--timeout=30"])
    assert rc == 0 and seen["title"] == "t — 시작 폴더 없음" and os.path.samefile(seen["dir"], QDir.homePath())

    # 있는 폴더는 예전처럼 그 폴더로, 제목 표시 없음
    tdir = _tmp_tree()
    seen.clear()
    QTimer.singleShot(20, _tick)
    rc = fp.run_pick_file_mode([fp.PICK_FILE_FLAG, "--caption=t", f"--start-dir={tdir}",
                                f"--result={tmp_path / 'r2.json'}", "--timeout=30"])
    assert rc == 0 and seen["title"] == "t" and os.path.samefile(seen["dir"], tdir)


def test_15_real_helper_exit_not_delayed_by_stuck_dir_check(tmp_path):
    """실제 헬퍼 프로세스: 시작 폴더 확인 스레드가 막혀 있어도(응답 없는 주소) hard_exit 때 함께 끝나
    종료가 늦어지지 않는다. (응답 없는 주소가 이 네트워크에서 바로 실패하면 더 빨리 끝날 뿐이다)"""
    out = tmp_path / "r.json"
    env = dict(os.environ, QT_QPA_PLATFORM="offscreen")
    cmd = fp._helper_base_command() + [fp.PICK_FILE_FLAG, "--caption=t", r"--start-dir=\\192.0.2.1\x",
                                       f"--result={out}", "--timeout=1"]
    t0 = time.monotonic()
    p = subprocess.run(cmd, env=env, timeout=60, capture_output=True)
    dt = time.monotonic() - t0
    assert p.returncode == 0, p.stderr.decode("utf-8", "replace")
    assert json.loads(out.read_text(encoding="utf-8"))["status"] == "cancel"
    assert dt < 12, dt                                            # 확인 3초 + 상한 1초 + 시작 — 21초 매달림을 기다리지 않음


def test_16_killed_helper_is_reaped_no_resource_warning(fake_helper, recwarn):
    """kill 한 헬퍼를 회수한다 — 'subprocess … is still running' ResourceWarning 없음(0aba01b -W default 경고)."""
    import gc
    import warnings
    warnings.simplefilter("always", ResourceWarning)
    procs = []

    async def _main():
        t = asyncio.ensure_future(fp.pick_open_file(None, "hang", ""))
        await _wait_until(lambda: "hang" in fp._ACTIVE)
        procs.append(fp._ACTIVE["hang"])
        t.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t
        await _wait_until(lambda: procs[0].returncode is not None, 5.0)

    _run(_main)
    assert procs[0].returncode is not None
    procs.clear()
    gc.collect()
    assert not [w for w in recwarn.list if "still running" in str(w.message)]


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
