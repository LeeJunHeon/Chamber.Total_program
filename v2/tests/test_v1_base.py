"""비교 기준(V1_BASE) 시험 — 골든·골든 도구·v1 main 사본(v2/tests/golden/v1_main)이 같은 v1 커밋(plan.V1_BASE)을 가리키는지,
v1 main 설정 변환이 오류 0 인지. 환경변수 V1_REPO(v1 저장소 폴더)가 있으면 그 v1 과 오류 표·설정 키·Recipe_Template 머리줄·
사본 파일을 비교해 다르면 실패한다(없으면 skip — v1 은 읽기만 하고 import 하지 않는다: runpy·ast·파일 읽기).
"""
import ast
import hashlib
import json
import os
import re
import runpy
import shutil
from pathlib import Path
from typing import List

import pytest

from v2.ch12 import errors as E
from v2.ch12 import recipe
from v2.ch12.params import ownership as own
from v2.ch12.spec import plan
from v2.ch12.spec import settings_v1facts as F
from v2.tools import convert_v1_config as C

V2 = Path(__file__).resolve().parents[1]
GOLDEN = V2 / "tests" / "golden"
V1_MAIN = GOLDEN / "v1_main"
TOOLS = V2 / "tools"
ERR_FIELDS = ("code", "title", "category", "client_action", "severity", "cause", "fix", "is_fallback")


# ───────────── 골든·도구·사본이 같은 기준 ─────────────
def _golden_bases() -> dict:
    out = {}
    for p in sorted(GOLDEN.rglob("*.json")):
        if V1_MAIN in p.parents:
            continue
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
        except (ValueError, UnicodeDecodeError):
            continue
        if isinstance(d, dict) and "v1_base" in d:
            out[p.relative_to(GOLDEN).as_posix()] = d["v1_base"]
    return out


def test_plan_v1_base_is_full_sha():
    assert re.fullmatch(r"[0-9a-f]{40}", plan.V1_BASE) and plan.V1_BASE == plan.V1_BASE_20261215


def test_goldens_v1_base_is_plan_v1_base():
    bases = _golden_bases()
    assert {"gas_step_levels.json", "process_combos.json", "recipe_check.json", "recipe_files.json"} <= set(bases)
    assert {k: v for k, v in bases.items() if v != plan.V1_BASE} == {}


def test_golden_tools_v1_base_is_plan_v1_base():
    found = {}
    for p in sorted(TOOLS.glob("v1golden_*.py")):
        for m in re.finditer(r'^V1_BASE\s*=\s*"([0-9a-f]+)"', p.read_text(encoding="utf-8"), re.M):
            found[p.name] = m.group(1)
    assert "v1golden_process_steps.py" in found
    assert {k: v for k, v in found.items() if v != plan.V1_BASE} == {}


def test_v1_main_copy_matches_source():
    src = json.loads((V1_MAIN / "SOURCE.json").read_text(encoding="utf-8"))
    assert src["v1_base"] == plan.V1_BASE
    files = {p.relative_to(V1_MAIN).as_posix() for p in V1_MAIN.rglob("*") if p.is_file() and p.name != "SOURCE.json"
             and "__pycache__" not in p.parts}
    assert files == set(src["files"])
    for rel, sha in src["files"].items():
        assert hashlib.sha256((V1_MAIN / rel).read_bytes()).hexdigest() == sha, rel


def test_v1_main_settings_convert_without_errors():
    res = C.convert(V1_MAIN / "config" / "settings.json", V1_MAIN)
    assert res.errors == [] and res.pending == []
    assert res.summary()["converted"] > 0


# ───────────── V1_REPO 와 비교 ─────────────
def _decl_names(path: Path) -> set:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    out = set()
    for n in tree.body:
        targets = n.targets if isinstance(n, ast.Assign) else [n.target] if isinstance(n, ast.AnnAssign) else []
        for t in targets:
            for x in (t.elts if isinstance(t, ast.Tuple) else [t]):
                if isinstance(x, ast.Name) and x.id.isupper():
                    out.add(x.id)
    return out


def compare_v1_repo(root: Path) -> List[str]:
    """v1 저장소 폴더와 v2 사실을 비교해 다른 점을 글로 돌려준다(같으면 빈 목록)."""
    diffs: List[str] = []
    # 1) 오류 표 — 코드 순서·필드 전부(v2 ERROR_REGISTRY, 사실표 settings_v1facts.ERRORS)
    reg = runpy.run_path(str(root / "errors" / "error_registry.py"))["ERROR_REGISTRY"]
    v1 = [{k: getattr(d, k) for k in ERR_FIELDS} for d in reg.values()]
    v2 = [dict(E.build_registry_snapshot()[c], code=c) for c in E.ERROR_REGISTRY]
    v2 = [{k: d[k] for k in ERR_FIELDS} for d in v2]
    if [d["code"] for d in v1] != [d["code"] for d in v2]:
        a, b = [d["code"] for d in v1], [d["code"] for d in v2]
        diffs.append(f"오류 코드 순서·목록 다름: v1 만 {sorted(set(a) - set(b))} · v2 만 {sorted(set(b) - set(a))}"
                     + ("" if set(a) != set(b) else " · 순서만 다름"))
    by2 = {d["code"]: d for d in v2}
    for d in v1:
        if d["code"] in by2 and d != by2[d["code"]]:
            diffs.append(f"오류 {d['code']} 필드 다름: " + ", ".join(k for k in ERR_FIELDS if d[k] != by2[d['code']][k]))
    facts = [(c, t, f) for c, t, f, _src in F.ERRORS]
    want = [(d["code"], d["title"], {k: d[k] for k in ERR_FIELDS[2:]}) for d in v1]
    if facts != want:
        diffs.append("settings_v1facts.ERRORS 가 v1 오류 표와 다름")
    # 2) 설정 키 — settings.json 키 경로 ↔ 사실표 KEYS, config 모듈 선언 이름 ↔ V1_DECLARED
    data = C._plain(C.read_json_v1(root / "config" / "settings.json"))
    # 사실표는 묶음 값 중 하위 키를 펼친 것(MFC_SCALE_FACTORS.1 등)도 담는다 — 펼친 묶음은 하위 키까지 같아야 한다
    kp = {k[0] for k in F.KEYS if not k[0].startswith("(code).")}
    paths = {f"{sec}.{k}" for sec, sd in data.items() for k in sd}
    split = {p.rsplit(".", 1)[0] for p in kp if p.count(".") == 2}
    paths |= {f"{sec}.{k}.{sub}" for sec, sd in data.items() for k, v in sd.items()
              if f"{sec}.{k}" in split and isinstance(v, dict) for sub in v}
    if paths != kp:
        diffs.append(f"settings.json 키 다름: v1 만 {sorted(paths - kp)[:10]} · 사실표만 {sorted(kp - paths)[:10]}")
    common = _decl_names(root / "lib" / "config_common.py")
    decl = set(own.V1_DECLARED["common"])
    if common != decl:
        diffs.append(f"common 선언 이름 다름: v1 만 {sorted(common - decl)[:10]} · V1_DECLARED 만 {sorted(decl - common)[:10]}")
    for sec in ("ch1", "ch2"):
        # 채널 모듈은 config_common 이름을 import * 로 받는다 — 채널 모듈에만 있는 이름은 V1_DECLARED 에 있어야 하고,
        # V1_DECLARED 의 채널 이름은 채널 모듈에 선언돼 있어야 한다(common 과 겹쳐 다시 선언한 이름도 있다)
        names = _decl_names(root / "lib" / f"config_{sec}.py")
        decl = set(own.V1_DECLARED[sec])
        only_v1, only_decl = (names - common) - decl, decl - names
        if only_v1 or only_decl:
            diffs.append(f"{sec} 선언 이름 다름: v1 만 {sorted(only_v1)[:10]} · V1_DECLARED 만 {sorted(only_decl)[:10]}")
    # 3) Recipe_Template 머리줄
    hdr = (root / "recipes" / "Recipe_Template.csv").read_text(encoding="utf-8-sig").splitlines()[0].split(",")
    if hdr != list(recipe.TEMPLATE_COLUMNS):
        diffs.append(f"Recipe_Template 머리줄 다름: v1 {len(hdr)}열 · v2 {len(recipe.TEMPLATE_COLUMNS)}열 · "
                     f"v1 만 {[c for c in hdr if c not in recipe.TEMPLATE_COLUMNS]} · "
                     f"v2 만 {[c for c in recipe.TEMPLATE_COLUMNS if c not in hdr]}")
    # 4) v1 main 사본(v2/tests/golden/v1_main)이 그 v1 파일과 같다
    src = json.loads((V1_MAIN / "SOURCE.json").read_text(encoding="utf-8"))
    for rel, sha in src["files"].items():
        p = root / rel
        if not p.is_file() or hashlib.sha256(p.read_bytes()).hexdigest() != sha:
            diffs.append(f"v1 main 사본 다름: {rel}")
    return diffs


@pytest.mark.skipif(not os.environ.get("V1_REPO"), reason="V1_REPO(v1 저장소 폴더)가 없으면 비교하지 않는다")
def test_v1_repo_same_as_v2_facts():
    root = Path(os.environ["V1_REPO"])
    assert root.is_dir(), root
    assert compare_v1_repo(root) == []


# ───────────── 비교 함수 자체(가짜 v1 저장소) ─────────────
_REG_HEAD = '''from dataclasses import dataclass

@dataclass(frozen=True)
class ErrorDefinition:
    code: str
    title: str
    category: str
    client_action: str
    severity: str
    cause: str
    fix: str
    is_fallback: bool = False

ERROR_REGISTRY = {}
'''


def _fake_v1(tmp_path: Path) -> Path:
    root = tmp_path / "v1repo"
    (root / "errors").mkdir(parents=True)
    (root / "lib").mkdir()
    (root / "recipes").mkdir()
    for rel in json.loads((V1_MAIN / "SOURCE.json").read_text(encoding="utf-8"))["files"]:
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(V1_MAIN / rel, root / rel)
    lines = [_REG_HEAD]
    for c, d in E.build_registry_snapshot().items():
        args = ", ".join(f"{k}={(c if k == 'code' else d[k])!r}" for k in ERR_FIELDS)
        lines.append(f"ERROR_REGISTRY[{c!r}] = ErrorDefinition({args})\n")
    (root / "errors" / "error_registry.py").write_text("".join(lines), encoding="utf-8")
    (root / "lib" / "config_common.py").write_text("".join(f"{n} = None\n" for n in own.V1_DECLARED["common"]),
                                                   encoding="utf-8")
    for ch in ("ch1", "ch2"):
        (root / "lib" / f"config_{ch}.py").write_text(
            "from .config_common import *\n" + "".join(f"{n} = None\n" for n in own.V1_DECLARED[ch]), encoding="utf-8")
    (root / "recipes" / "Recipe_Template.csv").write_text(",".join(recipe.TEMPLATE_COLUMNS) + "\n", encoding="utf-8-sig")
    return root


def test_compare_fake_repo_same(tmp_path):
    assert compare_v1_repo(_fake_v1(tmp_path)) == []


def _edit(p: Path, old: str, new: str, count: int = 1):
    s = p.read_text(encoding="utf-8-sig" if p.suffix == ".csv" else "utf-8")
    assert old in s, old
    p.write_text(s.replace(old, new, count), encoding="utf-8-sig" if p.suffix == ".csv" else "utf-8")


@pytest.mark.parametrize("change,expect", [
    (lambda r: _edit(r / "errors" / "error_registry.py", "title='Thickness 모드를 쓸 수 없는 채널'", "title='바뀐 제목'"),
     "오류 E849 필드 다름: title"),
    (lambda r: _edit(r / "errors" / "error_registry.py", "ERROR_REGISTRY['E849'] = ", "_unused = "),
     "오류 코드 순서·목록 다름"),
    (lambda r: _edit(r / "config" / "settings.json", '"common": {', '"common": {\n    "NEW_V1_KEY": 1,'),
     "settings.json 키 다름: v1 만 ['common.NEW_V1_KEY']"),
    (lambda r: _edit(r / "lib" / "config_common.py", "TURBO_OFF_ALERT_S = None\n", ""),
     "common 선언 이름 다름: v1 만 [] · V1_DECLARED 만 ['TURBO_OFF_ALERT_S']"),
    (lambda r: _edit(r / "lib" / "config_ch2.py", "from .config_common import *\n", "from .config_common import *\nNEW_CH2 = 1\n"),
     "ch2 선언 이름 다름: v1 만 ['NEW_CH2']"),
    (lambda r: _edit(r / "recipes" / "Recipe_Template.csv", ",use_thickness", ""),
     "Recipe_Template 머리줄 다름: v1 48열 · v2 49열"),
    (lambda r: _edit(r / "config" / "thickness_materials.json", "Aluminum", "Aluminium"),
     "v1 main 사본 다름: config/thickness_materials.json"),
])
def test_compare_fake_repo_detects(tmp_path, change, expect):
    root = _fake_v1(tmp_path)
    change(root)
    diffs = compare_v1_repo(root)
    assert any(d.startswith(expect) for d in diffs), diffs
