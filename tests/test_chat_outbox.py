# tests/test_chat_outbox.py
# -*- coding: utf-8 -*-
"""구글챗 전송 보관함(util/chat_outbox) — 실제 웹훅으로는 보내지 않는다(가짜 전송 함수 / 로컬 HTTP 서버)."""
import asyncio
import json
import os
import sys
import threading
import time
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from util import chat_outbox as CO  # noqa: E402

SECRET = "https://chat.googleapis.com/v1/spaces/AAAA/messages?key=SEKRITKEY123&token=TOPSECRETTOKEN"
SECRET_B = "https://chat.googleapis.com/v1/spaces/BBBB/messages?key=OTHERKEY&token=OTHERTOKEN"


@pytest.fixture(autouse=True)
def _fast_cfg(monkeypatch):
    from lib import config_common as cc
    for k, v in {"DEV_MODE": False, "CHAT_OUTBOX_ENABLED": True, "CHAT_OUTBOX_MIN_INTERVAL_S": 0.0,
                 "CHAT_OUTBOX_RETRY_MIN_S": 0.2, "CHAT_OUTBOX_RETRY_MAX_S": 0.8,
                 "CHAT_OUTBOX_HTTP_TIMEOUT_S": 2.0, "CHAT_OUTBOX_LATE_LABEL_S": 30,
                 "CHAT_OUTBOX_MAX_PENDING": 500, "CHAT_OUTBOX_MAX_AGE_S": 86400,
                 "LOG_SYNC_PAIRS": []}.items():
        monkeypatch.setattr(cc, k, v, raising=False)


class Sender:
    """조절 가능한 가짜 전송 함수."""

    def __init__(self):
        self.lock = threading.Lock()
        self.mode = "ok"            # ok / down / raise / block
        self.code_for = {}          # text 포함 문자열 → (status, retry_after, body)
        self.sent = []              # (url, payload)
        self.attempts = []          # (monotonic, url, payload)
        self.gate = threading.Event()
        self.threads = set()

    def __call__(self, url, body, timeout):
        pl = json.loads(body.decode("utf-8"))
        with self.lock:
            self.attempts.append((time.monotonic(), url, pl))
            self.threads.add(threading.current_thread().name)
            mode = self.mode
        txt = json.dumps(pl, ensure_ascii=False)
        for k, res in list(self.code_for.items()):
            if k in txt:
                st, ra, b = res
                return st, ra, b, f"HTTP {st}"
        if mode == "down":
            return None, None, "", f"URLError: <urlopen error timed out {url}>"
        if mode == "raise":
            raise OSError(f"connect failed to {url}")
        if mode == "block":
            self.gate.wait()
            return None, None, "", "timeout"
        with self.lock:
            self.sent.append((url, pl))
        return 200, None, "", ""


def _until(pred, t=5.0):
    end = time.monotonic() + t
    while time.monotonic() < end:
        if pred():
            return True
        time.sleep(0.01)
    return pred()


def _mk(tmp_path, sender=None, **kw):
    logs = []
    ob = CO.ChatOutbox(send_fn=sender or Sender(), out_dir=str(tmp_path / "ob"), log=logs.append, **kw)
    ob.start()
    return ob, logs


def _texts(sender):
    return [pl.get("text") for _, pl in sender.sent]


# ───────────────────────── 1 성공(로컬 HTTP 서버, 실제 http_send) ─────────────────────────
class _H(BaseHTTPRequestHandler):
    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(n).decode("utf-8"))
        srv = self.server
        srv.got.append((self.path, body))
        plan = srv.plan.pop(0) if srv.plan else (200, {}, b"{}")
        code, hdrs, data = plan
        self.send_response(code)
        for k, v in hdrs.items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass


@pytest.fixture
def server():
    srv = ThreadingHTTPServer(("127.0.0.1", 0), _H)
    srv.got, srv.plan = [], []
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    yield srv, f"http://127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()
    srv.server_close()


def test_1_success_via_local_http(tmp_path, server):
    srv, base = server
    ob, logs = _mk(tmp_path, sender=CO.http_send)
    ob.enqueue(base + "/hook?key=K&token=T", {"text": "안녕"}, source="CH1")
    assert _until(lambda: len(srv.got) == 1)
    assert srv.got[0][1] == {"text": "안녕"}
    assert _until(lambda: ob.pending_count() == 0)
    assert not (tmp_path / "ob" / CO.PENDING_FILE).exists()      # 바로 성공 → 디스크를 건드리지 않음
    assert logs == []
    ob.close(1.0)


# ───────────────────────── 2 실패 → 보관 → 백오프 → 복구 순서대로 ─────────────────────────
def test_2_fail_keep_backoff_recover_in_order(tmp_path):
    s = Sender()
    s.mode = "down"
    ob, logs = _mk(tmp_path, s)
    for i in range(3):
        ob.enqueue(SECRET, {"text": f"m{i}"}, source="ChatNotifier_CH2", urgent=(i == 0))
    assert _until(lambda: any("실패 시작" in l for l in logs))
    assert _until(lambda: len(s.attempts) >= 4, 6)
    gaps = [b[0] - a[0] for a, b in zip(s.attempts[1:], s.attempts[2:])]
    assert all(g >= 0.15 for g in gaps), gaps                     # 재시도는 백오프 간격으로
    assert all(pl["text"] == "m0" for _, _, pl in s.attempts)    # 맨 앞 메시지만 반복 시도
    st = list(ob.status().values())[0]
    assert st["failing"] and st["pending"] == 3
    p = tmp_path / "ob" / CO.PENDING_FILE
    assert _until(lambda: p.exists() and len(p.read_text(encoding="utf-8").splitlines()) == 3)
    s.mode = "ok"
    assert _until(lambda: len(s.sent) == 3, 5)
    assert _texts(s) == ["m0", "m1", "m2"]
    assert _until(lambda: not p.exists())
    assert any("구글챗 복구" in l and "밀린 3건" in l for l in logs), logs
    assert not list(ob.status().values())[0]["failing"]
    ob.close(1.0)


def test_2b_backoff_doubles_to_max(tmp_path):
    s = Sender()
    s.mode = "down"
    ob, _ = _mk(tmp_path, s)
    ob.enqueue(SECRET, {"text": "x"}, source="A")
    assert _until(lambda: len(s.attempts) >= 5, 8)
    t = [a[0] for a in s.attempts]
    g = [b - a for a, b in zip(t, t[1:])]
    # 0.2 → 0.4 → 0.8(상한) → 0.8 — 부하가 있어도 넉넉한 범위로
    assert 0.15 <= g[0] < 0.6 and 0.35 <= g[1] < 0.9 and 0.7 <= g[2] < 1.4 and 0.7 <= g[3] < 1.4, g
    assert g[1] > g[0] * 1.5
    ob.close(0.5)


# ───────────────────────── 3 429 Retry-After ─────────────────────────
def test_3_429_retry_after(tmp_path, server, monkeypatch):
    from lib import config_common as cc
    monkeypatch.setattr(cc, "CHAT_OUTBOX_RETRY_MIN_S", 30)        # 백오프만이면 30초 — Retry-After(1초)를 따라야 함
    monkeypatch.setattr(cc, "CHAT_OUTBOX_RETRY_MAX_S", 300)
    srv, base = server
    srv.plan = [(429, {"Retry-After": "1"}, b"rate"), (200, {}, b"{}")]
    ob, logs = _mk(tmp_path, sender=CO.http_send)
    t0 = time.monotonic()
    ob.enqueue(base + "/h", {"text": "r"}, source="X")
    assert _until(lambda: len(srv.got) == 2, 5)
    assert 0.8 <= time.monotonic() - t0 < 4
    assert _until(lambda: ob.pending_count() == 0)
    ob.close(1.0)


# ───────────────────────── 4 404 는 1건만 버리고 다음 진행 ─────────────────────────
def test_4_404_drops_one_and_continues(tmp_path, server):
    srv, base = server
    srv.plan = [(404, {}, ("not found " + SECRET).encode()), (200, {}, b"{}"), (404, {}, b"x"), (200, {}, b"{}")]
    ob, logs = _mk(tmp_path, sender=CO.http_send)
    url = base + "/h?key=ABCKEY&token=XYZTOKEN"
    for i in range(4):
        ob.enqueue(url, {"text": f"n{i}"}, source="Monitor_CH1")
    assert _until(lambda: len(srv.got) == 4)
    assert _until(lambda: ob.pending_count() == 0)
    bad = [l for l in logs if "HTTP 404" in l]
    assert len(bad) == 1 and "1건 버림" in bad[0], logs          # 같은 방·같은 코드는 10분에 1번
    assert not any("실패 시작" in l for l in logs)
    for l in logs:
        assert "ABCKEY" not in l and "XYZTOKEN" not in l and "SEKRITKEY123" not in l and "127.0.0.1" not in l
    ob.close(1.0)


# ───────────────────────── 5 방별 독립 ─────────────────────────
def test_5_rooms_independent(tmp_path):
    s = Sender()
    s.code_for = {}
    ob, logs = _mk(tmp_path, s)
    real = s.__call__

    def per_room(url, body, timeout):
        if url == SECRET:
            with s.lock:
                s.attempts.append((time.monotonic(), url, json.loads(body)))
            return None, None, "", "URLError: down"
        return real(url, body, timeout)
    ob._send_fn = per_room
    ob.enqueue(SECRET, {"text": "a1"}, source="A")
    assert _until(lambda: any("실패 시작" in l for l in logs))
    for i in range(3):
        ob.enqueue(SECRET_B, {"text": f"b{i}"}, source="B")
    assert _until(lambda: len(s.sent) == 3)
    assert _texts(s) == ["b0", "b1", "b2"]
    st = {v["tag"]: v for v in ob.status().values()}
    assert st[CO.url_tag(SECRET)]["failing"] and st[CO.url_tag(SECRET)]["pending"] == 1
    assert not st[CO.url_tag(SECRET_B)]["failing"]
    ob.close(0.5)


# ───────────────────────── 6 실패 중 새 알림 → 10초 규칙 ─────────────────────────
def test_6_new_message_triggers_immediate_try(tmp_path, monkeypatch):
    from lib import config_common as cc
    monkeypatch.setattr(cc, "CHAT_OUTBOX_RETRY_MIN_S", 60)
    monkeypatch.setattr(cc, "CHAT_OUTBOX_RETRY_MAX_S", 300)
    monkeypatch.setattr(CO, "NEW_MSG_RETRY_GAP_S", 0.4)
    s = Sender()
    s.mode = "down"
    ob, logs = _mk(tmp_path, s)
    ob.enqueue(SECRET, {"text": "first"}, source="A")
    assert _until(lambda: len(s.attempts) == 1)
    ob.enqueue(SECRET, {"text": "too-soon"}, source="A")           # 마지막 시도 후 0.4초 전 → 기다림
    time.sleep(0.25)
    assert len(s.attempts) == 1
    time.sleep(0.3)
    s.mode = "ok"
    ob.enqueue(SECRET, {"text": "later"}, source="A")              # 0.4초 지남 → 바로 한 번 시도(가장 오래된 것부터)
    assert _until(lambda: len(s.sent) == 3, 2)
    assert _texts(s) == ["first", "too-soon", "later"]
    assert any("구글챗 복구" in l and "밀린 3건" in l for l in logs)
    ob.close(0.5)


# ───────────────────────── 7 보관 한도 ─────────────────────────
def test_7_limits_count_age_urgent_kept(tmp_path, monkeypatch):
    from lib import config_common as cc
    monkeypatch.setattr(cc, "CHAT_OUTBOX_MAX_PENDING", 5)
    monkeypatch.setattr(cc, "CHAT_OUTBOX_RETRY_MIN_S", 60)
    s = Sender()
    s.mode = "down"
    ob, logs = _mk(tmp_path, s)
    ob.enqueue(SECRET, {"text": "head"}, source="A")
    assert _until(lambda: len(s.attempts) == 1)
    for i in range(3):
        ob.enqueue(SECRET, {"text": f"urgent{i}"}, source="A", urgent=True)
    for i in range(6):
        ob.enqueue(SECRET, {"text": f"normal{i}"}, source="A")
    assert ob.pending_count() == 5
    ob2_texts = [m.payload["text"] for m in ob._rooms[SECRET].q]
    # 일반 알림이 오래된 것부터(실패해 맨 앞에 있던 head 포함) 빠지고 긴급은 모두 남는다
    assert ob2_texts == ["urgent0", "urgent1", "urgent2", "normal4", "normal5"], ob2_texts
    # 전부 긴급이면 가장 오래된 긴급부터
    for i in range(2):
        ob.enqueue(SECRET, {"text": f"urgentX{i}"}, source="A", urgent=True)
    q = [m.payload["text"] for m in ob._rooms[SECRET].q]
    assert q == ["urgent0", "urgent1", "urgent2", "urgentX0", "urgentX1"], q
    for i in range(1):
        ob.enqueue(SECRET, {"text": "urgentY"}, source="A", urgent=True)
    q = [m.payload["text"] for m in ob._rooms[SECRET].q]
    assert q == ["urgent1", "urgent2", "urgentX0", "urgentX1", "urgentY"], q   # 전부 긴급 → 가장 오래된 긴급부터
    s.mode = "ok"
    ob._rooms[SECRET].next_try = 0
    with ob._cv:
        ob._cv.notify_all()
    assert _until(lambda: len(s.sent) == 5, 3)
    assert "(보관 한도 초과로 생략된 알림 8건)" in s.sent[0][1]["text"]
    assert all("생략된 알림" not in pl["text"] for _, pl in s.sent[1:])   # 1회만
    ob.close(0.5)


def test_7b_max_age(tmp_path, monkeypatch):
    from lib import config_common as cc
    monkeypatch.setattr(cc, "CHAT_OUTBOX_MAX_AGE_S", 100)
    monkeypatch.setattr(cc, "CHAT_OUTBOX_RETRY_MIN_S", 60)
    clock = {"w": 1_000_000.0}
    s = Sender()
    s.mode = "down"
    ob, _ = _mk(tmp_path, s, wall=lambda: clock["w"])
    ob.enqueue(SECRET, {"text": "head"}, source="A")
    assert _until(lambda: len(s.attempts) == 1)
    ob.enqueue(SECRET, {"text": "old"}, source="A")
    clock["w"] += 150
    ob.enqueue(SECRET, {"text": "new"}, source="A")
    q = [m.payload["text"] for m in ob._rooms[SECRET].q]
    assert q == ["new"], q                               # 기간 넘은 것은 실패해 맨 앞에 있던 것도 버림
    assert ob._rooms[SECRET].dropped == 2
    ob.close(0.3)


# ───────────────────────── 8 지연 표시 ─────────────────────────
def test_8_late_label_text_cards_and_date(tmp_path):
    t_ev = datetime(2026, 12, 16, 16, 9, 45).timestamp()
    clock = {"w": t_ev}
    s = Sender()
    s.mode = "down"
    ob, _ = _mk(tmp_path, s, wall=lambda: clock["w"])
    card = {"cardsV2": [{"cardId": "c", "card": {"sections": [{"widgets": [{"textParagraph": {"text": "본문"}}]}]}}]}
    ob.enqueue(SECRET, {"text": "히터 이상"}, source="CH2", urgent=True)
    ob.enqueue(SECRET, card, source="CH2", urgent=True)
    assert _until(lambda: len(s.attempts) >= 1)
    assert not s.attempts[0][2]["text"].startswith("⏱")        # 바로 보낸 시도에는 표시 없음
    clock["w"] = t_ev + 40
    s.mode = "ok"
    ob._rooms[SECRET].next_try = 0
    with ob._cv:
        ob._cv.notify_all()
    assert _until(lambda: len(s.sent) == 2)
    assert s.sent[0][1]["text"].split("\n") == ["⏱ 지연 전송 — 발생 16:09:45", "히터 이상"]
    w = s.sent[1][1]["cardsV2"][0]["card"]["sections"][0]["widgets"]
    assert w[0] == {"textParagraph": {"text": "⏱ 지연 전송 — 발생 16:09:45"}} and w[1]["textParagraph"]["text"] == "본문"
    q0 = ob._rooms[SECRET]
    assert _until(lambda: not q0.q)        # 가짜 전송이 기록한 뒤 큐에서 내리기까지 잠깐 걸린다
    # 날짜가 바뀌면 날짜도
    s.mode = "down"
    clock["w"] = datetime(2026, 12, 16, 23, 59, 50).timestamp()
    ob.enqueue(SECRET, {"text": "자정 전"}, source="CH2")
    assert _until(lambda: any(a[2].get("text") == "자정 전" for a in s.attempts))
    clock["w"] = datetime(2026, 12, 17, 0, 1, 0).timestamp()
    s.mode = "ok"
    ob._rooms[SECRET].next_try = 0
    with ob._cv:
        ob._cv.notify_all()
    assert _until(lambda: len(s.sent) == 3)
    assert s.sent[2][1]["text"].startswith("⏱ 지연 전송 — 발생 2026-12-16 23:59:50\n")
    assert card["cardsV2"][0]["card"]["sections"][0]["widgets"][0]["textParagraph"]["text"] == "본문"   # 원본 불변
    ob.close(0.3)


# ───────────────────────── 9 파일 보관 ─────────────────────────
def test_9_restart_loads_and_sends_drops_old(tmp_path):
    d = tmp_path / "ob"
    d.mkdir()
    now = time.time()
    lines = [
        {"url": SECRET, "payload": {"text": "p1"}, "source": "CH1", "urgent": True, "t": now - 60},
        {"url": SECRET, "payload": {"text": "too-old"}, "source": "CH1", "urgent": False, "t": now - 90000},
        {"url": SECRET_B, "payload": {"text": "p2"}, "source": "CH2", "urgent": False, "t": now - 30},
    ]
    (d / CO.PENDING_FILE).write_text("\n".join(json.dumps(x) for x in lines) + "\n{broken\n", encoding="utf-8")
    s = Sender()
    ob, logs = _mk(tmp_path, s)
    assert any("2건 불러옴 / 오래되어 1건 버림" in l for l in logs), logs
    assert _until(lambda: len(s.sent) == 2)
    assert sorted(t.split("\n")[-1] for t in _texts(s)) == ["p1", "p2"]
    assert all(t.startswith("⏱ 지연 전송") for t in _texts(s))
    assert _until(lambda: not (d / CO.PENDING_FILE).exists())
    ob.close(0.5)


def test_9b_atomic_write_keeps_old_file_on_failure(tmp_path, monkeypatch):
    s = Sender()
    s.mode = "down"
    ob, _ = _mk(tmp_path, s)
    p = tmp_path / "ob" / CO.PENDING_FILE
    ob.enqueue(SECRET, {"text": "one"}, source="A")
    assert _until(lambda: p.exists())
    before = p.read_text(encoding="utf-8")
    real_replace = os.replace
    monkeypatch.setattr(CO.os, "replace", lambda a, b: (_ for _ in ()).throw(OSError("disk full")))
    ob.enqueue(SECRET, {"text": "two"}, source="A")
    time.sleep(0.3)
    assert p.read_text(encoding="utf-8") == before               # 쓰다 실패해도 기존 파일은 온전
    monkeypatch.setattr(CO.os, "replace", real_replace)
    ob.close(0.3)
    assert len(p.read_text(encoding="utf-8").splitlines()) == 2
    assert not list((tmp_path / "ob").glob("*.tmp"))


# ───────────────────────── 10 주소 노출 금지 ─────────────────────────
def test_10_no_url_in_logs_status_or_errors(tmp_path):
    s = Sender()
    s.mode = "raise"                                               # 예외 메시지에 주소가 섞여 나옴
    ob, logs = _mk(tmp_path, s)
    ob.enqueue(SECRET, {"text": "x"}, source="CH1")
    assert _until(lambda: any("실패 시작" in l for l in logs))
    s.code_for = {"y": (403, None, "forbidden " + SECRET)}
    ob.enqueue(SECRET_B, {"text": "y"}, source="CH2")
    assert _until(lambda: any("HTTP 403" in l for l in logs))
    blob = json.dumps(logs, ensure_ascii=False) + json.dumps(ob.status(), ensure_ascii=False)
    for secret in ("SEKRITKEY123", "TOPSECRETTOKEN", "OTHERKEY", "OTHERTOKEN", "spaces/AAAA", "chat.googleapis.com"):
        assert secret not in blob, (secret, blob)
    assert "CH1#" + CO.url_tag(SECRET) in blob
    assert "key=***" not in CO.mask("plain text") and "SEK" not in CO.mask("oops key=SEKRIT&x=1")
    ob.close(0.3)


# ───────────────────────── 11 DEV_MODE ─────────────────────────
def test_11_dev_mode_blocks(tmp_path, monkeypatch):
    from lib import config_common as cc
    monkeypatch.setattr(cc, "DEV_MODE", True)
    s = Sender()
    ob, _ = _mk(tmp_path, s)
    ob.enqueue(SECRET, {"text": "x"}, source="GDrive_CH1")
    time.sleep(0.2)
    assert s.attempts == [] and ob.pending_count() == 0
    ob.close(0.3)


# ───────────────────────── 12 enqueue 는 막히지 않음 ─────────────────────────
def test_12_enqueue_never_blocks_and_memory_bounded(tmp_path):
    s = Sender()
    s.mode = "block"                                               # 전송이 영원히 멈춤
    ob, _ = _mk(tmp_path, s)
    t0 = time.perf_counter()
    for i in range(1000):
        ob.enqueue(SECRET, {"text": f"m{i}"}, source="A")
    dt = time.perf_counter() - t0
    assert dt < 1.0, dt
    assert ob.pending_count() <= 500
    s.gate.set()
    ob.close(0.5)


# ───────────────────────── 13 기본 실행기(PLC I/O) 영향 없음 ─────────────────────────
def test_13_default_executor_untouched(tmp_path):
    s = Sender()
    s.mode = "block"
    ob, _ = _mk(tmp_path, s)
    for i in range(50):
        ob.enqueue(SECRET if i % 2 else SECRET_B, {"text": f"m{i}"}, source="A")
    assert _until(lambda: len(s.attempts) == 1)
    assert s.threads == {"ChatOutboxWorker"}                       # 전송은 전용 스레드에서만

    async def _main():
        from concurrent.futures import ThreadPoolExecutor
        loop = asyncio.get_running_loop()
        ex = ThreadPoolExecutor(max_workers=2, thread_name_prefix="AppIO")
        loop.set_default_executor(ex)
        t = time.monotonic()
        await asyncio.gather(*(asyncio.to_thread(time.sleep, 0.05) for _ in range(2)))
        took = time.monotonic() - t
        names = {t.name for t in threading.enumerate()}
        return took, names
    took, names = asyncio.run(_main())
    assert took < 0.5, took                                        # 2 스레드 풀이 모두 바로 쓰임
    assert len(s.attempts) == 1                                    # 전송은 여전히 전용 스레드 1개에서만 묶임
    s.gate.set()
    ob.close(0.5)


# ───────────────────────── 14 close ─────────────────────────
def test_14_close_when_down_saves_immediately(tmp_path):
    s = Sender()
    s.mode = "down"
    ob, _ = _mk(tmp_path, s)
    for i in range(3):
        ob.enqueue(SECRET, {"text": f"m{i}"}, source="A")
    assert _until(lambda: list(ob.status().values())[0]["failing"])
    n_before = len(s.attempts)
    t0 = time.monotonic()
    ob.close(3.0)
    assert time.monotonic() - t0 < 1.0                             # 끊긴 방은 시도하지 않고 바로 저장
    assert len(s.attempts) == n_before
    p = tmp_path / "ob" / CO.PENDING_FILE
    assert [json.loads(l)["payload"]["text"] for l in p.read_text(encoding="utf-8").splitlines()] == ["m0", "m1", "m2"]
    assert not ob.worker_alive()


def test_14b_close_respects_deadline_when_send_hangs(tmp_path):
    s = Sender()
    s.mode = "block"
    ob, _ = _mk(tmp_path, s)
    ob.enqueue(SECRET, {"text": "stuck"}, source="A")
    ob.enqueue(SECRET, {"text": "next"}, source="A")
    assert _until(lambda: len(s.attempts) == 1)
    t0 = time.monotonic()
    ob.close(0.5)
    assert time.monotonic() - t0 < 1.5
    p = tmp_path / "ob" / CO.PENDING_FILE
    assert [json.loads(l)["payload"]["text"] for l in p.read_text(encoding="utf-8").splitlines()] == ["stuck", "next"]
    ob.enqueue(SECRET, {"text": "after-close"}, source="A")        # 닫힌 뒤에는 무시(예외 없음)
    s.gate.set()


def test_14c_close_sends_remaining_when_up(tmp_path):
    s = Sender()
    ob, _ = _mk(tmp_path, s)
    for i in range(3):
        ob.enqueue(SECRET, {"text": f"m{i}"}, source="A")
    ob.close(2.0)
    assert _texts(s) == ["m0", "m1", "m2"]
    assert not (tmp_path / "ob" / CO.PENDING_FILE).exists()


# ───────────────────────── 15 워커가 죽지 않음 ─────────────────────────
def test_15_worker_survives_internal_error(tmp_path, monkeypatch):
    s = Sender()
    ob, logs = _mk(tmp_path, s)
    real = ob._handle_result
    calls = {"n": 0}

    def boom(*a):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("handler bug " + SECRET)
        return real(*a)
    monkeypatch.setattr(ob, "_handle_result", boom)
    ob.enqueue(SECRET, {"text": "a"}, source="A")
    assert _until(lambda: len(s.sent) == 2, 4)      # 첫 시도 결과 처리 중 오류 → 묶임을 풀고 다시 보냄(중복 1)
    assert ob.worker_alive()
    assert any("전송 스레드 오류" in l for l in logs)
    assert "SEKRITKEY123" not in json.dumps(logs, ensure_ascii=False)
    ob.close(0.5)


def test_15b_dead_worker_is_restarted_on_enqueue(tmp_path):
    s = Sender()
    ob, logs = _mk(tmp_path, s)
    with ob._cv:
        ob._thread = threading.Thread(target=lambda: None)          # 죽은 스레드 흉내
        ob._thread.start()
    ob._thread.join()
    ob.enqueue(SECRET, {"text": "z"}, source="A")
    assert _until(lambda: len(s.sent) == 1)
    assert any("다시 시작" in l for l in logs)
    ob.close(0.5)


# ───────────────────────── 16 synced 폴더 경고 ─────────────────────────
def test_16_warn_if_dir_inside_log_sync_src(tmp_path, monkeypatch):
    from lib import config_common as cc
    monkeypatch.setattr(cc, "LOG_SYNC_PAIRS", [[str(tmp_path), r"\\nas\x"]])
    ob, logs = _mk(tmp_path)
    assert any("LOG_SYNC_PAIRS" in l for l in logs)
    ob.close(0.2)


# ───────────────────────── 17 호출부 연결 ─────────────────────────
class _Rec:
    def __init__(self):
        self.calls = []

    def enqueue(self, url, payload, *, source="", urgent=False):
        self.calls.append((url, payload, source, urgent))


def test_17_notifier_monitor_gdrive_use_outbox(monkeypatch):
    rec = _Rec()
    CO._reset_for_tests(lambda: rec)
    import controller.chat_notifier as CN
    n = CN.ChatNotifier(webhook_url="http://127.0.0.1:9/x")
    n.setObjectName("ChatNotifier_CH2")
    n._defer = False
    n._post_card("히터 이상", "CH2", status="FAIL", urgent=True)
    assert rec.calls[-1][2:] == ("ChatNotifier_CH2", True)
    assert not n._pending
    # 루프 없이도(워커 스레드 등) 바로 보관함으로
    n._post_text("t")
    assert rec.calls[-1][1] == {"text": "t"}

    from controller.process_monitor import ProcessMonitor
    m = ProcessMonitor(ch=1, webhook_url="http://127.0.0.1:9/m", log_func=lambda *a: None)
    m._alert("가스 이탈")
    assert rec.calls[-1][1:] == ({"text": "가스 이탈"}, "Monitor_CH1", False)

    from util import gdrive_logger as GL
    th = threading.Thread(target=GL._send_arc_chat, args=(2, "P", 3, 4, "http://127.0.0.1:9/g"))
    th.start()
    th.join(2)
    assert rec.calls[-1][2] == "GDrive_CH2" and "Arc 경고" in rec.calls[-1][1]["text"]


def test_18_disabled_keeps_legacy_path(monkeypatch):
    from lib import config_common as cc
    monkeypatch.setattr(cc, "CHAT_OUTBOX_ENABLED", False)
    rec = _Rec()
    CO._reset_for_tests(lambda: rec)
    import controller.chat_notifier as CN

    async def _main():
        n = CN.ChatNotifier(webhook_url="http://127.0.0.1:9/x")
        n._defer = False
        seen = []

        async def _fake(pl, url):
            seen.append(pl)
        monkeypatch.setattr(n, "_post_async", _fake)
        n._post_text("legacy")
        assert len(n._pending) == 1
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        return seen
    seen = asyncio.run(_main())
    assert seen == [{"text": "legacy"}] and rec.calls == []
    from util import gdrive_logger as GL
    posted = []
    monkeypatch.setattr(GL.urllib.request, "urlopen", lambda req, timeout=5: posted.append(req.full_url))
    GL._send_arc_chat(1, "P", 1, 1, "http://127.0.0.1:9/g")
    assert posted == ["http://127.0.0.1:9/g"] and rec.calls == []


def test_19_notifier_memory_bounded_when_send_stuck(tmp_path, monkeypatch):
    """(test_leak_guards 4 의 보관함 판) 전송이 멈춘 채 카드 1000장 → 보관 ≤ CHAT_OUTBOX_MAX_PENDING."""
    s = Sender()
    s.mode = "block"
    ob = CO.ChatOutbox(send_fn=s, out_dir=str(tmp_path / "ob"), log=lambda m: None)
    CO._reset_for_tests(lambda: ob)
    import controller.chat_notifier as CN
    n = CN.ChatNotifier(webhook_url="http://127.0.0.1:9/x")
    n._defer = False
    t0 = time.perf_counter()
    for i in range(1000):
        n._post_card("t", subtitle=f"s{i}")
    assert time.perf_counter() - t0 < 2.0
    assert ob.pending_count() <= 500 and not n._pending
    s.gate.set()
    ob.close(0.5)


def test_20_main_wiring_order():
    """main.py: 보관함은 알림기보다 먼저 시작, 종료 때 chat_plc 포함 shutdown → outbox.close(3.0)(별도 스레드)
    → 기본 실행기 종료 순서."""
    from pathlib import Path
    src = Path(_ROOT, "main.py").read_text(encoding="utf-8")
    assert src.index("self._start_chat_outbox(self._loop)") < src.index('self.chat_host = _new_chat("HOST")')
    i6 = src.index("# 6) Chat notifier 종료")
    blk = src[i6:i6 + 2500]
    assert 'getattr(self, "chat_plc", None),' in blk
    assert "_ob.close, args=(3.0,)" in blk
    assert src.index("_ob.close, args=(3.0,)") < src.index("await _loop.shutdown_default_executor()")
    assert "ob.set_log(_outbox_log)" in src and "loop.call_soon_threadsafe(_system_log_append" in src


# ───────────────────────── 21~24 리뷰 반영 ─────────────────────────
def test_21_close_waits_min_interval_and_sends_all(tmp_path, monkeypatch):
    """종료 때 최소 간격(1초) 대기가 남은 시간보다 짧으면 기다렸다 보낸다(1건만 보내고 나머지를 파일로 넘기지 않음)."""
    from lib import config_common as cc
    monkeypatch.setattr(cc, "CHAT_OUTBOX_MIN_INTERVAL_S", 0.3)
    s = Sender()
    ob, _ = _mk(tmp_path, s)
    for i in range(3):
        ob.enqueue(SECRET, {"text": f"m{i}"}, source="A")
    t0 = time.monotonic()
    ob.close(2.0)
    assert _texts(s) == ["m0", "m1", "m2"] and time.monotonic() - t0 < 2.6
    assert not (tmp_path / "ob" / CO.PENDING_FILE).exists()


def test_22_drops_are_logged(tmp_path, monkeypatch):
    from lib import config_common as cc
    monkeypatch.setattr(cc, "CHAT_OUTBOX_MAX_PENDING", 2)
    monkeypatch.setattr(cc, "CHAT_OUTBOX_RETRY_MIN_S", 60)
    s = Sender()
    s.mode = "down"
    ob, logs = _mk(tmp_path, s)
    ob.enqueue(SECRET, {"text": "h"}, source="A")
    assert _until(lambda: len(s.attempts) == 1)
    for i in range(3):
        ob.enqueue(SECRET, {"text": f"u{i}"}, source="A", urgent=True)
    assert _until(lambda: any("보관 한도 초과" in l for l in logs))
    time.sleep(0.2)
    drops = [l for l in logs if "보관 한도 초과" in l]
    assert len(drops) == 1 and "1건 버림" in drops[0], logs      # 건마다 쓰지 않음(10분에 1번, 모아서)
    ob.close(0.3)
    drops = [l for l in logs if "보관 한도 초과" in l]
    assert len(drops) == 2 and "1건 버림(그중 긴급 1건)" in drops[1], logs   # 종료 때 모인 것
    assert any("종료 — 못 보낸 알림 2건 보관" in l for l in logs)
    ob.enqueue(SECRET, {"text": "late"}, source="A")
    assert any("이미 닫혀" in l for l in logs)


def test_23b_unrenderable_message_dropped_and_logged(tmp_path, monkeypatch):
    s = Sender()
    ob, logs = _mk(tmp_path, s)
    real = ob._render
    monkeypatch.setattr(ob, "_render", lambda m, d: (_ for _ in ()).throw(TypeError("bad")) if m.payload.get("text") == "x"
                        else real(m, d))
    ob.enqueue(SECRET, {"text": "x"}, source="A")
    ob.enqueue(SECRET, {"text": "y"}, source="A")
    assert _until(lambda: len(s.sent) == 1) and _texts(s) == ["y"]
    assert any("보낼 내용을 만들 수 없음" in l for l in logs)
    ob.close(0.3)


def test_23_unserializable_payload_does_not_block_room(tmp_path):
    s = Sender()
    ob, logs = _mk(tmp_path, s)
    ob.enqueue(SECRET, {"text": "dt", "when": datetime(2026, 12, 17, 9, 0)}, source="A")   # default=str
    ob.enqueue(SECRET, {"text": "after"}, source="A")
    assert _until(lambda: len(s.sent) == 2)
    assert s.sent[0][1]["when"] == "2026-12-17 09:00:00"
    ob.close(0.3)


def test_24_408_and_3xx_are_retried_not_dropped(tmp_path):
    s = Sender()
    s.code_for = {"a408": (408, None, ""), "b307": (307, None, "")}
    ob, logs = _mk(tmp_path, s)
    ob.enqueue(SECRET, {"text": "a408"}, source="A")
    ob.enqueue(SECRET_B, {"text": "b307"}, source="B")
    assert _until(lambda: sum("실패 시작" in l for l in logs) == 2)
    assert ob.pending_count() == 2 and not any("전송 불가" in l for l in logs)
    ob.close(0.3)


def test_25_save_failure_is_logged_once_then_recovery(tmp_path, monkeypatch):
    s = Sender()
    s.mode = "down"
    ob, logs = _mk(tmp_path, s)
    real = os.replace
    monkeypatch.setattr(CO.os, "replace", lambda a, b: (_ for _ in ()).throw(PermissionError("locked")))
    ob.enqueue(SECRET, {"text": "1"}, source="A")
    assert _until(lambda: any("보관 파일 저장 실패" in l for l in logs))
    ob.enqueue(SECRET, {"text": "2"}, source="A")
    time.sleep(0.2)
    assert sum("보관 파일 저장 실패" in l for l in logs) == 1
    monkeypatch.setattr(CO.os, "replace", real)
    ob.enqueue(SECRET, {"text": "3"}, source="A")
    assert _until(lambda: any("저장 복구 (3건)" in l for l in logs))
    ob.close(0.3)
