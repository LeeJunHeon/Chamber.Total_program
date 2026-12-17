# util/chat_outbox.py
# -*- coding: utf-8 -*-
"""
구글챗 전송 보관함 — 메인 프로그램의 모든 구글챗 웹훅 전송이 지나가는 단일 출구.

왜:
  2026-12-16 16:09~16:10 사내 네트워크가 끊겼을 때, 예전 경로(ChatNotifier·ProcessMonitor·GDrive 아크 경고)는
  전송이 실패하면 기록 없이 버렸다(CH2 히터 '이상'·'종료' 같은 urgent 카드 포함). 또 전송이 asyncio 기본 실행기
  (AppIO 32 스레드 — PLC I/O 와 공유)를 썼다.

동작:
  - enqueue(): 어느 스레드에서 불러도 즉시 반환(메모리 큐에 넣고 깨우기만). 예외를 밖으로 내지 않는다.
    DEV_MODE 면 여기서 버린다(단일 차단점).
  - 전송: 데몬 스레드 1개("ChatOutboxWorker"). 기본 실행기·to_thread 를 쓰지 않는다. 보낼 것이 없으면 잠든다.
    웹훅(방)별 FIFO, 같은 방은 CHAT_OUTBOX_MIN_INTERVAL_S 간격.
  - 2xx 성공 / URLError·타임아웃·OSError·429·5xx → 그 방 '실패 중', 메시지는 맨 앞에 유지하고
    30→60→120→…→300초 간격 재시도(429 Retry-After 우선). 실패 중인 방에 새 알림이 오고 마지막 시도 후 10초가
    지났으면 바로 한 번 시도. 그 밖의 4xx 는 그 1건만 버리고 로그.
  - 실제로 보내는 시점에 발생 후 CHAT_OUTBOX_LATE_LABEL_S 이상 지났으면 맨 앞에 "⏱ 지연 전송 — 발생 HH:MM:SS".
  - 보관 한도 CHAT_OUTBOX_MAX_PENDING 건 / CHAT_OUTBOX_MAX_AGE_S 초 — 넘으면 오래된 non-urgent 부터 버리고,
    그 방의 다음 전송에 "(보관 한도 초과로 생략된 알림 N건)" 을 1회 붙인다.
  - 실패로 남은 메시지는 CHAT_OUTBOX_DIR\\pending.jsonl 에 원자적 교체로 저장 → 재시작 후 이어서 전송.
    (파일에 웹훅 주소=키·토큰이 들어간다 → log_sync 가 NAS 로 복사하는 폴더 밖에 둔다)
  - 로그는 상태가 바뀔 때만 1줄. 웹훅 주소는 절대 출력하지 않는다(source + 주소 해시 8자리).
"""
from __future__ import annotations

import contextlib
import copy
import hashlib
import json
import logging
import os
import re
import ssl
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from datetime import datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

_logger = logging.getLogger("chat_outbox")

PENDING_FILE = "pending.jsonl"
NEW_MSG_RETRY_GAP_S = 10.0          # 실패 중인 방에 새 알림 → 마지막 시도 후 이만큼 지났으면 바로 시도
FATAL_LOG_EVERY_S = 600.0           # 같은 방·같은 HTTP 코드 '전송 불가' 로그 간격
LATE_PREFIX = "⏱ 지연 전송 — 발생 "

# 전송 함수: (url, body, timeout_s) -> SendResult
#   status: HTTP 코드(응답을 받았을 때) / None(연결 실패·타임아웃)
SendResult = Tuple[Optional[int], Optional[float], str, str]   # (status, retry_after_s, body_head, error)
SendFn = Callable[[str, bytes, float], SendResult]


# ───────────────────────── 설정 ─────────────────────────
def _cfg(name: str, default):
    try:
        from lib import config_common as _cc
        return getattr(_cc, name, default)
    except Exception:
        return default


def _cfg_f(name: str, default: float, lo: float = 0.0) -> float:
    try:
        return max(lo, float(_cfg(name, default)))
    except Exception:
        return default


def enabled() -> bool:
    """CHAT_OUTBOX_ENABLED (기본 True). False 면 호출부가 예전 전송 경로를 쓴다."""
    try:
        return bool(_cfg("CHAT_OUTBOX_ENABLED", True))
    except Exception:
        return True


def _dev_mode() -> bool:
    try:
        return bool(_cfg("DEV_MODE", False))
    except Exception:
        return False


# ───────────────────────── 주소 가리기 ─────────────────────────
_URL_RE = re.compile(r"https?://[^\s'\"<>]+", re.IGNORECASE)
_SECRET_RE = re.compile(r"((?:key|token)=)[^&\s'\"<>]+", re.IGNORECASE)


def url_tag(url: str) -> str:
    """웹훅 주소 대신 쓰는 짧은 표식(해시 앞 8자리)."""
    try:
        return hashlib.sha256((url or "").encode("utf-8")).hexdigest()[:8]
    except Exception:
        return "????????"


def mask(text: Any, urls: Optional[List[str]] = None) -> str:
    """문자열에서 웹훅 주소(알려진 주소 + 모든 http(s) 주소 + key=/token= 값)를 가린다."""
    try:
        s = str(text)
    except Exception:
        return "<표시 불가>"
    try:
        for u in urls or ():
            if u:
                s = s.replace(u, f"<웹훅#{url_tag(u)}>")
        s = _URL_RE.sub("<주소>", s)
        s = _SECRET_RE.sub(r"\1***", s)
    except Exception:
        return "<표시 불가>"
    return s


# ───────────────────────── 기본 전송 ─────────────────────────
_SSL_CTX: Optional[ssl.SSLContext] = None


def _ssl_ctx() -> Optional[ssl.SSLContext]:
    global _SSL_CTX
    if _SSL_CTX is None:
        with contextlib.suppress(Exception):
            _SSL_CTX = ssl.create_default_context()
    return _SSL_CTX


def _parse_retry_after(v: Optional[str]) -> Optional[float]:
    if not v:
        return None
    v = v.strip()
    try:
        return max(0.0, float(v))
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(v)
        return max(0.0, dt.timestamp() - time.time())
    except Exception:
        return None


def http_send(url: str, body: bytes, timeout_s: float) -> SendResult:
    """urllib POST. 전역 소켓 설정(socket.setdefaulttimeout)은 건드리지 않는다. 예외를 밖으로 내지 않는다."""
    req = urllib.request.Request(url, data=body, method="POST",
                                 headers={"Content-Type": "application/json; charset=UTF-8"})
    try:
        kw: Dict[str, Any] = {"timeout": timeout_s}
        if url.lower().startswith("https"):
            kw["context"] = _ssl_ctx()
        with urllib.request.urlopen(req, **kw) as resp:
            with contextlib.suppress(Exception):
                resp.read(4096)
            return int(getattr(resp, "status", 200) or 200), None, "", ""
    except urllib.error.HTTPError as e:
        head = ""
        with contextlib.suppress(Exception):
            head = e.read(400).decode("utf-8", "replace")[:200]
        ra = None
        with contextlib.suppress(Exception):
            ra = _parse_retry_after(e.headers.get("Retry-After"))
        with contextlib.suppress(Exception):
            e.close()
        return int(e.code), ra, head, f"HTTP {e.code}"
    except urllib.error.URLError as e:
        return None, None, "", f"URLError: {getattr(e, 'reason', e)!r}"
    except Exception as e:      # 타임아웃·OSError·그 밖
        return None, None, "", f"{type(e).__name__}: {e}"


# ───────────────────────── 자료 ─────────────────────────
class _Msg:
    __slots__ = ("seq", "url", "payload", "source", "urgent", "t")

    def __init__(self, seq: int, url: str, payload: dict, source: str, urgent: bool, t: float):
        self.seq, self.url, self.payload = seq, url, payload
        self.source, self.urgent, self.t = source, urgent, t

    def to_json(self) -> str:
        return json.dumps({"url": self.url, "payload": self.payload, "source": self.source,
                           "urgent": self.urgent, "t": self.t}, ensure_ascii=False)


class _Room:
    __slots__ = ("url", "tag", "q", "failing", "fail_since", "backoff", "next_try",
                 "last_try", "last_end", "last_ok", "dropped", "inflight")

    def __init__(self, url: str):
        self.url = url
        self.tag = url_tag(url)
        self.q: Deque[_Msg] = deque()
        self.failing = False
        self.fail_since = 0.0          # wall
        self.backoff = 0.0
        self.next_try = 0.0            # monotonic — 실패 중 재시도 시각
        self.last_try = -1e18          # monotonic — 마지막 시도 시작
        self.last_end = -1e18          # monotonic — 마지막 시도 끝(최소 간격 기준)
        self.last_ok: Optional[float] = None   # wall
        self.dropped = 0
        self.inflight: Optional[_Msg] = None


# ───────────────────────── 보관함 ─────────────────────────
class ChatOutbox:
    def __init__(self, *, send_fn: Optional[SendFn] = None, out_dir: Optional[str] = None,
                 log: Optional[Callable[[str], None]] = None,
                 clock: Callable[[], float] = time.monotonic, wall: Callable[[], float] = time.time):
        self._send_fn: SendFn = send_fn or http_send
        self._out_dir_override = out_dir
        self._log_cb = log
        self._clock, self._wall = clock, wall
        self._cv = threading.Condition(threading.Lock())
        self._rooms: Dict[str, _Room] = {}
        self._seq = 0
        self._count = 0
        self._thread: Optional[threading.Thread] = None
        self._started = False
        self._closing = False
        self._closed = False
        self._deadline = 0.0
        self._dirty = False            # 메모리 큐가 파일과 다름
        self._disk_has = False         # 파일에 아직 메시지가 있음
        self._fatal_logged: Dict[Tuple[str, int], float] = {}
        self._fatal_suppressed: Dict[Tuple[str, int], int] = {}
        self._worker_errors = 0
        self._drop_note: Dict[str, List[int]] = {}   # url → [보관 한도로 버린 수, 그중 긴급] — 잠금 밖에서 1줄 로그
        self._save_err: Optional[str] = None          # 마지막 저장 실패 사유(같은 사유는 1번만 로그)
        self._after_close = 0                         # 닫힌 뒤 들어와 버린 알림 수
        self._drop_logged: Dict[str, float] = {}      # url → 마지막 '보관 한도 초과' 로그 시각

    # ── 설정 ──
    def _dir(self) -> Path:
        return Path(self._out_dir_override or str(_cfg("CHAT_OUTBOX_DIR", r"C:\VanaM_Logs\_chat_outbox")))

    @staticmethod
    def _max_pending() -> int:
        try:
            return max(1, int(_cfg("CHAT_OUTBOX_MAX_PENDING", 500)))
        except Exception:
            return 500

    # ── 로그 ──
    def set_log(self, fn: Optional[Callable[[str], None]]) -> None:
        self._log_cb = fn

    def _urls(self) -> List[str]:
        return list(self._rooms.keys())

    def _log(self, msg: str) -> None:
        line = mask(msg, self._urls())
        cb = self._log_cb
        if cb is not None:
            try:
                cb(line)
                return
            except Exception:
                pass
        with contextlib.suppress(Exception):
            _logger.warning("[CHAT] %s", line)

    @staticmethod
    def _room_name(source: str, room: _Room) -> str:
        return f"{source or '?'}#{room.tag}"

    # ── 시작 ──
    def start(self) -> None:
        """보관 파일을 불러오고 전송 스레드를 띄운다(여러 번 불러도 한 번만)."""
        with self._cv:
            if self._started or self._closed:
                return
            self._started = True
        self._warn_if_synced_dir()
        self._load_pending()
        self._ensure_worker()

    def _ensure_worker(self) -> None:
        with self._cv:
            if self._closed:
                return
            t = self._thread
            if t is not None and t.is_alive():
                return
            if t is not None:
                self._worker_errors += 1
            self._thread = threading.Thread(target=self._run, name="ChatOutboxWorker", daemon=True)
            self._thread.start()
        if t is not None:
            self._log("구글챗 전송 스레드가 멈춰 있어 다시 시작함")

    def _warn_if_synced_dir(self) -> None:
        try:
            d = os.path.normcase(os.path.abspath(str(self._dir())))
            for pair in _cfg("LOG_SYNC_PAIRS", []) or []:
                src = pair[0] if isinstance(pair, (list, tuple)) and pair else None
                if not src:
                    continue
                s = os.path.normcase(os.path.abspath(str(src)))
                if d == s or d.startswith(s.rstrip("\\/") + os.sep):
                    self._log(f"경고: CHAT_OUTBOX_DIR 가 NAS 동기화 폴더(LOG_SYNC_PAIRS) 안에 있습니다 — "
                              f"웹훅 주소가 NAS 로 복사됩니다. 다른 폴더로 바꾸세요: {self._dir()}")
                    return
        except Exception:
            pass

    # ── 넣기 ──
    def enqueue(self, webhook_url: str, payload: dict, *, source: str = "", urgent: bool = False) -> None:
        """어느 스레드에서도 안전. 즉시 반환(잠금 안에서는 메모리 작업만 — 파일 I/O 없음). 예외를 밖으로 내지 않는다."""
        try:
            if _dev_mode():
                return
            url = (webhook_url or "").strip()
            if not url or not payload:
                return
            try:
                # 호출부가 나중에 바꿔도 영향 없게 + JSON 으로 못 바꾸는 값(datetime·Path·numpy 등)은 문자열로
                pl = json.loads(json.dumps(payload, default=str))
            except Exception as e:
                self._log(f"구글챗 알림 1건 버림 — 내용을 JSON 으로 바꿀 수 없음({type(e).__name__}) source={source}")
                return
            now = self._clock()
            n_after = 0
            with self._cv:
                if self._closed:
                    self._after_close += 1
                    n_after = self._after_close
                else:
                    room = self._rooms.get(url)
                    if room is None:
                        room = self._rooms[url] = _Room(url)
                    self._seq += 1
                    room.q.append(_Msg(self._seq, url, pl, str(source or ""), bool(urgent), self._wall()))
                    self._count += 1
                    if room.failing and (now - room.last_try) >= NEW_MSG_RETRY_GAP_S:
                        room.next_try = min(room.next_try, now)       # 복구를 빨리 알아채기
                    self._enforce_limits_locked()
                    if room.failing or self._disk_has:
                        self._dirty = True
                    self._cv.notify_all()
            if n_after:
                if n_after == 1 or n_after % 50 == 0:
                    self._log(f"구글챗 보관함이 이미 닫혀 알림을 버림(누적 {n_after}건, source={source})")
                return
            self._flush_drop_log()
            if not self._started:
                self.start()
            else:
                t = self._thread
                if t is None or not t.is_alive():
                    self._ensure_worker()
        except Exception:
            with contextlib.suppress(Exception):
                _logger.exception("chat_outbox.enqueue 실패")

    # ── 한도 ──
    def _drop_locked(self, room: _Room, m: _Msg) -> None:
        with contextlib.suppress(ValueError):
            room.q.remove(m)
            self._count -= 1
            room.dropped += 1
            self._dirty = True
            st = self._drop_note.setdefault(room.url, [0, 0])
            st[0] += 1
            if m.urgent:
                st[1] += 1

    def _flush_drop_log(self, force: bool = False) -> None:
        """보관 한도로 버린 건수를 방별 1줄로 남긴다(잠금 밖에서). 건마다 쓰지 않도록 같은 방은 10분에 1번
        (그동안 버린 수를 모아서). force=True(종료)면 모인 것을 모두 쓴다."""
        try:
            now = self._clock()
            notes: Dict[str, List[int]] = {}
            with self._cv:
                for u in list(self._drop_note):
                    last = self._drop_logged.get(u)
                    if force or last is None or (now - last) >= FATAL_LOG_EVERY_S:
                        notes[u] = self._drop_note.pop(u)
                        self._drop_logged[u] = now
            for u, (n, nu) in notes.items():
                self._log(f"구글챗 보관 한도 초과 — #{url_tag(u)} 알림 {n}건 버림"
                          + (f"(그중 긴급 {nu}건)" if nu else "")
                          + f" (상한 {self._max_pending()}건 / {_cfg_f('CHAT_OUTBOX_MAX_AGE_S', 86400.0, 1.0):.0f}초)")
        except Exception:
            pass

    def _enforce_limits_locked(self) -> None:
        wall_now = self._wall()
        max_age = _cfg_f("CHAT_OUTBOX_MAX_AGE_S", 86400.0, 1.0)
        for room in self._rooms.values():
            for m in [m for m in room.q if (wall_now - m.t) > max_age and m is not room.inflight]:
                self._drop_locked(room, m)
        cap = self._max_pending()
        while self._count > cap:
            cand: Optional[Tuple[_Room, _Msg]] = None
            cand_any: Optional[Tuple[_Room, _Msg]] = None
            for room in self._rooms.values():
                for m in room.q:
                    if m is room.inflight:
                        continue
                    if cand_any is None or m.seq < cand_any[1].seq:
                        cand_any = (room, m)
                    if not m.urgent and (cand is None or m.seq < cand[1].seq):
                        cand = (room, m)
            pick = cand or cand_any
            if pick is None:
                break
            self._drop_locked(*pick)

    # ── 전송 스레드 ──
    def _ready_wait_locked(self) -> Tuple[Optional[_Room], Optional[float]]:
        """(보낼 방, 다음 깨울 때까지 초). 보낼 방이 없고 기다릴 것도 없으면 (None, None)."""
        now = self._clock()
        min_iv = _cfg_f("CHAT_OUTBOX_MIN_INTERVAL_S", 1.0)
        best: Optional[_Room] = None
        wait: Optional[float] = None
        for room in self._rooms.values():
            if not room.q or room.inflight is not None:
                continue
            if self._closing and room.failing:
                continue            # 끊긴 방은 종료 때 시도하지 않고 저장
            at = room.last_end + min_iv
            if room.failing:
                at = max(at, room.next_try)
            if at <= now:
                if best is None or room.q[0].seq < best.q[0].seq:
                    best = room
            else:
                d = at - now
                wait = d if wait is None else min(wait, d)
        return best, wait

    def _run(self) -> None:
        while True:
            try:
                if self._loop_once():
                    return
            except Exception as e:
                self._worker_errors += 1
                with contextlib.suppress(Exception):
                    with self._cv:
                        for r in self._rooms.values():
                            r.inflight = None          # 묶인 표시를 풀어야 그 방이 다시 돈다
                with contextlib.suppress(Exception):
                    self._log(f"구글챗 전송 스레드 오류(계속 진행): {type(e).__name__}: {e}")
                time.sleep(1.0)

    def _loop_once(self) -> bool:
        """한 단계 처리(전송 1건 또는 파일 저장 1번). 스레드를 끝내야 하면 True.
        잠금 안에서는 메모리 작업만 한다 — 전송·파일 쓰기·로그 콜백은 잠금 밖."""
        self._flush_drop_log()
        snap: Optional[List[str]] = None
        final = False
        bad: Optional[str] = None
        send: Optional[Tuple[_Room, _Msg, int, bytes, float]] = None
        with self._cv:
            while True:
                self._enforce_limits_locked()
                if self._drop_note and any(u not in self._drop_logged for u in self._drop_note):
                    break                                   # 처음 버린 방은 잠금 밖에서 바로 로그 후 다시
                if self._dirty and (self._disk_has or any(r.failing for r in self._rooms.values())):
                    snap = self._snapshot_locked()
                    break
                room, wait = self._ready_wait_locked()
                if self._closing:
                    left = self._deadline - self._clock()
                    # 보낼 것이 없거나(최소 간격 대기가 남은 시간보다 길면 포함) 시간이 다 됐으면 저장하고 끝
                    if left <= 0.05 or (room is None and (wait is None or wait >= left)):
                        snap = self._snapshot_locked()
                        final = True
                        self._closed = True
                        self._cv.notify_all()
                        break
                    if room is None:
                        wait = left if wait is None else min(wait, left)
                if room is not None:
                    m = room.q[0]
                    dropped = room.dropped
                    try:
                        body = self._render(m, dropped)
                    except Exception as e:
                        # 보낼 내용을 못 만듦 — 그 1건만 내리고 계속(방이 영원히 막히지 않게)
                        room.q.popleft()
                        self._count -= 1
                        self._dirty = True
                        bad = f"구글챗 알림 1건 버림 — 보낼 내용을 만들 수 없음({type(e).__name__}: {e}) {self._room_name(m.source, room)}"
                        break
                    room.inflight = m
                    room.last_try = self._clock()
                    timeout = _cfg_f("CHAT_OUTBOX_HTTP_TIMEOUT_S", 5.0, 0.5)
                    if self._closing:
                        timeout = max(0.2, min(timeout, self._deadline - self._clock()))
                    send = (room, m, dropped, body, timeout)
                    break
                self._cv.wait(wait)        # None = 새 알림까지 잠듦(주기 폴링 없음)
        if bad is not None:
            self._log(bad)
            return False
        if snap is not None:
            self._write_snapshot(snap)
            return final
        if send is None:
            return final
        room, m, dropped, body, timeout = send
        try:
            res = self._send_fn(m.url, body, timeout)
        except Exception as e:
            res = (None, None, "", f"{type(e).__name__}: {e}")
        self._handle_result(room, m, dropped, res)
        return False

    def _render(self, m: _Msg, dropped: int) -> bytes:
        pl = m.payload
        late = (self._wall() - m.t) >= _cfg_f("CHAT_OUTBOX_LATE_LABEL_S", 30.0)
        if late or dropped:
            pl = copy.deepcopy(pl)
            if late:
                pl = add_late_label(pl, m.t, self._wall())
            if dropped:
                pl = add_note(pl, f"(보관 한도 초과로 생략된 알림 {dropped}건)")
        return json.dumps(pl, ensure_ascii=False).encode("utf-8")

    def _handle_result(self, room: _Room, m: _Msg, dropped: int, res: SendResult) -> None:
        status, retry_after, head, err = res
        logs: List[str] = []
        with self._cv:
            room.inflight = None
            now = self._clock()
            room.last_end = now
            ok = status is not None and 200 <= status < 300
            # 다시 시도: 연결 실패·타임아웃(None), 3xx(urllib 가 POST 리다이렉트를 따라가지 않음), 407·408·425·429, 5xx
            retry = (status is None or status in (407, 408, 425, 429)
                     or (status is not None and (300 <= status < 400 or status >= 500)))
            name = self._room_name(m.source, room)
            if ok or not retry:
                # 성공 또는 다시 보내도 안 되는 오류 — 그 1건을 내린다
                if room.q and room.q[0] is m:
                    room.q.popleft()
                    self._count -= 1
                elif m in room.q:
                    room.q.remove(m)
                    self._count -= 1
                if self._disk_has:
                    self._dirty = True
                if ok:
                    room.dropped = max(0, room.dropped - dropped)
                    room.last_ok = self._wall()
                else:
                    key = (room.url, int(status or 0))
                    last = self._fatal_logged.get(key)
                    if last is None or (now - last) >= FATAL_LOG_EVERY_S:
                        self._fatal_logged[key] = now
                        more = self._fatal_suppressed.pop(key, 0)
                        logs.append(f"구글챗 전송 불가(HTTP {status}) — {name} 1건 버림"
                                    + (f" (직전 10분 동안 같은 오류로 {more}건 더 버림)" if more else "")
                                    + (f" 응답={head[:200]!r}" if head else ""))
                    else:
                        self._fatal_suppressed[key] = self._fatal_suppressed.get(key, 0) + 1
                if room.failing:
                    backlog = len(room.q) + 1
                    mins = max(0.0, (self._wall() - m.t) / 60.0)
                    logs.append(f"구글챗 복구 — {name} 밀린 {backlog}건 전송 (가장 오래된 것 {mins:.0f}분 전 발생)")
                    room.failing = False
                    room.backoff = 0.0
            else:
                rmin = _cfg_f("CHAT_OUTBOX_RETRY_MIN_S", 30.0, 0.05)
                rmax = max(rmin, _cfg_f("CHAT_OUTBOX_RETRY_MAX_S", 300.0, 0.05))
                first_fail = not room.failing
                if first_fail:
                    room.failing = True
                    room.fail_since = self._wall()
                    room.backoff = rmin
                    logs.append(f"구글챗 전송 실패 시작 — {name} 사유={(err or f'HTTP {status}')[:160]} "
                                f"(보관 {len(room.q)}건)")
                else:
                    room.backoff = min(rmax, max(rmin, room.backoff * 2.0))
                delay = room.backoff
                if status == 429 and retry_after is not None:
                    delay = min(max(0.0, retry_after), 3600.0)
                room.next_try = now + delay
                if first_fail:
                    self._dirty = True         # 처음 실패할 때 파일로(재시도 실패는 큐가 그대로라 다시 쓰지 않음)
            self._cv.notify_all()
        for line in logs:
            self._log(line)

    # ── 파일 ──
    def _snapshot_locked(self) -> List[str]:
        """저장할 줄 목록(잠금 안, 메모리만). 부르면 dirty 를 내린다 — 그 뒤 바뀌면 다시 올라간다."""
        msgs = sorted((m for r in self._rooms.values() for m in r.q), key=lambda m: m.seq)
        self._dirty = False
        out: List[str] = []
        for m in msgs:
            try:
                out.append(m.to_json())
            except Exception:
                pass
        return out

    def _write_snapshot(self, lines: List[str]) -> bool:
        """pending 파일을 원자적 교체로 쓴다(잠금 밖). 비었으면 파일을 지운다. 실패하면 SYSTEM 로그에 1번 남긴다."""
        d = self._dir()
        p = d / PENDING_FILE
        try:
            if not lines:
                if p.exists():
                    p.unlink()
            else:
                d.mkdir(parents=True, exist_ok=True)
                tmp = d / (PENDING_FILE + ".tmp")
                with open(tmp, "w", encoding="utf-8", newline="\n") as f:
                    for ln in lines:
                        f.write(ln + "\n")
                    f.flush()
                    with contextlib.suppress(Exception):
                        os.fsync(f.fileno())
                os.replace(tmp, p)
        except Exception as e:
            why = f"{type(e).__name__}: {e}"
            if why != self._save_err:
                self._save_err = why
                self._log(f"구글챗 보관 파일 저장 실패 — 재시작하면 보관 중인 알림 {len(lines)}건을 잃을 수 있음: {why}")
            return False
        with self._cv:
            self._disk_has = bool(lines)
        if self._save_err is not None:
            self._save_err = None
            self._log(f"구글챗 보관 파일 저장 복구 ({len(lines)}건)")
        return True

    def _load_pending(self) -> None:
        p = self._dir() / PENDING_FILE
        try:
            if not p.is_file():
                return
            raw = p.read_text(encoding="utf-8").splitlines()
        except Exception as e:
            aside = p.with_name(f"{PENDING_FILE}.bad-{datetime.now():%Y%m%d_%H%M%S}")
            with contextlib.suppress(Exception):
                os.replace(p, aside)             # 다음 저장이 덮어쓰지 않게 옆으로
            self._log(f"구글챗 보관함 읽기 실패 — {aside.name} 로 옮겨 둠: {type(e).__name__}: {e}")
            return
        max_age = _cfg_f("CHAT_OUTBOX_MAX_AGE_S", 86400.0, 1.0)
        now_w = self._wall()
        loaded = old = bad = 0
        with self._cv:
            for line in raw:
                line = line.strip()
                if not line:
                    continue
                try:
                    o = json.loads(line)
                    url, pl, t = str(o["url"]), o["payload"], float(o["t"])
                    if not url or not isinstance(pl, dict):
                        raise ValueError
                except Exception:
                    bad += 1
                    continue
                if (now_w - t) > max_age:
                    old += 1
                    continue
                room = self._rooms.get(url)
                if room is None:
                    room = self._rooms[url] = _Room(url)
                self._seq += 1
                room.q.append(_Msg(self._seq, url, pl, str(o.get("source") or ""), bool(o.get("urgent")), t))
                self._count += 1
                loaded += 1
            self._enforce_limits_locked()
            self._disk_has = True
            self._dirty = bool(old or bad)
        msg = f"구글챗 보관함 {loaded}건 불러옴 / 오래되어 {old}건 버림"
        if bad:
            msg += f" / 읽을 수 없는 줄 {bad}개 버림"
        self._log(msg)

    # ── 종료 ──
    def close(self, timeout_s: float = 3.0) -> None:
        """남은 것을 timeout 안에서 최대한 보낸다(실패 중인 방은 시도하지 않음). 못 보낸 것은 파일로 저장."""
        timeout_s = max(0.0, float(timeout_s))
        with self._cv:
            if self._closed:
                return
            self._closing = True
            self._deadline = self._clock() + timeout_s
            self._cv.notify_all()
            t = self._thread
        if t is not None and t.is_alive():
            t.join(timeout_s + 0.5)
        snap: Optional[List[str]] = None
        with self._cv:
            if not self._closed:
                # 스레드가 전송 중에 묶였거나 없음 — 여기서 저장(묶인 1건도 큐 맨 앞에 남아 있으므로 함께 저장됨)
                snap = self._snapshot_locked()
                self._closed = True
                self._cv.notify_all()
            left = self._count
        if snap is not None:
            self._write_snapshot(snap)
        self._flush_drop_log(force=True)
        if left:
            self._log(f"구글챗 보관함 종료 — 못 보낸 알림 {left}건 보관(다음 시작 때 전송)")

    # ── 상태 ──
    def status(self) -> Dict[str, Dict[str, Any]]:
        """방별 {pending, failing, last_ok, dropped}. 키 = 'source#해시8'(주소는 넣지 않음)."""
        out: Dict[str, Dict[str, Any]] = {}
        with self._cv:
            for room in self._rooms.values():
                src = room.q[0].source if room.q else ""
                out[f"{src or '?'}#{room.tag}"] = {
                    "tag": room.tag, "pending": len(room.q), "failing": room.failing,
                    "last_ok": room.last_ok, "dropped": room.dropped,
                }
        return out

    def pending_count(self) -> int:
        with self._cv:
            return self._count

    def worker_alive(self) -> bool:
        t = self._thread
        return bool(t is not None and t.is_alive())


# ───────────────────────── 표시 ─────────────────────────
def _late_text(t_event: float, t_now: float) -> str:
    ev = datetime.fromtimestamp(t_event)
    nw = datetime.fromtimestamp(t_now)
    fmt = "%H:%M:%S" if ev.date() == nw.date() else "%Y-%m-%d %H:%M:%S"
    return LATE_PREFIX + ev.strftime(fmt)


def add_late_label(pl: dict, t_event: float, t_now: float) -> dict:
    """text → 첫 줄, cardsV2/cards → 첫 섹션 맨 위 textParagraph. pl 은 이미 복사본이어야 한다."""
    label = _late_text(t_event, t_now)
    try:
        if isinstance(pl.get("text"), str):
            pl["text"] = label + "\n" + pl["text"]
            return pl
        cards = pl.get("cardsV2") or pl.get("cards")
        if isinstance(cards, list) and cards:
            card = cards[0].get("card", cards[0])
            secs = card.get("sections")
            if isinstance(secs, list) and secs:
                secs[0].setdefault("widgets", []).insert(0, {"textParagraph": {"text": label}})
                return pl
        pl.setdefault("text", label)
    except Exception:
        pass
    return pl


def add_note(pl: dict, note: str) -> dict:
    """text → 끝 줄, 카드 → 마지막 섹션 끝 textParagraph."""
    try:
        if isinstance(pl.get("text"), str):
            pl["text"] = pl["text"] + "\n" + note
            return pl
        cards = pl.get("cardsV2") or pl.get("cards")
        if isinstance(cards, list) and cards:
            card = cards[0].get("card", cards[0])
            secs = card.get("sections")
            if isinstance(secs, list) and secs:
                secs[-1].setdefault("widgets", []).append({"textParagraph": {"text": note}})
                return pl
        pl.setdefault("text", note)
    except Exception:
        pass
    return pl


# ───────────────────────── 싱글턴 ─────────────────────────
_INSTANCE: Optional[ChatOutbox] = None
_INSTANCE_LOCK = threading.Lock()
_FACTORY: Callable[[], ChatOutbox] = ChatOutbox


def get_outbox() -> ChatOutbox:
    global _INSTANCE
    inst = _INSTANCE
    if inst is not None:
        return inst
    with _INSTANCE_LOCK:
        if _INSTANCE is None:
            _INSTANCE = _FACTORY()
        return _INSTANCE


def enqueue(webhook_url: str, payload: dict, *, source: str = "", urgent: bool = False) -> None:
    """get_outbox().enqueue 의 짧은 이름. 예외를 밖으로 내지 않는다."""
    try:
        get_outbox().enqueue(webhook_url, payload, source=source, urgent=urgent)
    except Exception:
        with contextlib.suppress(Exception):
            _logger.exception("chat_outbox.enqueue 실패(보관함 생성)")


def _reset_for_tests(factory: Optional[Callable[[], ChatOutbox]] = None) -> Optional[ChatOutbox]:
    """테스트용: 싱글턴을 비우고(이전 것은 반환) 새로 만들 팩토리를 바꾼다."""
    global _INSTANCE, _FACTORY
    with _INSTANCE_LOCK:
        old, _INSTANCE = _INSTANCE, None
        _FACTORY = factory or ChatOutbox
    return old


__all__ = ["ChatOutbox", "get_outbox", "enqueue", "enabled", "mask", "url_tag", "http_send",
           "add_late_label", "add_note"]
