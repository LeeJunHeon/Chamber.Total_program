# controller/chat_notifier.py
# -*- coding: utf-8 -*-

from PySide6.QtCore import QObject, Slot
import asyncio
import contextlib
import json
import os
import ssl
import threading
import time
import urllib.request
from datetime import datetime
from typing import Optional, List, Dict, Any, Set, Tuple

# ── 단일 웹훅: lib/config_local.py 의 CHAT_WEBHOOK_URL 사용 ───────────────
try:
    from lib import config_local as _cfg  # lib/config_local.py
except Exception:
    _cfg = None

from lib import link_state   # PLC 링크 다운 플래그(device/plc 가 세팅) — 끊김 중 E401/E402 카드 억제
from util import chat_outbox as _outbox   # 구글챗 전송 단일 출구(실패 보관·재전송, 전용 스레드)


class ChatNotifier(QObject):
    """
    Google Chat 웹훅 알림 (asyncio)
    - 단일 웹훅 URL만 사용
    - 공정 시작 카드에 '사용 Guns/타겟, 파워, Shutter Delay, Process Time' 포함
    - 네트워크 I/O는 asyncio.to_thread로 오프로딩 → UI 프리징 방지

    ※ 키 매핑(업로드한 코드 기준):
      - 건/타겟:
        * NormParams: use_g1/use_g2/use_g3, G{n}_target_name, "G{n} Target"
        * CH1 레거시 UI 폴백: gunTarget_name
      - 파워:
        * DC 연속: use_dc_power, dc_power
        * DC-Pulse: use_dc_pulse, dc_pulse_power, dc_pulse_freq, dc_pulse_duty(또는 dc_pulse_duty_cycle)
        * RF-Pulse: use_rf_pulse, rf_pulse_power, rf_pulse_freq, rf_pulse_duty(또는 rf_pulse_duty_cycle)
        * (옵션) RF 연속: use_rf_power, rf_power  ← 값이 들어오면 표시
      - 시간:
        * shutter_delay, process_time (기존 표시와 동일하게 '분' 단위 요약)
    """

    def __init__(self, webhook_url: Optional[str] = None, parent=None):
        super().__init__(parent)

        # 단일 웹훅 URL
        cfg_url = ""
        if _cfg is not None:
            cfg_url = (getattr(_cfg, "CHAT_WEBHOOK_URL", "") or "").strip()
        self.webhook_default = (webhook_url or cfg_url).strip()

        # 지연 전송 & 버퍼 (payload, webhook_url) 튜플로 저장
        self._defer: bool = True
        self._buffer: List[Tuple[dict, Optional[str]]] = []

        # 실행 컨텍스트
        self._last_started_params: Optional[dict] = None
        self._errors: List[str] = []          # 아직 보내지 않은 오류(집계 카드 내용) — 카드를 내보내면 비운다
        self._run_errors: List[str] = []      # 이번 공정의 오류 전체(종료 카드 '원인' 대체값)
        # notify_error_event 중복 억제: (src, code, cause[:120]) -> {"first": 첫 발생, "n": 억제 횟수}
        self._err_dedup: Dict[Tuple[str, str, str], Dict[str, float]] = {}
        self._err_dedup_lock = threading.Lock()
        # notify_client_process 에러 카드 중복 억제: (대상, 결과, 사유[:120]) -> {"first", "n"}
        self._client_err_dedup: Dict[Tuple[str, str, str], Dict[str, float]] = {}
        self._error_seen: Set[str] = set()    # 종료 리포트 중복 방지
        self._finished_sent: bool = False

        # 내부 상태
        self._ctx = ssl.create_default_context()
        self._pending: set[asyncio.Task] = set()
        self._started: bool = False
        # ✅ 전송 폭주 보호: 동시 POST 수 제한 + 대기 태스크 상한(초과분은 드롭하고 건수만 센다)
        self._post_sem: Optional[asyncio.Semaphore] = None
        self._dropped: int = 0

    # ---------- 라이프사이클 ----------
    def start(self):
        """호환용(스레드 없음)."""
        self._started = True

    def shutdown(self):
        """앱 종료 직전 호출. 버퍼를 스케줄(flush)까지만 한다.
        보관함 경로에서는 남은 전송을 main 의 outbox.close() 가 맡는다(예전 경로는 남은 태스크를 이벤트 루프가 처리)."""
        # 오류 집계 카드를 최신 상태로 반영해둔다
        self._upsert_error_card()
        self.flush()
        try:
            loop = asyncio.get_running_loop()
            if self._pending:
                async def _drain():
                    await asyncio.wait(self._pending, timeout=2.0)
                loop.create_task(_drain())
        except RuntimeError:
            pass

    # ---------- 숫자/포맷 유틸 ----------
    def _num(self, v, default=None):
        try:
            if v is None:
                return default
            return float(v)
        except Exception:
            try:
                import re
                m = re.search(r'[-+]?\d+(\.\d+)?', str(v))
                return float(m.group(0)) if m else default
            except Exception:
                return default

    def _b(self, params: dict, key: str) -> bool:
        v = params.get(key, False)
        if isinstance(v, str):
            v = v.strip().lower()
            return v in ("1", "t", "true", "y", "yes", "on", "checked")
        return bool(v)

    def _fmt_min(self, v) -> str:
        # 기존과 동일하게 '분' 단위로 요약(0 이하 → '—')
        try:
            f = float(v)
        except Exception:
            return "—"
        if f <= 0:
            return "—"
        return f"{int(f)}분" if abs(f - int(f)) < 1e-6 else f"{f:.1f}분"

    # ---------- 내부 전송 ----------
    def _resolve_webhook(self, _route_params_ignored: Optional[dict] = None) -> Optional[str]:
        """단일 웹훅만 사용."""
        return self.webhook_default or None

    async def _post_async(self, payload: dict, webhook_url: Optional[str]):
        # ✅ 개발자 모드: 실제 웹훅 전송 차단 (시작/종료/에러/아크 등 모든 챗 알림의 단일 초크포인트)
        try:
            from lib import config_common as _cc
            if getattr(_cc, "DEV_MODE", False):
                return
        except Exception:
            pass
        if not webhook_url or not payload:
            return
        sem = self._get_post_sem()
        if sem is not None:
            async with sem:
                await self._post_async_inner(payload, webhook_url)
        else:
            await self._post_async_inner(payload, webhook_url)

    @staticmethod
    def _post_limits() -> Tuple[int, int]:
        """(동시 POST 상한, 대기 태스크 상한). config 조회 실패 시 (4, 200)."""
        try:
            from lib import config_common as _cc
            return (max(1, int(getattr(_cc, "CHAT_POST_CONCURRENCY", 4))),
                    max(1, int(getattr(_cc, "CHAT_PENDING_MAX", 200))))
        except Exception:
            return (4, 200)

    def _get_post_sem(self) -> Optional[asyncio.Semaphore]:
        try:
            if self._post_sem is None:
                self._post_sem = asyncio.Semaphore(self._post_limits()[0])
            return self._post_sem
        except Exception:
            return None

    async def _post_async_inner(self, payload: dict, webhook_url: str):
        data = json.dumps(payload).encode("utf-8")

        def _blocking_post():
            req = urllib.request.Request(
                webhook_url, data=data, headers={"Content-Type": "application/json"}
            )
            try:
                with urllib.request.urlopen(req, timeout=3, context=self._ctx) as resp:
                    resp.read()
            except Exception:
                # 실패는 조용히 무시(원하면 파일로그 등 추가)
                pass

        await asyncio.to_thread(_blocking_post)

    def _schedule_post(self, payload: dict, webhook_url: Optional[str], urgent: bool = False):
        """전송 예약.
        CHAT_OUTBOX_ENABLED=True(기본): util/chat_outbox 보관함에 넣는다 — 전용 스레드가 보내고, 실패하면 보관했다가
          네트워크가 돌아오면 다시 보낸다(어느 스레드에서도 안전, 즉시 반환).
        False: 예전 경로 — 비동기 전송 태스크(기본 실행기 to_thread). urgent=True 는 CHAT_PENDING_MAX 를 무시하되
          CHAT_PENDING_HARD_MAX 는 넘지 못한다."""
        if not webhook_url:
            return
        if _outbox.enabled():
            src = "Chat"
            with contextlib.suppress(Exception):
                src = self.objectName() or "Chat"
            _outbox.enqueue(webhook_url, payload, source=src, urgent=urgent)
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            # 아직 루프가 없으면 버퍼에 보관
            self._buffer.append((payload, webhook_url))
            return

        # ✅ 대기 상한: Google Chat 레이트리밋(429) 등으로 태스크가 쌓이면 새 카드를 드롭하고 건수만 센다
        #    (긴급 카드는 소프트 상한을 통과, 하드 상한만 적용)
        try:
            soft, hard = self._post_limits()[1], self._pending_hard_max()
            n_pend = len(self._pending)
            if n_pend >= hard or (n_pend >= soft and not urgent):
                self._dropped += 1
                return
            if self._dropped > 0:
                payload = self._annotate_dropped(payload, self._dropped)
                self._dropped = 0
        except Exception:
            pass

        task = loop.create_task(self._post_async(payload, webhook_url))
        self._pending.add(task)
        task.add_done_callback(lambda t: self._pending.discard(t))

    @staticmethod
    def _pending_hard_max() -> int:
        """urgent 도 넘지 못하는 대기 태스크 하드 상한(기본 1000)."""
        try:
            from lib import config_common as _cc
            return max(1, int(getattr(_cc, "CHAT_PENDING_HARD_MAX", 1000)))
        except Exception:
            return 1000

    @staticmethod
    def _annotate_dropped(payload: dict, n: int) -> dict:
        """(예전 경로) 다음 전송 카드 본문에 '(대기열 초과로 생략된 알림 N건)' 을 1회 표기."""
        note = f"(대기열 초과로 생략된 알림 {n}건)"
        try:
            pl = json.loads(json.dumps(payload))   # 깊은 복사
            if "text" in pl and isinstance(pl["text"], str):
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
            return pl
        except Exception:
            return payload

    # ---------- 지연/버퍼 ----------
    def set_defer(self, on: bool):
        self._defer = bool(on)

    def flush(self):
        """버퍼에 쌓인 메시지를 모두 비동기 전송으로 스케줄(비차단)."""
        if self._errors:
            # flush 직전에 집계 카드 1장으로 정리
            self._upsert_error_card()

        if not self._buffer:
            return

        pending = self._buffer[:]
        self._buffer.clear()
        for pl, wh in pending:
            self._schedule_post(pl, wh)
        # 집계 카드를 내보냈으면 그 오류들은 보낸 것 — 공정 종료 때 같은 카드를 다시 보내지 않게 비운다
        if any(self._is_error_card(pl) for pl, _ in pending):
            self._errors.clear()

    def _post_json(self, payload: dict, urgent: bool = False, route_params: Optional[dict] = None):
        webhook = self._resolve_webhook(route_params)
        if self._defer and not urgent:
            self._buffer.append((payload, webhook))
            return
        self._schedule_post(payload, webhook, urgent=urgent)

    # ---------- 텍스트/카드 ----------
    def _post_text(self, text: str, urgent: bool = False, route_params: Optional[dict] = None):
        if text:
            self._post_json({"text": text}, urgent=urgent, route_params=route_params)

    def _post_card(self, title: str, subtitle: str = "", status: str = "INFO",
                   fields: Optional[Dict[str, Any]] = None, urgent: bool = False,
                   route_params: Optional[dict] = None):
        icon = {"INFO": "ℹ️", "SUCCESS": "✅", "FAIL": "❌", "WARN": "⚠️"}.get(status, "ℹ️")
        widgets = [{"textParagraph": {"text": f"<b>{icon} {title}</b>"}}]
        if subtitle:
            widgets.append({"textParagraph": {"text": subtitle}})
        if fields:
            for k, v in fields.items():
                widgets.append({"decoratedText": {"topLabel": str(k), "text": str(v)}})

        payload = {
            "cardsV2": [
                {
                    "cardId": "notify-card",
                    "card": {
                        "header": {"title": "Sputter Controller", "subtitle": "Status Notification"},
                        "sections": [{"widgets": widgets}],
                    },
                }
            ]
        }
        self._post_json(payload, urgent=urgent, route_params=route_params)

    # ----- 오류 집계 카드 전용 -----
    @staticmethod
    def _is_error_card(payload: dict) -> bool:
        """오류 집계 카드('장비 오류')인가."""
        try:
            return payload["cardsV2"][0].get("cardId") == "error-aggregate"
        except Exception:
            return False

    def _remove_error_card_from_buffer(self):
        """버퍼에서 기존 오류 집계 카드 제거."""
        kept: List[Tuple[dict, Optional[str]]] = []
        for pl, wh in self._buffer:
            try:
                cid = pl["cardsV2"][0].get("cardId")
            except Exception:
                cid = None
            if cid != "error-aggregate":
                kept.append((pl, wh))
        self._buffer = kept

    def _upsert_error_card(self):
        """누적된 self._errors를 한 장의 '장비 오류' 카드로 버퍼에 유지."""
        # 기존 집계 카드는 제거
        self._remove_error_card_from_buffer()
        if not self._errors:
            return

        bullets = "<br>".join(f"• {e}" for e in self._errors)
        widgets = [
            {"textParagraph": {"text": "<b>❌ 장비 오류</b>"}},
            {"textParagraph": {"text": f"{bullets}"}}
        ]
        payload = {
            "cardsV2": [
                {
                    "cardId": "error-aggregate",
                    "card": {
                        "header": {"title": "Sputter Controller", "subtitle": "Status Notification"},
                        "sections": [{"widgets": widgets}],
                    },
                }
            ]
        }
        webhook = self._resolve_webhook(self._last_started_params)
        if self._defer:
            self._buffer.append((payload, webhook))
        else:
            self._schedule_post(payload, webhook)
            self._errors.clear()              # 바로 보냈으니 비운다(다음 카드에 다시 싣지 않게)

    # ---------- 내용 포맷 ----------
    def _guns_and_targets(self, p: dict) -> str:
        """
        NormParams/RawParams 키를 모두 지원하여 건/타겟 요약을 만든다.
        - NormParams: use_g{n}, G{n}_target_name, "G{n} Target"
        - RawParams : "G{n} Target"
        - CH1 레거시: gunTarget_name (있으면 G1로 표기)
        """
        items = []
        for i in (1, 2, 3):
            used_flag = f"use_g{i}"
            name_keys = (f"G{i}_target_name", f"G{i} Target")
            name = (p.get(name_keys[0]) or p.get(name_keys[1]) or "").strip()

            # 선택키가 없거나 False여도 이름만 있으면 노출 (CH1은 셔터 없으므로 이름만 저장될 수 있음)
            used = (used_flag in p and self._b(p, used_flag))
            if used or name:
                items.append(f"G{i}: {name or '-'}")

        if not items:
            # CH1 레거시 폴백
            legacy = (p.get("gunTarget_name") or "").strip()
            if legacy:
                items.append(f"G1: {legacy}")

        return ", ".join(items) if items else "—"

    def _power_summary(self, p: dict) -> str:
        """
        파워 요약:
          - DC-Pulse: use_dc_pulse, dc_pulse_power, dc_pulse_freq, dc_pulse_duty | dc_pulse_duty_cycle
          - RF-Pulse: use_rf_pulse, rf_pulse_power, rf_pulse_freq, rf_pulse_duty | rf_pulse_duty_cycle
          - DC(연속): use_dc_power, dc_power
          - (옵션) RF(연속): use_rf_power, rf_power  → 값이 오면 표시
        """
        items = []

        # DC Pulse
        # ⚠ EnerPulse EP5 장비 파라미터는 Freq(kHz)/Off Time(us) 뿐이고 듀티는 파생값이다
        #    (매뉴얼 품기28-EPPEP102-V08 p.29/p.60)
        use_dcp = self._b(p, "use_dc_pulse")
        dcpw = self._num(p.get("dc_pulse_power"))
        dcfq = self._num(p.get("dc_pulse_freq"))
        dcoff_raw = p.get("dc_pulse_off_time", p.get("dc_pulse_off_time_us"))
        dcdt = self._num(p.get("dc_pulse_duty", p.get("dc_pulse_duty_cycle")))
        if use_dcp or (dcpw is not None or dcfq is not None
                       or dcoff_raw not in (None, "") or dcdt is not None):
            pw_txt = f"{int(dcpw)} W" if dcpw is not None else "—"
            fq_txt = f"{int(dcfq)} kHz" if dcfq is not None else "keep"
            if dcoff_raw in (None, ""):
                off_txt = "Off keep"
            elif isinstance(dcoff_raw, str) and dcoff_raw.strip().upper() == "DC":
                off_txt = "Off DC"
            else:
                _ov = self._num(dcoff_raw)
                off_txt = f"Off {float(_ov):.1f} µs" if _ov is not None else "Off keep"
            dt_txt = f" (duty {float(dcdt):g}%)" if dcdt is not None else ""
            items.append(f"DC Pulse {pw_txt} @ {fq_txt}, {off_txt}{dt_txt}")

        # RF Pulse
        use_rfp = self._b(p, "use_rf_pulse")
        rfpw = self._num(p.get("rf_pulse_power"))
        rffq = self._num(p.get("rf_pulse_freq"))
        rfdt = self._num(p.get("rf_pulse_duty", p.get("rf_pulse_duty_cycle")))
        if use_rfp or (rfpw is not None or rffq is not None or rfdt is not None):
            pw_txt = f"{int(rfpw)} W" if rfpw is not None else "—"
            # CESAR 는 kHz 실수 허용(0.5kHz=500Hz) — int 절단 금지
            fq_txt = f"{float(rffq):g} kHz" if rffq is not None else "keep"
            dt_txt = f"duty {int(rfdt)}%" if rfdt is not None else "duty keep"
            items.append(f"RF Pulse {pw_txt} @ {fq_txt}, {dt_txt}")

        # DC(연속)
        use_dc = self._b(p, "use_dc_power")
        dcp = self._num(p.get("dc_power"))
        if use_dc or dcp:
            items.append(f"DC1 {int(dcp)} W" if dcp is not None else "DC1 — W")

        # DC2(연속) — 사용 체크 + 양수 값일 때만 표기 (미사용 시 노이즈 방지)
        use_dc2 = self._b(p, "use_dc_power2")
        dcp2 = self._num(p.get("dc_power2"))
        if use_dc2 and dcp2:
            items.append(f"DC2 {int(dcp2)} W")

        # RF(연속) — 장비가 지원하지 않아도 값이 주어지면 묵시적으로 표기(안 들어오면 생략)
        use_rf = self._b(p, "use_rf_power")
        rfp = self._num(p.get("rf_power"))
        if use_rf or rfp:
            items.append(f"RF {int(rfp)} W" if rfp is not None else "RF — W")

        return " / ".join(items) if items else "—"

    # ========== Qt 슬롯들 ==========
    @Slot(dict)
    def notify_process_started(self, params: dict):
        # 실행 컨텍스트 초기화
        self._last_started_params = dict(params) if params else None
        self._errors.clear()
        self._run_errors.clear()
        self._error_seen.clear()
        self._finished_sent = False
        self._buffer.clear()  # 이전 집계 카드 등 모두 제거

        p = params or {}

        # 공정 이름 (종료와 동일하게 폴백 확장)
        name = (p.get("process_note")
                or p.get("process_name")
                or p.get("Process_name")
                or "Untitled")

        # 챔버 정보 (ch -> chamber -> prefix)
        ch_txt = ""
        ch_val = p.get("ch")
        if ch_val in (None, ""):
            ch_val = p.get("chamber")

        if ch_val not in (None, ""):
            try:
                ch_txt = f"CH{int(ch_val)}"
            except Exception:
                ch_txt = str(ch_val).strip() or ""

        if not ch_txt:
            prefix = str(p.get("prefix", "")).strip()
            if prefix:
                head = prefix.split()[0] # "CH1 Sputter" → "CH1"
                if head.upper().startswith("CH"):
                    ch_txt = head

        # 서브타이틀: "CH1 · Plasma Cleaning" / "CH2 · 공정명" 이런 식으로 표시
        subtitle = f"{ch_txt} · {name}" if ch_txt else name

        guns = self._guns_and_targets(p)
        pwr  = self._power_summary(p)
        sh_delay  = self._fmt_min(p.get("shutter_delay", 0))
        proc_time = self._fmt_min(p.get("process_time", 0))

        # 필드에 Chamber도 추가
        fields = {
            "사용 Guns / 타겟": guns if guns else "—",
            "파워": pwr if pwr else "—",
            "Shutter Delay": sh_delay,
            "Process Time": proc_time,
        }
        # 두께 모니터 Thickness 모드 — 메인 공정은 목표 두께 도달 시 종료(Time 모드 카드는 그대로)
        if p.get("thickness_mode"):
            with contextlib.suppress(Exception):
                def _m(sec):
                    return "—" if sec in (None, "") else f"{float(sec) / 60.0:.1f}분"
                fields["Process Time"] = (f"목표 두께 {float(p.get('thickness')):g} nm "
                                          f"(예상 {_m(p.get('thickness_expected_s'))}, 상한 {_m(p.get('thickness_limit_s'))})")
                fields["종료 방식"] = "Thickness"
                if p.get("thickness_factor_note"):          # 레시피 tooling·density·z_factor 를 하나라도 썼으면
                    fields["Factor"] = str(p.get("thickness_factor_note"))
        if ch_txt:
            # 맨 위에 Chamber를 보이게 하고 싶으면 이렇게 앞에 넣어도 됨
            fields = {"Chamber": ch_txt, **fields}

        self._post_card(
            title="공정 시작",
            subtitle=subtitle,
            status="INFO",
            fields=fields,
            urgent=True,
            route_params=params,
        )

    @Slot(bool, dict)
    def notify_process_finished_detail(self, ok: bool, detail: dict):
        # ✅ detail 우선 + 시작 파라미터 fallback
        merged = {}
        merged.update(self._last_started_params or {})
        merged.update(detail or {})

        # 공정 이름
        name = (merged.get("process_name")
                or merged.get("process_note")
                or merged.get("Process_name")
                or "Untitled")

        stopped  = bool(merged.get("stopped"))
        aborting = bool(merged.get("aborting"))

        errs: List[str] = list(merged.get("errors") or [])
        if not errs and self._run_errors:
            errs = list(self._run_errors)

        # ✅ 챔버 정보 추출 (ch 또는 prefix에서)
        ch_txt = ""
        ch_val = merged.get("ch")
        if ch_val in (None, ""):
            ch_val = merged.get("chamber")

        if ch_val not in (None, ""):
            try:
                ch_txt = f"CH{int(ch_val)}"
            except Exception:
                ch_txt = str(ch_val).strip() or ""

        if not ch_txt:
            prefix = str(merged.get("prefix", "")).strip()
            if prefix:
                head = prefix.split()[0]  # "CH1 Sputter" → "CH1"
                if head.upper().startswith("CH"):
                    ch_txt = head

        # ✅ 종료 사유/상태 구성
        if ok:
            subtitle_base = "정상 종료"
            status = "SUCCESS"
            fields = {"공정 이름": name}
        else:
            status = "FAIL"
            if stopped:
                subtitle_base = "사용자 Stop으로 종료"
                fields = {"공정 이름": name}
            elif aborting:
                subtitle_base = "긴급 중단으로 종료"
                fields = {"공정 이름": name}
            else:
                subtitle_base = "오류로 종료"
                if errs:
                    preview = " • " + "\n • ".join(errs[:3])
                    if len(errs) > 3:
                        preview += f"\n(+{len(errs)-3}건 더)"
                    fields = {"공정 이름": name, "원인": preview}
                else:
                    fields = {"공정 이름": name, "원인": "알 수 없음"}

        # ✅ Arc (런 누적) — 두 값이 모두 있을 때만 표기
        _sa = merged.get("soft_arc_count")
        _ha = merged.get("hard_arc_count")
        if _sa is not None and _ha is not None:
            with contextlib.suppress(Exception):
                fields.setdefault("Arc (런 누적)", f"Soft {int(_sa)} / Hard {int(_ha)}")

        # ✅ chuck position / warnings (기존 유지)
        pos = merged.get("chuck_position")
        if pos:
            fields.setdefault("Chuck Position", str(pos))

        # ✅ 두께 모니터 — 종료 방식·최종 두께(런타임이 기록을 넣었을 때만)
        if merged.get("thickness_end"):
            fields.setdefault("종료 방식", str(merged.get("thickness_end")))
        if merged.get("thickness_final"):
            fields.setdefault("최종 두께", str(merged.get("thickness_final")))
        if merged.get("thickness_jumps"):
            fields.setdefault("큰 튐", str(merged.get("thickness_jumps")))

        warns: List[str] = list(merged.get("warnings") or [])
        if warns:
            preview = " • " + "\n • ".join(warns[:3])
            if len(warns) > 3:
                preview += f"\n(+{len(warns)-3}건 더)"
            fields.setdefault("주의", preview)

        # ✅ 결과 텍스트를 fields로 이동 (subtitle은 공정명만)
        fields = {"결과": subtitle_base, **fields}

        if ch_txt:
            subtitle = f"{ch_txt} · {name}"
            fields = {"Chamber": ch_txt, **fields}
        else:
            subtitle = name  # 챔버가 없으면 공정명만

        self._post_card("공정 종료", subtitle, status, fields, route_params=merged)

        # 종료 카드와 함께 누적 오류 집계 카드 1장도 같이 나가도록 (기존 유지)
        self._upsert_error_card()
        self.flush()
        self._finished_sent = True
        self._errors.clear()
        self._run_errors.clear()
        self._error_seen.clear()

    @Slot(bool)
    def notify_process_finished(self, ok: bool):
        if self._finished_sent:
            self._upsert_error_card()
            self.flush()
            return

        merged = dict(self._last_started_params or {})
        name = (merged.get("process_note")
                or merged.get("process_name")
                or merged.get("Process_name")
                or "Untitled")

        # 챔버 추출
        ch_txt = ""
        ch_val = merged.get("ch")
        if ch_val in (None, ""):
            ch_val = merged.get("chamber")
        if ch_val not in (None, ""):
            try:
                ch_txt = f"CH{int(ch_val)}"
            except Exception:
                ch_txt = str(ch_val).strip() or ""
        if not ch_txt:
            prefix = str(merged.get("prefix", "")).strip()
            if prefix:
                head = prefix.split()[0]
                if head.upper().startswith("CH"):
                    ch_txt = head

        subtitle_base = "정상 종료" if ok else "오류로 종료"  # 용어도 detail쪽과 맞추기
        fields = {"결과": subtitle_base}

        if ch_txt:
            subtitle = f"{ch_txt} · {name}"
            fields = {"Chamber": ch_txt, **fields}
        else:
            subtitle = name

        self._post_card(
            "공정 종료",
            subtitle,
            "SUCCESS" if ok else "FAIL",
            fields=fields,
            route_params=merged
        )

        self._upsert_error_card()
        self.flush()
        self._finished_sent = True
        self._errors.clear()
        self._run_errors.clear()
        self._error_seen.clear()

    @Slot(str)
    def notify_text(self, text: str):
        self._post_text(text, route_params=self._last_started_params)

    @Slot(str)
    def notify_error(self, reason: str):
        pretty = (reason or "unknown").strip()
        self._errors.append(pretty)
        self._run_errors.append(pretty)
        self._error_seen.add(pretty)
        self._upsert_error_card()

    @Slot(str, str)
    def notify_error_with_src(self, src: str, reason: str):
        base = (reason or "unknown").strip()
        pretty = f"[{src}] {base}" if src else base
        self._errors.append(pretty)
        self._run_errors.append(pretty)
        self._error_seen.add(pretty)
        self._upsert_error_card()

    # ------------------------------------------------------------------
    # ✅ HOST/통신 계열 오류: '끝'이 없어서 집계하지 말고 발생 즉시 전송
    #    - util/error_reporter.notify_all() 이 이 경로를 우선 호출함
    #    - 기존 notify_error_with_src() 는 (공정 중) 누적 집계 카드 용도로 유지
    # ------------------------------------------------------------------
    @Slot(str, str, str)
    def notify_error_event(self, src: str, error_code: str, message: str,
                           *, link_event: bool = False):
        """통신/서버 계열 오류를 **발생 즉시** Google Chat에 전송한다.

        주의:
        - 여기서는 self._errors(집계용)에 넣지 않는다. (모아보내기 방지)
        - link_event=True 는 PLC 링크 끊김 알림 자체(main._on_plc_conn_change)에서만 쓴다.
          그 외 호출은 링크 다운 중 PLC 연결계 코드(E401/E402)의 채팅 전송만 생략된다
          (오류 처리·로그·호스트 응답은 그대로).
        - message는 이미 1줄로 정리된 상태를 기대하지만,
        여기서도 한 번 더 '\\n'/'\\r'을 제거해 안전하게 보정한다.
        """

        src = (src or "HOST").strip() or "HOST"
        code = (error_code or "").strip().upper()

        # message 정규화(줄바꿈 제거)
        msg = (message or "").replace("\r", "\n")
        msg = " ".join(msg.splitlines()).strip()

        # 메시지에 코드가 이미 들어있는 경우(예: "E401 | ...") 중복 제거
        if code and msg.upper().startswith(code):
            tail = msg[len(code):].lstrip()
            if tail.startswith("|"):
                tail = tail[1:].lstrip()
            elif tail.startswith(":"):
                tail = tail[1:].lstrip()
            msg = tail or msg

        # cause / fix 분리(표시를 깔끔하게)
        cause = msg
        fix = ""
        if "해결방법:" in msg:
            a, b = msg.split("해결방법:", 1)
            cause = a.strip()
            fix = b.strip()

        subtitle = f"[{src}] {code} | {cause}" if code else f"[{src}] {cause}"
        fields = {"해결방법": fix} if fix else None

        # (a) 링크 차단: PLC 연결계 코드의 개별 "장비 오류" 카드는 링크 상태·타이밍과 무관하게 항상 억제한다.
        #     (down 전이보다 먼저 온 오류가 카드로 새던 창을 없앤다 — 건수만 세어 재연결 카드에 싣는다)
        #     server_page/ERROR 로그에는 그대로 남고, 공정 이벤트 카드(E3xx 등)는 억제 대상이 아니다.
        if (not link_event) and self._plc_link_suppress_on() \
           and code in self._plc_link_codes():
            link_state.note_suppressed(code)
            return

        # (b) 일반 중복 억제(이 함수가 유일한 관문이므로 여기서만).
        #    창 안 재발은 세기만 하고, 창 만료 후 재발은 요약을 subtitle 끝에 덧붙여 새 사이클 시작
        send, suffix = self._err_dedup_decide((src, code, cause[:120]), now=time.monotonic())
        if not send:
            return
        subtitle = subtitle + suffix

        # urgent=True: 버퍼에 쌓지 말고 즉시 전송(루프가 없으면 flush 때 전송)
        self._post_card("장비 오류", subtitle=subtitle, status="FAIL", fields=fields, urgent=True)

    # ── PLC 링크 다운 중 연결계 카드 억제 ─────────────────────────────
    @staticmethod
    def _plc_link_suppress_on() -> bool:
        try:
            from lib import config_common as _cc
            return bool(getattr(_cc, "CHAT_PLC_LINK_SUPPRESS", True))
        except Exception:
            return True

    @staticmethod
    def _plc_link_codes() -> Set[str]:
        """CHAT_PLC_LINK_CODES 를 대문자·공백 제거 set 으로 정규화."""
        try:
            from lib import config_common as _cc
            codes = getattr(_cc, "CHAT_PLC_LINK_CODES", ["E401", "E402"])
        except Exception:
            codes = ["E401", "E402"]
        if isinstance(codes, str):
            codes = codes.split(",")
        return {str(c).strip().upper() for c in codes if str(c).strip()}

    # ── 오류 카드 중복 억제 ──────────────────────────────────────────
    @staticmethod
    def _err_dedup_window_s() -> float:
        """CHAT_ERR_DEDUP_S (초). 0 이면 억제 안 함."""
        try:
            from lib import config_common as _cc
            return max(0.0, float(getattr(_cc, "CHAT_ERR_DEDUP_S", 60.0)))
        except Exception:
            return 60.0

    @staticmethod
    def _err_dedup_summary(elapsed_s: float, n: int) -> str:
        return f" | 직전 {elapsed_s:.0f}초 동안 같은 오류 {int(n)}회 반복"

    def _err_dedup_decide(self, key: Tuple[str, str, str], *, now: float) -> Tuple[bool, str]:
        """(전송 여부, subtitle 접미사). 창=0 이면 항상 (True, "").
        억제된 건이 있는 채로 만료된 다른 키는 여기서 훑어 요약 카드를 먼저 내보낸다(타이머 없음)."""
        win = self._err_dedup_window_s()
        if win <= 0.0:
            return True, ""
        suffix = ""
        expired_cards: List[str] = []
        with self._err_dedup_lock:
            for k, st in list(self._err_dedup.items()):
                if k == key or (now - st["first"]) < win:
                    continue
                if st["n"] > 0:
                    sub_k = f"[{k[0]}] {k[1]} | {k[2]}" if k[1] else f"[{k[0]}] {k[2]}"
                    expired_cards.append(sub_k + self._err_dedup_summary(now - st["first"], int(st["n"])))
                del self._err_dedup[k]
            st = self._err_dedup.get(key)
            if st is not None and (now - st["first"]) < win:
                st["n"] += 1
                send = False
            else:
                if st is not None and st["n"] > 0:
                    suffix = self._err_dedup_summary(now - st["first"], int(st["n"]))
                self._err_dedup[key] = {"first": now, "n": 0}
                while len(self._err_dedup) > 256:
                    oldest = min(self._err_dedup, key=lambda k: self._err_dedup[k]["first"])
                    del self._err_dedup[oldest]
                send = True
        for sub in expired_cards:
            self._post_card("장비 오류", subtitle=sub, status="FAIL", urgent=True)
        return send, suffix

    # ------------------------------------------------------------------
    # ✅ 클라이언트(로봇) 요청 공정 전용 방 — 시작 / 종료 / 에러 3종만
    #    util/host_process_log 의 기록 이벤트(started / finished)를 받아 카드 1장으로 보낸다.
    #    요청 1건 = "시작 → 종료" 또는 "시작 → 에러". 시작 전에 끝나면 "에러" 1장.
    #    성공·STOP → 종료 카드, 그 밖의 결과(거절·실패·중단(재시작)·미확인) → 에러 카드.
    # ------------------------------------------------------------------
    _CLIENT_ERROR_LABELS = {
        "거절": "요청 거절 (시작 전)",
        "실패": "공정 실패",
        "중단(재시작)": "프로그램 재시작으로 중단",
        "미확인": "종료 미확인",
    }

    def notify_client_process(self, kind: str, info: dict) -> None:
        """호스트 요청 공정 기록 이벤트 → 카드 1장. 예외를 밖으로 내지 않는다."""
        try:
            self._notify_client_process(str(kind or ""), dict(info or {}))
        except Exception:
            pass

    @staticmethod
    def _cp_dt(v) -> Optional[datetime]:
        if isinstance(v, datetime):
            return v
        try:
            return datetime.fromisoformat(str(v)) if v else None
        except Exception:
            return None

    @staticmethod
    def _cp_time(dt: Optional[datetime]) -> str:
        """오늘이면 HH:MM:SS, 다른 날이면 MM/DD HH:MM:SS."""
        if not isinstance(dt, datetime):
            return "—"
        if dt.date() != datetime.now().date():
            return dt.strftime("%m/%d %H:%M:%S")
        return dt.strftime("%H:%M:%S")

    @staticmethod
    def _cp_name(info: dict) -> str:
        """공정명: 1개면 그대로, 여러 개면 '첫 공정 외 n개', 없으면 레시피 파일명(확장자 제외)."""
        names = [x.strip() for x in str(info.get("process_names") or "").split(" / ") if x.strip()]
        if len(names) == 1:
            return names[0]
        if len(names) > 1:
            return f"{names[0]} 외 {len(names) - 1}개"
        rn = str(info.get("recipe_name") or "").strip()
        return os.path.splitext(rn)[0] if rn else "—"

    def _notify_client_process(self, kind: str, info: dict) -> None:
        target = str(info.get("target") or "").strip() or "—"
        subtitle = f"{target} · {self._cp_name(info)}"
        rx = self._cp_dt(info.get("received_at"))
        st = self._cp_dt(info.get("started_at"))
        fin = self._cp_dt(info.get("finished_at"))
        rn = str(info.get("recipe_name") or "").strip()
        rc = str(info.get("row_count") or "").strip()
        if rn and rc:
            recipe = f"{rn} (공정 {rc}개)"
        else:
            recipe = rn or (f"공정 {rc}개" if rc else "—")
        rid = str(info.get("request_id") or "").strip()

        if kind == "started":
            fields: Dict[str, Any] = {
                "대상": target,
                "레시피": recipe,
                "요청 시각": self._cp_time(rx),
                "시작 시각": self._cp_time(st),
            }
            if rid:
                fields["request_id"] = rid
            self._post_card("공정 시작", subtitle, "INFO", fields, urgent=True)
            return

        if kind != "finished":
            return

        result = str(info.get("result") or "").strip()
        reason = str(info.get("reason") or "").strip()

        if result in ("성공", "STOP"):
            if result == "성공":
                status = "SUCCESS"
                res_txt = "정상 완료" + (f" · {reason}" if reason else "")
            else:
                status = "WARN"
                res_txt = "STOP" + (f" · {reason}" if reason else "")
            fields = {"대상": target, "결과": res_txt, "레시피": recipe}
            end = fin or datetime.now()
            if st is not None:
                fields["시작 ~ 종료"] = f"{self._cp_time(st)} ~ {self._cp_time(end)}"
                fields["소요"] = f"{max(0.0, (end - st).total_seconds()) / 60.0:.1f}분"
            else:
                fields["종료 시각"] = self._cp_time(end)
            if rid:
                fields["request_id"] = rid
            self._post_card("공정 종료", subtitle, status, fields, urgent=True)
            return

        # 에러: 거절 / 실패 / 중단(재시작) / 미확인 / 그 밖의 결과
        label = self._CLIENT_ERROR_LABELS.get(result, result or "알 수 없음")
        if result == "실패" and st is None:
            label = "공정 실패 (시작 전)"
        send, rep = self._client_err_dedup_decide((target, result, reason[:120]),
                                                  now=time.monotonic())
        if not send:
            return
        fields = {
            "구분": label,
            "사유": reason[:300] if reason else "—",
            "대상": target,
            "레시피": recipe,
            "요청 시각": self._cp_time(rx),
        }
        if st is not None:
            fields["시작 시각"] = self._cp_time(st)
        fields["시각"] = self._cp_time(fin or datetime.now())
        if rep:
            fields["반복"] = rep
        if rid:
            fields["request_id"] = rid
        self._post_card("공정 에러", subtitle, "FAIL", fields, urgent=True)

    def _client_err_dedup_decide(self, key: Tuple[str, str, str], *, now: float) -> Tuple[bool, str]:
        """같은 (대상, 결과, 사유) 에러 카드는 CHAT_ERR_DEDUP_S 안에서 1장만(로봇 재시도 폭주 방지).
        창이 지난 뒤 같은 에러가 다시 나면 그동안 생략한 횟수를 '반복' 칸으로 붙인다. 창=0 이면 항상 보낸다."""
        win = self._err_dedup_window_s()
        if win <= 0.0:
            return True, ""
        with self._err_dedup_lock:
            st = self._client_err_dedup.get(key)
            if st is not None and (now - st["first"]) < win:
                st["n"] += 1
                return False, ""
            rep = ""
            if st is not None and st["n"] > 0:
                rep = f"직전 {now - st['first']:.0f}초 동안 같은 에러 {int(st['n'])}회 더 (생략)"
            self._client_err_dedup[key] = {"first": now, "n": 0}
            for k in [k for k, v in self._client_err_dedup.items()
                      if k != key and v["n"] == 0 and (now - v["first"]) >= win]:
                del self._client_err_dedup[k]
            while len(self._client_err_dedup) > 256:
                oldest = min(self._client_err_dedup, key=lambda k: self._client_err_dedup[k]["first"])
                del self._client_err_dedup[oldest]
            return True, rep

