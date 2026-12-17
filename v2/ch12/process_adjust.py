"""챔버12 공정 중 자유 제어 4종(사용자 지시 3장 (3) — 웹·로컬 화면에서, 로봇 제외. 출처 검사는 core 몫).

챔버K v2/chk/process_engine.py 의 adjust 와 같은 방식: 검사(공정 중·값 범위·이번 공정에서 쓰는 항목) → 지금 블록이 쓰는 중이면
드라이버에 바로 쓰고 되읽어 확인(applied → confirmed/failed), 아직 안 온 블록이 쓰면 그 스텝 값을 바꿔 둔다(scheduled) → 기록
(ProcEvent "adjust": 장비·항목·이전 → 새 값·출처·결과·사유). 항목 표는 blocks.ADJUST_ITEMS(스텝 ref 로 찾는다).
- 지금 쓰기: MFC 유량 FLOW_SET(그 채널 — 확인은 v1 FLOW_SET 확인 경로)·SP1_SET, DC·DC2·RF 연속 새 목표(드라이버 목표값 —
  보정·램프가 따라간다), DC Pulse·RF Pulse set_reference_power(REF_POWER 확인), 히터 apply_target(공정 소유 유지),
  메인 남은 시간(값 = 메인 전체 남은 시간 — 아래), 지금 대기 끝내기(skip_wait = 그 블록 건너뛰기와 같은 정리).
- 메인 남은 시간: 메인이 펄스 파워 변경 시점에서 둘로 나뉘면(process_steps.main_steps change — 앞 구간·뒤 구간 두 DELAY) 값은
  두 구간을 합친 남은 시간이다. 변경 시점 앞이면(앞 구간이 돌고 있거나 메인 전) 앞 구간은 그대로 두고(변경 시점을 지킴) 뒤 구간
  = 값 − 앞 구간 남은 시간(값이 더 짧으면 ADJUST_OUT_OF_RANGE 거부), 뒤 구간이 돌고 있으면 그 남은 시간 = 값. ETA(확정된 종료
  예정)는 메인 전체 남은 시간이 바뀐 만큼 같이 옮긴다(아직 안 온 구간을 바꿀 때도). 메인이 끝났으면 ADJUST_NOT_APPLICABLE.
- 블록 건너뛰기: 블록 정의 skippable 일 때만(아니면 SKIP_NOT_ALLOWED) — 정리(skip_cleanup) 후 그 블록 마지막 스텝 뒤로.
- 일시정지·재개: 블록 정의 pausable 일 때만(PAUSE_NOT_ALLOWED). 대기류 = 타이머 정지(남은 시간 유지, ETA 같이 늦춤),
  파워 켜기 = 아직 안 보낸 파워 명령을 보내지 않고 지금 출력 유지(재개하면 이어서). 히터 SOAK 정지는 히터 엔진 쪽 기능이 없어
  PAUSE_NOT_AVAILABLE(결정 후보).
- 시퀀스 편집: blocks.SequenceState.edit(아직 시작 안 한 블록만, 판 +1, 전체 재검사) → 런 다시 나눔 → 지금 런은 다시 펼쳐 남은
  스텝만 바꾼다(지난 스텝은 같은 블록이라 그대로). 원래 레시피·편집 기록(record())·실제 실행 순서(executed)를 run_end 에 싣는다.
어떤 편집도 정지 순서(STOP·이상 중단은 고정 — 지금 구간 장비), 런 끝 정지(런마다 펼쳐 자동 끝 정지), 인터락·두절 감시(안전 규칙
4단계 — 엔진 밖)를 빼지 못한다. 정지 순서 중에는 넷 다 PROCESS_NOT_RUNNING.
"""
from __future__ import annotations

import copy
import math
from typing import Any, Dict, Optional

from v2.ch12 import blocks as BK
from v2.ch12 import process_steps as PS
from v2.ch12.process_list import USE_KEYS, derive_params, plan_runs

_CH = {"ar_flow": 1, "o2_flow": 2, "n2_flow": 3}
MAIN_KEY = "process.main_remaining"
_TIMER_BLOCKS = ("wait", "main", "test", "row_delay")


class AdjustMixin:
    def _init_adjust(self) -> None:
        self.overrides: Dict[str, Any] = {}
        self.adjusted: Dict[str, dict] = {}
        self._main_recipe: Dict[Any, float] = {}            # 런마다 메인 전체 길이(초, 조정 전 구간 합 — 화면 '레시피 값')
        self.reject_detail = ""
        self._abort_code: Optional[str] = None
        self._stop_user = True
        self._stopping = False                  # STOP·이상 중단이 시작됨(정지 순서가 끝나고 런이 정리될 때까지) — 시퀀스 편집 거부

    # ───────── 공통 ─────────
    def _active_run(self) -> bool:
        r = self.runner
        return bool(r.is_running and not r.shutdown and not r.stop_requested)

    def _rec(self, device: str, item: str, old: Any, new: Any, source: str, result: str, reason: Optional[str],
             by: Optional[str]) -> None:
        self.emit("adjust", f"{device}.{item} {old!r} → {new!r} ({result})", reason,
                  level="warn" if result in ("rejected", "failed") else "info",
                  device=device, item=item, old=old, new=new, source=source, by=by, result=result, reason=reason,
                  run_id=self.run_id)
        self.log("Process", f"[ADJUST] {device}.{item}: {old!r} → {new!r} ({result}{', ' + reason if reason else ''}, "
                            f"출처 {source})")

    def _ref_steps(self, key: str):
        """(지난 스텝들, 남은 스텝들) — 이 항목(ref)을 쓰는 지금 런의 스텝."""
        r = self.runner
        steps = r.steps if r.is_running and not r.shutdown else []
        past = [s for i, s in enumerate(steps) if s.ref == key and i <= r.idx]
        fut = [s for i, s in enumerate(steps) if s.ref == key and i > r.idx]
        return past, fut

    @staticmethod
    def _step_value(s) -> Any:
        if s.action == "MFC_CMD":
            return s.params[1].get("value")
        if s.action == "DELAY":
            return (s.duration or 0) / 1000.0
        return s.value

    def _set_step_value(self, s, v: float) -> None:
        if s.action == "MFC_CMD":
            args = dict(s.params[1])
            args["value"] = float(v)
            s.params = (s.params[0], args)
        elif s.action == "DELAY":
            s.duration = int(round(float(v) * 1000.0))
        else:
            s.value = float(v)

    # ═══════════════════════ PROCESS_ADJUST ═══════════════════════
    def adjust(self, device: str, item: str, value: Any, source: str = "web", by: Optional[str] = None) -> Optional[str]:
        ai = BK.adjust_item(str(device), str(item))
        if ai is None:
            self.reject_detail = f"{device}.{item} — 모르는 항목"
            self._rec(str(device), str(item), None, value, source, "rejected", "BAD_ARGS", by)
            return "BAD_ARGS"
        if not self._active_run():
            self._rec(device, item, None, value, source, "rejected", "PROCESS_NOT_RUNNING", by)
            return "PROCESS_NOT_RUNNING"
        e = BK._check_param(ai.param, value)
        if not e and ai.param.type in ("float", "int") and not math.isfinite(float(value)):
            e = "유한한 숫자여야 함"
        if not e:                                           # 장비 최대(11-09 C2, D11 — 고쳐 쓰지 않고 거부)
            lim = self.adjust_max(ai)
            if lim is not None and float(value) > lim:
                e = f"{value:g} > {lim:g} ({ai.label.replace('₂', '2')} 최대 — {self.adjust_max_key(ai)})"   # 거부 글은 묶음 16 전과 같게(O2·N2)
        if e:
            self.reject_detail = e
            why = "BAD_ARGS" if ("숫자" in e or "true/false" in e) else "ADJUST_OUT_OF_RANGE"
            self._rec(device, item, None, value, source, "rejected", why, by)
            return why
        if ai.key == "process.skip_wait":
            if value is not True:
                return "BAD_ARGS"
            inst = self.cur_inst
            if inst is None or inst.type not in _TIMER_BLOCKS + ("base_wait", "pressure_ctrl", "pressure_boost",
                                                                  "heater_wait", "heater_hold", "rga_scan"):
                self._rec(device, item, None, True, source, "rejected", "ADJUST_NOT_APPLICABLE", by)
                return "ADJUST_NOT_APPLICABLE"
            why = self.skip_block(source, by)
            self._rec(device, item, None, True, source, "rejected" if why else "applied", why, by)
            return why
        past, fut = self._ref_steps(ai.key)
        if not past and not fut:
            self._rec(device, item, None, value, source, "rejected", "ADJUST_NOT_USED", by)
            return "ADJUST_NOT_USED"
        if ai.key == MAIN_KEY:
            return self._adjust_main_remaining(ai, float(value), source, by)
        v = float(value)
        old = self.overrides.get(ai.key)
        if old is None:
            old = self._step_value((past or fut)[-1] if past else fut[0])
        gas, c, levels = self.gas_levels_of(ai.key) if ai.device == "mfc" else (None, None, ())
        if levels:                                          # 단계 설정이 있는 가스 — 규칙 C(D420, process_gas_steps)
            busy = self._gas_busy(gas, c)
            if busy:
                self.reject_detail = busy
                self._rec(device, item, old, v, source, "rejected", "ADJUST_GAS_STEP", by)
                return "ADJUST_GAS_STEP"
            if fut:
                self.gas_restep_future(ai.key, v)          # 아직 안 한 가스 주입 — 새 목표로 묶음(중간값 포함) 다시 펼침
            ups = PS.gas_up_levels(levels, float(old or 0.0), v) if past else []
            self.overrides[ai.key] = v
            self.adjusted[ai.key] = {"by": by, "t": self.clock.wall(), "source": source}
            if ups:                                         # 흐르는 중 올림 — 중간값을 작은 순서대로(각 도달 판정) 뒤 새 값
                self._rec(device, item, old, v, source, "applied", None, by)
                self.gas_steps_start(ai, gas, c, ups, v, old, source, by)
                return None
            live = bool(past) and self._apply_live(ai, v, old, source, by)   # 내림·중간값 없음 — 바로(예전과 같음)
            self._rec(device, item, old, v, source, "applied" if live else "scheduled", None, by)
            return None
        busy = self._live_busy(ai) if past else None
        if busy:                                            # 지금 블록에 쓸 수 없는 때 — 받으면 '예약'으로만 남는다(D451)
            self.reject_detail = busy
            self._rec(device, item, old, v, source, "rejected", "ADJUST_NOT_APPLICABLE", by)
            return "ADJUST_NOT_APPLICABLE"
        for s in fut:
            self._set_step_value(s, v)
        self.overrides[ai.key] = v
        self.adjusted[ai.key] = {"by": by, "t": self.clock.wall(), "source": source}
        live = bool(past) and self._apply_live(ai, v, old, source, by)
        self._rec(device, item, old, v, source, "applied" if live else "scheduled", None, by)
        return None

    # 장비 최대 — 공정 시작(start)이 목표를 자르던 한도(v1 설정)와 같은 것. 파워는 이 값을 넘으면 거부한다(고쳐 쓰지 않음).
    # RF Pulse 는 v1 에 펄스 전용 최대가 없어 RF 계열 최대(RF_MAX_POWER)를 쓴다(결정 D402 — 사용자 확인 필요).
    # CH2 RF 연속은 운전 상한 RF_OPERATING_MAX_W(R — 사용자 결정 2026-11-27, D432. 예전 RF_MAX_POWER 600 은 실제로 약 361 W 에서 막혔다)
    _MAX_KEYS = {"dc.power": "DC_MAX_POWER", "dc2.power": "DC_MAX_POWER", "rf.power": "RF_OPERATING_MAX_W",
                 "dcp.power": "DCP_MAX_POWER_W", "rfp.power": "RF_MAX_POWER"}

    def adjust_max_key(self, ai) -> str:
        return "CH2_HEATER_MAX_TEMP·CH2_HEATER_SV_LIMIT_C" if ai.key == "heater.target" else self._MAX_KEYS.get(ai.key, "")

    def adjust_max(self, ai) -> Optional[float]:
        """그 항목의 설정 최대(없으면 None — 유량·압력·시간은 레시피 검증과 같은 범위: 0 이상)."""
        if ai.key == "heater.target":
            from v2.ch12.recipe_check import heater_limit_c
            return float(heater_limit_c(self.cfg))
        if ai.key == "rf.power":                             # R — 운전 상한(전원 정격보다 크지 않게, 드라이버와 같은 값)
            from v2.ch12.recipe_check import rf_operating_max
            return float(rf_operating_max(self.cfg))
        k = self._MAX_KEYS.get(ai.key)
        if k is None:
            return None
        try:
            return float(self.cfg[k])
        except Exception:
            return None

    def _live_busy(self, ai) -> Optional[str]:
        """지금 블록의 장비가 새 값을 받을 수 없는 때의 거부 글(없으면 None). RF 연속 Ref.p 안정화 대기 중 — 대기 판정이 목표에
        걸려 있어 드라이버 retarget 이 거부한다(D451)."""
        if ai.key == "rf.power":
            d = self.actions.rf
            if d is not None and getattr(d, "running", False) and getattr(d, "state", "") == "REF_P_WAITING":
                return "RF Ref.p(반사파) 안정화 대기 중 — 대기가 끝난 뒤 다시"
        return None

    def _apply_live(self, ai, v: float, old: Any, source: str, by: Optional[str]) -> bool:
        a, key = self.actions, ai.key

        def confirm(reason: Optional[str]) -> None:
            self._rec(ai.device, ai.item, old, v, source, "confirmed" if reason is None else "failed", reason, by)
        if ai.device == "mfc":
            # 공정 모니터(D423): 보낼 때 그 항목 판정 쉼 → 확정되면 기준 = 새 값(새 기준에 처음 들어올 때까지 미룸) / 실패면 그대로
            mk = "pressure" if key == "mfc.wp" else self.mon_key_of_channel(_CH[ai.item])
            self.mon_hold(mk, "공정 중 값 바꾸기")

            def done(reason: Optional[str]) -> None:
                if reason is None:
                    self.mon_set(mk, v, "공정 중 값 바꾸기")
                else:
                    self.mon_release(mk)
                confirm(reason)
            if key == "mfc.wp":
                a.mfc.sp_set(1, v, owner=a.owner, on_done=lambda k, r, d: done(r))
            else:
                a.mfc.set_flow(_CH[ai.item], v, owner=a.owner, on_done=lambda k, r, d: done(r))
            return True
        if key in ("dc.power", "dc2.power", "rf.power"):
            d = a.dc.get(1 if key == "dc.power" else 2) if key != "rf.power" else a.rf
            if d is None or not getattr(d, "running", False):
                return False
            return d.retarget(float(v)) is not None        # start() 와 같은 제한·카운터·과전류 한계(제한된 목표 기준). RF 는 운전 상한을 넘으면 None(R)
        if key in ("dcp.power", "rfp.power"):
            d = a.dcp if key == "dcp.power" else a.rfp
            if d is None or d.worker is None:
                return False
            d.set_reference_power(v, pause_polling=True, on_done=lambda r, ok: confirm(None if ok else (r or "FAILED")))
            return True
        if key == "heater.target":
            h = self.heater
            if h is None:
                return False
            h.apply_target(v, owner="process", on_done=lambda ok, why="": confirm(None if ok else (why or "FAILED")))
            return True
        return False

    # ── 메인 남은 시간(앞·뒤 구간) ──
    def main_remaining_parts(self):
        """(돌고 있는 메인 구간의 남은 초 — 메인 구간이 돌고 있지 않으면 None, 아직 안 한 메인 구간 스텝들)."""
        r = self.runner
        _past, fut = self._ref_steps(MAIN_KEY)
        cur = r.current
        left = None
        if cur is not None and cur.ref == MAIN_KEY:
            left = r.remaining_s()
            if left is None:                                # 구간에 막 들어가 타이머가 아직 없음 — 그 구간 전체
                left = float(self._step_value(cur) or 0.0)
        return left, fut

    def main_remaining_total(self) -> Optional[float]:
        """메인 전체 남은 시간(초) — 돌고 있는 구간의 남은 초 + 아직 안 한 구간 합. 메인이 끝났으면 None."""
        left, fut = self.main_remaining_parts()
        if left is None and not fut:
            return None
        return (left or 0.0) + sum(float(self._step_value(s) or 0.0) for s in fut)

    def _main_recipe_s(self) -> Optional[float]:
        """메인 전체 길이(조정 전 — 처음 본 구간 합을 런마다 기억)."""
        past, fut = self._ref_steps(MAIN_KEY)
        if not past and not fut:
            return None
        return self._main_recipe.setdefault(self.run_id, sum(float(self._step_value(x) or 0.0) for x in past + fut))

    def _adjust_main_remaining(self, ai, v: float, source: str, by: Optional[str]) -> Optional[str]:
        r = self.runner
        self._main_recipe_s()                               # 바꾸기 전 길이를 기억(화면 레시피 값)
        left, fut = self.main_remaining_parts()
        old = self.main_remaining_total()
        if old is None:
            self.reject_detail = "메인 공정이 이미 끝남"
            self._rec(ai.device, ai.item, None, v, source, "rejected", "ADJUST_NOT_APPLICABLE", by)
            return "ADJUST_NOT_APPLICABLE"
        old = round(old, 1)
        live = left is not None
        if live and not fut:                                # 나뉘지 않은 메인·뒤 구간이 돌고 있음 — 그 남은 시간 = 값(ETA 같이)
            r.set_remaining(v)
        else:
            keep = (left or 0.0) + sum(float(self._step_value(s) or 0.0) for s in fut[:-1])   # 변경 시점까지(그대로)
            if fut[:-1] or live:
                if v < keep - 1e-6:
                    self.reject_detail = (f"메인 남은 시간 {v:g} s < 파워 변경 시점까지 남은 {keep:.0f} s — 변경 전 구간보다 "
                                          f"짧게 줄일 수 없음(변경 시점 뒤에 다시 줄이거나 지금 블록 건너뛰기)")
                    self._rec(ai.device, ai.item, old, v, source, "rejected", "ADJUST_OUT_OF_RANGE", by)
                    return "ADJUST_OUT_OF_RANGE"
            last = fut[-1]
            prev = float(self._step_value(last) or 0.0)
            self._set_step_value(last, max(0.0, v - keep))
            with r.lk:
                r.eta.shift(max(0.0, v - keep) - prev)      # 확정된 종료 예정도 같은 만큼(아직 확정 전이면 그대로 — 확정 때 합산)
        self.overrides[ai.key] = v
        self.adjusted[ai.key] = {"by": by, "t": self.clock.wall(), "source": source}
        self._rec(ai.device, ai.item, old, v, source, "applied" if live else "scheduled", None, by)
        return None

    def adjust_state(self) -> Optional[list]:
        """항목마다 {device, item, value, recipe, adjusted, scope} — 공정 밖이면 None."""
        if not self._active_run():
            return None
        out = []
        for ai in BK.ADJUST_ITEMS:
            past, fut = self._ref_steps(ai.key)
            scope = "live" if past and (ai.device != "process") else "future" if fut else ("done" if past else "unused")
            if ai.key == MAIN_KEY:
                cur = self.runner.current
                scope = "live" if cur is not None and cur.ref == ai.key else ("future" if fut else "unused")
            recipe = self._step_value((past or fut)[-1] if past else fut[0]) if (past or fut) else None
            if ai.key == MAIN_KEY:                           # 메인 전체(앞·뒤 구간 합) — 레시피 값도 구간 합
                recipe = self._main_recipe_s()
                tot = self.main_remaining_total()
                val = tot if scope == "live" else (self.overrides.get(ai.key, tot) if scope == "future" else None)
            else:
                val = self.overrides.get(ai.key, recipe)
            out.append({"device": ai.device, "item": ai.item, "value": val, "recipe": recipe, "scope": scope, "max": self.adjust_max(ai),
                        "adjusted": dict(self.adjusted[ai.key]) if ai.key in self.adjusted else None,
                        "stepping": self.gas_stepping_state(ai.key)})          # 규칙 C — 흐르는 중 단계 진행(없으면 None)
        return out

    # ═══════════════════════ 블록 건너뛰기 ═══════════════════════
    def _cur_def(self):
        inst = self.cur_inst
        return (inst, BK.by_type()[inst.type]) if inst is not None else (None, None)

    def skip_block(self, source: str = "web", by: Optional[str] = None) -> Optional[str]:
        if self.state_name == "COOLDOWN" and self.cur_inst is None and isinstance(self.cur_block, int) and \
                0 <= self.cur_block < len(self.blocks) and self.blocks[self.cur_block]["type"] == "row_delay":
            return "SKIP_NOT_ALLOWED"                       # delay 행(러너 대기)은 STOP 으로만(v1)
        if not self._active_run():
            return "PROCESS_NOT_RUNNING"
        inst, d = self._cur_def()
        if inst is None or d is None or inst.auto or not d.skippable:
            self.reject_detail = f"{inst.type if inst else '-'}: 건너뛸 수 없는 블록"
            self.emit("skip", self.reject_detail, "SKIP_NOT_ALLOWED", level="warn", source=source, by=by)
            return "SKIP_NOT_ALLOWED"
        a = self.actions
        t = inst.type
        if t in ("heater_wait", "heater_hold") and self.heater is not None:
            self.heater.heater_cancel()
        if t == "rga_scan":
            self.runner.rga_abandoned = True
        if t in ("main", "thickness_main"):
            a.oes_stop()
        last = inst.first_step + inst.n_steps - 1
        self.runner.request_skip(last)                     # 지금 기대를 먼저 내린다(취소 결과가 실패로 오지 않게)
        with self.lk:
            ex = self.runner.expect
            if ex is not None:
                ex.cancel("skip")
                self.runner.expect = None
        if t == "base_wait":
            a.ig.cancel_wait("skip")
        if t in ("pressure_ctrl", "pressure_boost"):
            def cancel_wait_pressure() -> None:
                for op in list(a.mfc.runner.ops):
                    if not op.done and getattr(op, "name", "") == "WAIT_PRESSURE":
                        a.mfc.runner.cancel(op, "SKIPPED", "블록 건너뛰기")
            a.mfc.runner.call_in_worker(cancel_wait_pressure, "mfc:skip")
        self.log("Process", f"[SKIP] 블록 {self.block_no()} {t} 건너뛰기 — 정리: {', '.join(d.skip_cleanup)} (출처 {source})")
        self._block_end("skipped")
        self.emit("skip", f"{self.block_no()} {t}", data={"block_no": self.block_no(), "type": t, "source": source,
                                                         "by": by, "cleanup": list(d.skip_cleanup), "run_id": self.run_id})
        return None

    # ═══════════════════════ 일시정지·재개 ═══════════════════════
    def pause(self, source: str = "web", by: Optional[str] = None) -> Optional[str]:
        if self.paused:
            return None
        inst, d = self._cur_def()
        delay_row = self.state_name == "COOLDOWN" and self.cur_inst is None and isinstance(self.cur_block, int)
        if not delay_row:
            if not self._active_run():
                return "PROCESS_NOT_RUNNING"
            if inst is None or not d.pausable:
                self.reject_detail = f"{inst.type if inst else '-'}: 멈출 수 없는 블록"
                return "PAUSE_NOT_ALLOWED"
            if inst.type == "heater_wait":
                self.reject_detail = "히터 SOAK 타이머 정지는 히터 엔진에 아직 없음"
                return "PAUSE_NOT_AVAILABLE"
            self.pause_kind = "timer" if inst.type in _TIMER_BLOCKS else "power_hold"
            self.runner.set_pause(True)
            if self.pause_kind == "power_hold":             # 램프 도중이면 목표를 지금 측정 출력으로 고정(11-09 C3)
                held = self.actions.hold_power()
                if held:
                    self.log("Process", f"[PAUSE] 파워 램프 고정: {', '.join(held)} (목표 → 지금 출력)")
        else:
            self.pause_kind = "timer"
        self.paused = True
        self.log("Process", f"[PAUSE] 일시정지 — {d.pause if d else '카운트다운 정지'} (출처 {source})")
        self.emit("pause", "paused", data={"on": True, "kind": self.pause_kind, "source": source, "by": by,
                                           "block_no": self.block_no()})
        return None

    def resume_pause(self, source: str = "web", by: Optional[str] = None) -> Optional[str]:
        if not self.paused:
            return "NOT_PAUSED"
        self.paused = False
        if self.pause_kind == "power_hold":
            rel = self.actions.release_power()
            if rel:
                self.log("Process", f"[PAUSE] 파워 목표 복원: {', '.join(rel)} (램프 계속)")
        self.runner.set_pause(False)
        self.log("Process", f"[PAUSE] 재개 (출처 {source})")
        self.emit("pause", "resumed", data={"on": False, "source": source, "by": by, "block_no": self.block_no()})
        return None

    # ═══════════════════════ 시퀀스 편집 ═══════════════════════
    def started_upto(self) -> int:
        if not self.busy or self.run_idx < 0:
            return 0
        run = self.runs[self.run_idx]
        if self.cur_block is None:
            return run.last + 1
        if self.cur_block < 0:
            return run.first
        return self.cur_block + 1

    def edit_sequence(self, op: Dict[str, Any], source: str = "web", by: Optional[str] = None) -> Optional[str]:
        if self.seq is None:
            return "NO_RECIPE"
        with self.lk:
            # 정지와의 경쟁(11-09 C4) — 확인과 편집이 같은 잠금 안이라 그 사이에 정지가 시작될 수 없다. STOP 요청(engine.stop)·이상 중단
            # (abort)은 이 잠금 안에서 _stopping 을 세우므로 러너가 아직 shutdown 을 세우기 전에 온 정지도 막는다.
            r = self.runner
            if self._stopping or (r.is_running and (r.shutdown or r.stop_requested or r.failed)):
                self.reject_detail = "정지가 시작되어 편집할 수 없음"
                return "PROCESS_NOT_RUNNING"
            k = self.started_upto()
            res = self.seq.edit(op, k, self.cfg, self.n, caps=self.caps, origin=source)
            if not res.ok:
                self.reject_detail = "; ".join(res.errors)[:500]
                self.emit("edit", self.reject_detail, res.reason, level="warn", op=dict(op), rev=self.seq.rev,
                          source=source, by=by)
                return res.reason
            self.blocks = copy.deepcopy(self.seq.blocks)
            self.runs = plan_runs(self.blocks, self.rts, self.rows) if self.runs else []
            if self.runner.is_running and 0 <= self.run_idx < len(self.runs):
                run = self.runs[self.run_idx]
                bl = run.blocks(self.blocks)
                steps, insts = BK.expand(bl, self.cfg, self.n, caps=self.caps)
                r = self.runner
                # 규칙 C(D420): 지난·지금 블록의 가스 묶음은 그때 다시 펼친 모양 그대로(gas_plan), 남은 묶음은 수정값으로 다시 펼친다
                upto = (r.steps[r.idx].block + 1) if 0 <= r.idx < len(r.steps) else 0
                steps = self.apply_gas_plan(steps, insts, self.gas_plan, below_block=upto)
                for s, old in zip(steps[:r.idx + 1], r.steps[:r.idx + 1]):
                    s.value, s.params, s.duration = old.value, old.params, old.duration   # 지난 스텝·수정값 유지
                sc_now = self._sc_now()
                before = {id(x) for x in steps}
                steps = PS.apply_overrides(steps, insts, sc_now, self.overrides, r.idx + 1, self._set_step_value)
                plan = {kb: v for kb, v in self.gas_plan.items() if kb[0] < upto}
                for x in steps[r.idx + 1:]:
                    if id(x) not in before and x.ref and PS.gas_of_key(sc_now, x.ref) is not None:
                        plan[(x.block, x.ref)] = float(x.params[1]["value"])
                self.gas_plan = plan
                r.steps = steps
                self.cur_steps, self.cur_insts = steps, insts
                if self.cur_inst is not None and not self.cur_inst.auto:
                    self.cur_inst = insts[self.cur_inst.index]
                d = derive_params(bl, self.sc)
                self.params.update({x: d[x] for x in USE_KEYS if x in d})
        self.log("Process", f"[EDIT] 레시피 판 {self.seq.rev} — {op.get('op')} (출처 {source})")
        self.emit("edit", f"rev {self.seq.rev}", None, op=dict(op), rev=self.seq.rev, source=source, by=by,
                  blocks=len(self.blocks), record=self.seq.record())
        return None
