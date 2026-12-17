"""챔버12 웹 설정 내보내기 묶음(사용자 지시 3장 (7)) — 웹이 이 묶음 하나로 설정·명령·레시피·블록·스냅샷 화면을 그린다.
챔버K v2/chk/web_schema.py 와 같은 모양·규칙(필드 의미·hash 규칙·EXPORT_VERSION 히스토리) — 챔버12 에만 있는 것은 chambers.

묶음(JSON 하나, bundle()):
  version · hash(정의 내용의 sha256 — 현재값 제외) · paramSchemaHash(params.table().schema_hash — CONFIG_APPLY 의 schemaHash) ·
  configVersion · overriddenKeys(노트북 덮어쓰기가 정한 키, 비밀값 제외)
  params        파라미터 정의(키·이름·묶음·단위·형식·범위·허용값·기본값·현재값 current(실행 값 — 덮어쓰기 반영)·stored(저장 값 —
                config_active, 웹이 첫 설정 버전·CONFIG_APPLY 에 쓰는 값)·overridden·pending·안전 등급·적용 시점·범위(scope)·역할·
                v1 근거·설명·webLocked(웹에서 못 바꾸는 키 — RUN_MODE·EQUIPMENT_ID·UPLINK_IN_SIM)). 비밀값은 default·current·
                stored·pending 모두 null. float 형식 설정값은 늘 float.
  crossRules    키 사이 규칙 설명 · dropped v2 에서 뺀 v1 키(이유·v1 근거·대체 키)
  commands      명령(종류·출처·역할·허용 상태·인자·benchOk …) · preconditions · reasons(사유 코드) · plcButtons ·
                plcHazardText(PLC 버튼 확인창 위험 문구 — D425)
                — 4단계 commands.py 의 public()(또는 COMMANDS 각 항목의 public()). 그 모듈이 아직 없으면 빈 목록.
  recipe        v1 행 레시피 열·E230 행 값 검사 표(web_blocks.definitions().recipe)
  blocks        블록 정의·값 사이 규칙·끝 정지 부분·시퀀스 편집·이어가기 확인(web_blocks.definitions().blocks) + version
                (WEB_BLOCKS_VERSION — 웹 TS 와 다르면 웹 검사를 하지 않음) + cfg(검사·템플릿이 읽는 설정 키·채널 규칙)
  adjust        공정 중 수정 항목(PROCESS_ADJUST — blocks.ADJUST_ITEMS)
  stopSequence  STOP·이상 중단·끝 정지 순서 — 4단계 safety_rules.py 의 public()(없으면 {"fixed": true, "steps": []})
  states        공정 상태 이름(process_states.STATES — 3단계, 없으면 []) · events 웹이 받는 공정 이벤트(종류·data 키)
  eventKinds    event 메시지의 (context.source, context.kind) → 화면 이름·level(main 평소 로그 / detail 상세에서만).
  eventSources  사건 출처(context.source) → 화면 이름(묶음 16).
                warn·error 는 표와 상관없이 늘 보이고, 표에 없는 짝은 detail 로 본다. 챔버는 context.chamber(ch1·ch2·pc·tsp·shared)
  paramGroups   설정(params[].group) 묶음 key → 화면 이름(모든 group 이 있다 — 시험)
  snapshot      1초 스냅샷 열 정의 — tick·process(공정 맥락 <c>.proc.*·목표값 <c>.set.*·프로그램 상태 prog.*)·장비 블록(이름·라벨·
                worker(그 블록을 채우는 1초 읽기 소스 — ch2.dc·ch2.rf·pc.rf 는 plc)·품질 열 <블록>.q·<블록>.age_s) → 필드(column·
                형식 fmt 는 파이썬 format spec 그대로·enumLabels·stateColumn). 열 집합(columns) = hello.snapshotColumns.
  chambers      CH1·CH2·플라즈마 클리닝·TSP 구성 — 블록(1초 행)·가스·목표값 열·공정 맥락 열 접두어, 지원 장비 규칙(supportKeys —
                채널 키 CHn_키 → 공통 키, process_steps.caps_from_cfg)과 지금 값 supports(bundle 만 — 정의에서는 null)·히터·두께.
범위가 파라미터 값에 묶인 항목(paramMin·paramMax)은 웹이 params 의 현재값으로 계산한다.
hash 는 정의만으로 계산한다(현재값·대기값·supports 제외) — 내용이 바뀌면 시험(test_web_schema)의 PINNED 가 달라져 실패한다 —
EXPORT_VERSION 을 올리고 아래 히스토리에 무엇이 바뀌었는지 적는다. 4단계 commands·safety_rules, 3단계 process_states 가 생기면
내용이 바뀌므로 그때 올린다.

버전 히스토리
  1  첫 판(7단계 — 챔버K 묶음 버전 12 의 필드 의미 그대로 + chambers, 챔버별 공정 맥락)
  2  4단계 — commands(명령 표 58+·portalOnly·webOnly·target·PLC 버튼 51·사유 표)·stopSequence(safety_rules.public — 챔버 정지 순서·
     끝 정지 금지 단계·PC/TSP 정지·allStopSequence·powerOffOnly·규칙 S1~S38)·states(process_states.STATES), 1초 행 블록
     ch2.heater(PLC 히터 해독 + 엔진 열)·ch2.thk(두께 판정 — 엔진 열) 추가(chambers.ch2.blocks 에도), eventKinds 에
     monitor_card·anomaly·client_process·error_event·resumed·safety step/error·command·ui·패널 결과·robot_api
  3  화면 빠진 기능(UI-098·118~127) — 명령 THICKNESS_WINDOW(두께 Factor·재료 창 값 읽기 — 결과 value 를 사건 thickness/window 로,
     benchOk), eventKinds 에 thickness/window(상세). state.spectra(OES 스펙트럼 — 묶음 정의 밖)는 hub.py.
  4  빠진 v1 설정(gap) — params 에 쓰기 한도 IG_DRAIN_TIMEOUT_S·MFC_DRAIN_TIMEOUT_S·DCP_DRAIN_TIMEOUT_S·RFPULSE_DRAIN_TIMEOUT_S
     (v1 writer.drain 한도 — 이전에는 crossRules.dropped)
  5  사용자 결정 2026-11-02(D36·D50) — 장비 통신 간격 새 기본값(MFC_GAP_MS 50·IG_GAP_MS 200·CMD_GAP_MS 0·POLL_INTERVAL_MS 8000)과
     쓰기 되읽기 설정 키(MFC·IG·DCP·RFPULSE·PLC 의 *_READBACK_ENABLED·*_REWRITE_MAX·*_REWRITE_GAP_MS)
  6  사용자 결정 2026-11-02(D94) — params 에 RESUME_ENABLED_CH1·CH2·PC·TSP(RESUME_ENABLED 는 네 개로 나뉨) 추가, RESUME_MAX_GAP_S 설명(공통)
  7  사용자 결정 2026-11-02(D07·D11·D23) — RGA_NET(비밀값) 폐지 → RGA_USER·RGA_PASSWORD(설치값, 기본 admin/admin), G 드라이브 경로 기본값 → NAS 같은 경로,
     범위 밖 거부 정리(두께 STALE_S 범위 2~120, 키 사이 규칙 CH2_STM2·CH1_STM2·STM1·CH07, MFC_DELAY_MS 하한 200)
  8  사용자 결정 2026-11-02(D79·D93·D94) — 블록 정의의 이어가기 문구(확인은 켜짐/꺼짐만·장비 설정 쓰기 블록은 처음부터 다시 씀)
  9  2026-11-09 검토 반영 — eventKinds 에 plc turbo_off_long·turbo_back_on(터보 꺼짐 지속 카드), params 에 TURBO_OFF_ALERT_S(공통)·HOST_SERVER_SIM_PORT(설치)·
     RFPULSE_Q_MODE 추가·ROBOT_API_STATUS_TIMEOUT_S·ROBOT_API_TIMEOUT_MARGIN_S 삭제(로봇 서버는 끝까지 기다림), 스냅샷 필드 mfc 밸브 위치(valve_pct)·SP 값
     (sp1~4_mtorr)·선택 SP(sp_active)·ON/OFF 가 R69 실제값(CH1·CH2 — 1초 기록·화면·웹)
  10 2026-11-13 4차 수정(D407~D412) — params: MFC_READ_MODE·MFC_TICK_EVERY·MFC_TICK_ROTATE(MFC 나눠 읽기)·MFC_TICK_GAP_WAIT_MS·MFC_IDLE_HOLD_MS·MFC_CACHE_FRESH_S·MFC_SKIP_IF_READ_WITHIN_MS·
     IG_TICK_GAP_WAIT_MS·IG_CACHE_FRESH_S·IG_PRE_SEND_ABSORB_MS, 새 묶음 supervisor(감시 프로그램·진단: SUPERVISOR_HANG_ENABLED·HEALTH_INTERVAL_S·HANG_TIMEOUT_S·START_GRACE_S,
     DEVICE_TIMING_LOG_ENABLED·INTERVAL_S·RETENTION_DAYS), RFPULSE_Q_MODE 기본 154, DC_LOW_CURRENT_LOWP_MAX_W·THRESH_A(v1 2fc00c4)·DC_OVERCURRENT_I1_A 기본 1.5, 키 사이 규칙 MFC01.
     스냅샷 필드: mfc 읽은 뒤 나이(valve_age_s·on_age_s·sp1~4_age_s·sp_active_age_s — CH1·CH2). state.deviceTiming(장비별 응답 시간 최근 집계 — 진단 화면).
  11 2026-11-16 4차 보완(D413) — params: SUPERVISOR_HANG_TIMEOUT_S 범위 60~3600(이전 10~3600)·SUPERVISOR_HEALTH_INTERVAL_S 범위 1~30(이전 1~600)과 두 설명(코어 잠금 최대 30 s 근거),
     키 사이 규칙 SUP01(멈춤 판단 한도 ≥ 2 × PLC 명령 실행 상한 — SUPERVISOR_HANG_TIMEOUT_S·PLC_TIMEOUT_S·PLC_RECONNECT_RETRY·PLC_RECONNECT_DELAY_S).
  12 2026-11-18 웹 화면 다시 만들기(D414·D415) — eventKinds 에 공정 진행 줄(process block·skip·pause·resume·edit·adjust·recipe_loaded·popup·chat·
     state(PC 결과)·result(TSP 결과) — main, card·schedule_restore — detail), process block 사건 data 에 total·elapsed_s(끝),
     params 에 SIM_MFC_START_SP_MTORR(sim 가상 MFC 시작 SP1~SP5, 기본 0,0,2,2,0 mTorr — 묶음 debug),
     snapshot 필드 fmt 를 format spec 으로 통일('{:.2f}' → '.2f' — 두께 모니터·히터 등 12개).
  13 2026-11-19 보완(D417~D419) — params: CH1·CH2_MFC_FLOW_STABLE_COUNT(가스 도달 판정 연속 횟수 1~180, 기본 3 — v1 main 27decba)·
     CH1·CH2_PROCESS_GAS_STEP_LEVELS(가스 단계 설정 JSON, CH2 기본 {"O2": [9.0, 9.5]})·키 사이 규칙 C05·C06(가스 단계 설정 검사 — v1 E211 과 같음)·
     HUB_KEEP_MAIN(화면 연결 때 다시 보내는 기본 보기 줄, 챔버마다 300), 블록 gas_intro 설명(단계 설정), 거부 사유 ADJUST_GAS_STEP.
  14 2026-11-19 마무리(D420·D421) — params: SIM_MFC_START_SP_MTORR 기본 0,0,30,30,0(sim SP3·SP4 30 mTorr), 거부 사유 ADJUST_GAS_STEP 문구
     (규칙 C — 같은 가스의 단계 진행 중·그 가스 주입 중), state 의 공정 중 값 바꾸기 항목에 stepping(묶음 정의 밖).
  15 2026-11-20 PLC 버튼 확인창·기록(D425) — plcButtons 에 short(짧은 이름)·procChamber(닿는 공정 챔버 — 건 셔터·Power Select 는 CH2)·
     hazard{on, off}(사람·장비 위험), plcHazardText(확인창 위험 문구 — 사람·장비·RF 전용 릴레이), PLC_BUTTON 인자 by_name(웹 서버가 넣는
     로그인 이름), eventKinds command/plc_button(누를 때마다 하나 — plc_manual 대체), 사유 PLC_BUTTON·PLC_BUTTON_FAILED.
  16 2026-11-24 화면 글 용어표(챔버K 묶음 21 과 같은 용어, D430) — 이름표: 스냅샷 필드(PLC 142개는 래더 이름 대신 용어표 이름,
     래더 이름은 desc)·블록·PLC 버튼(label = short = 필드 이름, 래더 이름은 desc)·명령·상태·블록 정의·정지 단계·사건 이름·설정 묶음·
     설정 이름의 옛 말·plcHazardText, 새 eventSources(사건 출처 이름), snapshot 필드 help·reasons[].help(운전자용 설명 — label·help·desc
     3단), 사유 이름(괄호 없이 26자), 새 열 <c>.proc.step_label·사건 process/step(진행 단계 화면 이름 — step_labels). 설정 이름이 바뀌어
     paramSchemaHash 도 바뀜(저장된 설정 파일은 키가 같아 값 그대로 — 시험). 식별자(code·kind·name·key·열 이름)·사건 message·
     v1 스텝 문구는 그대로.
  17 2026-11-26 챔버K 실장비 시험(W-21·W-22) 대조 — E: 공정 단계 대상 'MV'(MAIN_n_GAS_SW) 화면 이름 'Main 가스 열기/닫기'
     (step_label·정지 단계 12 'Main 가스 닫기'·블록 설명). 아래 줄(A·B·C)이 같은 판에 더해진다.
     A: 반사파 대기 여유 폭 — params RF_REFLECTED_HYST_W(1.0 W)·RFPULSE_REFP_HYST_W(1.0 W), eventKinds rf/ref_wait(대기 시작·끝 한 번씩 —
     data phase·ref_w·threshold·max_s / why 풀림·시간 초과·RF 끔·waited_s). 공정 txt 의 v1 문구는 그대로(횟수만 줄어듦).
     B: RF 꺼짐 표시 — snapshot {ch2,pc}.rf.cmd_on(SET 래치 · 쓰기값 > 0 또는 모름)·uncommanded(cmd_on 아님 · Forward ≥
     RF_UNCOMMANDED_FWD_W 5 W), eventKinds rf/rf_uncommanded(warn)·rf_uncommanded_end(info) 시작·끝 한 번씩, params RF_UNCOMMANDED_FWD_W.
     C: 영점 보호 — params ZERO_MIN_IDLE_SEC(10 s), eventKinds mfc/zero_skipped(warn — 걸린 조건)·mfc/zero_wait(남은 시간 기다림, 상세).
  18 2026-11-26 통신 끊김 중단·절전 막기·작은 고침(F·G·H) — F: 안전 규칙 S37 통신 끊김 공정 중단(v1 에 없음 — 사용자 결정 2026-11-26)·
     S38 PLC 재연결 뒤 남은 파워 정리, params PLC_COMM_LOSS_ABORT_SEC(15 s)·MFC_COMM_LOSS_ABORT_SEC(30 s), 사유 PLC_COMM_LOST·MFC_COMM_LOSS
     (safety fired S37 warn 한 번 · run_end 사유). 아래 줄(G·H)이 같은 판에 더해진다.
     G: 윈도우 절전 막기 — params KEEP_AWAKE(always·run·off, 기본 always), eventKinds selfwatch/keep_awake_on·keep_awake_off(상세).
     H: snapshot {ch2,pc}.rf.cmd_on — 래치를 못 읽은 tick(명령 양보)은 마지막 래치 값을 3 s 까지, 명령으로 끈 뒤 5 s 는 uncommanded 아님
     (A/D 가 내려가는 중), params ZERO_WAIT_MAX_SEC(영점 조건 기다림 한도 30 s — mfc/zero_wait·zero_skipped 그대로).
  19 2026-11-27 RF 운전 상한·펄스 전원 끊김 중단·챔버K 와 이름 맞추기·전원 설정 경고(R·P·N·W — 같은 판에 차례로 더해진다).
     R: params RF_OPERATING_MAX_W(CH2 RF, 360 W)·PC_RF_OPERATING_MAX_W(Plasma Cleaning, 340 W)·규칙 RF01(둘 다 ≤ RF_MAX_POWER), RF_MAX_POWER
     설명(전원 정격). 넘는 값은 거부 — 레시피 시작 전 확인(RECIPE_PARAM_ERROR 글)·블록 검사·PC 시작(E230)·공정 중 값 바꾸기(adjust max
     = 운전 상한, ADJUST_OUT_OF_RANGE)·드라이버. W→D/A 환산값은 D/A 범위(PLC_DC_POWER_MAX_W)로만 자른다(D432). 웹 검사 표(web_blocks):
     값 규칙 rf_operating_max(power_on rf_power), 설정 키 RF_MAX_POWER·RF_OPERATING_MAX_W(cfgPlain).
     P: 안전 규칙 S39 펄스 전원 통신 끊김 중단(v1 에 없음 — 사용자 결정 2026-11-27)·S40 펄스 재연결 뒤 끄기, params
     RFPULSE_COMM_LOSS_ABORT_SEC·DCPULSE_COMM_LOSS_ABORT_SEC(30 s, 0 = 끔), 사유 RFP_COMM_LOST·DCP_COMM_LOST(safety fired S39 warn 한 번 ·
     run_end 사유), S40 info RESIDUAL_POWER_OFF(끄기를 다시 보냄 한 번). 정지 순서는 끊긴 펄스의 꺼짐 확인을 기다리지 않는다(D433).
     N: 챔버K 와 이름·말 맞추기 — 사유 MFC_COMM_LOSS 를 지우고 MFC_COMM_LOST(설정 키 MFC_COMM_LOSS_ABORT_SEC 는 그대로, help 는 챔버K 글),
     화면 글 '두절' → '끊김'(MFC 재연결 간격 설명·규칙 S8 글), params RF_UNCOMMANDED_GRACE_SEC(5 s, 0~30 — 예전 고정값 UNCMD_GRACE_S)(D434).
     W: 윈도우 전원 설정 경고 — 시작 때 읽기만, 위험하면 eventKinds selfwatch/power_settings(warn — 평소 로그), 사유 POWER_SETTINGS(info —
     챔버K 와 같은 이름·글)(D435).
  20 2026-11-27 챔버K W-25 와 맞추기(BUCZ) — U: eventKinds selfwatch/power_settings_unread(상세 — 전원 설정을 읽지 못함, 챔버K 와 같은
     이름·글, 시작 줄 없음)(D437).
     C: 화면 글의 '끔·켬·안 함·못 함'을 바꿈 — 설정 설명·메모(0 = 사용하지 않음 등)·이름 CHAT_ERR_DEDUP_S, 키 사이 규칙 CH06·CH07, 명령
     PLC_BUTTON·BUZZ_STOP 설명, 블록 main skip 정리 글, 레시피 열 chuck_position 빈 값, 안전 규칙 S4·S18·S37·S39 글, 뺀 설정 사유(D438).
     Z: 새 열 <c>.proc.wait_text(영점 조건을 기다리는 동안 '영점 대기 n s' — 챔버K runState.waitText 와 같은 뜻, 아니면 null) ·
     state chambers.<c>.waitText(D439).
  21 2026-12-15 v1 main da1986e 맞추기 — 파워: 값 규칙 CH2 건 0개만 거부(3개 허용)·RF 연속+RF Pulse 동시 사용 거부(RF_CONT_PULSE_EXCLUSIVE),
     정지 순서 STOP_SEQUENCE 에서 RF 연속 끄기를 펄스 끄기 뒤·가스 Flow Off 바로 앞으로(fb7069b·13640f5).
     T: 레시피 열 use_thickness(process_time 뒤 — Thickness 모드는 T 일 때만, 열 없는 옛 레시피는 미사용), 오류 E849(f602691).
     R: params RF 연속 안전장치 10개 RF_FOLLOW_GUARD_ENABLED·RF_FOLLOW_MAX_RATIO·RF_FOLLOW_MIN_MARGIN_W·RF_FOLLOW_WAIT_S·
     RF_REF_RATIO_GUARD_ENABLED·RF_REF_RATIO_AFTER_REACH·RF_REF_RATIO_MIN_W·RF_BLIND_REACH_CONSEC_ENABLED·RF_BLIND_REACH_CONSEC_N·
     RF_RAMPDOWN_FROM_ACTUAL_ENABLED(3c45884 — D440). S: params CH1_/CH2_PROCESS_POWER_SELECT_AUTO_ENABLED(기본 true, da1986e — D441).
  22 2026-12-15 검토 결함 고침 — eventKinds 장비 worker 마다 internal_error(콜백 예외, main)·thread_exit(작업 스레드 끝 — 오류로 끝나면
     error 레벨, detail)(D444), outputs·recorder 의 write_failed(E908 쓰기 실패 — 처음·계속 60 s 마다, main)·write_recovered(detail),
     eventSources recorder(1초 기록)(D448). 같은 판에 더함: params ROBOT_STATUS_CACHE_MAX_AGE_S(로봇 서버 상태 캐시 나이 상한 30 s,
     0 = 상태 캐시 안 씀 — 넘으면 GET_SPUTTER_STATUS 는 캐시가 없을 때와 같이 E203)(D449).
  23 2026-12-17 수정 검증 결함 고침 — 거부 사유 STOP_SUPERSEDED(큐에서 기다리던 시작류를 뒤에 받은 정지류가 대신함 — 실행 안 함)
     (D452), 사유 CANCELLED 설명(안전 요청 또는 프로그램 종료로 실행 안 함), 중단 사유 TICK_ROW_LOST(1초 기록 행이 S37 한도
     동안 만들어지지 않아 공정 중단 — D455), 블록 power_on 의 펼친 스텝 글을 켜는 순서(RF 연속 먼저)로(D459).
"""
from __future__ import annotations

import dataclasses
import re
import hashlib
import json
from typing import Any, Dict, Mapping, Optional

from v2.common.paramdef import Scope
from v2.common.snapshot import TICK_COLUMNS
from v2.ch12 import snapshot_fields as SF
from v2.ch12 import web_blocks as WB
from v2.ch12.hub import optional_module

EXPORT_VERSION = 23

# 웹이 받는 공정 이벤트(엔진이 system.emit(source="process:<c>", kind, event=data) 로 내는 것 — hub 가 run_* 메시지로 바꾼다)
EVENTS: tuple = (
    ("run_start", "행 시작 → run_start 메시지(chamber)", ("run_id", "recipe_name", "by", "name", "step_no", "params", "blocks")),
    ("run_end", "행 끝 → run_end 메시지(chamber)", ("run_id", "status", "reason", "summary", "name")),
)

# 설정(params[].group) → 화면 이름
PARAM_GROUPS: tuple = (
    ("install", "설치·장비"), ("secret", "비밀값"), ("tick", "1초 읽기"), ("plc", "PLC"), ("chamber", "챔버 공통"),
    ("mfc", "MFC"), ("ig", "Ion Gauge"), ("dc", "DC Power"), ("rf", "RF Power"), ("dcpulse", "DC Pulse"),
    ("rfpulse", "RF Pulse"), ("tsp", "TSP 장비"), ("tsp_run", "TSP 운전"), ("stm100", "두께 모니터"),
    ("thickness", "두께"), ("heater", "히터"), ("heater_plc", "히터 PLC 설정"), ("heater_ramp", "히터 승온"),
    ("heater_hold", "히터 유지 모드"), ("heater_noresp", "히터 응답 없음"), ("process", "공정"), ("pc", "Plasma Cleaning"),
    ("eta", "남은 시간"), ("stop", "정지 순서"), ("resume", "재시작 이어가기"), ("command", "명령"),
    ("robot", "로봇"), ("robot_server", "로봇 서버"), ("camera", "카메라"), ("oes", "OES"), ("rga", "RGA"),
    ("outputs", "기록 출력"), ("record", "기록"), ("uplink", "웹 연결"), ("chat", "구글챗"), ("monitor", "감시"),
    ("apps", "보조 프로그램"), ("debug", "디버그"), ("supervisor", "감시 프로그램·진단"),
)

# event 메시지 (context.source, context.kind) → (화면 이름, level). hub.origin_of 가 정하는 source:
#   process(엔진) · safety · heater · uplink · 장비 이름(plc·mfc·ig·dcpulse·rfpulse·dc·rf·tsp·stm100·camera·oes·rga·pulse …).
#   main = 사람이 공정 흐름을 따라가는 데 필요한 것, detail = 되읽기·자기 진단·주기 값 등(상세에서만).
_M, _D = "main", "detail"
_WORKERS = ("plc", "mfc", "ig", "dcpulse", "rfpulse", "tsp", "stm100")
EVENT_KINDS: tuple = (
    ("process", "run_start", "공정 시작", _M), ("process", "run_end", "공정 끝", _M),
    ("process", "internal_error", "내부 오류", _M), ("process", "log", "공정 기록", _D),
    ("safety", "fired", "안전 규칙 발동", _M), ("safety", "released", "안전 규칙 해제", _M),
    ("heater", "log", "히터 기록", _D), ("heater", "card", "히터 알림 카드", _M),
    ("plc", "link_up", "PLC 연결 복구", _M), ("plc", "link_down", "PLC 연결 끊김", _M),
    ("plc", "turbo_off_long", "Turbo 꺼짐 지속", _M), ("plc", "turbo_back_on", "Turbo 다시 켜짐", _M),
    ("plc", "conn_change", "PLC 연결 상태", _D), ("plc", "coil_plan", "코일 읽기 계획", _D), ("plc", "log", "PLC 기록", _D),
    ("plc", "read", "PLC 읽기", _D),
    ("mfc", "command_confirmed", "명령 확인", _D), ("mfc", "command_failed", "명령 실패", _M), ("mfc", "flow", "유량", _D),
    ("mfc", "pressure", "압력", _D), ("mfc", "read", "읽기", _D), ("mfc", "status", "상태", _D), ("mfc", "io", "입출력", _D),
    ("mfc", "zero_skipped", "영점 건너뜀", _M), ("mfc", "zero_wait", "영점 전 기다림", _D),        # W-21·22 C 영점 보호
    ("ig", "base_reached", "베이스 압력 도달", _M), ("ig", "base_failed", "베이스 압력 실패", _M),
    ("ig", "pressure", "압력", _D), ("ig", "read", "읽기", _D), ("ig", "status", "상태", _D), ("ig", "io", "입출력", _D),
    ("dc", "target_reached", "DC Power 목표 도달", _M), ("dc", "target_failed", "DC Power 목표 실패", _M),
    ("dc", "power_off_finished", "DC Power 꺼짐", _M), ("dc", "power_off_failed", "DC Power 끄기 실패", _M),
    ("dc", "state_changed", "DC Power 상태", _D), ("dc", "display", "DC Power 표시", _D), ("dc", "status", "DC 상태", _D),
    ("rf", "target_reached", "RF Power 목표 도달", _M), ("rf", "target_failed", "RF Power 목표 실패", _M),
    ("rf", "power_off_finished", "RF Power 꺼짐", _M), ("rf", "power_off_failed", "RF Power 끄기 실패", _M),
    ("rf", "state_changed", "RF Power 상태", _D), ("rf", "display", "RF Power 표시", _D), ("rf", "status", "RF Power 상태", _D),
    ("rf", "ref_wait", "Reflected 대기", _M),                 # W-21·22 A — 대기 시작 1번·끝 1번(풀림·시간 초과·RF 끔)
    ("rf", "rf_uncommanded", "명령 없는 RF 출력", _M), ("rf", "rf_uncommanded_end", "명령 없는 RF 출력 끝", _M),   # W-21·22 B
    ("dcpulse", "command_confirmed", "명령 확인", _D), ("dcpulse", "command_failed", "명령 실패", _M),
    ("dcpulse", "arc_threshold_reached", "아크 기준 넘음", _M), ("dcpulse", "telemetry", "측정값", _D),
    ("dcpulse", "status", "상태", _D),
    ("rfpulse", "target_reached", "목표 도달", _M), ("rfpulse", "command_failed", "명령 실패", _M),
    ("rfpulse", "power_off_finished", "꺼짐", _M), ("rfpulse", "rf_status", "RF 상태", _D), ("rfpulse", "power", "파워", _D),
    ("rfpulse", "status", "상태", _D),
    ("tsp", "command_result", "TSP 명령 결과", _M), ("tsp", "link_closed", "TSP 연결 닫음", _D),
    ("stm100", "zero", "두께 0 맞춤", _M), ("stm100", "material_applied", "재료 적용", _M),
    ("stm100", "unresponsive", "두께 모니터 응답 없음", _M),
    ("stm100", "job_failed", "두께 작업 실패", _M), ("stm100", "config_warning", "두께 설정 경고", _M),
    ("stm100", "unavailable", "두께 모니터 없음", _M), ("stm100", "reset_flag", "리셋 표시", _D),
    ("stm100", "reset_ack_failed", "리셋 확인 실패", _D),
    ("oes", "finished", "OES 측정 끝", _M), ("oes", "rejected", "OES 거부", _M), ("oes", "worker_exit", "OES 프로그램 종료", _M),
    ("oes", "status", "OES 상태", _D),
    ("rga", "finished", "RGA 측정 끝", _M), ("rga", "failed", "RGA 실패", _M), ("rga", "rejected", "RGA 거부", _M),
    ("rga", "data", "RGA 값", _D), ("rga", "status", "RGA 상태", _D),
    ("selfwatch", "selfwatch", "프로그램 자기 감시", _M),
    ("selfwatch", "keep_awake_on", "절전 막기 시작", _D), ("selfwatch", "keep_awake_off", "절전 막기 끝", _D),
    ("selfwatch", "power_settings", "장비 노트북 전원 설정", _M), ("selfwatch", "power_settings_unread", "전원 설정 읽기 실패", _D),
    ("outputs", "internal_error", "기록 출력 오류", _M),
    # 2026-12-15 D448 — 1초 기록·v1 출력 쓰기 실패(E908 — 처음·계속 60 s 마다)·다시 됨
    ("outputs", "write_failed", "기록 출력 쓰기 실패", _M), ("outputs", "write_recovered", "기록 출력 다시 됨", _D),
    ("recorder", "write_failed", "1초 기록 쓰기 실패", _M), ("recorder", "write_recovered", "1초 기록 다시 됨", _D),
    ("uplink", "uplink_down", "웹 연결 끊김", _M), ("uplink", "uplink_up", "웹 연결 다시 됨", _M),
    ("uplink", "uplink_auth_failed", "웹 토큰 거부", _M), ("uplink", "uplink_conflict", "웹이 이 실행을 받지 않음", _M),
    ("uplink", "uplink_too_large", "웹이 받지 않는 큰 메시지", _M), ("uplink", "uplink_spool_full", "웹 보관함 가득", _M),
    ("uplink", "uplink_gap", "웹으로 올릴 메시지 놓침", _M), ("uplink", "uplink_spool_loaded", "지난 실행 메시지 이어 올림", _D),
    ("uplink", "uplink_bad_command", "웹 명령 형식 오류", _M), ("uplink", "uplink_spool_error", "보관함 쓰기 실패", _M),
    # 4단계 — 조립에 붙은 모듈이 내는 것(공정 모니터·OES 이상·로봇 요청 공정 기록·로봇 오류 보고·재시작 이어감·안전·명령)
    # PLC 버튼(D425 — 누를 때마다 하나: 누가·켬/끔·결과·그 챔버 공정 상태, plc_manual 대체)
    ("process", "monitor_card", "공정 편차 알림", _M), ("oes", "anomaly", "OES 이상", _M),
    ("robot", "client_process", "로봇 요청 공정 기록", _M), ("robot", "error_event", "로봇 명령 오류", _M),
    ("robot_server", "error_event", "로봇 서버 오류", _M), ("process", "resumed", "재시작 뒤 공정 이어감", _M),
    ("safety", "step", "안전 조치 단계", _D), ("safety", "error", "안전 조치 오류", _M),
    ("command", "plc_button", "PLC 버튼", _M), ("command", "internal_error", "명령 처리 오류", _M),
    ("ui", "log_clear", "화면 로그 지우기", _D), ("heater", "panel_result", "히터 패널 결과", _M),
    ("thickness", "panel_result", "두께 패널 결과", _M), ("robot_api", "bind_failed", "로봇 내부 포트 실패", _M),
    ("thickness", "window", "두께 Factor·재료 창 값", _D),
    # 2026-11-18 D414 — 공정 진행 줄을 평소 보기(main)로: 공정 단계(블록) 시작·끝·건너뛰기·일시정지·재개·순서 고침·공정 중 값 바꾸기·
    #   레시피 적재·알림창·챗 경고, 플라즈마 클리닝 결과(PcEvent state)·TSP 결과(TspEngineEvent result). 구글챗 카드 자리·TSP 예약 복원은 상세
    ("process", "step", "공정 동작", _D),
    ("process", "block", "공정 단계", _M), ("process", "skip", "단계 건너뜀", _M), ("process", "pause", "일시정지·재개", _M),
    ("process", "resume", "재개", _M), ("process", "edit", "순서 고침", _M), ("process", "adjust", "공정 중 값 바꾸기", _M),
    ("process", "recipe_loaded", "레시피 적재", _M), ("process", "popup", "알림창", _M), ("process", "chat", "구글챗 알림", _M),
    ("process", "state", "공정 결과", _M), ("process", "result", "TSP 결과", _M),
    ("process", "card", "구글챗 카드", _D), ("process", "schedule_restore", "예약 복원", _D),
) + tuple(x for w in _WORKERS for x in (
    (w, "connected", "장비 연결됨", _D), (w, "connect_failed", "연결 실패", _D), (w, "disconnected", "장비 연결 끊김", _M),
    (w, "long_outage", "장비 연결 오래 끊김", _M), (w, "timeout", "응답 없음", _D),
    (w, "recovered", "다시 응답", _M if w == "stm100" else _D),
    (w, "COMMAND_BLOCKED", "명령 막힘", _M),
    # 2026-12-15 D444 — 콜백 예외(INTERNAL_ERROR)·작업 스레드 끝(오류면 error 레벨 — 경고·오류는 레벨로 늘 보임)
    (w, "internal_error", "장비 처리 오류", _M), (w, "thread_exit", "작업 스레드 끝", _D),
))

# 사건 출처(context.source) → 화면 이름(묶음 16 — 챔버K 묶음 21 eventSources 와 같은 모양). eventKinds 의 source 는 모두 여기에 있다(시험)
EVENT_SOURCES: tuple = (
    ("process", "공정"), ("safety", "안전"), ("heater", "히터"), ("plc", "PLC"), ("mfc", "MFC"), ("ig", "Ion Gauge"),
    ("dc", "DC Power"), ("rf", "RF Power"), ("dcpulse", "DC Pulse"), ("rfpulse", "RF Pulse"), ("tsp", "TSP"),
    ("stm100", "두께 모니터"), ("oes", "OES"), ("rga", "RGA"), ("selfwatch", "프로그램 감시"), ("outputs", "기록 출력"),
    ("recorder", "1초 기록"),
    ("uplink", "웹 연결"), ("robot", "로봇"), ("robot_server", "로봇 서버"), ("robot_api", "로봇 내부 API"),
    ("command", "명령"), ("ui", "화면"), ("thickness", "두께"), ("camera", "카메라"),
)

# 챔버 구성(정의) — 지원 장비 지금 값(supports)은 bundle 에서 caps_from_cfg 로
_SUPPORT_KEYS = {"dc": ("SUPPORTS_DC_CONT", "SUPPORTS_DC"), "dc2": ("SUPPORTS_DC_CONT2", "SUPPORTS_DC2"),
                 "rf": ("SUPPORTS_RF_CONT",), "dcp": ("SUPPORTS_DC_PULSE", "SUPPORTS_DCPULSE"),
                 "rfp": ("SUPPORTS_RFPULSE", "SUPPORTS_RF_PULSE"), "heater": ("SUPPORTS_HEATER",),
                 "thickness": ("SUPPORTS_THICKNESS",)}
CHAMBERS: tuple = (
    dict(id="ch1", label="CH1", kind="chamber", channel=1, gases=["ar", "o2"],
         blocks=["ch1.mfc", "ch1.ig", "ch1.dcpulse", "ch1.rfpulse", "ch1.stm100", "ch1.oes", "ch1.rga"],
         shared=["plc", "camera"], heater=False, note="CH1 가스는 Ar·O2 만(N2 라인 없음)"),
    dict(id="ch2", label="CH2", kind="chamber", channel=2, gases=["ar", "o2", "n2"],
         blocks=["ch2.mfc", "ch2.ig", "ch2.dcpulse", "ch2.rfpulse", "ch2.dc", "ch2.rf", "ch2.heater", "ch2.stm100", "ch2.thk",
                 "ch2.oes", "ch2.rga"],
         shared=["plc", "camera"], heater=True,
         note="CH2 히터(VARITAP VSCD-30 + PLC PID, 래더 워치독) · DC·RF 연속은 PLC D/A(ch2.dc·ch2.rf) · DC2 는 히터 없을 때만"),
    dict(id="pc", label="Plasma Cleaning", kind="pc", channel=None, gases=["ar", "o2", "n2"], blocks=["pc.rf"],
         shared=["plc"], heater=False, note="PC RF 는 PLC D/A(pc.rf) — 채널(CH1·CH2)은 공정이 고른다"),
    dict(id="tsp", label="TSP", kind="tsp", channel=None, gases=[], blocks=["tsp", "tsp.ig"], shared=["ch1.ig"],
         heater=False, note="TSP 게이지는 CH1 IG worker 공유(D67)"),
)


def _param(p, values: Optional[Mapping[str, Any]], pending: Mapping[str, Any],
           stored: Optional[Mapping[str, Any]] = None, overridden: frozenset = frozenset()) -> dict:
    secret = p.scope is Scope.SECRET
    if secret or values is None:
        st = ov = None
    else:
        st = stored.get(p.key, p.default) if stored is not None else values.get(p.key)
        ov = p.key in overridden
    return {"key": p.key, "label": p.label, "group": p.group, "unit": p.unit, "type": p.type.value,
            "min": p.min, "max": p.max, "enum": list(p.enum) if p.enum else None, "pattern": p.pattern,
            "default": None if secret else p.default,
            "current": None if (secret or values is None) else values.get(p.key),
            "stored": st, "overridden": ov,
            "pending": None if secret else pending.get(p.key),
            "safety": p.safety.value, "apply": p.apply.value, "scope": p.scope.value, "role": p.role.value,
            "v1Key": p.v1_key, "v1Source": p.v1_source, "v1Default": p.v1_default, "pendingConfirm": p.pending_confirm,
            "webLocked": p.web_locked, "desc": p.desc, "note": p.note}


def _web_fmt(fmt: str) -> str:
    """묶음 fmt 는 파이썬 format spec('.2f') — 장비 필드 정의가 '{:.2f}' 꼴이면 spec 만(D414 — 웹이 자릿수를 못 읽어 1.9000000000000001 로 보이던 것)"""
    m = re.fullmatch(r"\{:([^{}]*)\}", fmt or "")
    return m.group(1) if m else (fmt or "")


def _field(f, column: str) -> dict:
    return {"column": column, "name": f.name, "type": f.type.value, "unit": f.unit, "label": f.label, "fmt": _web_fmt(f.fmt),
            "summary": f.summary, "ownQuality": f.own_quality, "detail": f.detail, "desc": f.desc,
            "help": f.help,                                              # 묶음 16 ② 운전자용 설명(평소 보기)
            "enumLabels": dict(f.enum_labels) if f.enum_labels else None,
            "stateColumn": f"{column.rsplit('.', 1)[0]}.{f.state}" if f.state else None}


def snapshot() -> Dict[str, Any]:
    return {"tick": [_field(f, f.name) for f in TICK_COLUMNS],
            "process": [_field(f, f.name) for f in SF.EXTRA_FIELDS],
            "blocks": [{"name": b.name, "label": b.label, "desc": b.desc, "worker": SF.BLOCK_SOURCE[b.name],
                        "quality": [f"{b.name}.q", f"{b.name}.age_s"],
                        "fields": [_field(f, f"{b.name}.{f.name}") for f in b.fields]} for b in SF.device_blocks()],
            "columns": SF.columns()}


def _public(mod, name: str) -> Any:
    """모듈의 public() 또는 표 이름 각 항목의 public()."""
    f = getattr(mod, "public", None)
    if callable(f):
        return f()
    return [x.public() if hasattr(x, "public") else (dataclasses.asdict(x) if dataclasses.is_dataclass(x) else x)
            for x in getattr(mod, name, ())]


def commands_part() -> Dict[str, Any]:
    out: Dict[str, Any] = {"commands": [], "preconditions": [], "reasons": [], "plcButtons": [], "plcHazardText": {}}
    C = optional_module("v2.ch12.commands")
    if C is None:
        return out
    got = _public(C, "COMMANDS")
    if isinstance(got, dict):
        out.update({k: (dict(got.get(k) or {}) if isinstance(out[k], dict) else list(got.get(k) or [])) for k in out})
    else:
        out["commands"] = list(got)
    return out


def stop_part() -> Dict[str, Any]:
    SR = optional_module("v2.ch12.safety_rules")
    if SR is None:
        return {"fixed": True, "steps": []}
    got = _public(SR, "STOP_SEQUENCE")
    return got if isinstance(got, dict) else {"fixed": True, "steps": list(got)}


def states_part() -> list:
    PS = optional_module("v2.ch12.process_states")
    if PS is None:
        return []
    return [{"name": s.name, "label": s.label, "kind": getattr(getattr(s, "kind", None), "value", getattr(s, "kind", None))}
            for s in getattr(PS, "STATES", ())]


def chambers(values: Optional[Mapping[str, Any]] = None) -> list:
    from v2.ch12.process_steps import caps_from_cfg
    out = []
    for c in CHAMBERS:
        d = dict(c, procPrefix=f"{c['id']}.proc.", targets=[f"{c['id']}.set.{n}" for n in SF.TARGETS[c["id"]]],
                 supportKeys={k: list(v) for k, v in _SUPPORT_KEYS.items()} if c["kind"] == "chamber" else {},
                 supports=None)
        if values is not None and c["kind"] == "chamber":
            caps = dataclasses.asdict(caps_from_cfg(values, c["channel"]))
            d["supports"] = {k: bool(caps[k]) for k in _SUPPORT_KEYS}
        out.append(d)
    return out


def definitions() -> Dict[str, Any]:
    """현재값을 뺀 정의 전부(hash 대상)."""
    from v2.ch12.params import table
    t = table()
    wb = WB.definitions()
    cmd = commands_part()
    return {
        "params": [_param(p, None, {}) for p in t.params],
        "crossRules": [{"id": r.id, "keys": list(r.keys), "desc": r.desc} for r in t.rules],
        "dropped": [{"key": d.key, "reason": d.reason, "v1Source": d.v1_source, "replacedBy": d.replaced_by}
                    for d in t.dropped],
        "commands": cmd["commands"], "preconditions": cmd["preconditions"], "reasons": cmd["reasons"],
        "plcButtons": cmd["plcButtons"], "plcHazardText": cmd["plcHazardText"],
        "recipe": wb["recipe"],
        "blocks": dict(wb["blocks"], version=wb["version"], cfg=wb["cfg"]),
        "adjust": wb["blocks"]["adjust"],
        "stopSequence": stop_part(),
        "states": states_part(),
        "events": [{"kind": k, "label": lab, "data": list(keys)} for k, lab, keys in EVENTS],
        "eventKinds": [{"source": s, "kind": k, "label": lab, "level": lv} for s, k, lab, lv in EVENT_KINDS],
        "eventSources": [{"source": k, "label": lab} for k, lab in EVENT_SOURCES],
        "paramGroups": [{"key": k, "label": lab} for k, lab in PARAM_GROUPS],
        "snapshot": snapshot(),
        "chambers": chambers(None),
    }


def content_hash(defs: Optional[Dict[str, Any]] = None) -> str:
    raw = json.dumps(defs if defs is not None else definitions(), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def bundle(values: Optional[Mapping[str, Any]] = None, pending: Optional[Mapping[str, Any]] = None,
           config_version: Optional[int] = None, stored: Optional[Mapping[str, Any]] = None,
           overridden=()) -> Dict[str, Any]:
    """웹으로 보내는 묶음. values = 지금 실행 값(ConfigStore.values), pending = 대기 중 값(idle·restart),
    stored = 저장 값(ConfigStore.stored — 없으면 실행 값과 같다고 봄), overridden = 덮어쓰기가 정한 키."""
    from v2.ch12.params import table
    t = table()
    d = definitions()
    h = content_hash(d)
    ov = frozenset(overridden or ())
    d["params"] = [_param(p, values, dict(pending or {}), stored, ov) for p in t.params]
    d["chambers"] = chambers(values)
    return dict({"version": EXPORT_VERSION, "hash": h, "paramSchemaHash": t.schema_hash(),
                 "configVersion": config_version, "overriddenKeys": sorted(ov)}, **d)


def bundle_for(values: Mapping[str, Any], store, config_version: Optional[int]) -> Dict[str, Any]:
    """실행 값 + ConfigStore(대기 값·저장 값·덮어쓰기 키)로 묶음 — 로컬 /api/v1/schema·hello webSchema 가 같이 쓴다."""
    if store is None:
        return bundle(values, {}, config_version)
    return bundle(values, dict(store.pending_idle, **store.pending_restart), config_version, store.stored(),
                  store.overridden())


def to_json(b: Dict[str, Any]) -> str:
    return json.dumps(b, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
