"""결정 목록(사용자 지시 6장 — 사람에게 묻지 않고 v1 과 같은 쪽·더 안전한 쪽으로 정한 것).

항목 = dict(id, title, decision, reason, confirm(사용자 확인 필요 여부), where(관련 v2 파일·v1 근거))
id 정리(2026-10-30): 처음 붙인 D101~D2xx(전수 조사의 v1 이상 동작)와 뒤에 붙인 결정이 같은 번호를 썼던 것을 뒤의 것만 D301~D320 으로 바꿨다
(9단계 전에 적힌 코드 주석·전수 목록 비고의 D101~D120 은 앞의 뜻(v1 이상 동작)일 수도, 뒤의 뜻일 수도 있다 — 내용으로 찾을 것).
confirm=True 인 항목은 최종 보고의 '사용자 확인 필요'에 모두 나온다.
"""
from __future__ import annotations

DECISIONS = [
    dict(id="D01", title="실행·배포 방식",
         decision="기본은 챔버K 처럼 소스 실행(run_ch12_v2.cmd → python -m v2.supervisor → python -m v2.ch12). "
                  "PyInstaller onedir 묶음 도구(v2/tools/build_exe.py)도 둔다.",
         reason="챔버K 와 같은 운영 방식, 소스 실행은 고치기·되돌리기가 쉽다. v1 의 onedir 경험(워커 kill)도 살린다. 사용자 결정 2026-11-02: 이 결정 그대로 확정.",
         confirm=False, where="v2/tools/build_exe.py; run_ch12_v2.cmd"),
    dict(id="D02", title="Modbus TCP 트랜잭션 id",
         decision="PDU 바이트는 v1(pymodbus)과 같고, MBAP 트랜잭션 id 는 1 부터 하나씩 늘린다.",
         reason="pymodbus 의 시작 값은 판에 따라 다르고 PLC 는 트랜잭션 id 를 되돌려 줄 뿐 해석하지 않는다.",
         confirm=False, where="v2/common/modbus_tcp.py"),
    dict(id="D03", title="포털 lint 기준 상태",
         decision="chk2-web 기준 커밋에서 이미 41개 lint 오류(챔버12 와 무관한 기존 파일 — AppShell·ChkPage·DashboardPage·ops/ChkMimic 등)가 있다. "
                  "챔버12 가 더한 파일은 lint 오류 0 이어야 하고, 기존 오류는 동작을 바꾸지 않는 범위에서만 고친다(못 고친 것은 목록으로 보고). "
                  "결과: 41개 모두 구조만 바꿔 고침(W12-7 — disable 주석·규칙 끄기 없음), 같은 가짜 API 18 경우 HTML·주소 동일. 달라질 수 있는 점: CHK 명령 끝난 뒤 조회 1건에서 cmdIds 빠짐, CHK '응답 없음'(45 s) 판정이 조회가 끝날 때만.",
         reason="기존 화면을 깨뜨리지 않는다(지시 1장).", confirm=True, where="vanam-process"),
    dict(id="D04", title="지시의 '알려진 이상 동작'(use_*_pulse=F + freq·duty → 펄스 켜짐)이 기준 커밋에 없음",
         decision="기준 커밋 66efc7b 의 v1 동작(펄스 사용은 use_*_pulse 만으로, F 면 freq·duty 값을 지움 — runtime/chamber_runtime.py:3854-3862·6389-6443)을 따른다. "
                  "plan.py 원문은 고치지 않는다.",
         reason="정답은 v1 코드. dc_requested·rf_requested 는 기준 커밋에 한 건도 없다(grep 0, 같은 수정이 origin/ch1-rf-pulse 5dfdb7c 에도).",
         confirm=True, where="v2/ch12/blocks.py; v2/ch12/recipe.py"),
    dict(id="D05", title="ALL STOP — v1 에는 두 챔버를 함께 멈추는 버튼이 없음",
         decision="v1 의 CH1/CH2 Stop(request_stop_all — 그 챔버 Runner STOP: 대기 행·쿨다운·큐까지)은 챔버별 STOP 으로 그대로 두고, "
                  "지시가 요구한 ALL STOP 은 'CH1 STOP + CH2 STOP + 플라즈마 클리닝 STOP + TSP STOP 을 한꺼번에'로 만든다(각각 v1 정지 순서 그대로, 새 판정 없음). "
                  "사용자 결정 2026-11-02: 그대로 확정. CH1·CH2·PC·TSP 가 동시에 돌 때(가드가 허용하는 짝 — CH1+CH2·CH1+PC2·CH2+PC1·CH2+TSP·PC2+TSP), "
                  "하나가 정지 순서 중일 때, 재시작 이어가기 판단 중일 때(아직 판단하지 않은 부분은 이어가지 않고 정지 순서, 이미 이어간 부분은 판단이 끝나는 대로 STOP) "
                  "ALL STOP 시험을 더했다(test_all_stop.py).",
         reason="지시 3장 (7)·5장 4단계가 ALL STOP 을 요구. v1 정지 순서를 묶기만 한다.", confirm=False, where="v2/ch12/core.py; v2/ch12/safety_rules.py; v2/ch12/safety.py; v2/ch12/resume.py"),
    dict(id="D06", title="Power Select 코일",
         decision="v1 화면 Power Select 버튼은 SW_POWER_SELECT(코일 215 = M00137)를 쓴다(main.py:1241-1243, device/plc.py:145). 공정 스텝은 v1 대로. "
                  "지시의 'Power Select(SW_RF_SELECT)'와 이름이 다르다 — v1 코드를 따른다.",
         reason="정답은 v1 코드.", confirm=True, where="v2/ch12/drivers/plc.py"),
    dict(id="D07", title="구글 공유 드라이브(G 드라이브) 폐지 — NAS 만, 로컬 먼저 쓰고 NAS 로 복사",
         decision="사용자 결정 2026-11-02: G 드라이브는 쓰지 않는다. NAS /volume1/VanaM_Sputter 가 구글 공유 드라이브와 동기화되어 있으므로 v1 의 구글 공유 드라이브 경로 "
                  "'<드라이브>\\공유 드라이브\\VanaM_Sputter\\<경로>' 는 '\\\\VanaM_NAS\\VanaM_Sputter\\<경로>' 의 같은 경로(파일명·형식 그대로)로 바꾼다 — 기본값·v1 settings.json 변환 도구"
                  "(convert_v1_config)·시험·장비 사실 표 모두. v1 이 정본을 직접 쓰던 출력(Calib CSV·엑셀)은 로컬(OUTPUT_LOCAL_FIRST_DIR)에 먼저 쓰고 "
                  "NAS 에는 사본만 보낸다(NAS 가 꺼져 있어도 기록을 잃지 않는다). 두께 CSV 의 NAS 경로는 v1 규칙(구글 공유 드라이브 경로면 기본값)을 NAS 로 옮겨 기본값(로컬)으로 둔다(D350).",
         reason="사용자 결정 2026-11-02. 구글 드라이브 스트리밍에 새 파일을 쓰면 사라질 수 있다는 문제는 NAS 직접 쓰기에 없지만, NAS 가 꺼진 때를 위해 로컬 먼저 방식은 유지.",
         confirm=False, where="v2/ch12/outputs; v2/ch12/params/outputs.py; v2/common/winpaths.py; v2/tools/convert_v1_config.py"),
    dict(id="D101", title='PC-093 time 열 단위 없는 숫자 → 0 → TEST 60 s',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(pc)에서 발견: PC-093 time 열 단위 없는 숫자 → 0 → TEST 60 s',
         confirm=True, where="v2/ch12/spec/inv_pc.py"),
    dict(id="D102", title='PC-094 _loaded_recipe_row 안 지워짐(TEST CSV 계속)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(pc)에서 발견: PC-094 _loaded_recipe_row 안 지워짐(TEST CSV 계속)',
         confirm=True, where="v2/ch12/spec/inv_pc.py"),
    dict(id="D103", title='PC-095 RF 미도달 문구 timeout 60s 고정 실제 120 s',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(pc)에서 발견: PC-095 RF 미도달 문구 timeout 60s 고정 실제 120 s',
         confirm=True, where="v2/ch12/spec/inv_pc.py"),
    dict(id="D104", title='PC-096 GV 인터락 FALSE·읽기 실패에도 _final_cleanup 장비 명령',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(pc)에서 발견: PC-096 GV 인터락 FALSE·읽기 실패에도 _final_cleanup 장비 명령',
         confirm=True, where="v2/ch12/spec/inv_pc.py"),
    dict(id="D105", title='PC-097 프리플라이트 실패 시 호스트 공정 로그 미확정·종료 카드 없음',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(pc)에서 발견: PC-097 프리플라이트 실패 시 호스트 공정 로그 미확정·종료 카드 없음',
         confirm=True, where="v2/ch12/spec/inv_pc.py"),
    dict(id="D106", title='PC-098 PC log_file 늘 빈칸',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(pc)에서 발견: PC-098 PC log_file 늘 빈칸',
         confirm=True, where="v2/ch12/spec/inv_pc.py"),
    dict(id="D107", title='PC-099 카운트다운 중 MFC 실패 → stopped 로 보고',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(pc)에서 발견: PC-099 카운트다운 중 MFC 실패 → stopped 로 보고',
         confirm=True, where="v2/ch12/spec/inv_pc.py"),
    dict(id="D108", title="PC-100 사용자 STOP 에도 '실패 이유: 사용자 STOP'",
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason="전수 목록 조사(pc)에서 발견: PC-100 사용자 STOP 에도 '실패 이유: 사용자 STOP'",
         confirm=True, where="v2/ch12/spec/inv_pc.py"),
    dict(id="D109", title='PC-037·052 [poll] 줄 파일에 안 남음, 카운트다운 total+1',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(pc)에서 발견: PC-037·052 [poll] 줄 파일에 안 남음, 카운트다운 total+1',
         confirm=True, where="v2/ch12/spec/inv_pc.py"),
    dict(id="D110", title='PC-101·148 안 돌았는데 쿨다운',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(pc)에서 발견: PC-101·148 안 돌았는데 쿨다운',
         confirm=True, where="v2/ch12/spec/inv_pc.py"),
    dict(id="D111", title='PC-149 TSP 로그 다음 파일 앞에 붙음',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(pc)에서 발견: PC-149 TSP 로그 다음 파일 앞에 붙음',
         confirm=True, where="v2/ch12/spec/inv_pc.py"),
    dict(id="D112", title='PC-150 TSP STOP·타임아웃 결과 파이썬 버전 의존(미확인)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(pc)에서 발견: PC-150 TSP STOP·타임아웃 결과 파이썬 버전 의존(미확인)',
         confirm=True, where="v2/ch12/spec/inv_pc.py"),
    dict(id="D113", title='PC-119·151 로그 접두어 중복',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(pc)에서 발견: PC-119·151 로그 접두어 중복',
         confirm=True, where="v2/ch12/spec/inv_pc.py"),
    dict(id="D114", title='UI-142 Power Select 쓰기 실패 시 글자 불일치',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(ui)에서 발견: UI-142 Power Select 쓰기 실패 시 글자 불일치',
         confirm=True, where="v2/ch12/spec/inv_ui.py"),
    dict(id="D115", title='UI-143 프리스퍼터 시작 가드 거절에도 True → 60 s 뒤 실패',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(ui)에서 발견: UI-143 프리스퍼터 시작 가드 거절에도 True → 60 s 뒤 실패',
         confirm=True, where="v2/ch12/spec/inv_ui.py"),
    dict(id="D116", title='UI-144 전용 레시피 → UI 현재값 복귀 불가',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(ui)에서 발견: UI-144 전용 레시피 → UI 현재값 복귀 불가',
         confirm=True, where="v2/ch12/spec/inv_ui.py"),
    dict(id="D117", title='UI-145 서버 페이지 클라이언트 목록 disconnected 미제거',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(ui)에서 발견: UI-145 서버 페이지 클라이언트 목록 disconnected 미제거',
         confirm=True, where="v2/ch12/spec/inv_ui.py"),
    dict(id="D118", title='UI-146 Base Pressure 기본값 1e-05 덮어씀',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(ui)에서 발견: UI-146 Base Pressure 기본값 1e-05 덮어씀',
         confirm=True, where="v2/ch12/spec/inv_ui.py"),
    dict(id="D119", title="UI-147 체크박스 'T' 만 체크 표시",
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason="전수 목록 조사(ui)에서 발견: UI-147 체크박스 'T' 만 체크 표시",
         confirm=True, where="v2/ch12/spec/inv_ui.py"),
    dict(id="D120", title='UI-148 종료 차단 is_running 만',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(ui)에서 발견: UI-148 종료 차단 is_running 만',
         confirm=True, where="v2/ch12/spec/inv_ui.py"),
    dict(id="D121", title='UI-149 런타임 덤프 플래그 안 풀림',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(ui)에서 발견: UI-149 런타임 덤프 플래그 안 풀림',
         confirm=True, where="v2/ch12/spec/inv_ui.py"),
    dict(id="D122", title='UI-150 PLC 코일 CSV 로그 말줄임표. 확인 필요: UI-134 서버 페이지 closeEvent 경로, UI-135 ',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(ui)에서 발견: UI-150 PLC 코일 CSV 로그 말줄임표. 확인 필요: UI-134 서버 페이지 closeEvent 경로, UI-135 apps/robot_server 사용 여부, UI-040 E910 미사용. 사실: Power Select 버튼은 SW_POWER_SELECT 코일 215(M00137) — main.py:1241, plc.py:145',
         confirm=True, where="v2/ch12/spec/inv_ui.py"),
    dict(id="D123", title='바디 JSON 이 객체 아니면 응답 없이 끊김(server.py:270)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(robot)에서 발견: 바디 JSON 이 객체 아니면 응답 없이 끊김(server.py:270)',
         confirm=True, where="v2/ch12/spec/inv_robot.py"),
    dict(id="D124", title='핸들러 예외 때 응답 명령이 원문+_RESULT(server.py:361)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(robot)에서 발견: 핸들러 예외 때 응답 명령이 원문+_RESULT(server.py:361)',
         confirm=True, where="v2/ch12/spec/inv_robot.py"),
    dict(id="D125", title='START_SPUTTER ch "abc"→E999, 1.9→1(handlers.py:840)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(robot)에서 발견: START_SPUTTER ch "abc"→E999, 1.9→1(handlers.py:840)',
         confirm=True, where="v2/ch12/spec/inv_robot.py"),
    dict(id="D126", title='preflight timeout E700 뒤에도 공정 시작 가능(chamber_runtime.py:8114)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(robot)에서 발견: preflight timeout E700 뒤에도 공정 시작 가능(chamber_runtime.py:8114)',
         confirm=True, where="v2/ch12/spec/inv_robot.py"),
    dict(id="D127", title='PC preflight 늦은 시작 시 Robot CSV 결과 줄 없음',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(robot)에서 발견: PC preflight 늦은 시작 시 Robot CSV 결과 줄 없음',
         confirm=True, where="v2/ch12/spec/inv_robot.py"),
    dict(id="D128", title='VACUUM_ON E301·E309 거절도 finally 러핑 OFF 5 s 늦은 응답(handlers.py:1672)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(robot)에서 발견: VACUUM_ON E301·E309 거절도 finally 러핑 OFF 5 s 늦은 응답(handlers.py:1672)',
         confirm=True, where="v2/ch12/spec/inv_robot.py"),
    dict(id="D129", title='GATE_OPEN KeyError E412(handlers.py:2002)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(robot)에서 발견: GATE_OPEN KeyError E412(handlers.py:2002)',
         confirm=True, where="v2/ch12/spec/inv_robot.py"),
    dict(id="D130", title='척 busy 문구 CHUCK_UP vs CHUCK_MID(2155·2229)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(robot)에서 발견: 척 busy 문구 CHUCK_UP vs CHUCK_MID(2155·2229)',
         confirm=True, where="v2/ch12/spec/inv_robot.py"),
    dict(id="D131", title='HOST_LOG_LOCK_STALE_S 예외시 30(host_process_log.py:193)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(robot)에서 발견: HOST_LOG_LOCK_STALE_S 예외시 30(host_process_log.py:193)',
         confirm=True, where="v2/ch12/spec/inv_robot.py"),
    dict(id="D132", title='apps/robot_server 접속 목록 정규식 불일치(na). 사실: apps/robot_server 는 v1 미사용(메인',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(robot)에서 발견: apps/robot_server 접속 목록 정규식 불일치(na). 사실: apps/robot_server 는 v1 미사용(메인이 50070 직접, main.py:1854)',
         confirm=True, where="v2/ch12/spec/inv_robot.py"),
    dict(id="D133", title='공통 값이 채널에 안 닿음(config_ch1/2 import * 가 json 적용 전 복사) ~140 키 — v2 는 v1 ',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(cfg)에서 발견: 공통 값이 채널에 안 닿음(config_ch1/2 import * 가 json 적용 전 복사) ~140 키 — v2 는 v1 이 실제로 쓰는 값(채널 모듈 우선이면 .py 기본값)',
         confirm=True, where="v2/ch12/spec/inv_cfg.py"),
    dict(id="D134", title='ch2.RF_REFLECTED_THRESHOLD_W 는 안 읽힘(공통값)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(cfg)에서 발견: ch2.RF_REFLECTED_THRESHOLD_W 는 안 읽힘(공통값)',
         confirm=True, where="v2/ch12/spec/inv_cfg.py"),
    dict(id="D135", title='CHAMBER_RF_CONT_* 는 공통값이 이김(rf_power.py:148)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(cfg)에서 발견: CHAMBER_RF_CONT_* 는 공통값이 이김(rf_power.py:148)',
         confirm=True, where="v2/ch12/spec/inv_cfg.py"),
    dict(id="D136", title='DEBUG_PRINT·RF_MAX_POWER·RF_RAMP_STEP·PROCESS_LIST_START_DIR·CHAMBER_O',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(cfg)에서 발견: DEBUG_PRINT·RF_MAX_POWER·RF_RAMP_STEP·PROCESS_LIST_START_DIR·CHAMBER_OES_INIT_TIMEOUT_S·RGA_CSV_PATH·RGA_WORKER_TIMEOUT_S 읽는 곳마다 출처 다름',
         confirm=True, where="v2/ch12/spec/inv_cfg.py"),
    dict(id="D137", title='.py vs json 불일치 TSP_TCP_KEEPALIVE·IG_WAIT_TIMEOUT·DC_OVERCURRENT_ENABL',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(cfg)에서 발견: .py vs json 불일치 TSP_TCP_KEEPALIVE·IG_WAIT_TIMEOUT·DC_OVERCURRENT_ENABLE',
         confirm=True, where="v2/ch12/spec/inv_cfg.py"),
    dict(id="D138", title='CH2 RF continuous 항상 켜짐(main.py:479)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(cfg)에서 발견: CH2 RF continuous 항상 켜짐(main.py:479)',
         confirm=True, where="v2/ch12/spec/inv_cfg.py"),
    dict(id="D139", title='오류 코드 119개 정의만',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(cfg)에서 발견: 오류 코드 119개 정의만',
         confirm=True, where="v2/ch12/spec/inv_cfg.py"),
    dict(id="D140", title='CH1 RF Pulse 포트 4007 은 config_ch1.py:17 에만',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(cfg)에서 발견: CH1 RF Pulse 포트 4007 은 config_ch1.py:17 에만',
         confirm=True, where="v2/ch12/spec/inv_cfg.py"),
    dict(id="D141", title='lib/config_local.py(웹훅) 없으면 시작 안 됨',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(cfg)에서 발견: lib/config_local.py(웹훅) 없으면 시작 안 됨',
         confirm=True, where="v2/ch12/spec/inv_cfg.py"),
    dict(id="D142", title='미사용 키 25개(na)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(cfg)에서 발견: 미사용 키 25개(na)',
         confirm=True, where="v2/ch12/spec/inv_cfg.py"),
    dict(id="D143", title='로더 전부-아니면-없음, 오타 키는 오류',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(cfg)에서 발견: 로더 전부-아니면-없음, 오타 키는 오류',
         confirm=True, where="v2/ch12/spec/inv_cfg.py"),
    dict(id="D144", title='패널 [적용] owner 없이 apply_target(공정 중에도 목표 바뀜, heater_panel.py:387)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(heat/thick)에서 발견: 패널 [적용] owner 없이 apply_target(공정 중에도 목표 바뀜, heater_panel.py:387)',
         confirm=True, where="v2/ch12/spec/inv_heat.py"),
    dict(id="D145", title='PLC 블록 짧은 응답 0 채움(plc.py:1436)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(heat/thick)에서 발견: PLC 블록 짧은 응답 0 채움(plc.py:1436)',
         confirm=True, where="v2/ch12/spec/inv_heat.py"),
    dict(id="D146", title='세션 마커 D160 직접 write_reg(heater_service.py:933)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(heat/thick)에서 발견: 세션 마커 D160 직접 write_reg(heater_service.py:933)',
         confirm=True, where="v2/ch12/spec/inv_heat.py"),
    dict(id="D147", title="THICKNESS_WAIT 로그 '정상 종료' 실제 E848(process_controller.py:1543·1607)",
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason="전수 목록 조사(heat/thick)에서 발견: THICKNESS_WAIT 로그 '정상 종료' 실제 E848(process_controller.py:1543·1607)",
         confirm=True, where="v2/ch12/spec/inv_heat.py"),
    dict(id="D148", title='두께 S 값 없음·stale 에도 thickness_nm 유지',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(heat/thick)에서 발견: 두께 S 값 없음·stale 에도 thickness_nm 유지',
         confirm=True, where="v2/ch12/spec/inv_heat.py"),
    dict(id="D149", title='THICKNESS_DONE_CONSECUTIVE 기본 1·CH2 2·CH1 키 없음',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(heat/thick)에서 발견: THICKNESS_DONE_CONSECUTIVE 기본 1·CH2 2·CH1 키 없음',
         confirm=True, where="v2/ch12/spec/inv_heat.py"),
    dict(id="D150", title='HEATER_HOLD_MODE off → HOLD 단계 통과',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(heat/thick)에서 발견: HEATER_HOLD_MODE off → HOLD 단계 통과',
         confirm=True, where="v2/ch12/spec/inv_heat.py"),
    dict(id="D151", title='HEATER_MV_MIN 400 아니어도 경고만',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(heat/thick)에서 발견: HEATER_MV_MIN 400 아니어도 경고만',
         confirm=True, where="v2/ch12/spec/inv_heat.py"),
    dict(id="D152", title='THICKNESS_TCP_PORT 4008 임시값',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(heat/thick)에서 발견: THICKNESS_TCP_PORT 4008 임시값',
         confirm=True, where="v2/ch12/spec/inv_heat.py"),
    dict(id="D153", title="!! 지시의 '알려진 이상 동작'(dc_requested·rf_requested) 은 기준 커밋에 없음 — 펄스는 use_*_",
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason="전수 목록 조사(proc)에서 발견: !! 지시의 '알려진 이상 동작'(dc_requested·rf_requested) 은 기준 커밋에 없음 — 펄스는 use_*_pulse 만으로, F 면 값 지움(chamber_runtime.py:3854-3862, 6389-6443)",
         confirm=True, where="v2/ch12/spec/inv_proc.py"),
    dict(id="D154", title='_build_steps 없음 → _create_process_sequence(process_controller.py:2153-',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(proc)에서 발견: _build_steps 없음 → _create_process_sequence(process_controller.py:2153-2735)',
         confirm=True, where="v2/ch12/spec/inv_proc.py"),
    dict(id="D155", title='v1 에 ALL STOP 버튼 없음 — ch1/ch2 Stop 이 request_stop_all(그 챔버 Runner STOP',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(proc)에서 발견: v1 에 ALL STOP 버튼 없음 — ch1/ch2 Stop 이 request_stop_all(그 챔버 Runner STOP, chamber_runtime.py:3324, 4497)',
         confirm=True, where="v2/ch12/spec/inv_proc.py"),
    dict(id="D156", title='_parse_duration_seconds 단위 없는 숫자 0초(8141)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(proc)에서 발견: _parse_duration_seconds 단위 없는 숫자 0초(8141)',
         confirm=True, where="v2/ch12/spec/inv_proc.py"),
    dict(id="D157", title='숫자 기간 뜻이 열마다 다름(delay 분·power_change_time 초·time 0)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(proc)에서 발견: 숫자 기간 뜻이 열마다 다름(delay 분·power_change_time 초·time 0)',
         confirm=True, where="v2/ch12/spec/inv_proc.py"),
    dict(id="D158", title='CH2 DC+RF 병렬 램프 실제 순차(SW_POWER_SELECT OFF 끼어 있음)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(proc)에서 발견: CH2 DC+RF 병렬 램프 실제 순차(SW_POWER_SELECT OFF 끼어 있음)',
         confirm=True, where="v2/ch12/spec/inv_proc.py"),
    dict(id="D159", title="OES 실패 로그 '종료 절차로 전환'인데 계속",
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason="전수 목록 조사(proc)에서 발견: OES 실패 로그 '종료 절차로 전환'인데 계속",
         confirm=True, where="v2/ch12/spec/inv_proc.py"),
    dict(id="D160", title='시작 로그 t=X.Xs 실제 분',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(proc)에서 발견: 시작 로그 t=X.Xs 실제 분',
         confirm=True, where="v2/ch12/spec/inv_proc.py"),
    dict(id="D161", title="CH1 shutterDelay '5' 는 5분",
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason="전수 목록 조사(proc)에서 발견: CH1 shutterDelay '5' 는 5분",
         confirm=True, where="v2/ch12/spec/inv_proc.py"),
    dict(id="D162", title='working_pressure 비워도 통과 → SP1 0',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(proc)에서 발견: working_pressure 비워도 통과 → SP1 0',
         confirm=True, where="v2/ch12/spec/inv_proc.py"),
    dict(id="D163", title="delay 열 'abc' 면 일반 공정 행",
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason="전수 목록 조사(proc)에서 발견: delay 열 'abc' 면 일반 공정 행",
         confirm=True, where="v2/ch12/spec/inv_proc.py"),
    dict(id="D164", title='DC target_failed 뒤 power_off_finished 1회 삼킴',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(proc)에서 발견: DC target_failed 뒤 power_off_finished 1회 삼킴',
         confirm=True, where="v2/ch12/spec/inv_proc.py"),
    dict(id="D165", title='골든은 CH2 RF 연속 True, 런타임 기본 SUPPORTS_RF_CONT False',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(proc)에서 발견: 골든은 CH2 RF 연속 True, 런타임 기본 SUPPORTS_RF_CONT False',
         confirm=True, where="v2/ch12/spec/inv_proc.py"),
    dict(id="D166", title='공정 txt 는 값 검사 전에 열림(거부돼도 생김)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(log/chat/app)에서 발견: 공정 txt 는 값 검사 전에 열림(거부돼도 생김)',
         confirm=True, where="v2/ch12/spec/inv_log.py"),
    dict(id="D167", title='설정 reload 가 txt 폴백·Calib CSV 경로 안 바꿈',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(log/chat/app)에서 발견: 설정 reload 가 txt 폴백·Calib CSV 경로 안 바꿈',
         confirm=True, where="v2/ch12/spec/inv_log.py"),
    dict(id="D168", title='메인 공정 엑셀 GDRIVE_LOG_DIR 무시(하드코딩)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(log/chat/app)에서 발견: 메인 공정 엑셀 GDRIVE_LOG_DIR 무시(하드코딩)',
         confirm=True, where="v2/ch12/spec/inv_log.py"),
    dict(id="D169", title='엑셀 RF Avg Load/Tune 늘 빈칸',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(log/chat/app)에서 발견: 엑셀 RF Avg Load/Tune 늘 빈칸',
         confirm=True, where="v2/ch12/spec/inv_log.py"),
    dict(id="D170", title='pending.xlsx 재합치기 없음',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(log/chat/app)에서 발견: pending.xlsx 재합치기 없음',
         confirm=True, where="v2/ch12/spec/inv_log.py"),
    dict(id="D171", title="v1 은 Calib CSV·엑셀·RGA CSV 정본을 구글 공유 드라이브에 직접 씀",
         decision="사용자 결정 2026-11-02: D07 로 정리 — Calib CSV·엑셀은 로컬 먼저 + NAS 사본, RGA CSV 는 NAS 직접 + 실패 시 로컬 폴백(D27·D350).",
         reason="전수 목록 조사(log/chat/app)에서 발견. 사용자 결정 2026-11-02 로 구글 공유 드라이브를 NAS 같은 경로로 바꿈.",
         confirm=False, where="v2/ch12/spec/inv_log.py"),
    dict(id="D172", title='엑셀 날짜 경합(미확인)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(log/chat/app)에서 발견: 엑셀 날짜 경합(미확인)',
         confirm=True, where="v2/ch12/spec/inv_log.py"),
    dict(id="D173", title='시작 카드 (i/n) 안 보임',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(log/chat/app)에서 발견: 시작 카드 (i/n) 안 보임',
         confirm=True, where="v2/ch12/spec/inv_log.py"),
    dict(id="D174", title="'공정 중단' 텍스트 지연·유실",
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason="전수 목록 조사(log/chat/app)에서 발견: '공정 중단' 텍스트 지연·유실",
         confirm=True, where="v2/ch12/spec/inv_log.py"),
    dict(id="D175", title="TSP 카드 '목표 사이클 완료' 안 나옴",
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason="전수 목록 조사(log/chat/app)에서 발견: TSP 카드 '목표 사이클 완료' 안 나옴",
         confirm=True, where="v2/ch12/spec/inv_log.py"),
    dict(id="D176", title='OES 이상 감지 웹훅 중복 억제 없음',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(log/chat/app)에서 발견: OES 이상 감지 웹훅 중복 억제 없음',
         confirm=True, where="v2/ch12/spec/inv_log.py"),
    dict(id="D177", title='OES_AVG_COUNT 안 읽힘',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(log/chat/app)에서 발견: OES_AVG_COUNT 안 읽힘',
         confirm=True, where="v2/ch12/spec/inv_log.py"),
    dict(id="D178", title='RGA on_rga_finished 중복·필라멘트 OFF 두 번·admin/admin 고정',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(log/chat/app)에서 발견: RGA on_rga_finished 중복·필라멘트 OFF 두 번·admin/admin 고정',
         confirm=True, where="v2/ch12/spec/inv_log.py"),
    dict(id="D179", title='log_sync 쓰는 중 파일 복사(SQLite WAL 주의)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(log/chat/app)에서 발견: log_sync 쓰는 중 파일 복사(SQLite WAL 주의)',
         confirm=True, where="v2/ch12/spec/inv_log.py"),
    dict(id="D180", title='chat_plc 종료 안 됨',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(log/chat/app)에서 발견: chat_plc 종료 안 됨',
         confirm=True, where="v2/ch12/spec/inv_log.py"),
    dict(id="D181", title='IG 실패 문구 꼬리 조건 불일치(ig.py:813 vs 1100)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(dev)에서 발견: IG 실패 문구 꼬리 조건 불일치(ig.py:813 vs 1100)',
         confirm=True, where="v2/ch12/spec/inv_dev.py"),
    dict(id="D182", title='MFC 응답 1회 늦어도 TCP 재연결(mfc.py:1430)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(dev)에서 발견: MFC 응답 1회 늦어도 TCP 재연결(mfc.py:1430)',
         confirm=True, where="v2/ch12/spec/inv_dev.py"),
    dict(id="D183", title="MFC 숫자 str(float) 'Q1 10.0'",
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason="전수 목록 조사(dev)에서 발견: MFC 숫자 str(float) 'Q1 10.0'",
         confirm=True, where="v2/ch12/spec/inv_dev.py"),
    dict(id="D184", title='DC Pulse Regulation 독스트링 0x82 실제 0x81',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(dev)에서 발견: DC Pulse Regulation 독스트링 0x82 실제 0x81',
         confirm=True, where="v2/ch12/spec/inv_dev.py"),
    dict(id="D185", title='RF Pulse SO_KEEPALIVE 늘 켬',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(dev)에서 발견: RF Pulse SO_KEEPALIVE 늘 켬',
         confirm=True, where="v2/ch12/spec/inv_dev.py"),
    dict(id="D186", title='RF Pulse FORP/REFP 3회마다 반복 실패',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(dev)에서 발견: RF Pulse FORP/REFP 3회마다 반복 실패',
         confirm=True, where="v2/ch12/spec/inv_dev.py"),
    dict(id="D187", title='RF 연속 램프 1 W/s(300 W 300 s), fine_up 3·ramp_down 1 생성자 고정',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(dev)에서 발견: RF 연속 램프 1 W/s(300 W 300 s), fine_up 3·ramp_down 1 생성자 고정',
         confirm=True, where="v2/ch12/spec/inv_dev.py"),
    dict(id="D188", title='코드·설정 기본 차이(RF blind 60/150 s, rampdown 50/1000 ms, RF Pulse 폴링 1000/5',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(dev)에서 발견: 코드·설정 기본 차이(RF blind 60/150 s, rampdown 50/1000 ms, RF Pulse 폴링 1000/5000 ms)',
         confirm=True, where="v2/ch12/spec/inv_dev.py"),
    dict(id="D189", title='cfg 없으면 IG 는 CH2 값(TSP 런타임 IG 4001)',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(dev)에서 발견: cfg 없으면 IG 는 CH2 값(TSP 런타임 IG 4001)',
         confirm=True, where="v2/ch12/spec/inv_dev.py"),
    dict(id="D190", title='60초 무통신 대책 없음',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(dev)에서 발견: 60초 무통신 대책 없음',
         confirm=True, where="v2/ch12/spec/inv_dev.py"),
    dict(id="D191", title='두께 CH2 포트 4008 임시, DC/RF Pulse 시리얼 설정 미확인',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(dev)에서 발견: 두께 CH2 포트 4008 임시, DC/RF Pulse 시리얼 설정 미확인',
         confirm=True, where="v2/ch12/spec/inv_dev.py"),
    dict(id="D192", title='CH1 RF Pulse·DC Pulse 둘 다 4007 공유',
         decision="v1 과 같게 둔다(알려진 이상 동작·v1 사실)", reason='전수 목록 조사(dev)에서 발견: CH1 RF Pulse·DC Pulse 둘 다 4007 공유',
         confirm=True, where="v2/ch12/spec/inv_dev.py"),
    dict(id="D201", title='finalize 멱등 깨짐: pending 실패 → 메모리 큐 경로면 Robot CSV finalize 가 두 번 다 True', decision="v1 과 같게 둔다", reason="v1 시험 전수 조사(test)에서 발견", confirm=True, where='util/host_process_log.py:385'),
    dict(id="D202", title='RF Pulse cleanup: 연결 안 했는데 output_off_unconfirmed True 남음', decision="v1 과 같게 둔다", reason="v1 시험 전수 조사(test)에서 발견", confirm=True, where='device/rf_pulse.py:344'),
    dict(id="D203", title='SUPPORTS_HEATER 기본 False·settings ch2 true, 연결 안 된 SUPPORTS_DC2 true(히터 켜면 DC2 끔)', decision="v1 과 같게 둔다", reason="v1 시험 전수 조사(test)에서 발견", confirm=True, where='config/settings.json:583-584'),
    dict(id="D204", title='Loadlock 에러만 있으면 error 판정', decision="v1 과 같게 둔다", reason="v1 시험 전수 조사(test)에서 발견", confirm=True, where='host/handlers.py:45'),
    dict(id="D205", title='force_dac_hold(1000) 알림 없이 520 으로', decision="v1 과 같게 둔다", reason="v1 시험 전수 조사(test)에서 발견", confirm=True, where='controller/heater_hold.py:134'),
    dict(id="D206", title='RF 램프 첫 1.0 W 읽기를 저출력 1회로 셈', decision="v1 과 같게 둔다", reason="v1 시험 전수 조사(test)에서 발견", confirm=True, where='device/rf_power.py:565'),
    dict(id="D207", title='SHUTDOWN_STEP_GAP_MS 모듈 상수 500 고정(설정 반영 안 됨)', decision="v1 과 같게 둔다", reason="v1 시험 전수 조사(test)에서 발견", confirm=True, where='controller/process_controller.py:46-50'),
    dict(id="D208", title='v1 시험 수: 지시 92 파일·889 항목 → 실제 93 파일·904 함수·1188 수집(리눅스 1185 통과·2 실패 config_local 없음·1 건너뜀)', decision="v1 과 같게 둔다", reason="v1 시험 전수 조사(test)에서 발견", confirm=True, where='tests/'),
    dict(id="D08", title="제어 프로그램이 꺼져 있을 때 로봇 서버 응답",
         decision="연결 유지. GET_SPUTTER_STATUS 는 마지막 정상 응답에서 Chamber_1·Chamber_2·Loadlock_Chamber 를 'running', eta.remaining_s 는 null, "
                  "나머지 그대로. GET_LOADING_1/2_SENSOR·GET_RECIPE 는 마지막 응답 그대로(GET_RECIPE 는 folder 별). 캐시가 없으면 GET_SPUTTER_STATUS E203·"
                  "GET_LOADING E412·GET_RECIPE E227. 시작·이동 14개 명령은 E205 '공정 실행 중'(문구 '{CMD} 불가 — 제어 프로그램 응답 없음(재시작 중)'). "
                  "캐시는 디스크(ROBOT_CACHE_PATH)에도 원자적으로.",
         reason="지시 3장 (5) — v1 의 busy 표시 필드는 이것뿐(host/handlers.py:543-665), E205 는 v1 busy 거절 코드. 시간 초과면 실제 실행 중인데 E205 로 거부할 위험이 있다(명령별 한도를 v1 최대 시간 + 30 s 로 둠). 사용자 결정 2026-11-02: 이 결정 그대로 확정.",
         confirm=False, where="v2/robot_server/cache.py; forward.py"),
    dict(id="D09", title="로봇 서버 쪽 실패 보고(E102·E104·E105·E107·E110·E111)의 구글챗·팝업",
         decision="v1 은 ERROR/HOST 로그 + chat_host + 팝업. v2 는 로봇 서버가 로그를 남기고, 제어 프로그램 내부 API(POST /robot/v1/event)로 이벤트를 넘겨 "
                  "포털이 같은 카드를 보낸다(제어 프로그램이 꺼져 있으면 로그만). 서버 페이지 화면(숨김·접속 목록)은 포털·노트북 화면의 로봇 연결 상태로.",
         reason="기능 누락 금지 — 카드는 포털이 보낸다(지시 3장 (7)).", confirm=True, where="v2/robot_server; v2/ch12/robot_api.py"),
    dict(id="D10", title="v1 공통 값이 채널에 안 닿던 키(⚠ 22개)",
         decision="기본값은 v1 이 실제로 쓰던 값(.py 값 — 지금은 json 값과 모두 같다). v2 에서는 공통 값이 실제로 채널에 쓰인다(구조로 문제를 없앰). "
                  "params 의 pending_confirm 으로 표시.", reason="지시 3장 (4) '채널 설정 import 시 복사' 문제를 구조로 없앤다.", confirm=True,
         where="v2/ch12/params/core.py; inv_cfg.py"),
    dict(id="D11", title="범위 밖 설정값은 적용 자체를 거부 — 조용히 고쳐 쓰는(clamp) 길이 없다",
         decision="사용자 결정 2026-11-02: 그대로(거부). v1 은 히터·두께 값이 범위를 벗어나면 래더 규칙으로 고쳐 쓰고 경고했다. v2 는 ① 파라미터 표의 min/max·열거·형식과 "
                  "키 사이 규칙이 설정 적용(ConfigStore/ConfigApply/변환 도구) 때 버전 전체를 거부하고(부분 적용 없음), ② 읽는 쪽도 두 번째 문으로 "
                  "ConfigRangeError 로 거부한다 — 히터 설정 읽기(heater_profile.load_heater_cfg)·"
                  "두께 판정(thickness_judge.judge_params·process_steps)·두께 모니터(drivers/stm100.settings). "
                  "점검에서 찾아 고친 어긋남: 두께 STALE_S 표 범위(0~600)가 읽기 범위(2~120)·4×읽기 주기보다 넓어 조용히 올려 쓰이던 것, "
                  "두께 SLOW_POLL_S < POLL_INTERVAL_S, 히터 RUN_LOG_PERIOD_S 0 초과 2 미만, MFC_DELAY_MS 200 ms 미만(표 하한 0 → 200). "
                  "코드 안의 max/min(상수, 설정값) 모양 전부는 상수가 표 범위 밖이 아님을 시험(test_config_ranges)이 AST 로 확인하고, "
                  "예외 3곳은 명령 하나의 최소 대기·재시도 쉼(MFC 재시도 쉼 0.15 s, RF Pulse ON/OFF 응답 대기 2500 ms)이라 설정 값을 바꾸지 않는다. "
                  "남긴 고쳐 쓰기 한 곳: 히터 목표 상한 recipe_check.heater_limit_c(SV ≤ 0 → 500, MAX_TEMP 가 0 이하거나 SV 보다 크면 SV) — 포털 TS 검사·골든과 맞춘 v1 규칙이라 두었고, "
                  "표(SV·MAX 1~900, 규칙 CH01)가 그 값들을 먼저 거부해 정상 경로에서는 닿지 않는다(시험 확인). 지우려면 포털 TS·골든 사본을 함께 바꿔야 한다.",
         reason="사용자 결정 2026-11-02. 챔버K ConfigStore 규칙(부분 적용 없음) + '기본값으로 조용히 돌지 않음'.",
         confirm=False, where="v2/ch12/params; v2/ch12/heater_profile.py; v2/ch12/thickness_judge.py; v2/ch12/drivers/stm100.py; v2/tests/test_config_ranges.py"),
    dict(id="D12", title="두께 Factor·재료 json", decision="v2 설정 폴더의 데이터 파일로(v1 형식 그대로), 없으면 v1 기본 99종 목록을 만든다.",
         reason="척 × 건 표·재료 레코드는 스칼라 ParamDef 에 맞지 않고 v1 도 화면 창에서 이 파일을 원자적으로 저장했다.", confirm=False,
         where="v2/tools/convert_v1_config.py; v2/ch12/thickness.py"),
    dict(id="D13", title="독립 도구(rf_service·log_sync)의 settings.json",
         decision="두 도구는 그대로 쓰고 v1 형식 config/settings.json 을 직접 읽는다 — v2 설정에서 그 도구가 읽는 키만 v1 형식으로 내보내는 도구(v2/tools/export_worker_settings.py)를 둔다.",
         reason="지시 3장 (1) '그대로 쓰고 경로·형식만 맞는지 확인'.", confirm=True, where="v2/tools"),
    dict(id="D14", title="LOCAL_HMI_PORT 8712·LOCAL_DATA_DIR C:\\CH12_v2\\data",
         decision="챔버K(8710)와 같은 PC 에서 겹치지 않게 8712. 1초 기록(SQLite WAL)은 log_sync 가 통째로 복사하는 LOG_ROOT_DIR 밖에(쓰는 중 파일 복사 문제).",
         reason="APP-067(log_sync 는 쓰는 중 파일도 복사).", confirm=True, where="v2/ch12/params/core.py"),
    dict(id='D15', title='TSP 1초 읽기', decision='쓰는 동안(begin_use~end_use)만 tick 마다 205 상태 질의(v1 에 없던 질의 — 합의된 1초 읽기). 확인 폴링 중인 tick 은 그 값을 싣는다.', reason="1단계 드라이버(TSP·STM·카메라) 작성 중 판단", confirm=True, where='v2/ch12/drivers/tsp.py'),
    dict(id='D16', title='TSP 안전 요청이 진행 중 읽기를 끊으면 연결을 닫음', decision='v1 은 CancelledError 에서 닫지 않음. 늦은 응답이 OFF 의 ACK 로 잘못 읽히지 않게 더 안전한 쪽.', reason="1단계 드라이버(TSP·STM·카메라) 작성 중 판단", confirm=True, where='v2/ch12/drivers/tsp.py'),
    dict(id='D17', title='TSP 오류 코드 E804~E808', decision='v1 은 등록만 하고 예외에 붙이지 않음 — v2 는 결과·이벤트에 코드를 싣는다(로봇·화면 문구는 v1 그대로).', reason="1단계 드라이버(TSP·STM·카메라) 작성 중 판단", confirm=True, where='v2/ch12/drivers/tsp.py'),
    dict(id='D18', title='STM-100 재연결 시각·백오프', decision='v1 감시 루프 0.2 s → v2 worker 즉시(최대 0.2 s 이름). 송신 실패·상대 닫음에도 v2 worker 는 백오프를 늘린다(v1 은 안 늘림).', reason="1단계 드라이버(TSP·STM·카메라) 작성 중 판단", confirm=True, where='v2/ch12/drivers/stm100.py'),
    dict(id='D19', title='카메라 새 키 CAMERA_INDEX(1)·CAMERA_INTERVAL_S(1.0)', decision='v1 코드 상수를 설정으로 꺼냄. v1 rf_config.json camera_index 덮어쓰기는 구현 안 함. bench 에서도 촬영.', reason="1단계 드라이버(TSP·STM·카메라) 작성 중 판단", confirm=True, where='v2/ch12/drivers/camera.py'),
    dict(id='D20', title='TSP SO_KEEPALIVE', decision='devices_v1facts 는 1 로 적었지만 v1 실제 값은 false(settings.json common 이 .py True 를 덮음, CFG-019) — v2 는 false.', reason="1단계 드라이버(TSP·STM·카메라) 작성 중 판단", confirm=True, where='v2/ch12/params/tsp.py'),
    dict(id='D21', title='OES daemon 응답을 명령 id 로 맞춤', decision='v1 은 out_csv 문자열로 맞춰 out_csv 없는 실패에 측정 시간+60 s 를 기다렸다 — v2 는 바로 실패하고 폴백.', reason="1단계 OES·RGA 워커 연결 작성 중 판단", confirm=True, where="v2/ch12/drivers/oes_link.py; rga_link.py; workers"),
    dict(id='D22', title='RGA 워커 상주', decision='v1 은 시도마다 새로 띄움. v2 는 상주하고 시간 초과·죽음이면 kill 후 다음 시도에 새로(인자 이름·값 같음).', reason="1단계 OES·RGA 워커 연결 작성 중 판단", confirm=True, where="v2/ch12/drivers/oes_link.py; rga_link.py; workers"),
    dict(id='D23', title='RGA 장비 계정 — 설정 키 RGA_USER·RGA_PASSWORD(기본 admin/admin)',
         decision="사용자 결정 2026-11-02: RGA100 tcpip 접속은 로그인이 필요하다. v1 처럼 admin/admin(장비 공장 기본 계정)을 설정 키 RGA_USER·RGA_PASSWORD 의 기본값으로 두고 "
                  "바꿀 수 있게 한다(비밀값 처리 대상에서 뺌 — RGA_NET 비밀값 폐지). 워커에는 스캔 명령 줄(stdin)로 넘기고 프로세스 명령줄 인자에는 넣지 않으며, "
                  "보낸 줄 기록에는 암호를 가린다. 계정 이름이 비면 측정하지 않고 'RGA 계정 없음' 실패(공정은 v1 처럼 다음 단계로).",
         reason="사용자 결정 2026-11-02. 공장 기본 계정이라 비밀이 아니고, 코드 고정이 아니라 설정으로 바꿀 수 있어야 한다.",
         confirm=False, where="v2/ch12/params/rga.py; v2/ch12/drivers/rga_link.py; v2/ch12/workers/rga_worker.py"),
    dict(id='D24', title='OES 워커 기준 폴더', decision='--dll_path 를 늘 넘기고 OES_WORKER_HOME 기본 = v1 DLL 폴더(oes_config.json 을 v1 위치 그대로) — 워커 log\\·stop\\ 도 그 폴더에.', reason="1단계 OES·RGA 워커 연결 작성 중 판단", confirm=True, where="v2/ch12/drivers/oes_link.py; rga_link.py; workers"),
    dict(id='D25', title='bench 에서 OES 초기화·측정·RGA 스캔 거부', decision='장비 설정을 보내거나 필라멘트를 켜므로 BENCH_READ_ONLY(더 안전한 쪽).', reason="1단계 OES·RGA 워커 연결 작성 중 판단", confirm=True, where="v2/ch12/drivers/oes_link.py; rga_link.py; workers"),
    dict(id='D26', title='OES 동시 측정 요청은 차례로', decision="v1 daemon 은 대기자를 덮어씀. one-shot 의 '이미 측정 중 → 무시'는 v1 그대로.", reason="1단계 OES·RGA 워커 연결 작성 중 판단", confirm=True, where="v2/ch12/drivers/oes_link.py; rga_link.py; workers"),
    dict(id='D27', title='RGA CSV 정본 — NAS 직접(v1 순서) + 실패 시 로컬 폴백',
         decision="사용자 결정 2026-11-02: G 드라이브 폐지(D07)에 따라 RGA CSV 정본 경로는 NAS(\\\\VanaM_NAS\\VanaM_Sputter\\RGA\\Ch.n\\RGA_spectrums.csv)의 같은 경로. "
                  "워커는 v1 과 같이 정본(NAS)에 직접 붙여 쓰고 실패하면 로컬 폴백(LOCAL_FALLBACK_RGA_DIR)에 쓴다(측정 결과는 잃지 않음 — D350).",
         reason="사용자 결정 2026-11-02. 이전 D27 은 로컬 먼저를 적었으나 코드는 v1 순서(정본 직접 → 폴백)였다 — 코드와 결정을 일치시킴.",
         confirm=True, where="v2/ch12/workers/rga_worker.py; v2/ch12/drivers/rga_link.py"),
    dict(id='D28', title='OES Ar 이상 감지 구글챗(D176)', decision='워커가 웹훅으로 직접 보내지 않고 메인으로 이벤트를 올려 포털이 같은 카드를 보낸다(챗은 포털이 보낸다 — 지시 3장 (7)). 중복 억제 없음은 v1 그대로.', reason="1단계 OES·RGA 워커 연결 작성 중 판단", confirm=True, where="v2/ch12/drivers/oes_link.py; rga_link.py; workers"),
    dict(id='D29', title='1초 기록 SQLite 와 log_sync', decision='log_sync 는 쓰는 중 파일도 복사 — 1초 기록은 LOG_ROOT_DIR(C:\\VanaM_Logs\\CH1&2) 밖 LOCAL_DATA_DIR 에 두고 NAS 사본은 v2 Recorder 가 일관된 사본으로(D14).', reason="1단계 OES·RGA 워커 연결 작성 중 판단", confirm=True, where="v2/ch12/drivers/oes_link.py; rga_link.py; workers"),
    dict(id='D30', title='자동 끝 정지를 덧붙이지 않는 경우', decision='장비를 건드리지 않는 블록(TEST·delay 행)만 있으면 덧붙이지 않음 — v1 TEST 행은 종료 절차 없이 DELAY 1단계(골든 ch2_test).', reason="3단계 레시피·블록 작성 중 판단(골든 435/435·10/10 같음)", confirm=True, where="v2/ch12/blocks.py; blocks_expand.py; recipe.py"),
    dict(id='D31', title='delay 행 = 새 스텝 action ROW_DELAY', decision="v1 은 컨트롤러 밖 러너가 대기 — v2 는 블록·스텝으로(duration = int(초)×1000, 1초마다 '지연 대기 중' 문구 v1 그대로).", reason="3단계 레시피·블록 작성 중 판단(골든 435/435·10/10 같음)", confirm=True, where="v2/ch12/blocks.py; blocks_expand.py; recipe.py"),
    dict(id='D32', title='끝 정지 skip 에서 뺄 수 없는 단계', decision='파워 끄기와 SW_RF_SELECT 릴레이 끄기(챔버K 원칙 + 릴레이 — 안전 쪽). 뺄 수 있는 것: ms_close·flow_off·valve_open·gun_close·gas_close·mv_close.', reason="3단계 레시피·블록 작성 중 판단(골든 435/435·10/10 같음)", confirm=True, where="v2/ch12/blocks.py; blocks_expand.py; recipe.py"),
    dict(id='D33', title='블록 검사는 블록 값·장비 지원만', decision="지원하지 않는 전원·CH1 건 셔터·N2·히터 블록은 오류(v1 은 '주의' 로그 후 건너뜀 — 템플릿은 이런 블록을 만들지 않음). v1 행 조합 검사는 v1 행에만.", reason="3단계 레시피·블록 작성 중 판단(골든 435/435·10/10 같음)", confirm=True, where="v2/ch12/blocks.py; blocks_expand.py; recipe.py"),
    dict(id='D34', title='XLSX 레시피 읽기', decision='openpyxl 대신 zipfile+xml 표준 라이브러리(openpyxl 3.1 읽기 전용 동작 그대로 옮김 — 템플릿 xlsx 에서 같은 결과).', reason="3단계 레시피·블록 작성 중 판단(골든 435/435·10/10 같음)", confirm=True, where="v2/ch12/blocks.py; blocks_expand.py; recipe.py"),
    dict(id='D35', title='main 블록 일시정지 중 OES', decision='OES 측정 시간은 늘리지 않는다(측정은 그대로 끝남) — 미확인 항목.', reason="3단계 레시피·블록 작성 중 판단(골든 435/435·10/10 같음)", confirm=True, where="v2/ch12/blocks.py; blocks_expand.py; recipe.py"),
    dict(id='D36', title='MFC·IG·RF Pulse·DC Pulse 통신 간격 — 모든 장비를 매 tick 전부 읽기(사용자 결정 2026-11-02)', decision='사용자 결정 2026-11-02: v1 의 큰 간격(MFC·IG 응답 뒤 1000 ms, RF Pulse 1500 ms)은 RS-232 안정화용이었고 매뉴얼 근거가 없다. MFC(GPC3000 매뉴얼 p.72: 9600 8N1·CR 끝, 최소 간격 규정 없음)는 R60·R5 를 매 tick 둘 다, IG(RDI·SIG 명령, 기종 미확인·매뉴얼 없음)는 기본 200 ms 로 매 tick RDI, DC Pulse(EnerPulse, 명령 사이 100 ms 이상)는 v1 150 ms 유지하고 PIV·SAT·ANT·AE·AF 매 tick 전부. 간격은 장비마다 설정 키(응답 뒤 다음 명령까지 ms): MFC_GAP_MS 50·IG_GAP_MS 200·CMD_GAP_MS(RF Pulse) 0·DCP_GAP_MS 150. 번갈아 읽기·stale 없음. 제어 동작이 곧 나갈 때만 읽기를 양보하고 제어가 0.4 s 안에 읽은 질의는 다시 보내지 않는다. v1 폴링 판정(유량 이탈 경고 등)은 v1 주기 3 s 그대로. 변환 도구는 v1 settings.json 의 큰 간격 값을 옮기지 않고 새 기본값을 쓴다(변환 기록에 사유). bench 도구(v2/tools/bench_probe.py)가 이 간격으로 응답 시간·오류율을 재고 --set 으로 바꿔 비교한다.', reason='사용자 결정 2026-11-02', confirm=False, where='v2/ch12/drivers/mfc.py; ig.py; dcpulse.py; rfpulse*.py; spec/devices.py(INTERVALS)'),
    dict(id='D37', title='MFC·IG 연결 유지', decision='v1 cleanup 은 TCP 를 닫음 — v2 는 1초 읽기 때문에 유지(NPort 60 s 무통신 끊김도 없어짐).', reason="1단계 MFC·IG 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/mfc.py; ig.py"),
    dict(id='D38', title='IG SIG 0 이 못 나갈 때', decision='v1 은 임시 TCP 를 한 번 열어 보냄 — v2 는 남겨 두었다가 링크가 돌아오면(최대 1시간).', reason="1단계 MFC·IG 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/mfc.py; ig.py"),
    dict(id='D39', title='MFC·IG 재연결 시점·SO_KEEPALIVE', decision='v1 감시 주기(1.5/2 s) 대신 끊기면 바로 백오프(1 s ×2, 최대 20 s). 공용 TcpTransport 는 SO_KEEPALIVE 를 늘 켬(v1 MFC·IG 0) — MFC/IG_TCP_KEEPALIVE 버림.', reason="1단계 MFC·IG 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/mfc.py; ig.py"),
    dict(id='D40', title='MFC 재전송·검증 경로', decision='호출 쪽이 기다리는 동안만 다시 보냄. enable_verify 경로(v1 운영에서 꺼짐 — DEV-096)는 만들지 않음, MFC_SP1_VERIFY_TOL 버림.', reason="1단계 MFC·IG 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/mfc.py; ig.py"),
    dict(id='D41', title='IG ON 실패 때 정리 없음(SIG 0 한 번)', decision='v1 return 이 try/finally 밖 — v1 과 같게(이상 동작).', reason="1단계 MFC·IG 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/mfc.py; ig.py"),
    dict(id='D42', title='Calib CSV·엑셀 로컬 먼저(D07) 세부',
         decision="사용자 결정 2026-11-02: 로컬 정본(OUTPUT_LOCAL_FIRST_DIR) 뒤 사본 스레드가 v1 규칙으로 NAS 의 같은 경로에 — 실패면 30 s 마다·다음 기록 때 다시, 순서 지킴, "
                  "보낸 만큼만 pending 에서 지움. 엑셀은 NAS 실패 시 v1 처럼 pending.xlsx(다시 보내지 않음).",
         reason="2단계 기록 출력 작성 중 판단(v1 실행 골든 바이트 동일). 사용자 결정 2026-11-02 로 G 드라이브를 NAS 로 바꿈.",
         confirm=False, where="v2/ch12/outputs"),
    dict(id='D43', title='엑셀 날짜', decision='공정 시작 시각으로 고정(v1 경합 LOG-058 없앰). Arc 경고는 웹훅 대신 이벤트 → 포털.', reason="2단계 기록 출력 작성 중 판단(v1 실행 골든 바이트 동일)", confirm=True, where="v2/ch12/outputs"),
    dict(id='D44', title='PLC 코일 CSV 레지스터 실패 한 줄', decision="v1 'WARN PLC REG LOG' 한 줄 대신 요약 줄 숫자에만 셈.", reason="2단계 기록 출력 작성 중 판단(v1 실행 골든 바이트 동일)", confirm=True, where="v2/ch12/outputs"),
    dict(id='D45', title='asyncio·Qt 없음에 따른 기록 칸', decision="selfwatch tasks -1, 덤프 asyncio '(loop 없음)', ui 빈 분류. ERROR 로그에 asyncio·Qt 훅·태스크 크래시 억제 없음.", reason="2단계 기록 출력 작성 중 판단(v1 실행 골든 바이트 동일)", confirm=True, where="v2/ch12/outputs"),
    dict(id='D46', title='Robot CSV started·finished 이벤트 시점', decision='파일 결과는 같고, 이벤트는 호출한 때(v1 은 파일 기록 뒤).', reason="2단계 기록 출력 작성 중 판단(v1 실행 골든 바이트 동일)", confirm=True, where="v2/ch12/outputs"),
    dict(id='D47', title='RF Pulse 재시도는 호출자 한도 안에서만', decision='v1 은 호출자가 포기한 뒤에도 늦은 재시도를 보내 큐가 약 40 s 막힐 수 있었다.', reason="1단계 DC Pulse·RF Pulse 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/dcpulse*.py; rfpulse*.py"),
    dict(id='D48', title='DC Pulse 1초 읽기', decision='출력 ON 중 매 tick PIV·SAT·ANT(점화 창 밖에서는 AE·AF 도 매 tick 함께 — 사용자 결정 2026-11-02, 번갈아 읽기 없음). v1 은 5 s(점화 창 1 s) — 연속 N회 판정은 v1 주기 표본으로만 세서 AUTO-STOP 시점은 v1 과 같다. NAK 증가 여부는 bench 확인.', reason="1단계 DC Pulse·RF Pulse 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/dcpulse*.py; rfpulse*.py"),
    dict(id='D49', title='펄스 tick 읽기 응답 한도', decision='tick 마감(약 0.9 s) — v1 DC 4.5 s·RF 폴링 9 s. DC 는 v1 처럼 무응답 1회면 세션 재개.', reason="1단계 DC Pulse·RF Pulse 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/dcpulse*.py; rfpulse*.py"),
    dict(id='D50', title='RF Pulse 1초 읽기 — 응답을 받는 대로 다음 질의, 162·165·166 매 tick 전부(사용자 결정 2026-11-02)', decision="사용자 결정 2026-11-02: CESAR 1310 매뉴얼 4-48~49(AE Bus: 호스트 명령 → ACK → 응답 프레임 → 호스트 ACK 주고받기, 응답 100 ms 이내)에 최소 간격 규정이 없어 CMD_GAP_MS 기본 0(v1 1500) — 응답을 받는 대로 다음 질의하고 필요한 질의(162 상태·165 순방향·166 반사)를 매 tick 전부 읽는다. FORP/REFP 3회 연속 판정·rf_status/power 이벤트는 v1 한 바퀴(≈8 s) 주기 POLL_INTERVAL_MS(기본 8000, v1 5000 은 '쉼' 값)마다만 — 판정이 3 s 로 당겨지지 않게.", reason='사용자 결정 2026-11-02', confirm=False, where='v2/ch12/drivers/mfc.py; ig.py; dcpulse.py; rfpulse*.py; spec/devices.py(INTERVALS)'),
    dict(id='D51', title='펄스 쓰기 동작 중 다른 쓰기', decision='STATE_NOT_ALLOWED 로 거부(v1 은 큐에). OFF 는 맨 앞.', reason="1단계 DC Pulse·RF Pulse 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/dcpulse*.py; rfpulse*.py"),
    dict(id='D52', title='펄스 재연결 간격', decision='worker 지수 간격(1→10 s) — v1 DC 워치독은 한 번도 연결된 적이 없으면 지연 없이 반복, RF 확인형 OFF 시작 때 2 s 로 되돌림.', reason="1단계 DC Pulse·RF Pulse 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/dcpulse*.py; rfpulse*.py"),
    dict(id='D53', title='START 중 CSR 1/2 자동 복구가 호출자 한도를 넘어 START 실패', decision='v1 이상 동작 그대로(골든 start_csr1_setpoint·start_csr2_mode). DC HV-on 확인 실패 뒤 폴링이 켜진 채 남는 것도 v1 그대로.', reason="1단계 DC Pulse·RF Pulse 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/dcpulse*.py; rfpulse*.py"),
    dict(id='D54', title='DC·RF(PLC 경유) 측정 읽기', decision='v1 자기 주기 FC3 단일 읽기 2회 대신 1초 묶음 FC3 D0..D11 값을 씀 — 판정 주기(RF 1 s·DC 5 s)·쓰기 바이트는 같음.', reason="1단계 PLC·DC·RF 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/plc*.py; dc.py; rf.py"),
    dict(id='D55', title='PLC 1초 묶음 읽기', decision='v1 저우선 정책(재시도·재연결 없음), 응답 제한 tick 마감 900 ms(v1 2.0 s). 코일 800번 이상은 4 s 마다 번갈아(자기 품질).', reason="1단계 PLC·DC·RF 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/plc*.py; dc.py; rf.py"),
    dict(id='D56', title='PLC 재연결 주체', decision='하트비트 대신 worker — 3회 시도(사이 0.5 s), 실패 뒤 5 s 백오프. 진단은 connect_ex 분류만(ping 뺌).', reason="1단계 PLC·DC·RF 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/plc*.py; dc.py; rf.py"),
    dict(id='D57', title='PLC 쓰기 허용 목록', decision='코일 표·DCV_WRITE·allow_writes 밖은 COMMAND_BLOCKED(v1 은 P 미러만 E403).', reason="1단계 PLC·DC·RF 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/plc*.py; dc.py; rf.py"),
    dict(id='D58', title='RF 정지 램프 간격', decision="v1 '앞 쓰기 뒤 1 s' 그대로, 1초 읽기 진행 중이면 최대 약 0.6 s 늦어질 수 있음. blind·Ref.p 시간 판정은 tick 시각.", reason="1단계 PLC·DC·RF 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/plc*.py; dc.py; rf.py"),
    dict(id='D59', title='PLC 링크 상태', decision='v1 모듈 전역 대신 드라이버 인스턴스. 억제 건수 = 링크 down 중 실패한 E401·E402 요청 수.', reason="1단계 PLC·DC·RF 드라이버 작성 중 판단", confirm=True, where="v2/ch12/drivers/plc*.py; dc.py; rf.py"),
    dict(id='D60', title='두께 영점 확인 첫 값', decision='v2 드라이버가 명령 직후 바로 한 번 더 읽어 v1(약 0.5 s)보다 빨리 옴 — 판정 규칙은 같음.', reason="3단계 두께 판정 작성 중 판단(v1 실행 골든 판정 10·영점 8 시나리오)", confirm=True, where="v2/ch12/thickness*.py"),
    dict(id='D61', title='두께 마감 시각(시간 대체·상한)', decision='리스너(0.5 s)·엔진 on_row(1 s)·next_deadline() 의 poll — v1 은 마감 시각에 정확히 깸(엔진이 next_deadline 시각에 poll 을 부름).', reason="3단계 두께 판정 작성 중 판단(v1 실행 골든 판정 10·영점 8 시나리오)", confirm=True, where="v2/ch12/thickness*.py"),
    dict(id='D62', title='재료 삭제 확인 시점', decision='v1 은 [행 삭제] 때, v2 는 저장 때 같은 문구로 확인(화면 대화가 포털로 바뀜).', reason="3단계 두께 판정 작성 중 판단(v1 실행 골든 판정 10·영점 8 시나리오)", confirm=True, where="v2/ch12/thickness*.py"),
    dict(id='D63', title='두께 이어가기', decision='THICKNESS_WAIT 중에만. 확인: 응답·XTAL·리셋 플래그 0·최근 값·장비 두께가 저널 값 − ZERO_CONFIRM_NM 아래로 줄지 않음. 영점 단계는 이어가지 않음.', reason="3단계 두께 판정 작성 중 판단(v1 실행 골든 판정 10·영점 8 시나리오)", confirm=True, where="v2/ch12/thickness*.py"),
    dict(id='D64', title='bench 도구의 펄스 장비', decision='4007·4005 에 어느 장비가 꽂혔는지 코드로 알 수 없어 기본으로 연결하지 않음(--ch1-pulse/--ch2-pulse 로 고름).', reason="1단계 통신층 가드·bench 도구 작성 중 판단", confirm=True, where="v2/ch12/cmd_guard.py; v2/tools/bench_probe.py"),
    dict(id='D65', title='통신층 가드 bench 목록', decision='두께 모니터 L(리셋 플래그 확인)은 질의가 아니라 bench 에서 막음(prod 허용). RF Pulse bench 목록에 v1 이 보내지 않는 질의(128·130·152·198·164·167·177) 포함. MFC 금지 이름은 챔버K GPC3000 표를 빌림(기종 미확인 — 더 막는 쪽).', reason="1단계 통신층 가드·bench 도구 작성 중 판단", confirm=True, where="v2/ch12/cmd_guard.py; v2/tools/bench_probe.py"),
    dict(id='D66', title='v1 이 정의만 하고 부르지 않던 DC Pulse 설정 API', decision='드라이버에는 같은 바이트로 옮겼지만 통신층 가드가 어느 모드에서도 막는다.', reason="1단계 통신층 가드·bench 도구 작성 중 판단", confirm=True, where="v2/ch12/cmd_guard.py; v2/tools/bench_probe.py"),
    dict(id='D67', title='TSP 게이지와 CH1 IG 포트(4001) 공유', decision='v1 은 TSP 실행마다 새 AsyncIG(4001 — CH1 IG 와 같은 포트, cfg 없어 CH2 값)를 만들었다. v2 CH1 IG 는 상시 연결(D37)이라 두 번째 연결을 열지 않고, TSP 가 CH1 IG worker 를 공유 소유권으로 잡아(그동안 ch1.ig 1초 읽기는 TSP 쪽 값) v1 의 TSP 게이지 설정값(CH2 값 — v1 이상 동작 그대로)으로 쓴다. NPort 동시 접속 수 미확인.', reason="2단계 조립·1초 스냅샷 작성 중 판단", confirm=True, where="v2/ch12/system.py; shared.py; snapshot_fields.py"),
    dict(id='D68', title='PLC 코일 800 이상 칸', decision='4 s 주기 번갈아 읽기라 PLC 코일 CSV 의 그 칸은 최대 약 4 s 묵은 값(v1 은 5 s 마다 전부).', reason="2단계 조립·1초 스냅샷 작성 중 판단", confirm=True, where="v2/ch12/system.py; shared.py; snapshot_fields.py"),
    dict(id='D69', title='프로그램 상태(selfwatch)', decision='1초마다 행에, selfwatch CSV 는 v1 처럼 30 s 마다. 윈도우는 psutil 대신 ctypes PrivateUsage — 윈도우 확인 필요.', reason="2단계 조립·1초 스냅샷 작성 중 판단", confirm=True, where="v2/ch12/system.py; shared.py; snapshot_fields.py"),
    dict(id='D70', title='SIGTERM', decision='거부하지 않고 정상 종료(공정 중 파워만 끄는 처리는 의도적 종료 경로).', reason="2단계 조립·1초 스냅샷 작성 중 판단", confirm=True, where="v2/ch12/system.py; shared.py; snapshot_fields.py"),
    dict(id='D71', title='히터 폴링·명령 실행 위치', decision='폴링 1회·명령 1개를 각각 PLC worker 요청 하나로(v1 asyncio.Lock 대신). heater_set 은 준비 확인·넘겨받기·클램프 금지·켜기를 요청 하나에서 원자적으로(v1 은 await 사이 폴링 끼어듦).', reason="3단계 CH2 히터 작성 중 판단(v1 시험 약 150 함수 옮김)", confirm=True, where="v2/ch12/heater_*.py; drivers/heater.py"),
    dict(id='D72', title='히터 읽기 경로', decision='PLC 1초 묶음 값을 받아 v1 주기(RUN 중 1 s·정지 3 s)대로 처리, 새 읽기가 2 s 넘게 없을 때만 읽기 실패. v1 wait_for 6 s 상한 대신 plc_io 정책(응답 2 s·재시도 1회)+요청 상한 10.5 s.', reason="3단계 CH2 히터 작성 중 판단(v1 시험 약 150 함수 옮김)", confirm=True, where="v2/ch12/heater_*.py; drivers/heater.py"),
    dict(id='D73', title='히터 bench·카드·종료', decision='bench 는 해독·발행만(쓰기 없음). 카드는 늘 이벤트(kind=card)로 — 보내기는 포털. 프로그램 종료 RUN=0 은 safety 요청. heater_hold 요청이 실행되지 못하면(bench·취소) E830 으로 공정 실패(v1 에 없던 경로).', reason="3단계 CH2 히터 작성 중 판단(v1 시험 약 150 함수 옮김)", confirm=True, where="v2/ch12/heater_*.py; drivers/heater.py"),
    dict(id='D74', title='TSP STOP·전체 상한 결과(PC-150)', decision="Python 3.11 동작으로 정함(3.11·3.12·3.13 에서 직접 돌려 확인): 상한 초과는 'cancelled'·오류 카드 errors ['cancelled'], STOP 은 '[사용자 중단]'·stopped 카드(3.12+ 는 오류 카드). 운영 노트북 Python 버전 확인 필요.", reason="3단계 TSP 엔진 작성 중 판단", confirm=True, where="v2/ch12/tsp_engine.py; tsp_cycle.py"),
    dict(id='D75', title='TSP 엔진 abort·close', decision='조립을 멈출 때 PROGRAM_EXIT 로 TSP OFF·IG OFF(v1 은 앱 종료 정리 목록에 TSP 없음). 정리 끝날 때까지 busy, 그동안 시작 거절. 게이지를 못 잡으면 예외로 끝냄.', reason="3단계 TSP 엔진 작성 중 판단", confirm=True, where="v2/ch12/tsp_engine.py; tsp_cycle.py"),
    dict(id='D76', title='PC RF 시작 실패 경로', decision="v1 은 asyncio 취소 경합으로 안쪽 안전 정지가 첫 대기에서 끊김 — v2 는 rf.stop() 요청 + 같은 로그('STOP during RF START …') 뒤 종료 정리가 정지 순서를 맡음.", reason="3단계 플라즈마 클리닝 엔진 작성 중 판단(시험 41)", confirm=True, where="v2/ch12/plasma_cleaning.py; pc_*.py"),
    dict(id='D77', title='PC 직접 OFF(≤100 W) cleanup 5 s 초과', decision='v2 드라이버는 10 s 마감까지 0 W 재시도를 계속(v1 은 끊음) — PLC 이상일 때만 차이.', reason="3단계 플라즈마 클리닝 엔진 작성 중 판단(시험 41)", confirm=True, where="v2/ch12/plasma_cleaning.py; pc_*.py"),
    dict(id='D78', title='PC 강제 0 W·SET OFF 우선순위', decision='worker safety 우선순위(램프다운 쓰기와 같은 줄 — 순서는 v1 FIFO 와 같고, 다른 사용자의 일반 쓰기보다 앞섬).', reason="3단계 플라즈마 클리닝 엔진 작성 중 판단(시험 41)", confirm=True, where="v2/ch12/plasma_cleaning.py; pc_*.py"),
    dict(id="D79", title="이어가기 확인 — 값 허용 오차를 두지 않음(사용자 결정 2026-11-02)",
         decision="사용자 결정 2026-11-02: 재시작 시점에 파워·유량·압력은 맞춰지는 중일 수 있으므로 값의 허용폭(FWD ±10 %·압력 MFC 허용 범위 등)을 삭제한다. "
                  "플라즈마 클리닝도 켜짐/꺼짐(RF SET)·GV 인터락·장비 오류 없음만 본다. 목표값(유량·SP4·RF)은 저널대로 다시 쓰고, 그 뒤는 단계의 원래 로직이 판단한다.",
         reason="사용자 결정(이전: FWD 목표 ±10 %·MFC 압력 허용 범위 — 사용자 확인 필요였음).", confirm=False,
         where="v2/ch12/resume.py; plasma_cleaning.py; pc_view.py"),
    dict(id='D80', title='PC 이상 동작 그대로', decision='프리플라이트 중 STOP 지워짐(v1 1541), TEST 종료 카드에 이전 실공정 error_* 실림, 강제 SET OFF 는 카메라를 놓지 않음, 프리플라이트 실패로 남은 호스트 기록키를 다음 TEST 종료가 마감할 수 있음.', reason="3단계 플라즈마 클리닝 엔진 작성 중 판단(시험 41)", confirm=True, where="v2/ch12/plasma_cleaning.py; pc_*.py"),
    dict(id='D81', title='cmd_result 를 내는 곳', decision='core 가 아니라 hub.run_command — 로컬 서버·웹 연결·로봇 API 가 같이 쓰는 길 하나. 사유 코드 CORE_NOT_READY·INTERNAL_ERROR 추가.', reason="7단계 웹 연결 작성 중 판단(챔버K 계약 호환)", confirm=False, where="v2/ch12/hub.py; uplink.py; web_schema.py"),
    dict(id='D82', title='챔버12 메시지 선택 필드', decision='hello.chambers, run_*.chamber·owner·recipeRev, event context.chamber·origin, state.chambers{ch1,ch2,pc,tsp}·state.engines, snapshot_summary.runIds — common/messages.py 계약은 그대로(모두 선택 필드). state 최상위 procState 는 BUSY/IDLE·runId null.', reason="7단계 웹 연결 작성 중 판단(챔버K 계약 호환)", confirm=False, where="v2/ch12/hub.py; uplink.py; web_schema.py"),
    dict(id='D83', title='공정 엔진 기대 토큰 시점', decision='장비 명령을 보내기 전에 기대 토큰을 건다(스레드에서 빠른 응답을 놓치지 않게) — 판정은 v1 과 같다.', reason="3·6단계 작성 중 판단", confirm=True, where="v2/ch12/process_runner.py"),
    dict(id='D84', title='Gate·Main Valve PLC 읽기 한도', decision='v1 0.6 s 그대로(되돌림). 처음에는 줄 서기 여유 2.0 s(PLC_QUEUE_ALLOW_S)를 더했으나 — v2 PLC 1초 묶음이 한 요청으로 PLC 를 0.6~0.75 s 잡아 동시 시작 때 0.6 s 로는 늘 실패 — 묶음을 나눠 읽어(D120) 필요 없어짐(CH1·CH2 동시 시작을 tick 의 20 시점에서: 수정 전 여유 없이 20/20 GATE·MAIN_VALVE_CHECK_FAILED, 수정 뒤 0/20·최대 0.30 s).', reason="3·6단계 작성 중 판단 → 9단계 PLC 양보 수정 뒤 되돌림", confirm=False, where="v2/ch12/process_preflight.py"),
    dict(id='D85', title='공정 중 레시피 적재', decision='BUSY 로 거부(v1 은 실행 중인 큐를 덮어쓸 수 있었다).', reason="3·6단계 작성 중 판단", confirm=True, where="v2/ch12/process_engine.py"),
    dict(id='D86', title='정리 강제 복구 없음', decision='v1 25 s 강제 닫기·pending cleanup 없음 — worker 가 스스로 재연결, MFC·IG 연결 유지(D37). PROC-210·211.', reason="3·6단계 작성 중 판단", confirm=True, where="v2/ch12/process_records.py"),
    dict(id='D87', title='일시정지 세부', decision='파워 켜기 블록은 아직 안 보낸 명령만 보류(이미 시작한 CH2 RF 연속 램프는 계속), 히터 SOAK 일시정지는 PAUSE_NOT_AVAILABLE, delay 행·쿨다운 표시에도 일시정지(v2 확장).', reason="3·6단계 작성 중 판단", confirm=True, where="v2/ch12/process_adjust.py"),
    dict(id='D88', title='DC·RF 연속 파워 공정 중 수정', decision='드라이버 target_power 를 직접 씀(드라이버 API 없음).', reason="3·6단계 작성 중 판단", confirm=True, where="v2/ch12/process_adjust.py"),
    dict(id='D89', title='로봇 PLC 통신 오류 문구(X05)·시작 가드 대기 위치(X06)·peer 형식', decision='E401·E402·E403 detail 은 드라이버 문구(코드·제목·필드·시점은 같음). 시작 가드 대기를 robot_ops 로(문구·한도·E206 그대로). peer 는 v1 str(peername) 모양으로. 중복 id 응답에 duplicate:true.', reason="3·6단계 작성 중 판단", confirm=True, where="v2/ch12/robot_ops.py; robot_api.py"),
    dict(id='D90', title='TSP 예약 저장', decision='v1 은 저장하지 않아 재시작하면 늘 05:00 — v2 는 설정 폴더 tsp_schedule.json 에 저장·복원(끈 예약은 꺼진 채).', reason="3·6단계 작성 중 판단", confirm=True, where="v2/ch12/tsp_schedule.py"),
    dict(id='D91', title='공정 모니터 판정 표본', decision="1초 행이 아니라 MFC 드라이버의 v1 주기(3 s) flow·pressure 이벤트로 판정 — 1초 행이면 '범위 밖 N회'가 v1 의 3배. 카드는 이벤트 monitor_card → 포털 MONITOR 웹훅(DEV_MODE 면 v1 처럼 로그만).", reason="3단계 공정 모니터·재고 DB 작성 중 판단", confirm=True, where="v2/ch12/process_monitor.py; inventory_db.py"),
    dict(id='D92', title='재고 DB 대기', decision='socket.setdefaulttimeout 전역을 바꾸지 않고 3 s 한도로 끊음, 값은 화면 칸 대신 큐 행 params 에. 밖 URL 접속은 prod 만(sim 은 127.0.0.1 가짜 서버, bench 끔).', reason="3단계 공정 모니터·재고 DB 작성 중 판단", confirm=True, where="v2/ch12/process_monitor.py; inventory_db.py"),
    dict(id="D93", title="이어가기 확인 — 켜짐/꺼짐만(사용자 결정 2026-11-02)",
         decision="사용자 결정 2026-11-02: 확인은 켜짐/꺼짐 상태만 — 파워 출력 ON/OFF·셔터·가스 밸브 코일·Power Select 릴레이·히터 RUN·인터락·장비 오류 없음(히터 워치독·"
                  "두께 모니터 응답). 전력 ±10 %·가스 유량 ±10 %·압력 범위 확인은 삭제. 목표값은 저널대로 다시 쓰고(쓰기→되읽기 확인) 그 뒤는 블록의 원래 로직(도달 대기·이탈 감시)이 판단한다. "
                  "지난 저널(1초 전) 뒤에 쓰기를 한 블록이 쓰는 항목은 기대 상태가 아직 못 담았을 수 있어 확인에서 뺀다(window_types).",
         reason="사용자 결정(이전: 전력 ±10 %·유량 ±10 %·압력 범위 — 사용자 확인 필요였음).", confirm=False,
         where="v2/ch12/resume.py; journal.py; process_view.py"),
    dict(id="D94", title="이어가기 통일 — CH1·CH2·플라즈마 클리닝·TSP 같은 규칙(사용자 결정 2026-11-02)",
         decision="사용자 결정 2026-11-02: 네 가지 모두 같은 규칙으로 이어간다. ① 정지 순서 도중이었다면 정지 순서를 이어서 끝까지(STOP 과 같은 정지 순서, run_end error PROGRAM_RESTART) "
                  "② 장비 설정 쓰기 도중이었다면 그 블록(PC 는 묶음 gv→ig→가스→SP4→RF, TSP 는 IG/TSP 켜기 단계)의 설정을 처음부터 다시 쓴다 "
                  "③ 기다리는 중(대기·가스 안정화·메인 증착·히터 유지/도달 대기·TEST·delay 행·클리닝 시간·TSP 사이클 폴링)이면 남은 만큼 이어간다 "
                  "④ 예외는 로봇 이동 명령(진공·벤트·게이트·척·핀)뿐 — 자동으로 다시 하지 않고 로봇에 오류(D08 E205)로 끝낸다(로봇 서버는 제어 프로그램 응답 없음→E205, "
                  "실행 도중 죽은 명령 id 는 저널에 '중단됨'으로 남아 같은 id 가 다시 와도 실행하지 않고 E205). 시작 전 단계(프리플라이트·쿨다운)·의도적 종료 표시는 이어가지 않는다. "
                  "설정: RESUME_ENABLED_CH1·CH2·PC·TSP 와 RESUME_MAX_GAP_S(공통) — 파라미터 표(웹 설정 화면에 자동으로 보임). 크래시 시험을 모든 종류×블록으로 갱신(test_resume.py).",
         reason="사용자 결정(이전: 플라즈마 클리닝·TSP 는 재시작 뒤 늘 안전 정지).", confirm=False,
         where="v2/ch12/resume.py; journal.py; process_view.py; plasma_cleaning.py; pc_view.py; pc_steps.py; tsp_engine.py; tsp_cycle.py; robot_api.py; params/core.py"),
    dict(id='D95', title='이어가기 세부', decision="판단 중에는 그 챔버를 busy 로 보고 시작을 RESTART_PENDING 으로 거부. CH2 RF 연속은 램프를 다시 하지 않고 MAINTAINING 으로 받아 마지막 전송값을 다시 씀. RunStats 평균·OES 측정은 재시작 뒤 값만, 히터 SOAK 는 '남은 SOAK' 으로 다시(도달 판정 다시). 드라이버 private 속성을 직접 씀(D88 처럼).", reason="5단계 저널·이어가기 작성 중 판단(합의된 변경 3장 (6))", confirm=True, where="v2/ch12/journal.py; resume.py; process_view.py"),
    dict(id='D96', title='공정 없이 켜졌을 때 펄스 전원', decision='포트를 잡아야 읽히므로 보지 않는다(safety S31 과 같음) — PLC D/A 출력만 정리.', reason="5단계 저널·이어가기 작성 중 판단(합의된 변경 3장 (6))", confirm=True, where="v2/ch12/journal.py; resume.py; process_view.py"),
    dict(id='D97', title='공정 중 PLC 링크 끊김(S16)', decision='v1 그대로 바로 중단하지 않음 — 다음 PLC 명령 실패에서 멈춘다(새 규칙 없음).', reason="4단계 명령 처리·안전 규칙 작성 중 판단", confirm=True, where="v2/ch12/core.py; safety.py; safety_rules.py"),
    dict(id='D98', title='시작 때 남은 파워 정리(S31)', decision='첫 정상 PLC 행에서 공정·운전이 없는데 CH2 DC1·DC2·CH2 RF·PC RF 의 SET 래치나 WRITE 값이 남아 있으면 그 전원만 끔(합의된 변경 — 챔버K S51). DC Pulse·RF Pulse 는 포트가 on-demand 라 확인 안 함(D96).', reason="4단계 명령 처리·안전 규칙 작성 중 판단", confirm=True, where="v2/ch12/core.py; safety.py; safety_rules.py"),
    dict(id='D99', title='로봇 쓰기 명령이 core 에서 거부될 때', decision="v1 형식 E205(로봇 서버의 '제어 프로그램 응답 없음'과 같은 코드).", reason="4단계 명령 처리·안전 규칙 작성 중 판단", confirm=True, where="v2/ch12/core.py; safety.py; safety_rules.py"),
    dict(id='D100', title='RECIPE_CLEAR 공정 중', decision='BUSY 로 거부.', reason="4단계 명령 처리·안전 규칙 작성 중 판단", confirm=True, where="v2/ch12/core.py; safety.py; safety_rules.py"),
    dict(id='D301', title='설정 오류로 시작 거부', decision="v2 는 콘솔 문구 + 종료 코드 2(감시 프로그램이 다시 켜지 않음) — v1 은 경고창(UI-001·LOG-094). 변환 도구는 문제 전부를 나열(v1 format_problems 의 번호·'외 N건' 대신).", reason="전수 목록(설정·오류) 완료 중 판단", confirm=True, where="v2/ch12/params; v2/tools/convert_v1_config.py"),
    dict(id='D302', title='E715~E718', decision='v1 은 콜백이 없을 때만 냈고 운영 배선에서는 나지 않음 — v2 는 콜백 주입이 없어 나지 않음(카탈로그에는 그대로).', reason="전수 목록(설정·오류) 완료 중 판단", confirm=True, where="v2/ch12/params; v2/tools/convert_v1_config.py"),
    dict(id='D303', title='DEV_MODE', decision='v2 키는 없앴고(RUN_MODE) 엔진·모니터·엑셀이 읽는 DEV_MODE 는 늘 false(v1 운영값과 같음) — RUN_MODE=sim 과 묶지 않음.', reason="전수 목록(설정·오류) 완료 중 판단", confirm=True, where="v2/ch12/params; v2/tools/convert_v1_config.py"),
    dict(id='D304', title='SUPPORTS_* 설정 적용 시점(GAPB-002)', decision='v2 는 설치 값(재시작 뒤 적용). v1 은 IDLE 일 때 OFF 를 바로 적용하고 로그를 남겼다 — v2 는 둘 다 하지 않음.', reason="전수 목록(공정) 완료 중 판단", confirm=True, where="v2/ch12/process_engine.py; core.py"),
    dict(id='D305', title='공정 러너 명령 슬롯', decision="러너 스레드 하나·명령 슬롯 하나 — 바쁠 때 START 는 RUNNER_BUSY(200칸 큐·중복·큐 가득 로그 없음, PC_FINISHED 명령 없음, 이벤트 2000칸 큐 없음). '이미 실행 중' 별도 '실행 오류' 팝업 문구는 안 나옴(같은 가드).", reason="전수 목록(공정) 완료 중 판단", confirm=True, where="v2/ch12/process_engine.py; core.py"),
    dict(id='D306', title='시작 예외 run_end 코드', decision='PREFLIGHT_FAILED(START_FAILED 사유 코드를 새로 만들지 않음).', reason="전수 목록(공정) 완료 중 판단", confirm=True, where="v2/ch12/process_engine.py; core.py"),
    dict(id='D307', title='펄스 포트 재연결', decision="포트를 잡을 때 연결 — v1 의 2 s 한도 별도 재연결 없음(PROC-095). 20 s 시작 호출 한도·'메서드 없음' 경우 없음(GAPB-001 — worker 가 연결 유지).", reason="전수 목록(공정) 완료 중 판단", confirm=True, where="v2/ch12/process_engine.py; core.py"),
    dict(id='D308', title='로봇 서버 바인드 실패', decision='종료 코드 1(v1 은 메인 프로그램이 호스트 없이 계속). 서버 페이지 Start/Stop/Restart 는 프로그램 시작·정지로. 종료 때 열린 연결을 먼저 닫고 최대 5 s(v1 3 s).', reason="전수 목록(로봇·기록·앱) 완료 중 판단", confirm=True, where="v2/robot_server; v2/ch12/outputs; v2/ch12/drivers/oes_link.py"),
    dict(id='D309', title='Robot CSV 행 사유 접두어', decision="v1 '시작 실패:'·'공정 시작 실패:'·'AFTER_FINISH 예외' 접두어 없이 사유만. startup_recover 는 쓰기 스레드에서(막지 않음).", reason="전수 목록(로봇·기록·앱) 완료 중 판단", confirm=True, where="v2/robot_server; v2/ch12/outputs; v2/ch12/drivers/oes_link.py"),
    dict(id='D310', title='기록 출력 일괄 처리', decision="v1 301줄·5.0 s 일괄 한도 없이 큐를 한 번에 비움, shutdown_drain·'final flush failed' 파일 없음.", reason="전수 목록(로봇·기록·앱) 완료 중 판단", confirm=True, where="v2/robot_server; v2/ch12/outputs; v2/ch12/drivers/oes_link.py"),
    dict(id='D311', title='워커 exe 고르기', decision='설정으로 고르거나 python -m(D01) — v1 의 oes_worker.exe → oes_api.exe 찾기 대신. rga_finished 는 한 번(v1 두 번).', reason="전수 목록(로봇·기록·앱) 완료 중 판단", confirm=True, where="v2/robot_server; v2/ch12/outputs; v2/ch12/drivers/oes_link.py"),
    dict(id='D312', title='장비 로그 문구 중 v2 구조로 생기지 않는 것', decision="IG '이전 늦은 응답 N개 흡수'(30 ms 흡수는 같고 세지 않음), DC Pulse '[poll] 예외'(실패는 그 tick 만), STM '두께 모니터 시작 실패'(worker 가 연결), IG 라인 큐 포화·리더 루프 예외(동기 읽기). STM 요청 문구: 서비스 꺼짐 '두께 모니터가 꺼져 있음', 종료 때 CANCELLED. 저수준 PLC 읽기/쓰기마다 줄 하나 더.", reason="전수 목록(장비) 완료 중 판단", confirm=True, where="v2/ch12/drivers"),
    dict(id='D313', title='펄스 재연결·PC 장비 연결 대기 한도가 묶는 범위', decision="v1 2 s·3 s 한도는 set_endpoint_reconnect/connect() 호출만 묶고 연결은 뒤의 10 s 확인이 판정 — v2 도 '옛 worker 정지·새 worker 실행'(펄스)·'worker 실행'(PC)을 한도로, 연결은 기존 10 s 확인.", reason="빠진 기능 구현 중 판단", confirm=True, where='v2/ch12/process_preflight.py; pc_preflight.py'),
    dict(id='D314', title='구글챗 폭주 보호', decision="v1 notifier 별(CH1·CH2·PC·TSP·HOST·PLC·CLIENT) 미전송 행 200 이상이면 보통 카드 skipped('대기 상한 초과 — 생략'), 급한 카드는 1000 까지, 다음 카드에 '(전송 실패로 생략된 알림 N건)'. 포털은 하나씩 보내 동시 4개 한도 안. 모니터·OES 는 제한 없음(v1 도 직접).", reason="빠진 기능 구현 중 판단", confirm=True, where='vanam-process lib/ops2/ch12/chatLimits.ts'),
    dict(id='D315', title='DEBUG_PRINT 줄 형식', decision='v2 출처 이름([ch1.mfc][status] — v1 [MFC][status]).', reason="빠진 기능 구현 중 판단", confirm=True, where='v2/ch12/app.py'),
    dict(id='D316', title='레시피 파일 고르기 범위', decision='노트북 화면 파일 고르기는 PROCESS_LIST_START_DIR 밖으로 나갈 수 없음(v1 대화상자는 어디든) — 127.0.0.1 서버가 정한 폴더 아래만 보이게 한 안전 쪽.', reason="빠진 기능 구현 중 판단", confirm=True, where='v2/ch12/local_server.py'),
    dict(id='D317', title='의도적 종료 중 플라즈마 클리닝', decision='PC 를 붙잡고 PC RF 만 끔(rf_zero_off) — 가스·밸브 그대로(결정 4), 결과 실패 PROGRAM_EXIT(챔버와 같게). v1 은 공정 중 종료를 거부.', reason="종합 시나리오·7일 운전 중 판단", confirm=True, where='v2/ch12/plasma_cleaning.py; safety.py'),
    dict(id='D318', title='PC 가 CH1 GV 를 연 채 끝냄(v1 PC-077)', decision='닫지 않으면 다음 CH1 공정이 GATE_CHECK_FAILED·VACUUM_OFF 가 E301(v1 과 같음) — 운전 절차 확인 필요.', reason="종합 시나리오·7일 운전 중 판단", confirm=True, where='v2/ch12/pc_steps.py'),
    dict(id='D319', title='하루치 1초 기록 CSV 내보내기 — 공정·운전 중이 아닐 때만, 낮은 우선순위로 나눠서',
         decision="사용자 결정 2026-11-02: 하루치 1초 기록 CSV(약 130 MB)는 공정·운전(CH1·CH2·플라즈마 클리닝·TSP — system.busy)이 없을 때만, 낮은 우선순위 스레드로 "
                  "500행씩 나눠 쓰고 조각 사이에 50 ms 쉰다(tick 이 CPU 를 기다리지 않게). 공정 중이면 시작도 미루고 조각 사이에 공정이 시작돼도 멈춰 "
                  "끝난 뒤 멈춘 자리에서 이어서 한다(1초 간격으로 확인). 프로그램이 꺼졌다 켜지면 CSV 가 없는 지난 날 DB 를 start() 가 다시 찾아 내보낸다. "
                  "조각 크기·쉼은 설정으로 두지 않는 상수(recorder.EXPORT_CHUNK_ROWS·EXPORT_PAUSE_S). 시험: 공정 중 미룸·조각 사이 멈춤과 이어서·재시작 뒤 이어서·"
                  "tick 모양 스레드 지연(< 0.25 s)·가상 시계 실제 조립으로 자정을 공정 중에 넘겨도 tick 을 하나도 놓치지 않음.",
         reason="사용자 결정 2026-11-02. 이전에는 자정에 수 분 CPU 를 쓰는 내보내기가 공정 중에도 돌아 윈도우 노트북에서 tick 지연 위험이 있었다. 낮은 우선순위는 윈도우·리눅스에서 "
                "스레드 우선순위를 낮추는 최선 노력(못 하는 OS 는 조각 쉼만)이라 장비 노트북 실측(bench·운전)에서 tick 지연을 확인한다.",
         confirm=True, where="v2/common/recorder.py; v2/ch12/system.py; v2/tests/test_bus_recorder.py"),
    dict(id='D320', title='PLC 1초 묶음 나눠 읽기(양보)', decision="블록 하나 = PLC worker 요청 하나(우선순위 'low' — safety·write·read 뒤), 다음 블록은 명령 간격(150 ms) 뒤 not_before — 기다리는 요청이 있으면 블록 사이에서 먼저 돈다(v1 priority='low' _yield_to_priority 와 같음). 1초 행 마감(900 ms) 안에 못 든 뒤 블록은 그 tick 빈 칸, 첫 블록이 시작도 못 하면 그 tick stale(장비 실패 아님 — 묶기에서 EXPIRED 는 fail 이 아님). v1 은 양보 예산 PLC_COIL_LOG_BUDGET_S 4 s·코일 로그 주기 따로 — v2 는 1초 행 마감.", reason="9단계 — tick 앞부분의 짧은 마감 요청(PC GV 인터락 0.6 s E511·게이트·메인밸브 0.6 s)이 1초 묶음 뒤에서 시간 초과(실제 시간 약 10~20 %)", confirm=True, where='v2/ch12/drivers/plc_poll.py; v2/common/worker.py; v2/common/snapshot_bus.py'),
    dict(id="D321", title="exe 묶음과 감시 프로그램", decision="PyInstaller onedir 묶음(v2/tools/build_exe.py)의 제어 프로그램 exe 는 감시 프로그램 없이 돈다(감시 프로그램은 python -m 으로 자식을 켬). 자동 재시작·이어가기를 쓰려면 소스 실행(v2/run_ch12_v2.cmd)을 기본으로 한다(D01).",
         reason="D01 결정의 세부 — 두 방식 중 소스 실행을 기본으로.", confirm=True, where="v2/tools/build_exe.py; v2/run_ch12_v2.cmd"),
    dict(id="D322", title="리눅스·맥에서 윈도우 경로 기본값", decision="윈도우가 아닌 곳에서는 드라이브·UNC 경로를 ~/.ch12_v2/winpaths/<드라이브>/… 로 바꿔 쓴다(실행 값만, 저장 설정은 그대로, 시작 로그 한 줄). LOG_SYNC_PAIRS(JSON 글)와 실행 중 CONFIG_APPLY 로 온 경로는 바꾸지 않는다 — 개발·sim 용.",
         reason="sim 을 기본 설정으로 띄우면 저장소 루트에 'C:\\…' 이름 폴더가 생기던 것(최종 검증).", confirm=False, where="v2/common/winpaths.py; v2/ch12/app.py"),
    dict(id="D323", title="감시 프로그램 신호(리눅스·맥)", decision="SIGTERM·SIGINT·SIGHUP 을 받으면 자식에게 SIGTERM 을 넘기고 최대 30 s 기다린 뒤 kill, 자식 종료 코드로 끝나고 다시 켜지 않음. 리눅스에서는 터미널 Ctrl+C 와 kill -INT 를 구별할 수 없어 감시 프로그램 아래 Ctrl+C 는 공정 중에도 의도적 종료(파워만 끔)가 된다. 윈도우는 콘솔 그룹 신호를 자식도 받으므로 넘기지 않음.",
         reason="SIGTERM 에 자식이 고아로 남던 것(최종 검증).", confirm=True, where="v2/supervisor/supervisor.py"),
    dict(id="D350", title="G 드라이브 폐지에 따른 세부 — 두께 CSV 폴더·RGA CSV·변환 도구",
         decision="사용자 결정 2026-11-02(D07)의 세부: ① 두께 CSV 폴더가 NAS(\\\\ 로 시작)이면 v1 규칙(구글 공유 드라이브 경로면 기본값)처럼 기본값(로컬 C:\\VanaM_Logs\\CH1&2\\Thickness)으로 바꿔 쓴다 — "
                  "NAS 반영은 log_sync. ② RGA CSV 는 v1 과 같은 순서(NAS 정본 직접 → 실패 시 로컬 폴백)라 NAS 가 꺼져 있으면 폴백 파일에만 쌓이고 "
                  "나중에 NAS 로 합쳐 주지 않는다(v1 과 같음). ③ 변환 도구는 v1 settings.json 의 구글 공유 드라이브 경로 값을 NAS 같은 경로로 바꿔 옮기고 변환 기록 note 에 적는다.",
         reason="사용자 결정 2026-11-02 결정 8) 이행 중 판단. ② 는 RGA 워커가 별도 프로세스라 로컬 먼저 + 사본 방식을 따로 만들지 않은 것 — 확인 필요.",
         confirm=True, where="v2/ch12/outputs/paths.py; v2/ch12/workers/rga_worker.py; v2/tools/convert_v1_config.py"),
]

DECISIONS += [
    dict(id="D330", title="값을 바꾸는 명령의 쓰기 → 되읽기 확인 → 다시 쓰기 → 오류 통일(사용자 결정 2026-11-02)",
         decision="MFC(FLOW_SET R6{4+ch}·FLOW_ON/OFF R69·VALVE R6·SPn_SET R{n}·SPn_ON R7)·IG(SIG 0 → RDI 'IG OFF')·DC Pulse(0x66→0xA6·0x67→0xA7)·"
                  "RF Pulse(주파수 93→193·듀티 96→196)·PLC(DAC 레지스터 D4~D7 FC6→FC3, 래치 DCV_SET 코일 FC5→FC1)는 쓴 뒤 *_REWRITE_GAP_MS 뒤 되읽어 확인하고, "
                  "다르면 같은 값을 다시 쓰며(*_REWRITE_MAX 회), 그래도 다르면 사유 코드 VERIFY_MISMATCH 로 오류(로그 '[… 되읽기 불일치]'). "
                  "장비마다 *_READBACK_ENABLED 로 끌 수 있다(현장 응답 형식이 다르면 bench 에서 끄고 보고). 되읽기 질의가 없는 명령(MFC 영점·SIG 1 'OK' 응답형·"
                  "DC Pulse ACK 형·RF Pulse CSR 형·PLC 스위치 코일·히터·TSP·두께 모니터)은 장비 사실 표 READBACK_NONE 에 이유와 함께 적고 v1 과 같게 둔다.",
         reason="사용자 결정 2026-11-02 — 값을 바꾸는 모든 명령을 같은 방식으로 통일", confirm=False,
         where="v2/ch12/spec/devices.py(READBACK·READBACK_NONE); drivers/mfc_ops.py; ig_ops.py; dcpulse_ops.py; rfpulse.py; plc_cmds.py"),
    dict(id="D331", title="되읽기 응답 형식·RF Pulse 설정값 되읽기 질의 번호는 현장 확인 대기",
         decision="MFC R65~R67·R69·R6·R7·R1~R4 응답 형식은 v1 의 꺼져 있던 검증 경로 파서 그대로(sim 가정), RF Pulse Setpoint/Regulation/Pulsing 되읽기 질의는 "
                  "번호·쪽수를 확인하지 못해 두지 않았다(CSR 로만 확인). 둘 다 UNVERIFIED 에 올렸고 bench 에서 확인한다. (+ RF Pulse 쪽은 뒤에 풀림: 2026-11-09 D405 에서 164·177 되읽기를 넣고, 154(D407)·164·177(D413)을 CESAR 1310 매뉴얼 Table 4-16 으로 확인 — UNVERIFIED 에서 뺐다. 남은 것은 MFC 응답 형식)",
         reason="매뉴얼이 이 저장소에 없다", confirm=True, where="v2/ch12/spec/devices.py(UNVERIFIED)"),
]

# ═══════════════ 2026-11-09 검토 반영 ═══════════════
DECISIONS += [
    dict(id="D400", title="2026-11-09 검토 반영 A — 운영 v1 최신(66efc7b → 2f968be) 커밋 3개를 v2 에 옮김",
         decision="(+ 2026-11-10 확인 때 새로 생긴 9cde7c4 히터 CSV 하루 1개 파일·항상 기록 — SYNC-030, V1_BASE 9cde7c4) a6e8d46 터보 꺼짐 지속 알림(판정기 그대로·1초 행에서 읽기 성공 행마다 판정·카드는 포털이 PLC 웹훅으로, 설정 TURBO_OFF_ALERT_S), "
                  "984556e TSP 실행 로그 [FILAMENT](671·206 읽기 전용, 시작 1번·종료 1번), 2f968be 두께 Time 모드 Factor 적용·THICKNESS_ZERO·기록·ETA. "
                  "골든·v1 비교 기준 V1_BASE 를 2f968be 로 갱신(process_combos 의 Time 두께 기록 steps_time_record·eta 합 추가). "
                  "Time 모드 영점 스텝은 블록 목록을 바꾸지 않고(템플릿·웹 골든 그대로) 시작 전 점검이 성공한 런에서만 Main Shutter 열기(없으면 메인, 그것도 없으면 끝 정지) 블록의 첫 스텝으로 "
                  "펼친다(expand(time_zero=True)) — 재시작 이어가기도 저널 params 의 thickness_time_record 로 같게 펼친다.",
         reason="사용자 지시 2026-11-09 A", confirm=False,
         where="v2/ch12/turbo_watch.py; tsp_engine.py; drivers/tsp.py; thickness.py; blocks_expand.py; process_preflight.py; tools/v1golden_process_steps.py"),
]

DECISIONS += [
    dict(id="D401", title="2026-11-09 검토 반영 B — v1 이 켜진 장비 PC 에서 sim 을 함께 띄워도 운영에 영향이 없게(sim 격리)",
         decision="sim(RUN_MODE=sim)은 설정값과 무관하게 모든 쓰는 곳을 C:\\CH12_v2\\sim_out 아래로 덮어 쓴다(v2/ch12/sim_guard.py FORCED 표 — 설정 표의 경로 키를 빠짐없이 덮는지 시험이 본다). "
                  "NAS·UNC 는 쓰지 않는다(NAS 사본 끔·log_sync 쌍 비움·레시피 폴더도 sim_out\\recipes). OES 가짜 데몬 뮤텍스는 Local\\CH12SIM_VanaM_OES_USB{n}, 정지 플래그·CSV 폴더는 환경변수로 sim_out 아래(PC 에 v1 용 환경변수가 있어도 덮음), "
                  "가짜 워커(OES·RGA)만 쓴다. 시작 자기 검사에 걸리면(쓰기 대상이 C:\\CH12_v2 밖·UNC·설정 폴더가 밖·0.0.0.0·50070) 사유를 출력하고 종료 코드 2. "
                  "포트는 127.0.0.1 만 — 로봇 서버는 --sim(127.0.0.1:HOST_SERVER_SIM_PORT 50170, --port 50070·--host 0.0.0.0 은 거부). 실행 스크립트 run_ch12_sim.cmd(설정 폴더 C:\\CH12_v2\\sim_config, 감시 프로그램 없음)·run_ch12_sim_robot_server.cmd. "
                  "시험: 실제 하위 프로세스(+OES·RGA 가짜 워커)를 파이썬 감사 훅으로 감시해 쓰기 열기·폴더 만들기·SQLite·소켓 주소 전부가 기준 폴더 아래·127.0.0.1 인지, 기존 v1 open_sputter.json·Robot CSV(NAS)·기록 폴더가 바뀌지 않는지. "
                  "시험 전용: 환경변수 CH12_SIM_BASE 로 기준 폴더(C:\\CH12_v2)를 바꾼다(conftest 가 시험마다 tmp 로).",
         reason="사용자 지시 2026-11-09 B(치명 — v1 운영 파일·NAS 오염 방지)", confirm=True,
         where="v2/ch12/sim_guard.py; app.py; robot_server/app.py; workers/oes_common.py; outputs/paths.py"),
]

DECISIONS += [
    dict(id="D402", title="2026-11-09 C 안전 — 값 수정 상한·정지 경쟁·남은 파워 정리 하나로",
         decision="① 공정 중 값 수정(PROCESS_ADJUST): 파워는 장비 최대(DC_MAX_POWER·RF_MAX_POWER·DCP_MAX_POWER_W, 히터는 min(HEATER_MAX_TEMP, SV 상한))를 넘으면 ADJUST_OUT_OF_RANGE 로 거부(D11 — 고쳐 쓰지 않음), "
                  "inf·NaN 은 BAD_ARGS, 음수 유량·압력·시간은 레시피 검증과 같은 범위(0 이상). RF Pulse 는 v1 에 펄스 전용 최대가 없어 RF 계열 최대(RF_MAX_POWER)를 쓴다 — 사용자 확인 필요. "
                  "adjust_state 에 항목별 max 를 싣는다(웹 묶음 정의 밖). 지금 블록에 바로 쓸 때 DC·DC2·RF 는 드라이버 retarget(start() 와 같은 제한·카운터 0·과전류 한계 문구 — 제한된 목표 기준). "
                  "② 시퀀스 편집: 확인과 편집을 같은 잠금 안에서(정지 요청·이상 중단이 잠금 안에서 _stopping 을 세워 러너 플래그 전 틈도 막음). "
                  "③ 공정이 없을 때 남은 파워 정리는 안전 규칙 S31 하나만(이어가기 모듈의 _residual 은 안전 규칙이 없을 때만).",
         reason="사용자 지시 2026-11-09 C2·C4·C5", confirm=True,
         where="v2/ch12/process_adjust.py; drivers/dc.py; drivers/rf.py; process_engine.py; resume.py"),
    dict(id="D403", title="2026-11-09 C 안전 — 정상 끝 정지 도중 재시작·파워 램프 일시정지",
         decision="① 끝 정지(end_stop) 블록 도중 재시작은 설정 쓰기 도중(rewrite)이 아니라 정지 순서 이어가기(stop_sequence, stop_kind end) — 설정값을 다시 쓰지 않고 끄는 순서를 처음부터 끝까지, "
                  "결과는 실패가 아니라 '정상 종료(재시작 후 정지 이어감)'(run_end done, 이벤트 resumed 코드 RESUMED_STOP — 포털 카드 1장). 사용자 STOP 정지 순서 도중이면 사용자 중단 그대로(USER_STOP), "
                  "이상 중단 정지 도중이면 PROGRAM_RESTART(error). 재현 시험: CH1·CH2 끝 정지의 모든 단계에서 죽였다 살려 PLC 코일·DC 쓰기 값·펄스 출력이 꺼진 뒤 다시 올라가지 않음(5 시나리오). "
                  "② 파워 램프(power_on) 일시정지: DC·DC2·RF 는 목표를 지금 측정 출력으로 고정(램프·보정·도달 이벤트 멈춤, 저전력·저전류·과전류·반사파 감시는 계속), 재개하면 원래 목표로 램프 계속. "
                  "DC Pulse·RF Pulse 는 REF_POWER·셋포인트를 마지막 측정 출력으로 내려 고정(되읽기 확인 경로)·재개 때 원래 값 — ⚠ 장비의 하드웨어 램프 도중 설정값을 바꿨을 때의 동작은 bench 확인 대기(UNVERIFIED).",
         reason="사용자 지시 2026-11-09 C1·C3", confirm=True,
         where="v2/ch12/process_view.py; resume.py; process_adjust.py; process_actions.py; drivers/dc.py; rf.py; dcpulse.py; rfpulse.py"),
]

DECISIONS += [
    dict(id="D404", title="2026-11-09 D 로봇 서버 — 끝까지 기다림·센서 값 캐시 금지·마지막 실제 상태 그대로·원자적 잠금·E208 줄·PLC 문구",
         decision="① 응답 시간 한도로 E205 를 내지 않는다 — 내부 명령 API 응답을 v1 처럼 끝까지 기다린다(ROBOT_API_STATUS_TIMEOUT_S·ROBOT_API_TIMEOUT_MARGIN_S 폐지). E205 는 내부 API 연결 자체가 안 될 때(연결 거부·"
                  "ROBOT_API_CONNECT_TIMEOUT_S 접속 시간 초과)와 진행 중 연결이 끊겼을 때만(D08 수정 — 느린 응답을 '꺼짐'으로 보고 지난 상태로 답하던 것을 없앰). "
                  "② GET_LOADING_1/2_SENSOR 는 캐시 값을 절대 보내지 않는다(연결 불가면 E205, 디스크 캐시에서 센서 값 제거·옛 파일의 센서 값은 읽지 않음). "
                  "③ GET_SPUTTER_STATUS 는 연결 불가일 때만 마지막 실제 상태를 v1 형식 그대로(값을 running·null 로 바꾸지 않음) — 나이는 서버 로그에만. GET_RECIPE 는 마지막 정상 응답 그대로·없으면 E227(지난 목록이 틀릴 수 있어 사용자 확인 필요). "
                  "④ request_id 는 str(). ⑤ VACUUM_ON/OFF 로드락 전환 잠금은 기다리지 않는 획득(확인·획득 한 번에 — 실패 = E321 busy), PC 시작 중복 E206 확인·표시도 한 번에. "
                  "⑥ START_SPUTTER E208 거절은 v1 처럼 호스트 로그를 먼저 갱신(레시피 이름·행 수 0·공정 이름 빈 칸). PLC 무응답 detail 은 v1 pymodbus 3.11.2 문구와 같게, 나머지는 differences X05. "
                  "시험: 위 각 항목 + 동시 연결 2개(긴 명령 + 상태 질의가 서로 기다리지 않고 E205 도 없음).",
         reason="사용자 지시 2026-11-09 D", confirm=True,
         where="v2/robot_server/forward.py; cache.py; server.py; ch12/robot_api.py; robot_base.py; robot_vacuum.py; robot_status.py; assembly.py"),
]

DECISIONS += [
    dict(id="D405", title="2026-11-09 E 장비 통신 — MFC 밸브 위치·실제값 읽기, RF Pulse 되읽기 넓힘, 되읽기 없음의 근거",
         decision="① GPC3000: R6(밸브 위치 %, 매뉴얼 p.73 Valve Position Value)를 매 tick 읽어 CH1·CH2 1초 기록·화면·웹 필드 valve_pct 로, R69(ON/OFF 비트)·R1~R4(SP 값 sp1~4_mtorr)·R7(선택 SP sp_active)도 매 tick 읽어 "
                  "기억값 대신 실제값으로(못 읽은 tick 은 빈 값 — 기억으로 채우지 않음). 1초 예산 9개 질의 × 응답 시간 + 50 ms 간격 ≈ 0.6 s + 응답 시간 — ⚠ 장비 응답 시간 합이 1 s 에 들어가는지는 bench 에서 "
                  "확인(못 들어가면 SP 값·선택 SP 를 번갈아 읽기 — 사용자 확인 필요). sim 종합 시험(test_ch2_heater_process)에서 마지막 50행 중 히터 행 1~2개가 late·stale 로 나와 '전부 ok' 단언을 '3개 이하'로 완화했다 — 9질의가 tick 을 채운 영향으로 보이며 같은 확인이 bench 에 필요하다. ② RF Pulse: SET_SETPOINT(8)→164·SET_PULSING(27)→177 쓰기 뒤 되읽기→다시 쓰기(RFPULSE_REWRITE_MAX)→VERIFY_MISMATCH "
                  "(시작 시퀀스·공정 중 셋포인트 변경 둘 다, 통신 실패면 검증 생략·경고만 — freq·duty 와 같은 규칙, 번호는 사용자 지시 — + 2026-11-16 D413: CESAR 1310 매뉴얼 Table 4-16(154 와 같은 표)으로 확인). "
                  "SET_MODE(3)→155 는 쓰지 않았다 — 155 는 v1·v2 가 이미 'READ_ACTIVE_CTRL'(제어 모드 HOST=2)로 쓰는 질의라 조절 모드(6)를 되읽으면 늘 불일치해 시작이 막힌다. 대신 설정 키 RFPULSE_Q_MODE(기본 0 = 읽지 않음)에 "
                  "매뉴얼의 '조절 모드 보고' 번호를 적으면 같은 방식으로 되읽는다(사용자 확인 필요 — 번호). ③ DC Pulse REF_LEVEL(0x83)·REGULATION(0x81): EnerPulse 읽기 코드를 확인할 수 없어 READBACK_NONE "
                  "(+0x40 규칙은 추정이라 장비로 시험 삼아 보내지 않음), PLC 스위치 코일: 래더가 다시 쓰는 코일이라 '쓴 값 = 읽은 값'이 보장되지 않아 FC5 에코 + 상태 코일 인터락 확인 — 근거를 장비 사실 표 READBACK_NONE 에.",
         reason="사용자 지시 2026-11-09 E", confirm=True,
         where="v2/ch12/drivers/mfc.py; rfpulse.py; rfpulse_verify.py; spec/devices.py; params/rfpulse.py"),
]

DECISIONS += [
    dict(id="D406", title="2026-11-10 운영 v1 추가 4커밋(f02f20a·3112ea5·9cab3bf·3992a58) 반영 — 히터 종료 행·MFC 상태 CSV",
         decision="main 에 작업 중 생긴 4커밋: 히터 CSV '프로그램 종료' 행의 값 열 규칙, GPC3000 압력·밸브 위치 상시 CSV({CH1|CH2}_YYYYMMDD.csv, 밀리초 Timestamp, 키 MFC_STATE_LOG_ENABLED·INTERVAL_S·DIR). "
                  "v1 은 저우선 R5·R6 읽기를 따로 했지만 v2 는 1초 행의 mfc 값에서 뽑는다(질의를 더 보내지 않음) — GAP_MS·TIMEOUT_MS 는 버림. sim 은 MFC_STATE_LOG_DIR 도 sim_out 아래. V1_BASE 3992a58.",
         reason="사용자 지시 2026-11-09 A('작업 중 main 에 커밋이 더 생기면 마지막에 다시 확인해 반영')", confirm=False,
         where="v2/ch12/outputs/mfc_state_csv.py; heater_commands.py; params/outputs.py"),
]


DECISIONS += [
    dict(id="D407", title="2026-11-13 MFC 나눠 읽기(split) — D405 개정, RF Pulse 조절 모드 되읽기 154",
         decision="MFC 1초 읽기를 설정으로: MFC_READ_MODE split(기본)/all, MFC_TICK_EVERY(기본 R60,R5,R6 — 매 tick)·MFC_TICK_ROTATE(기본 R69,R1,R2,R3,R4,R7 — tick 마다 1개씩 차례로). "
                  "허용 목록(R60·R5·R6·R69·R1~R4·R7) 밖은 거부(D11), R60·R5 는 EVERY 에 꼭 있어야 하고(v1 폴링 판정이 씀) 두 목록에 같은 질의 금지. "
                  "돌아가며 읽는 값은 마지막으로 실제 읽은 값을 (ROTATE 개수 + 1) 초까지 쓰고 넘으면 빈 값(기억값으로 채우지 않음) — 1초 기록에 값마다 읽은 뒤 나이 칸(valve_age_s·on_age_s·sp1~4_age_s·sp_active_age_s)을 두어 "
                  "'읽지 않은 값'과 구분. 쓰기 직후 되읽기는 차례와 무관하게 즉시(그 값으로 갱신). all 은 이전 동작(9질의 매 tick)으로 예산 위험을 Unverified 에. "
                  "test_ch2_heater_process 의 히터 행 단언을 원래대로(전부 ok) 되돌렸다 — 4질의로 줄어 통과(완화 없음). "
                  "RF Pulse RFPULSE_Q_MODE 기본 154: CESAR 1310 매뉴얼 Table 4-16 '154 Reports regulation mode — 1 byte: 6 Forward, 7 Load, 8 External(DC Bias), Set with command 3'"
                  "(CH1 dressler CESAR·CH2 AE CESAR 공통). SET_MODE(3) 뒤 154 되읽기 → 다르면 다시 쓰기 → VERIFY_MISMATCH(164·177 과 같은 규칙), 응답이 없으면(통신 실패) 검증 생략·경고, 0 이면 끔. 155 는 제어 모드라 그대로.",
         reason="사용자 지시 2026-11-13 1·2장", confirm=True,
         where="v2/ch12/drivers/mfc.py; params/mfc.py; drivers/rfpulse.py; rfpulse_verify.py; params/rfpulse.py; spec/devices.py"),
    dict(id="D408", title="2026-11-13 멈춤 감지 재시작(감시 프로그램)",
         decision="꺼지지 않고 멈춘 제어 프로그램을 되살린다(로봇 서버는 끝까지 기다리므로 로봇도 멈추던 문제). 제어 프로그램(health_beacon)이 1 s 마다 건강 확인 파일(감시 프로그램이 준 CH12_HEARTBEAT_FILE)에 "
                  "1초 tick 번호(닫은 행 수)·명령 코어 확인 횟수(Ch12Core 잠금을 0.5 s 안에 잡았을 때만 증가)·준비 표시·설정을 쓴다. 감시 프로그램이 SUPERVISOR_HEALTH_INTERVAL_S(10)마다 파일을 읽어 tick 또는 cmd 가 "
                  "SUPERVISOR_HANG_TIMEOUT_S(60) 동안 움직이지 않으면 멈춤 — 스레드 덤프(자식의 faulthandler.dump_traceback_later 가 진행이 없으면 GIL 을 잡은 채여도 써 둔 CH12_HANG_DUMP_FILE 끝)를 supervisor.log 에 옮기고 → kill → "
                  "비정상 종료와 같게 재시작(재시작 한도 계산에 포함, 사유 '멈춤'). 시작 직후 SUPERVISOR_START_GRACE_S(300) 동안은 준비 표시가 나올 때까지 판단하지 않고, 그 뒤에도 준비 표시가 없으면 멈춤으로 본다. "
                  "SUPERVISOR_HANG_ENABLED(켬)·모든 한도는 웹에서 바꾼다(LIVE — 파일에 실려 감시 프로그램이 읽음). 종료 신호 뒤(의도적 종료 중)에는 감지하지 않는다. 명령줄 --hang-timeout·--health-interval·--no-hang-check 로 설정 대신 고정(시험용). "
                  "로봇 서버는 진행 중 연결이 끊기면 지금 규칙대로 E205, 공정은 이어가기 규칙대로.",
         reason="사용자 지시 2026-11-13 3장", confirm=True,
         where="v2/supervisor/supervisor.py; v2/ch12/health_beacon.py; v2/ch12/app.py; params/supervision.py"),
    dict(id="D409", title="2026-11-13 장비 응답 시간 1분 집계 기록",
         decision="모든 직렬 장비(MFC·IG·RF Pulse·DC Pulse·TSP·STM-100)와 PLC(Modbus 트랜잭션)의 명령별 응답 시간(보냄 → 응답 끝)을 v2.common.timing_stats 모음통(deque.append — 통신 경로를 늦추지 않음)에 모으고, "
                  "1초 행 구독자(outputs/device_timing_csv)가 DEVICE_TIMING_LOG_INTERVAL_S(60)마다 비워 기록 스레드가 data/device_timing/timing_YYYYMMDD.csv(sim 은 sim_out 아래)에 장비·명령별 "
                  "개수·최소·평균·최대·p95·시간 초과 수를 한 줄씩(헤더 Timestamp,Device,Cmd,Count,Min_ms,Avg_ms,Max_ms,P95_ms,Timeouts). DEVICE_TIMING_LOG_ENABLED(켬)·보관 DEVICE_TIMING_RETENTION_DAYS(14). "
                  "웹 상태 메시지에 deviceTiming(최근 집계를 장비별로 줄인 것)을 실어 진단 화면에서 본다. 간격 설정(MFC_GAP_MS 0·20·50 등)은 apply=idle 이라 재시작 없이 공정 중이 아닐 때 바로 적용 — 시험으로 확인.",
         reason="사용자 지시 2026-11-13 4장", confirm=False,
         where="v2/common/timing_stats.py; v2/ch12/outputs/device_timing_csv.py; v2/ch12/outputs/row_feed.py; v2/ch12/hub.py; params/supervision.py"),
    dict(id="D410", title="2026-11-13 MFC·IG 1초 읽기 상수를 설정으로",
         decision="코드에 박혀 있던 1초 읽기 상수를 bench 에서 맞출 수 있게 설정으로: MFC_TICK_GAP_WAIT_MS(500, 재시작)·MFC_IDLE_HOLD_MS(300)·MFC_CACHE_FRESH_S(1.0)·MFC_SKIP_IF_READ_WITHIN_MS(400), "
                  "IG_TICK_GAP_WAIT_MS(500, 재시작)·IG_CACHE_FRESH_S(1.0)·IG_PRE_SEND_ABSORB_MS(30). 기존 장비 간격·응답 제한 설정은 전부 params 표에 있어 웹에서 수정 가능함을 점검(설치 키는 재시작 대기).",
         reason="사용자 지시 2026-11-13 5장", confirm=False, where="v2/ch12/drivers/mfc.py; drivers/ig.py; params/mfc.py; params/ig.py"),
    dict(id="D411", title="2026-11-13 통신 속도는 코드가 정하지 않는다 — 장비 사실 표 BAUD",
         decision="속도는 장비 패널 + MOXA NPort 포트 설정이다(코드 변경 없음). 장비별 근거를 spec/devices.py BAUD 에: GPC3000 9600~115200(매뉴얼 p.54 System Setup→BaudRate, 8N1 고정), "
                  "CESAR 1310 9600~115200(4-44, 패널 또는 명령 69·되읽기 212, Odd 패리티), TSP 600~38400(명령 108), EnerPulse 속도 설정 항목 없음(5.5.5), IG·STM-100 미확인. "
                  "CH1 4007(RF Pulse·DC Pulse 공유)·CH2 4005(바꿔 씀)는 한 포트를 두 장비가 쓰므로 DC Pulse 고정 속도에 묶인다(메모).",
         reason="사용자 지시 2026-11-13 5장", confirm=True, where="v2/ch12/spec/devices.py"),
    dict(id="D412", title="2026-11-13 운영 v1 추가 2커밋 반영 — DC 저전류 저파워 기준(2fc00c4)·OES 워커 하드 종료(8603d5b)",
         decision="2fc00c4: 설정 파워가 DC_LOW_CURRENT_LOWP_MAX_W(50 W) 이하면 저전류 기준을 DC_LOW_CURRENT_LOWP_THRESH_A(0.01 A)로(0 이하 = 끔, 판정마다 설정 읽음), 런 시작에 '저전류 감시 기준: x A' 1줄, "
                  "DC_OVERCURRENT_I1_A 설정 기본 1.0 → 1.5(장비 노트북 값, 코드 기본은 1.0 — v1_default). 8603d5b: OES 읽기 버퍼를 후보 최댓값(4096) 이상으로, 첫 프레임 TimeoutError 면 CSV 닫기(0 바이트 삭제) → "
                  "finished(ok=False, stop_reason first_frame_timeout·reset_timeout) → os._exit(125), daemon reset 의 cleanup/init 타임아웃이면 결과 뒤 뮤텍스를 놓고 os._exit(125), 설정 3개 rc·측정 시작·첫 프레임·1초 이상 읽기·종료 진단 기록. "
                  "골든 dev_plc.json 을 main 8603d5b 에서 다시 만들었다. V1_BASE 8603d5b.",
         reason="사용자 지시 2026-11-13('작업 중 main 에 새 커밋이 생기면 마지막에 확인해 반영')", confirm=False,
         where="v2/ch12/drivers/dc.py; params/dc.py; workers/oes_device.py·oes_guard.py·oes_measure.py·oes_daemon.py"),
]


DECISIONS += [
    dict(id="D413", title="2026-11-16 멈춤 감지 설정 범위 — 코어 잠금을 오래 잡는 곳 전수 확인(D408 보완), RF Pulse 164·177 매뉴얼 확인",
         decision="범위: SUPERVISOR_HANG_TIMEOUT_S 10~3600 → 60~3600 s(기본 60 그대로), SUPERVISOR_HEALTH_INTERVAL_S 1~600 → 1~30 s(기본 10 그대로) — 주기가 늘 한도의 절반 이하라 "
                  "두 값을 비교하는 규칙은 두지 않는다. 근거 = 명령 코어 잠금(Ch12Core._lock — 명령 처리 번호는 이 잠금을 0.5 s 안에 잡을 때만 오른다) 전수 확인(LOCK_FREE 가 아닌 처리기 전부): "
                  "① RECIPE_LOAD path(화면 레시피 읽기) NAS 최대 30 s(UI_RECIPE_LOAD_TIMEOUT_S). "
                  "② PC_START·PC_RECIPE_LOAD path(PC CSV 첫 행 읽기)는 잠금 안에서 제한 없이 NAS 를 읽고 있었다(v1 은 executor 30 s — v2 에서 빠짐, PC-087 은 done 이었음) → 같은 30 s "
                  "(core._read_pc_csv — 넘으면 'CSV 로드 30초 timeout (NAS 응답 지연): 경로' 로그, 명령 결과 E227, 적재·시작 안 함). "
                  "③ PRESPUTTER_RECIPE 의 레시피 파일 exists()(NAS stat)도 제한 없음(v1 도 화면 스레드에서 제한 없음) → 따로 스레드에서 최대 3 s(pre_sputter.EXISTS_WAIT_S — v1 PC 시작 폴더 확인 3 s), "
                  "넘으면 '(파일 없음)' 표시 후 늦은 답을 경로가 그대로일 때 반영(X43). "
                  "④ HEATER_ONOFF·APPLY·RESET 은 히터 엔진 잠금을 기다린다 — PLC worker 가 히터 요청(쓰기·폴링·워치독)을 실행하는 동안 잡으므로 최대 PLC 명령 실행 상한 "
                  "cmd_grace_s = PLC_TIMEOUT_S×(PLC_RECONNECT_RETRY+2)+PLC_RECONNECT_DELAY_S×(PLC_RECONNECT_RETRY+1)+1 = 기본 10.5 s(PLC 설치값 최대면 471 s). 하한을 올리는 대신 "
                  "키 사이 규칙 SUP01(SUPERVISOR_HANG_TIMEOUT_S ≥ 2 × cmd_grace_s — 기본 21 s ≤ 60 s, 어기면 설정 적용 거부 D11). "
                  "⑤ 그 밖(PROCESS_START·RECIPE_LOAD rows/blocks·RECIPE_CLEAR·PROCESS_ADJUST·BLOCK_SKIP·PAUSE·RESUME·SEQUENCE_EDIT·오류 해제·프리스퍼터 예약/취소·PC_START params·PC_SELECT_CH·"
                  "TSP_START·TSP_SCHEDULE·두께 영점/Factor/재료/창·PLC_BUTTON·BUZZ_STOP·POWER_SELECT·RUNTIME_DUMP·LOG_CLEAR·CONFIG_APPLY/ROLLBACK·PROCESS_ABORT·NOTIFY)은 메모리 상태·"
                  "worker 요청 넣기(비동기)·스레드 띄우기·로컬 설정 폴더 파일(설정 저장소·presputter.json·tsp_schedule.json·두께 Factor/재료, 덤프 폴더 만들기 — LOG_ROOT_DIR 기본 로컬, 쓰기는 덤프 스레드)·"
                  "사건 구독자(허브·Robot CSV — 메모리·쓰기 큐) — ms 단위. 잠금 밖: 정지 5종·ROBOT_* — 호스트 START_SPUTTER 의 CSV 30 s·시작 대기 CHAMBER_HOST_START_WAIT_TIMEOUT_S 10 s 는 "
                  "로봇 명령 스레드에서 기다리고 잠금 안은 start_chamber 시작 가드뿐이라 명령 처리 번호를 멈추지 않는다. "
                  "따라서 정상 최대 잠금 = 30 s(①②) → 하한 60 s = 2배(비콘 확인 틈 약 1.5 s·확인 주기 위상을 넣어도 멈춤으로 잡히지 않음 — 시험), 60 s 를 넘을 수 있는 곳(④의 PLC 설정 확대)은 SUP01. "
                  "저장된 값이 새 범위 밖이면 D11 그대로 — 고쳐 쓰지 않고 그 설정 파일을 거부(직전 버전이 맞으면 그것, 둘 다 밖이면 시작 거부·종료 코드 2·감시 프로그램은 다시 켜지 않음 — 시험). "
                  "감시 프로그램(v2/supervisor)은 설정 파일을 직접 읽지 않고 건강 확인 파일의 값(검사를 지난 cfg)을 쓴다 — 범위를 따로 검사하는 곳이 없어 맞출 것 없음(명령줄 --hang-timeout·--health-interval 은 시험용). "
                  "RF Pulse: 164(셋포인트)·177(펄싱 모드) 되읽기 번호를 154 와 같은 CESAR 1310 매뉴얼 Table 4-16 으로 확인 — '매뉴얼 쪽수 미확인' 문구 정리(rfpulse_verify·장비 사실 표 READBACK·sim 주석·D405·D331·SYNC-401), "
                  "UNVERIFIED 의 'Report Setpoint·Regulation Mode·Pulsing 질의 번호와 쪽수' 를 뺌(코드 동작 변경 없음). 웹 묶음 11.",
         reason="사용자 지시 2026-11-16 1·2장", confirm=True,
         where="v2/ch12/params/supervision.py; core.py; pre_sputter.py; v2/supervisor/supervisor.py; drivers/rfpulse_verify.py; spec/devices.py"),
]


DECISIONS += [
    dict(id="D414", title="2026-11-18 웹 로그 평소 보기 — 공정 진행 줄을 main 으로, 블록 사건 data·fmt 정리",
         decision="웹 묶음 eventKinds 에 엔진 사건을 더한다: process block(공정 단계 시작·끝)·skip·pause·resume·edit·adjust·recipe_loaded·popup·chat·"
                  "state(플라즈마 클리닝 결과)·result(TSP 결과) = main, card(챗 카드 자리)·schedule_restore = detail — 이전에는 묶음에 없어 웹 기본 보기에서 빠졌다"
                  "(공정 중에도 기본 로그가 비던 것). process block 사건 data 에 total(전체 블록 수)·elapsed_s(끝 — 걸린 시간)를 더한다(화면 줄 '2/5 Ar 가스 시작'·"
                  "'2 Ar 가스 끝 — 정상, 1:30' — 기록 executed 에는 넣지 않음, 마지막 블록의 끝은 run_end 가 대신한다). 묶음 snapshot 필드 fmt 를 format spec 으로 통일"
                  "('{:.2f}' → '.2f' — 두께 모니터 두께 1.9000000000000001 로 보이던 것, 1초 CSV 는 그대로). 같은 글이 한 줄에 두 번 붙던 것('STATUS on=1 … STATUS STATUS on=1 …' — "
                  "상세 보기에서 글과 원시 줄이 같은 문구를 다시 붙임)은 웹 쪽 줄 만들기에서 고친다(장비 문구는 v1 그대로). 화면을 연 직후 최근 줄은 지금처럼 "
                  "연결 때 첫 묶음(노트북 허브 최근 메시지 500·웹 최근 사건 100)으로 — 이제 그 안의 공정 진행 줄이 평소 보기에 보인다. 웹 묶음 12.",
         reason="사용자 지시 2026-11-18 3장", confirm=False,
         where="v2/ch12/web_schema.py(EVENT_KINDS·_web_fmt); v2/ch12/process_view.py(block data); vanam-process components/ops2/ch12/Ch12Logs.tsx"),
    dict(id="D415", title="2026-11-18 sim 가상 MFC 시작 설정점 — SIM_MFC_START_SP_MTORR(기본 SP3·SP4 = 2 mTorr)",
         decision="sim 가상 MFC 가 SP1~SP5 = 0 으로 켜져 sim 공정이 압력 대기(CH1 SP3·CH2 SP4 setpoint 읽기 실패 — 5회 뒤 SP_READ_FAILED)에서 모두 멈추던 것을 "
                  "설정 SIM_MFC_START_SP_MTORR('0,0,2,2,0' mTorr — 쉼표 5개, 형식 밖은 D11 거부, 설치값·재시작)로 sim 시작 값을 넣는다. 읽는 곳은 sim/rig.make_sims 하나"
                  "(app 은 RUN_MODE sim 일 때만 부른다) — 드라이버·엔진·실장비 연결은 읽지 않는다(시험 test_sim_mfc_start_sp). 실장비 패널에 저장된 SP3·SP4 값은 "
                  "미확인 — 장비 사실 표 UNVERIFIED 에 올렸다. 확인: sim 프로그램에서 CH1·CH2 동시 공정이 압력 제어를 지나 메인 공정까지 감.",
         reason="사용자 지시 2026-11-18 4장", confirm=True,
         where="v2/ch12/params/mfc.py; v2/ch12/sim/rig.py; v2/ch12/spec/devices.py(UNVERIFIED)"),
    dict(id="D416", title="2026-11-18 챔버12 웹 화면을 챔버K v2(W-10·W-11) 틀로 — 포털 쪽 결정",
         decision="상태 띠·탭(웹 운전·HMI·레시피·기록·설정 / 노트북 운전·HMI·기록, ?tab=)·잠금(챔버K lockOf 순서·문구)·확인창·알림·상세 토글을 챔버K 와 같게, "
                  "챔버K 부품(kit·Chk2Adjust·Chk2Trend·Chk2Config·CommandLog·RunList)을 그대로 쓰고 챔버12 전용은 components/ops2/ch12. 공용 부품은 기본값을 지킨 "
                  "선택 인자만 더함(useChk2 trendCols·Chk2Trend defs·title — 챔버K 추세 카드 HTML 이전과 같음 확인). 입력칸은 명령 인자를 그대로 그리지 않는다: "
                  "플라즈마 클리닝 = 채널(CH1/CH2)·PC 레시피 목록(웹 저장 kind pc 새로 — v1 PC CSV 첫 행 열, 범위는 묶음 PC_DEFAULT_*)·시작·정지·오류 해제, "
                  "TSP = 목표 압력(Torr, 지수 표기)·사이클 수(묶음 범위)·매일 예약 켜기/끄기 + 시각 고르기, 프리스퍼터 = 시각 고르기, 히터 = 목표 °C(0~CH2_HEATER_MAX_TEMP·SV 상한), "
                  "Power Select 켜기·끄기·런타임 덤프 사유(선택) — 범위 밖은 보내기 전에 막는다. 노트북 화면도 PLC 버튼을 보낸다(장비가 HMI 에서도 PLC_BUTTON 을 받음 — "
                  "챔버K 는 웹만) — 웹과 같은 잠금·확인창. 로봇 연결 카드는 장비 engines.robot(받는 중·처리한 명령 수·처리 중·마지막 명령). 코일·레지스터 원래 이름·"
                  "명령 이름·블록 설명은 '상세'에서만.",
         reason="사용자 지시 2026-11-18 1·2·4장", confirm=False,
         where="vanam-process components/ops2/ch12/*; lib/ops2/ch12/pc.ts; scripts/ops2-ch12-ui-check.mjs; v2/hmi(노트북 화면 빌드)"),
]


DECISIONS += [
    dict(id="D417", title="2026-11-19 운영 v1 main 27decba 반영 — 가스 도달 판정 연속 N 회(MFC_FLOW_STABLE_COUNT)·가스 단계 설정(PROCESS_GAS_STEP_LEVELS)",
         decision="① MFC 안정화(drivers/mfc_ops.stab_loop): 목표 ±FLOW_ERROR_TOLERANCE 안에 연속 N 회(기본 3) 들어와야 FLOW_ON 확정, 범위 밖·읽기 실패면 연속 0, "
                  "확정 안 된 회차(연속 미달 포함)가 180 이면 'GAS 안정화 시간 초과', 상태 문구 끝 '[연속 n/N]', 1 이상 정수가 아니면 읽지 않고 그 FLOW_ON 을 "
                  "'설정 오류(MFC_FLOW_STABLE_COUNT=…) — 1 이상의 정수여야 합니다'(사유 코드 STAB_CONFIG)로 실패 — v1 과 같음. 설정은 v1 처럼 채널마다 "
                  "CH1_·CH2_MFC_FLOW_STABLE_COUNT(v1 settings.json ch1·ch2 구역, 공통 키 없음), 범위 1~180(v1 은 상한 없음 — 180 넘으면 늘 시간 초과라 D11 범위로, 실시간 적용). "
                  "② 가스 주입 펼치기(process_steps.gas_intro_steps): 목표보다 작은 중간값만 작은 순서대로 FLOW_SET → FLOW_ON(문구 '(단계 i/n)'·'(… 도달 대기)'), "
                  "중간값이 없으면 예전과 글자 하나까지 같음, 머무는 시간 없음, 도달 못 하면 예전처럼 공정 중단. 설정 CH1·CH2_PROCESS_GAS_STEP_LEVELS(JSON, "
                  "CH1 {}·CH2 {\"O2\": [9.0, 9.5]} — v1 config_common·config_ch2). 잘못된 값(모르는 가스·0 이하·숫자 아님·오름차순 아님·중복·dict 아님)은 "
                  "고쳐 쓰지 않는다: 파라미터 표 키 사이 규칙 C05·C06 이 저장 때 거부(D11), 표를 거치지 않은 값은 시작 전 단계에서 두께 점검 다음·Chuck 이동 전에 "
                  "E211 거부(로그 '[CHn] 가스 단계 설정 오류 [E211] … → 공정 시작 차단'·챗 장비 오류·run_end E211 — v1 _gas_step_reject 와 같은 흐름, 문구는 v1 "
                  "_gas_step_levels 를 실제로 부른 골든 gas_step_levels.json 과 같음). v1 은 시퀀스 생성에서도 같은 검사로 막지만 v2 는 펼치기가 시작 전 단계보다 "
                  "먼저 돌기 때문에 펼치기는 잘못된 값을 단계 없이 펼치고(시작은 위 검사가 막음) — 결과(시작 거부 E211)는 같다. ETA 는 DELAY 단계만 세므로 바뀌지 않음(v1 과 같음). "
                  "③ v2 에만 있는 공정 중 값 바꾸기: 단계가 있는 가스는 마지막(목표) FLOW_SET 에만 ref — 중간값은 설정 값 그대로. 아직 안 한 가스 주입의 목표를 바꿀 때 "
                  "중간값 구성이 바뀌면(예 10 → 9.2 = [9.0, 9.5] → [9.0]) ADJUST_GAS_STEP 으로 거부(구성이 같으면 10 → 12 처럼 목표만), 이미 지난 가스 주입은 해당 없음 — "
                  "v1 규칙(작은 순서로 올라감)이 공정 중 수정으로 깨지지 않게 하는 v2 규칙이라 사용자 확인 필요"
                  " → 2026-11-19 사용자 결정 규칙 C 로 대체(D420 — 거부하지 않고 같은 규칙으로 다시 펼침·흐르는 중 단계 진행). "
                  "④ acf3d96(v1 requirements.build/dev 만): v2 코드는 pytesseract·matplotlib·scipy·python-docx 를 쓰지 않음(검색 0) — 코드 영향 없음, "
                  "RGA 워커 환경 메모(matplotlib·scipy 1.14.1 고정)만 v2/requirements.txt 주석에. "
                  "⑤ V1_BASE 27decba(v1golden_process_steps.V1_BASE). 골든: main 27decba 사본에서 v1 골든 도구 17개를 다시 돌려 내용이 바뀐 것만 넣음 — "
                  "process_combos.json(가스 단계 경우 10개 추가 — CH2 O2 10·9.6·9.5·9.2·9.0·2·'10.0'·12+N2·15+히터, CH1 O2 10, cfg 에 PROCESS_GAS_STEP_LEVELS), "
                  "gas_step_levels.json(새 — v1 검사 42 경우), dev_mfc.json(FLOW_ON 뒤 R60 3회), recipe_check·recipe_files(머리 v1_base 만), "
                  "independent_tools.json(CH2 히터 CSV 하루 파일 이름 — 9cde7c4 반영분이 이전 사본에 빠져 있던 것). dev_dcpulse·dev_rfpulse·dev_plc·robot_server_frames·"
                  "runtime_dump·xlsx 는 다시 만들면 걸린 시간(수 ms)·임시 포트·생성 날짜·zip 시각만 달라 기존 사본 유지(v1 해당 코드 변경 없음).",
         reason="사용자 지시 2026-11-19 4장 (③ 은 사용자 결정 2026-11-19 규칙 C — D420)", confirm=False,
         where="v2/ch12/drivers/mfc_ops.py; v2/ch12/process_steps.py; v2/ch12/process_preflight.py; v2/ch12/process_adjust.py; v2/ch12/params/mfc.py; "
               "v2/ch12/params/core.py; v2/ch12/spec/settings_v1facts.py; v2/tools/v1golden_process_steps.py; v2/tests/golden"),
    dict(id="D418", title="2026-11-19 화면을 다시 열면 로그가 사라지던 것 — 기본 보기 줄 챔버별 보관(장비 허브·웹 첫 묶음·화면 로그 목록), 메시지 양 측정",
         decision="장비 허브(hub.py): 기본 보기에 나오는 메시지 — 묶음 eventKinds 의 main(D414 정의 그대로 web_schema.EVENT_KINDS)·경고·오류(warn·error·critical)·"
                  "run_start·run_end·cmd_result·config_ack — 를 최근 링(500)과 따로 챔버별(ch1·ch2·pc·tsp·shared) 링에 HUB_KEEP_MAIN 개(설치값 기본 300, 50~5000, "
                  "범위 밖 거부·재시작 뒤 적용)씩 보관, 소비자가 붙으면 hello·state 다음에 최근 링에서 밀려난 보관 줄을 시간 순서로 먼저, 그다음 최근 링(같은 것은 한 번). "
                  "uplink 가 느린 소비자로 끊겨 last_seq 로 다시 붙을 때도 그 뒤의 보관 줄을 다시 보냄(웹은 msg_id 로 한 번만 저장). 나머지 메시지·v1 txt 파일 로그는 그대로. "
                  "웹(vanam-process): 브라우저 첫 묶음은 '최근 사건 100'(종류 무관)이라 같은 문제 — 챔버12 만 챔버별 기본 보기 줄(장비 묶음 eventKinds main·경고·오류, "
                  "최근 12 시간 안 챔버마다 100)을 더 읽어 합침(lib/ops2/ch12/firstEvents.ts, 챔버K 는 그대로). 화면 로그 목록(useChk2)은 최근 300 개만 남겼는데 "
                  "챔버12 는 기본 보기 줄을 상세 줄과 따로 1500 개(300 × 챔버 5)까지 남김(공용 useChk2 의 선택 인자 mainKeep — 기본 0 이면 챔버K 그대로). "
                  "측정(sim 실시간 474 s, CH1 RF Pulse + CH2 RF 연속 300 W·O2 10 sccm 동시, 로컬 /api/v1/stream): 평균 5.5 개/s, 1초 최대 32, 10초 창 최대 13.6 개/s, "
                  "CH2 RF 램프 구간 약 6~8 개/s(PLC 쓰기 기록 2·RF 상태 1·DISPLAY 1 + MFC IO), 메시지 1건 약 330 B(약 1.9 KiB/s), 기본 보기 줄은 65/2593(2.5 %), "
                  "많은 종류 plc log 637·rf display 422·rf status 306·mfc flow 288·mfc io 278. 지시의 '초당 약 120 개'는 이 sim·기본 설정에서 재현되지 않음"
                  "(RF 측정은 1초 PLC 묶음에서 받아 CHAMBER_RF_CONT_POLL_INTERVAL_MS 를 50 ms 로 줄여도 같음). 고치기 전 재현: 공정 시작 약 4분 뒤 새로 붙은 화면 첫 묶음 "
                  "504 개(약 92 초 분량)에 기본 보기 줄 0 개. 포털 부담 판단: uplink 는 hello·state 를 뺀 전부를 보내고 포털은 ops2_event 에 전부 저장(보관 기한 없음) — "
                  "공정 중 시간당 약 2만 행·약 7 MB(JSON), 두 챔버가 하루 12 시간 돌면 약 85 MB/일 수준이라 지금은 줄이지 않음('상세' 보기 정보 유지). "
                  "초당 120 개 수준(약 40 KiB/s·시간당 약 140 MB)이 실제로 생기면 '상세'에서만 보는 고빈도 줄(IO·DISPLAY·램프 쓰기)을 묶거나 솎는 것을 다음 후보로 — "
                  "그때 무엇을 줄였는지 이 결정에 더 적는다. ops2_event 보관 기한(오래된 상세 줄 정리)은 포털 운영 결정 후보.",
         reason="사용자 지시 2026-11-19 1장", confirm=False,
         where="v2/ch12/hub.py; v2/ch12/params/core.py(HUB_KEEP_MAIN); vanam-process app/api/ops2/[equipment]/v1/stream/route.ts; lib/ops2/ch12/firstEvents.ts; "
               "components/ops2/chk/useChk2.ts(mainKeep); components/ops2/ch12/Ch12Page.tsx"),
    dict(id="D419", title="2026-11-19 화면 보완 — 추세 라벨 겹침(공용 Chk2Trend)·HMI 사각 버튼 글자",
         decision="추세 그래프 오른쪽 라벨: 간격 14 px → 글자 줄 높이(FSPX.small × 1.25 = 15 px) + 1 px. 띠 안에 다 못 들어가면 같은 선의 지금 값·목표가 같은 글이면 "
                  "한 줄('20 · 목표 20'), 그래도 모자라면 띠를 그림 아래까지, 그래도 모자라면 그림 높이를 늘림(라벨은 그대로 축 밖 띠 + 지시선). 챔버K 도 같은 부품 — "
                  "겹침이 없던 경우는 이전·지금 HTML 이 같음(10/10), 겹치던 경우 6/6 고침. Chk2Trend.tsx 하나만 바꾼 별도 커밋 vanam-process 5f59385(chk2-web 으로 옮길 수 있게). "
                  "HMI 사각 버튼(도어·게이트·4핀·진공 준비)의 상태 글은 켜짐/꺼짐(챔버K Chk2Hmi 도어 버튼과 같은 규칙) — 게이트만 열림/닫힘으로 읽어 "
                  "'게이트 닫기 … 열림' 처럼 거꾸로 보이던 것. 다른 사각 버튼은 이미 켜짐/꺼짐이었음(전부 확인 — ui:hmi-buttons).",
         reason="사용자 지시 2026-11-19 2·3장", confirm=False,
         where="vanam-process components/ops2/chk/Chk2Trend.tsx; components/ops2/ch12/Ch12Hmi.tsx; scripts/ops2-ch12-ui-check.mjs"),
]


DECISIONS += [
    dict(id="D420", title="2026-11-19 가스 단계 규칙 C — 공정 중 값 바꾸기에서도 같은 규칙(사용자 결정, D417 ③ 대체)",
         decision="원칙: 단계 설정(PROCESS_GAS_STEP_LEVELS)이 있는 가스는 레시피 시작이든 공정 중 변경이든 올라갈 때 중간값을 작은 순서대로 거치고 "
                  "내릴 때는 바로. ① 아직 안 한 가스 주입(그 가스 묶음의 첫 스텝이 아직 안 옴)의 목표를 바꾸면 거부하지 않고 새 목표 기준으로 묶음(FLOW_SET→"
                  "FLOW_ON 단계들)을 다시 펼친다 — 레시피에 그 값이 있었던 것과 같은 결과(process_steps.restep_gas = gas_flow_steps): 10 → 9.2 는 [9.0] → 9.2, "
                  "10 → 12 는 9.0 → 9.5 → 12, 10 → 8 은 8. ② 이미 흐르는 중(묶음이 지남) 올리면 지금 설정값 < 중간값 < 새 값 인 중간값을 작은 순서대로 "
                  "FLOW_SET → FLOW_ON(가스 주입과 같은 도달 판정 — MFC_FLOW_STABLE_COUNT 회 연속·180 회 시간 초과) 뒤 마지막 새 값도 같은 판정: 8 → 10 = "
                  "9.0 → 9.5 → 10, 9.2 → 10 = 9.5 → 10. 중간값이 없으면(10 → 12) 또는 내리면(10 → 8) 예전처럼 바로(FLOW_SET 확인 — 단계 없는 가스와 같음). "
                  "단계 명령은 MFC 에 소유자 'chamberN:step' 으로 보낸다(확인 사건이 러너가 기다리는 다른 가스의 FLOW_SET/ON 과 섞이지 않게 — MFC 사건은 소유자가 "
                  "같을 때만 러너로 감), 공정 끝 정리에서 함께 푼다. ③ 실패: 중간이든 마지막이든 도달 못 하거나 FLOW_SET 되읽기가 끝내 다르면 가스 주입 실패와 같이 "
                  "러너 step_failed('MFC', 드라이버 문구 — '[MFC - GAS 안정화 시간 초과]')로 공정 중단, 정지·끝 정지가 시작되면 단계를 멈춤(그때의 취소 결과는 실패 아님). "
                  "④ 같은 가스의 단계 진행 중·그 가스 주입 묶음을 러너가 돌리는 중의 새 변경은 ADJUST_GAS_STEP 거부('O2 단계 진행 중(…) — 끝난 뒤 다시'), 다른 가스는 받음. "
                  "⑤ 보이기: 단계마다 공정 진행 줄(process adjust result stepping 'O2 9.0 → 9.5 → 10 진행 중 2/3' — 설정 중간값은 소수 한 자리, 목표는 그대로), "
                  "화면 '공정 중 값 바꾸기' 항목 stepping {levels, i, n, text}(운전 탭에 '가스 단계 · …' 줄), 끝나면 confirmed, 실패면 failed. "
                  "⑥ 겹칠 때: 일시정지 중에도 단계는 계속(사람이 준 값 바꾸기 — 일시정지는 블록 타이머·파워 명령만 멈춤). 건너뛰기 — 가스 주입 블록은 건너뛸 수 없는 블록이라 "
                  "묶음 도중에 끊기지 않고, 다른 블록 건너뛰기는 단계와 무관. 시퀀스 편집 — 지난·지금 블록의 가스 묶음은 그때 다시 펼친 모양 그대로(런마다 gas_plan "
                  "[(블록 순번, 항목)] = 값), 남은 블록은 수정값으로 다시 펼침(process_steps.apply_overrides — 스텝 수·지난 스텝 일치). 재시작 뒤 이어가기 — 저널에 "
                  "gas_plan 을 남겨 다시 펼친 스텝 목록이 저널과 같고, 단계 진행 중이었으면(gas_steps) 재시작 확인 gas_step 이 실패해 이어가지 않고 정지 — 이어가기 가스 "
                  "확인은 켜짐/꺼짐만 보므로 값이 중간에 멈춘 채 계속되지 않게(가장 단순한 쪽). 잘못된 단계 설정은 지금처럼 저장 때 거부(C05·C06)·시작 전 E211. "
                  "중간값 사이 부등호는 엄격(9.0 → 9.5 로 올릴 때 9.0 은 지금 값이라 다시 거치지 않음). 공정 모니터(가스 편차 경고)의 기준은 예전처럼 레시피 값(바뀌지 않음).",
         reason="사용자 결정 2026-11-19(지시 2장)", confirm=False,
         where="v2/ch12/process_gas_steps.py; v2/ch12/process_steps.py(gas_flow_steps·restep_gas·apply_overrides·gas_up_levels); v2/ch12/process_adjust.py; "
               "v2/ch12/process_view.py(gas_plan·gas_steps 저널); v2/ch12/resume.py(gas_step); v2/ch12/process_actions.py; "
               "vanam-process components/ops2/ch12/Ch12Run.tsx·Ch12Logs.tsx"),
    dict(id="D421", title="2026-11-19 sim 가상 MFC 시작 설정점 SP3·SP4 = 30 mTorr(D415 의 2 mTorr 를 바꿈)",
         decision="SIM_MFC_START_SP_MTORR 기본 '0,0,30,30,0' mTorr — 사용자 기억 30, 챔버K 같은 GPC3000 의 SP4 자연 흡입 압력 약 30 mTorr 기록과 일치. "
                  "실장비 패널 값은 여전히 미확인(장비 사실 표 UNVERIFIED 유지), sim 시뮬레이터만 읽음(시험 그대로). sim 압력 모델(압력 = 유량 × 1e-4 Torr ÷ "
                  "스로틀 유효 개방 0.02~1)로 30 mTorr 가 일반 레시피에서 잡힘 — Ar 20 sccm 단독 스로틀 약 5 %, Ar+O2 합 21.5·30 sccm 약 5.5·8 % — 모델은 고치지 않음. "
                  "확인(시험대): CH1 Ar 20·CH1 Ar 20 + O2 1.5·CH2 Ar 20 + O2 10 모두 압력 제어(SP setpoint 30 도달) → SP2 부스트(10 mTorr 도달) → SP1(작업 압력) → "
                  "메인 공정. 이전 2 mTorr 에서 CH2 Ar 20 + O2 10(30 sccm — 스로틀을 다 열어도 3 mTorr)이 압력 대기에서 멈추던 것도 없어짐.",
         reason="사용자 지시 2026-11-19 3장", confirm=False,
         where="v2/ch12/params/mfc.py; v2/ch12/sim/rig.py; v2/ch12/spec/devices.py(UNVERIFIED)"),
    dict(id="D422", title="2026-11-19 추세 라벨 겹침 마무리 — 위·아래 양쪽에 라벨 쌍(공용 Chk2Trend)",
         decision="라벨이 위쪽 2개(Ar 20·목표 20 — 그래프 맨 위)·아래쪽 2개(O2 1.5·목표 1.5)이면 spread() 가 아래 끝을 넘어 전체를 끌어올리며 lo 에서 잘라 "
                  "'20' 과 '20 목표' 가 6.75 px 차이로 겹쳤다. 그 결과에 겹침이 있을 때만 위→아래로 벌린 값에서 아래→위로 한 번 더 맞춤(뒤에서부터 "
                  "y[i] = min(y[i], y[i+1] − 간격), 맨 아래 hi) — 띠에 다 들어가는 한 모든 간격이 지켜짐, 안 들어가면 같은 값 한 줄 → 띠 늘림 → 그림 높이 그대로. "
                  "챔버K 겹침 없던 경우 이전·지금 HTML 22/22 같음, 겹치던 위·아래 쌍 4/4 고침. Chk2Trend.tsx 하나만 바꾼 별도 커밋 vanam-process 3d31d32"
                  "(앞 5f59385 와 함께 chk2-web 으로 옮길 수 있게). 좌표 시험(위·아래 쌍 2+2·3+1·1+3·2+1·1+2)과 sim 화면 실제 글자 상자(getBoundingClientRect) 겹침 0.",
         reason="사용자 지시 2026-11-19 1장", confirm=False,
         where="vanam-process components/ops2/chk/Chk2Trend.tsx; scripts/ops2-ch12-ui-check.mjs(ui:trend-labels)"),
    dict(id="D423", title="2026-11-19 공정 모니터 기준 = 지금 장비에 확정된 목표 — 공정 중 값 바꾸기 뒤 거짓 편차 알림 없앰(D420 끝 문장 대체)",
         decision="문제: 공정 모니터(가스 유량·작업 압력 편차 → MONITOR 카드)의 기준이 run_start 의 레시피 값에 고정돼, 공정 중 값 바꾸기(바로·가스 단계)·"
                  "뒤 블록 예약·시퀀스 편집 뒤에는 장비가 새 값으로 잘 따라가도 '세팅: 레시피 값 → 실측: 새 값' 카드가 나갔다(시험대: O2 10 → 8·8 → 10·작업 압력 "
                  "3 → 4 각각 첫 알림 + 셔터 닫힘 요약 2장). 재시작 뒤 이어가기는 모니터를 다시 켜지 않았다. 규칙(어느 경로든 같음): 기준 = 지금 장비에 확정된 "
                  "목표 — 가스 유량(Ar·O2·N2)·작업 압력(SP1). ① 러너 스텝(레시피·예약한 공정 중 값·시퀀스 편집·재시작 뒤 다시 펼친 스텝): 가스 묶음 FLOW_SET 이 "
                  "시작되면 그 가스 판정 쉼(단계 중간값 포함), 목표 FLOW_SET 뒤 FLOW_ON 이 도달로 끝나면(러너가 다음 스텝으로) 기준 = 그 값. SP1_SET 시작 → 압력 쉼, "
                  "끝나면 기준 = 그 값. ② 공정 중 바로 바꾸기(가스 FLOW_SET·작업 압력 SP1_SET): 보낼 때 쉼 → 확정(on_done 성공)이면 기준 = 새 값 / 실패면 기준 그대로 "
                  "판정 다시. ③ 가스 단계(규칙 C): 시작부터 끝까지 쉼 → 마지막 단계 도달이면 기준 = 새 값 / 실패(공정 중단)·정지면 기준 그대로. "
                  "④ 옮겨 가는 동안: 판정 중(Main Shutter 열림)에 바뀐 기준·공정 중 바로 바꾼 값은 실제 값이 새 기준 안에 처음 들어올 때까지(한도 — 압력 "
                  "MFC_PRESSURE_TIMEOUT_SEC, 유량 180 × MFC_STABILIZATION_INTERVAL_MS) 판정을 미룸, 한도가 지나면 편차로 판정. 셔터 열기 전 레시피 길은 v1 처럼 바로. "
                  "⑤ 가스 유량을 바꾸는 동안(공정 중 바로 바꾸기·가스 단계는 언제나, 러너 스텝은 판정 중일 때) 압력 판정도 쉬고 — 유량이 바뀌면 압력도 잠깐 흔들림 — "
                  "확정·실패 뒤 압력은 기준 그대로 ④ 처럼 다시. 쉬게 한 쪽을 따로 셈(작업 압력 바꾸기와 가스 바꾸기가 겹쳐도 둘 다 끝나야 판정). "
                  "⑥ 기준이 바뀔 때 그 항목에 열린 편차 사건은 카드 없이 'Monitor' 로그 한 줄로 닫음('O2 flow 기준 10 → 8 — 공정 중 값 바꾸기, 편차 사건 닫음'), "
                  "값만 바뀌면 'O2 flow 기준 10 → 8 — 공정 중 값 바꾸기'(가스 단계는 '(가스 단계)', 예약 값은 '(예약)', 레시피·편집 스텝은 '공정 진행'). "
                  "⑦ 재시작 뒤 이어가기(resumed RESUMED): 모니터를 params 로 다시 켜고 기준 = 이번 런에서 확정한 값(실행한 스텝 + 공정 중 값 — _writes), "
                  "Main Shutter 가 열린 채였으면 감시도 다시('Ar flow 기준 20 → 22 — 재시작 뒤 이어가기'). ⑧ 새 값에 도달한 뒤의 진짜 편차는 예전처럼 카드 "
                  "('세팅' = 새 값), 감시하지 않는 항목(레시피에 없는 가스)은 그대로 무시. D420 끝 문장('모니터 기준은 예전처럼 레시피 값')을 대체.",
         reason="사용자 지시 2026-11-20(챔버12 v2 — 공정 중 값 바꾸기 뒤 거짓 편차 알림 없애기)", confirm=False,
         where="v2/ch12/process_monitor.py(hold·release·rearm·set_target·arm, EngineMonitor.restore_after_resume); v2/ch12/monitor_targets.py; "
               "v2/ch12/process_view.py(on_step); v2/ch12/process_adjust.py(_apply_live); v2/ch12/process_gas_steps.py"),    dict(id="D424", title="2026-11-19 sim 압력 모델 보정 — TORR_PER_SCCM 1e-4 → 1.5e-5, THROTTLE_MIN 0.02 → 0.002(sim 만, D421 의 '모델은 고치지 않음' 대체)",
         decision="문제: 이전 상수로는 다 열어도 압력 = 총 유량 × 0.1 mTorr 라 30 sccm(CH2 Ar 20 + O2 10)이면 3 mTorr 아래로 못 내려가 작업 압력 2 mTorr 를 "
                  "못 잡았다(메인 공정 내내 +1 mTorr — 압력 편차 카드). 45·60 sccm 은 3·5 mTorr 도, 5 sccm 은 30 mTorr(다 닫아도 25)도 못 잡았다. 고침: sim/chamber.py "
                  "상수만 — 다 열면 압력 = 총 유량 × 0.015 mTorr(60 sccm → 0.9), 다 닫으면 그 500 배(5 sccm → 37.5) — 총 유량 5~60 sccm 에서 SP3·SP4 30 mTorr 와 "
                  "작업 압력 1~5 mTorr 를 모두 정상 상태로 잡음(가상 MFC 밸브 제어 sim/mfc_sim.py 는 같은 상수를 가져다 씀 — 식 그대로). 압력 1차 지연 τ 5 s·밸브 τ 2 s "
                  "그대로라 압력 대기는 수십 초: 모델 단위 ±0.3 mTorr 안 도달 30 mTorr 31~36 s(가스 주입 뒤 0.3 mTorr 에서)·10 mTorr 23.5~28.5 s·작업 압력(부스트 10 에서) "
                  "1~5 mTorr 3.5~17 s, 시험대 CH1 Ar 20·CH1 Ar 20 + O2 1.5·CH2 Ar 20 + O2 10 각각 30 mTorr 대기 26.6~27.7 s·SP2 부스트 22.7 s, 메인 공정 압력 2.000 mTorr, "
                  "편차 카드 0. 실장비 경로 영향 없음 — 두 상수는 sim 패키지(sim/chamber.py·sim/mfc_sim.py)만 읽는다(시험이 확인). 가정값이지 장비 사실이 아님.",
         reason="사용자 지시 2026-11-20(sim 압력 모델 보정)", confirm=False,
         where="v2/ch12/sim/chamber.py(TORR_PER_SCCM·THROTTLE_MIN); v2/tests/test_sim_pressure_model.py"),    dict(id="D425", title="2026-11-20 PLC 버튼 — 잠그지 않고 확인창·기록 강화(공정 중 빨간 줄·위험 두 갈래·누가·버튼마다 사건 하나)",
         decision="사용자 결정: PLC 버튼은 공정 중에도 누를 수 있게 둔다(잠그지 않음). 대신 ① 확인창(웹·노트북 같은 부품 — 챔버12 확인창 Ch12Confirm, "
                  "그 밖의 확인창은 챔버K 것 그대로): 그 버튼의 챔버가 공정 중이면 맨 위 빨간 줄 'CH1 공정 중 — 지금 블록 · 공정 이름'(챔버 = 묶음 "
                  "plcButtons.procChamber — 챔버 버튼은 그 챔버, 공유 버튼 중 공정이 쓰는 건 셔터 G1~G3·Power Select(SW_RF_SELECT·SW_POWER_SELECT)는 "
                  "그 장비를 쓰는 CH2, 로드락·부저는 없음 / 공정 이름 = 엔진 화면 상태 process_name — 장비 기록과 같은 값). 위험 표시를 넓혀 두 갈래로"
                  "(묶음 hazard{on, off} — 켤 때·끌 때): 사람 위험 = 벤트·도어·게이트(여닫기 모두 — 손 끼임)·로드락 핀·척 모터(정지 빼고), 장비 위험 = "
                  "터보·로터리(로드락 포함) 끄기, 포어라인·러핑(로드락 포함)·메인 밸브(여닫기 모두), Power Select(켜고 끄기 모두) — DC Pulse 출력 중"
                  "(ch2.dcpulse.out_on) SW_RF_SELECT 켜기는 'RF 전용 릴레이' 문구를 하나 더. 문구는 장비 commands.HAZARD_TEXT(묶음 plcHazardText)가 원본. "
                  "공정 중·위험이면 실행 버튼 빨강, 아래에 기록 안내(웹 = 로그인한 이름·계정, 노트북 = '노트북'). ② 누가: 웹은 로그인한 사람 이름 — "
                  "웹 서버(명령 API)가 명령 정의가 by_name 인자를 선언한 명령(PLC_BUTTON 만)에 세션 이름을 넣는다(브라우저가 보낸 값은 버림 — 꾸밀 수 "
                  "없게, 계정은 requestedBy), 노트북은 로그인이 없어 '노트북', 이름이 없으면 계정(이메일이면 @ 앞). ③ 장비: PLC 버튼마다 사건 하나 "
                  "command/plc_button(plc_manual 대체 — 공정 중일 때만 남던 것을 늘) — data {버튼·코일·짧은 이름·켬/끔·by(계정)·by_name·origin(web·"
                  "local)·who·결과(done·failed·rejected)·사유·위험·그 챔버 공정 상태(누른 순간 — busy·블록 번호·블록·공정 이름)}, 받은 명령은 PLC 쓰기가 "
                  "끝날 때(성공·실패·시간 초과) 한 번, 받지 않은 명령(인자·bench·PLC 끊김)은 그 자리에서. 수준·코드: 실행 info PLC_BUTTON(공정 중 "
                  "PLC_MANUAL_IN_PROCESS) · 쓰기 실패 warn PLC_BUTTON_FAILED · 거부 warn 거부 사유. 장비 로그(SYSTEM 일자 로그, 출처 PLC)에 늘, 공정 중이면 "
                  "그 챔버 공정 로그(txt·화면 로그 — 출처 PLC)에도 한 줄: 'PLC 버튼 · CH1 터보 펌프 끔 · 홍길동(웹, 계정) (CH1 공정 중 · 블록 · 레시피 이름)'. "
                  "④ 화면 로그: 'PLC 버튼 · CH1 벤트 켬 · 홍길동(웹)', 공정 중이면 '(CH1 공정 중 · 블록)', 거부·실패면 '— 거부: 이유'(장비 문구, 없으면 "
                  "사유 이름), 그 챔버 탭(사건 chamber — 공유 버튼은 공정 챔버, 로드락·부저는 공통), 계정은 상세 원시 줄에만, 같은 일 두 줄 막기로 "
                  "'PLC 버튼 — 받음' 명령 결과 줄은 상세에만. 챔버K 화면·로그 줄(chk/text·kit)은 그대로 — 챔버12 로그 줄(Ch12Logs)에서 처리. "
                  "묶음 EXPORT_VERSION 15(plcButtons short·procChamber·hazard, plcHazardText, PLC_BUTTON 인자 by_name, eventKinds command/plc_button).",
         reason="사용자 결정·지시 2026-11-20(PLC 버튼 — 잠그지 않고 확인창·기록 강화)", confirm=False,
         where="v2/ch12/commands.py(PlcButton·HAZARD_TEXT·PLC_BUTTON by_name); v2/ch12/plc_button_log.py; v2/ch12/core.py(_plc_command); "
               "v2/ch12/web_schema.py(15); v2/ch12/process_view.py(state_dict process_name); vanam-process components/ops2/ch12/Ch12Hmi.tsx·"
               "Ch12Confirm.tsx·Ch12Logs.tsx·logic.ts, lib/ops2/commandArgs.ts, app/api/ops2/[equipment]/v1/command/route.ts"),
    dict(id="D426", title="2026-11-23 공정 txt 파일 이름 — 이름 뒤에 '.txt' 를 붙인다(공정명에 점이 있어도 시각이 남게, v1 과 다름)",
         decision="현상(sim): 공정명 'CH1 RFP Ar20 O2 1.5' → CH1_CH1_RFP_Ar20_O2_1.txt — 시각이 빠졌다. 원인: outputs/process_txt.open_run 의 "
                  "(… / f'CH{ch}_{safe}_{ts}').with_suffix('.txt') 가 마지막 점 뒤('.5_20261120_…')를 확장자로 보고 바꿈 → 같은 레시피를 다시 돌리면 "
                  "같은 파일에 이어 쓰고 '1.5'·'1.8' 레시피도 같은 파일. 고침: f'CH{ch}_{safe}_{ts}.txt'(공정명 글자 규칙 safe_process_name 은 그대로 — 점은 "
                  "남김, 앞뒤 ' .' 은 원래대로 지움). 같은 방식 전수 확인(v2/ch12 의 with_suffix·파일 이름 f-문자열): 사람이 정한 이름이 파일 이름에 들어가는 "
                  "출력은 공정 txt 하나 — TSP(TSP_{시각}, 점 없음)·OES(OES_Data_{시각})·엑셀(CH{n}.xlsx)·CSV(날짜·고정 이름)·PC 로그(PC_{시각}_CH{n})·카메라"
                  "(시각 폴더)·두께·히터·로봇 CSV 는 이름이 없거나 이미 확장자가 있는 경로의 마지막 확장자만 바꿔 영향 없음. v1 runtime/chamber_runtime.py "
                  "에도 같은 줄이 있으나 이번에 고치지 않음(v1 운영 — 보고만). v1 골든(공정 txt 이름 시나리오)에는 점이 남는 이름이 없어 그대로 같음.",
         reason="사용자 지시 2026-11-23(공정 로그 파일 이름 버그)", confirm=False,
         where="v2/ch12/outputs/process_txt.py(open_run); v2/tests/test_outputs_text.py"),
    dict(id="D427", title="2026-11-23 저장소를 윈도우에서 받을 수 있게 — 시험 찌꺼기(윈도우 경로 이름 파일) 삭제·시험이 저장소 안에 쓰지 않게",
         decision="현상: rewrite/v2 맨 위에 이름이 'C:\\VanaM_Logs\\CH1&2\\CH1&2_MFC/CH{1,2}_{20251009,20260921}.csv' 인 파일 4개가 커밋돼 장비 노트북"
                  "(윈도우) git 의 clone·checkout·reset·archive 가 'invalid path' 로 멈췄다. 근본 원인: 설정 기본값의 윈도우 경로(MFC_STATE_LOG_DIR 등)는 "
                  "리눅스에서 '이름에 역슬래시가 든 폴더 하나'인 상대 경로가 되어 현재 폴더(= 저장소)에 생긴다. 실행 프로그램은 winpaths 로 바꿔 쓰지만 시험은 "
                  "조립·출력을 직접 만들어 그 길을 거치지 않는다. MFC 상태 CSV(3d6a3e0)를 넣을 때 시험대 경로 덮어쓰기(sim/rig.local_paths)에 "
                  "MFC_STATE_LOG_DIR 가 빠져 전체 시험이 저장소 맨 위에 파일을 만들었고, bca11cb 가 지우고 덮어쓰기를 더했지만 그보다 먼저 시작한 전체 시험이 "
                  "다시 만든 파일을 9ca2649 가 '전체 시험 실패 정리'와 함께 커밋했다(가상 시계 1_760_000_000·1_790_000_000 = 20251009·20260921, 짧은 시험 "
                  "여러 개가 이어 쓴 모양). 같은 까닭의 무시된 찌꺼기 'C:\\VanaM_Logs\\CH1&2/CH1&2_Server/server_page_20261117.log'(로봇 서버, *.log 무시 규칙에 "
                  "가려짐)도 디스크에서 지움. 고침: 4개 삭제, 시험 공통 설정(conftest)에서 시험마다 현재 폴더·HOME 을 따로 만든 임시 폴더로(그 시험의 tmp_path 밖)"
                  "(하위 프로세스가 v2 를 찾게 PYTHONPATH 에 저장소) — 윈도우 모양 기본 경로가 상대 경로로 떨어져도 tmp 안, 시험이 끝났을 때 저장소 맨 위에 새 "
                  "항목이 생기면 그 시험 실패, 세션 끝에 시작 때보다 git status(무시된 것 포함, __pycache__ 빼고)에 새 파일이 있으면 세션 실패. 기본 설정으로 "
                  "1초 행 출력을 직접 만들던 시험(test_turbo_watch)은 기록 경로를 모두 tmp 로(local_paths). 재발 방지 시험: git 이 추적하는 모든 경로의 조각에 "
                  "\\ : * ? \" < > |·제어 글자·끝 점·끝 공백·예약 이름(CON·PRN·AUX·NUL·COM1~9·LPT1~9)이 없어야 함. 출력 경로 규칙(outputs/paths — v1 과 같은 "
                  "윈도우 경로를 돌려줌, 시험이 확인)은 바꾸지 않음.",
         reason="사용자 지시 2026-11-23(윈도우 장비 노트북 첫 sim 시험 — 저장소를 받을 수 없음)", confirm=False,
         where="v2/tests/conftest.py(_cwd_home_in_tmp·pytest_sessionstart/finish); v2/tests/test_repo_paths.py; v2/tests/test_turbo_watch.py"),
    dict(id="D428", title="2026-11-23 listen 포트는 윈도우에서도 한 프로그램만(SO_EXCLUSIVEADDRUSE) — 못 열면 어느 포트인지 분명한 오류, sim OES 정지 폴더는 예비로 가지 않음",
         decision="현상: robot_api 의 ThreadingHTTPServer(127.0.0.1:ROBOT_API_PORT)는 http.server 기본 allow_reuse_address=1 → 윈도우 SO_REUSEADDR 라 "
                  "이미 LISTEN 중인 포트에도 같이 열려(v1·다른 v2 가 쓰는 중이어도 조용히 성공) 요청이 어느 쪽으로 갈지 모른다. local_server 만 "
                  "SO_EXCLUSIVEADDRUSE 였다. 고침: 공용 v2/common/netbind — 윈도우는 SO_REUSEADDR 를 켜지 않고 SO_EXCLUSIVEADDRUSE, 그 밖은 SO_REUSEADDR"
                  "(TIME_WAIT 재사용 — LISTEN 중이면 여전히 실패). 못 열면 PortBusy(OSError 하위 — 기존 'except OSError' 그대로)에 이름·주소·포트·원인. v2 의 "
                  "모든 listen 이 이것을 쓴다: 로컬 화면 서버(_Server·bind_socket), 로봇 내부 명령 API, 로봇 서버(asyncio.start_server(sock=…)), 가짜 내부 API, "
                  "sim 장비 TCP·sim 재고 서버, v1 골든 도구(PLC·MFC·IG·STM100·TSP·RF·DC 펄스 — 포트 0). 조립은 내부 API 포트를 못 열면 bind_failed"
                  "(ROBOT_NOT_READY) 문구에 어느 포트를 왜 — 로봇 명령을 받지 못함(공정·안전은 그대로). 로봇 서버(따로 도는 프로그램)는 로그 줄은 v1 그대로 "
                  "'Host start failed: OSError(..)', 콘솔에 '[중지] 로봇 서버 포트 …' 한 줄·종료 코드 1. OES 워커 _stop_dir: OES_STOP_DIR 를 만들 수 없을 때 "
                  "운영은 v1 과 같게 %TEMP%\\VanaM_OES_STOP 예비, sim(OES_MUTEX_PREFIX 있음 — sim_guard)은 예비로 가지 않고 StopDirError(그 폴더는 같은 "
                  "PC 의 v1 워커가 보는 전역 정지 폴더 — sim 이 쓰거나 지우면 v1 측정이 멈추거나 정지를 놓침). 워커는 기존 처리대로 finished/fatal ok=False 로 알림.",
         reason="사용자 지시 2026-11-23(윈도우 장비 노트북 첫 sim 시험 — 포트·폴더 보강)", confirm=False,
         where="v2/common/netbind.py; v2/ch12/local_server.py; v2/ch12/robot_api.py; v2/ch12/assembly.py(bind_failed 문구); v2/robot_server/server.py·"
               "app.py·fake_api.py; v2/ch12/sim/tcp_adapter.py·inventory_sim.py; v2/tools/v1golden_*.py(listen); v2/ch12/workers/oes_common.py"
               "(_stop_dir·StopDirError); v2/tests/test_netbind.py"),
    dict(id="D429", title="2026-11-23 장비 노트북에서 띄우기 쉽게 — 꾸러미 zip·VERSION 버전·sim 낮은 우선순위·실행 cmd 파이썬 순서·콘솔 안내 한 번",
         decision="꾸러미: python -m v2.tools.pack [--out 폴더] [--ref HEAD] — 그 커밋의 git 추적 v2 파일(git archive — 작업 폴더 변경은 담지 않고 알림만)에서 "
                  "시험(v2/tests, 골든 포함)·v1 골든 도구(v1golden_*·robot_golden_cases·make_web_golden_*)를 빼고, 맨 위 VERSION(첫 줄 '브랜치@커밋7', 전체 커밋, "
                  "만든 시각)을 넣은 zip(ch12_v2_<브랜치>_<커밋7>.zip, 기본 저장소의 상위 폴더 — 저장소 안에 만들지 않음). zip 안 경로는 윈도우 이름 규칙"
                  "(v2/common/winnames — test_repo_paths 와 같은 규칙)을 어기면 만들지 않는다. 버전 표시(app.git_version): .git 이 있으면 지금처럼, 없으면(zip 을 "
                  "푼 폴더) 맨 위 VERSION 첫 줄, 둘 다 없으면 unknown(예전에는 장비 노트북에서 'unknown'). sim 우선순위: v1 운영과 같은 PC 에서 돌므로 sim 제어 "
                  "프로그램·sim 로봇 서버는 윈도우에서 스스로 BelowNormal(SetPriorityClass — 시작 줄 뒤·워커를 띄우기 전, 자식 워커는 CreateProcess 규칙으로 "
                  "같은 우선순위를 물려받음). 실행 cmd 의 'start /belownormal /b' 는 콘솔 Ctrl+C 를 꺼서 쓰지 않는다. run_ch12_sim.cmd·"
                  "run_ch12_sim_robot_server.cmd 파이썬 순서: C:\\CH12_v2\\venv\\Scripts\\python.exe → py -3.13 → py -3.11 → PATH 의 python(CRLF). 운영 "
                  "run_ch12_v2.cmd·run_ch12_robot_server.cmd 는 그대로. 콘솔: 감시 창 준비·user32 로드됨·의도적 종료 결과 같은 안내는 콘솔 한 번·파일 INFO"
                  "(예전 say + log.warning 이라 같은 줄 + '[WARNING] 같은 줄' 두 번), 실패만 '[WARNING]' 한 번. 이미 콘솔에 찍은 경고([재시작]·[종료 거부]·"
                  "장비 연결 실패)는 파일에만 WARNING(warn_once — 콘솔 경고 처리기 건너뜀). 의도적 종료 중 S32 사건 'POWER_OFF_ONLY 의도적 종료(…) — 파워 출력만 끔' 은 파일에만(콘솔은 결과 한 줄 '의도적 종료(…) — S32 …', 웹·로컬 POWER_OFF_ONLY 명령 때는 그대로 콘솔에도). SIGTERM 의도적 종료는 감시 처리(exit_now)가 이미 했으면 원래 "
                  "shutdown 이 파워만 끄기를 다시 하지 않아 줄이 두 번 나오지 않는다.",
         reason="사용자 지시 2026-11-23(윈도우 장비 노트북 첫 sim 시험 — 띄우기 쉽게)", confirm=False,
         where="v2/tools/pack.py; v2/common/winnames.py·winproc.py; v2/ch12/app.py(git_version·VERSION_FILE·note/warn·warn_once·_exit_done·"
               "lower_priority); v2/ch12/winshell.py(warn); v2/robot_server/app.py(--sim 우선순위); v2/run_ch12_sim.cmd; "
               "v2/run_ch12_sim_robot_server.cmd; v2/tests/test_pack.py·test_shutdown.py"),
    dict(id="D430", title="2026-11-24 화면 글을 챔버K 묶음 21 과 같은 용어표로 — 묶음 16(이름표·운전자용 설명·사유·진행 단계 이름)",
         decision="장비가 화면(웹·노트북)에 보내는 글을 용어표로 통일했다(식별자·사건 message·v1 스텝 문구·공정 txt·CSV·로봇 응답·구글챗 카드는 "
                  "그대로). 용어: Rotary·Turbo·MV·RV·FV·Vent·Gate·Door·Loadlock·4Pin·Chuck·Ion Gauge·Forward·Reflected·Power Select·"
                  "Plasma Cleaning·Water·DC Power·RF Power, 한글 히터·셔터·밸브·Main 셔터·Gun1 셔터·Ar/O₂/N₂ 밸브·MFC 밸브·인터락·워치독, "
                  "값은 현재·목표·켜짐/꺼짐·열림/닫힘·연결 끊김·응답 없음, 진행은 공정·단계(블록은 레시피 편집에서만). ① 이름표: PLC 필드 142개는 "
                  "래더 이름 대신 용어표 이름(plc_labels.COIL_LABEL — 래더 이름·코일은 desc 맨 앞), PLC 버튼 label = short = 그 필드 이름(래더 "
                  "이름은 버튼 desc), 드라이버 필드 이름은 snapshot_fields.FIELD_LABEL 로 바꿔 싣는다(열·형식 그대로), 명령·상태·블록·정지 단계·"
                  "사건 이름의 괄호 설명을 뺐다, 새 eventSources(사건 출처 이름), plcHazardText 를 용어표 글로, PLC 버튼 기록 글 '켬/끔' → '켜기/"
                  "끄기', 설정(params)은 이름의 옛 말만(desc·이름의 주소 등은 다음 차례). ② FieldDef.help·Reason.help(묶음 snapshot 필드 help·"
                  "reasons[].help) — 평소 보기 필드·사유 모두 help(70자, '…니다/…세요'). ③ 사유 78개 이름은 괄호·개발 표기 없이 26자 안. "
                  "④ 진행 단계 화면 이름 step_labels.step_label(동작·인자에서 — 스텝 문구는 그대로): 스냅샷 <c>.proc.step_label, 엔진 화면 상태 "
                  "step_label, 허브 stepLabel, 사건 process/step(상세). ⑥ EXPORT_VERSION 16 — 설정 이름이 바뀌어 paramSchemaHash 도 바뀐다"
                  "(예전 해시로 저장한 설정 파일은 키가 같아 값 그대로 읽는다, 웹 CONFIG_APPLY 는 새 묶음을 받은 뒤). 새로 정한 말: Main 가스"
                  "(MAIN_n_GAS)·RF Select(SW_RF_SELECT)·표시등(*_LAMP)·로딩 센서·Loadlock 배기 n단계(LP_STEPn)·Chuck 올림/내림/중간(CW·CCW·MID)·"
                  "DC1·DC2(CH2 DC Power 두 대)·보정 목표·D/A 쓰기 값·출력 허용. 이름 길이는 챔버 구분 Loadlock·Plasma Cleaning 을 세 글자로 센다.",
         reason="사용자 지시 2026-11-24(챔버12 v2 화면 글 용어표 — 묶음 16)", confirm=False,
         where="v2/ch12/plc_labels.py·step_labels.py; v2/ch12/snapshot_fields.py(FIELD_LABEL·FIELD_HELP·BLOCK_LABEL·ENUM_LABEL); "
               "v2/ch12/commands.py(PLC_BUTTONS·HAZARD_TEXT·ROBOT_LABEL·REASON_HELP·사유); v2/common/snapshot.py·commands.py(help); "
               "v2/ch12/web_schema.py(16·eventSources); v2/ch12/process_states.py·blocks.py·blocks_expand.py·safety_rules.py·params/; "
               "v2/ch12/process_engine.py·process_runner.py·process_view.py·hub.py(step_label); v2/tests/test_web_labels.py"),
    dict(id="D431", title="2026-11-24 sim 실행 cmd — 새 cmd /k 창에서 실행(Ctrl+C 때 '일괄 작업을 끝내시겠습니까' 없음)·끝 줄 '정상 종료'",
         decision="run_ch12_sim.cmd·run_ch12_sim_robot_server.cmd 는 파이썬을 고른 뒤 start \"제목\" cmd /v:on /k \"chcp 65001 >nul & "
                  "<파이썬> -X utf8 -m … --sim %* & echo 종료 코드 !errorlevel!\" 로 새 창에 띄우고 끝난다 — 배치 작업이 아니라 Ctrl+C 때 "
                  "'일괄 작업을 끝내시겠습니까 (Y/N)?' 를 묻지 않는다. 프로그램(v2.ch12·v2.robot_server)은 종료 코드 0 으로 끝날 때 마지막 줄 "
                  "'정상 종료. 이 창을 닫아도 됩니다'. venv 선택·우선순위(프로그램이 BelowNormal)·UTF-8 은 그대로. 윈도우에서만 확인된다.",
         reason="사용자 지시 2026-11-24(⑦)", confirm=False,
         where="v2/run_ch12_sim.cmd; v2/run_ch12_sim_robot_server.cmd; v2/ch12/app.py(CLOSE_LINE); v2/robot_server/app.py; v2/tests/test_pack.py"),
    dict(id="D432", title="2026-11-27 RF 운전 상한 — 환산값은 D/A 범위로만 자르고, 넣을 수 있는 W 는 RF_OPERATING_MAX_W·PC_RF_OPERATING_MAX_W(R)",
         decision="D136('v1 과 같게')을 RF_MAX_POWER 의 이 쓰임 하나만 바꾼다. v1 은 RF W→D/A 환산값 a·W+b 를 RF_MAX_POWER(600)로 잘라 CH2 RF 는 "
                  "약 361 W, Plasma Cleaning 은 약 345 W 에서 막혔다(그보다 큰 레시피는 받아들인 뒤 목표에 닿지 못함). v2: drivers/rf.py "
                  "xform_write 는 D/A 범위(PLC_DC_POWER_MAX_W)로만 자르고, 새 설정 RF_OPERATING_MAX_W(CH2, 기본 360 W)·PC_RF_OPERATING_MAX_W"
                  "(Plasma Cleaning, 기본 340 W, 둘 다 1~RF_MAX_POWER — 규칙 RF01)을 넘는 값은 고쳐 쓰지 않고 거부한다: 레시피 시작 전 확인"
                  "(check_norm_params — RECIPE_PARAM_ERROR), 블록 레시피 검사(power_on rf_power), Plasma Cleaning 시작(E230 — 팝업은 상한, 상세는 "
                  "설정 이름), 공정 중 값 바꾸기(adjust max = 운전 상한 — ADJUST_OUT_OF_RANGE), 드라이버(start BAD_ARGS·retarget None). "
                  "보내는 W(램프·보정·유지)도 운전 상한까지 — v1 은 보정으로 목표를 넘겨 올리면 환산값 600 에서 막혔다. RF_MAX_POWER 는 전원 "
                  "정격으로 남긴다(운전 상한의 위 한도·RF Pulse 공정 중 값 바꾸기 상한 D402·RF_POWER_STOP 대기 시간 계산). 기본값은 v1 에서 실제로 "
                  "나가던 최대보다 낮아 장비 출력이 달라지지 않는다 — 상한 이하 모든 W(CH2 0~360·PC 0~340, 1 W 간격)에서 PLC D/A 코드가 v1 과 같다.",
         reason="사용자 결정 2026-11-27(R)", confirm=False,
         where="v2/ch12/drivers/rf.py(op_max·over_limit·xform_write); v2/ch12/params/rf.py·core.py; v2/ch12/recipe_check.py"
               "(rf_operating_max·pc_rf_operating_max·check_norm_params); v2/ch12/blocks.py; v2/ch12/plasma_cleaning.py(_rf_over_limit); "
               "v2/ch12/process_adjust.py; v2/tests/test_rf_limit.py·test_rf.py"),
    dict(id="D433", title="2026-11-27 RF Pulse·DC Pulse 통신 끊김 중단(S39)·재연결 뒤 끄기(S40) — v1 에 없는 새 규칙(P)",
         decision="S37 과 같은 방식: 1초 행 품질 chN.rfpulse.q·chN.dcpulse.q 가 fail(또는 링크가 끊긴 채 stale)인 시간을 세고(포트를 잡지 않은 "
                  "off 는 0), 그 챔버 공정이 그 전원의 켜기 단계(RF_PULSE_START·DC_PULSE_START)를 시작한 뒤·정지 순서 전에 "
                  "RFPULSE_COMM_LOSS_ABORT_SEC·DCPULSE_COMM_LOSS_ABORT_SEC(기본 30 s, 0~120, 0 = 지금 동작) 이상이면 경고 사건 1번 + 그 챔버 공정 "
                  "중단(RFP_COMM_LOST·DCP_COMM_LOST — 이름은 챔버K 와 같다). 기본 30 s 는 폴링 한 번 빠짐(RF Pulse 응답 한도 9 s + 판정 주기 8 s ≈ "
                  "17 s, DC Pulse 4.5 s + 5 s ≈ 10 s)보다 길다. 이 사유로 멈추면 정지 순서의 RF_PULSE_STOP·DC_PULSE_STOP 은 그 링크가 끊겨 있는 동안 "
                  "꺼짐 확인을 기다리지 않는다(process_runner._lost_skip — 예전에는 RFPULSE_OFF_DEADLINE_S 20 s 넘게 기다림) — 살아 있는 장치 끄기가 "
                  "판정 뒤 20 s 안에 나간다. S40: 공정·운전이 모두 없을 때 안전 엔진이 그 포트를 잡아(PulsePorts.claim hold — 공정이 잡으면 넘겨줌) "
                  "연결을 기다리고, 연결되면 그 전원에 끄기를 다시 보낸다(정보 사건 1번 RESIDUAL_POWER_OFF, 보낸 뒤 잡기를 푼다). 공정 중이면 아무것도 "
                  "하지 않고, 공정이 같은 전원을 잡아 연결되면 공정이 끄므로 다시 보내지 않는다. 정지 순서의 순서·공정 txt 의 v1 문구는 그대로.",
         reason="사용자 결정 2026-11-27(P)", confirm=False,
         where="v2/ch12/safety.py(PULSE_DEVS·pulse_armed·_pulse_hit·pulse_reconnect); v2/ch12/safety_rules.py(S39·S40); "
               "v2/ch12/process_runner.py(_lost_skip); v2/ch12/process_engine.py(pulse_down); v2/ch12/drivers/pulse_port.py(hold); "
               "v2/ch12/params/rfpulse.py·dcpulse.py; v2/ch12/commands.py; v2/tests/test_pulse_comm_loss.py"),
    dict(id="D434", title="2026-11-27 챔버K 와 이름·말 맞추기 — MFC_COMM_LOST·'끊김'·NAS 사본 사용하지 않음·RF_UNCOMMANDED_GRACE_SEC(N)",
         decision="① 사유 코드 MFC_COMM_LOSS 를 MFC_COMM_LOST 로(설정 키 MFC_COMM_LOSS_ABORT_SEC 는 그대로, 운전자용 설명은 챔버K 글 'MFC 와 "
                  "통신이 끊겨 공정을 멈췄습니다…'). 옛 코드는 묶음에서 지운다(챔버K 묶음 25 와 같게). ② 화면·콘솔에 나가는 글의 '두절'을 "
                  "'끊김'으로(설정 설명 MFC 재연결 간격, 안전 규칙 S8 글), 콘솔 시작 줄 'NAS 사본 끔' 을 'NAS 사본 사용하지 않음'으로. 주석·"
                  "spec 의 v1 사실 글·공정 txt 의 v1 문구는 그대로. ③ drivers/rf.py 의 고정값 UNCMD_GRACE_S(5 s)를 설정 RF_UNCOMMANDED_GRACE_SEC"
                  "(기본 5, 0~30, M·LIVE — 챔버K 와 같은 이름·이름표)로. 기본값에서 동작은 같다.",
         reason="사용자 결정 2026-11-27(N)", confirm=False,
         where="v2/ch12/commands.py; v2/ch12/safety.py·safety_rules.py; v2/ch12/params/mfc.py·rf.py; v2/ch12/app.py(_start_lines); "
               "v2/ch12/drivers/rf.py(_decode); v2/tests/test_names_like_chk.py·test_comm_loss.py"),
    dict(id="D435", title="2026-11-27 윈도우 전원 설정 경고 — 시작 때 읽기만, 덮개 닫기·절전 시간·배터리면 한 줄 + 경고 사건(W)",
         decision="절전 막기(KEEP_AWAKE — SetThreadExecutionState)는 사용자가 시킨 절전(덮개 닫기·전원 버튼)을 막지 못한다. 프로그램이 시작할 때 "
                  "윈도우 전원 설정을 읽기만 한다(powrprof PowerGetActiveScheme·PowerReadAC/DCValueIndex — 덮개 닫기 동작 AC·배터리, AC 절전 "
                  "시간 / kernel32 GetSystemPowerStatus — 지금 AC 전원인지). 덮개 닫기가 '아무것도 안 함'이 아니거나 AC 절전 시간이 '없음'이 "
                  "아니거나 배터리로 돌고 있으면 시작 줄 한 줄('[주의] 장비 노트북 전원 설정: …' — 콘솔 한 번·파일 WARNING)과 경고 사건 1번"
                  "(selfwatch power_settings, 사유 POWER_SETTINGS — 챔버K W-25 A5 와 같은 이름·글). 설정은 바꾸지 않는다. 윈도우가 아니거나 "
                  "읽지 못하면 조용히 넘어간다(챔버K 는 읽기 실패를 상세 사건으로 남김 — 챔버12 는 지시대로 조용히).",
         reason="사용자 결정 2026-11-27(W)", confirm=False,
         where="v2/ch12/keep_awake.py(PowerInfo·power_warning·check_power·windows_power); v2/ch12/app.py(start_keep_awake·power_reader); "
               "v2/ch12/commands.py(POWER_SETTINGS); v2/ch12/web_schema.py(eventKinds); v2/tests/test_power_settings.py"),
    dict(id="D436", title="2026-11-27 정상 종료 끝 표시 — 메시지 없는 POST 에 \"bye\": true(B, 챔버K W-25 C1 과 같게)",
         decision="정상 종료(Ctrl+C·SIGTERM — _teardown, 웹 연결을 멈춘 뒤)와 창 닫기(winshell on_console — 의도적 종료 뒤 남은 시간 "
                  "CONSOLE_EXIT_BUDGET_S 5 s 안에서 0.3 s 넘게 남았을 때만, 최대 1 s) 때 uplink.bye(): 메시지 없는 ingest POST 에 \"bye\": true. "
                  "웹이 이 실행의 주인 자리를 바로 비워 바로 다시 켠 실행이 409(같은 장비 ID 의 다른 실행이 연결 중)로 20 s 쯤 기다리지 않는다. "
                  "ingest POST 는 잠금 하나로 하나씩 — 끝 표시는 보내던 POST 가 끝난 뒤에 가고(잠금을 timeout 안에 못 얻으면 보내지 않음), 보낸 뒤에는 "
                  "send_once 가 POST 하지 않는다. 실패해도 종료를 늦추지 않는다(timeout = min(UPLINK_TIMEOUT_SEC, 2 s)). 웹 연결을 쓰지 않으면 보내지 않는다.",
         reason="사용자 지시 2026-11-27(B)", confirm=False,
         where="v2/ch12/uplink.py(bye·_post_lock·send_once); v2/ch12/app.py(_teardown·on_console·CONSOLE_EXIT_BUDGET_S); "
               "v2/tests/test_uplink_bye.py·fake_web.py"),
    dict(id="D437", title="2026-11-27 전원 설정을 읽지 못하면 상세 사건 1번(U, 챔버K W-25 와 같은 이름·글)",
         decision="check_power 가 윈도우 전원 설정을 읽다 예외가 나면 시작 줄·경고 없이 상세 사건 1번: selfwatch/power_settings_unread "
                  "(info, 글 '윈도우 전원 설정을 읽지 못함(<예외 이름>)'). eventKinds level detail — 평소 보기에 나오지 않는다. "
                  "출처는 챔버12 의 power_settings 와 같은 selfwatch(챔버K 는 app). 윈도우가 아니면 지금처럼 아무것도 하지 않는다. 묶음 20.",
         reason="사용자 지시 2026-11-27(U)", confirm=False,
         where="v2/ch12/keep_awake.py(check_power on_unread); v2/ch12/app.py(start_keep_awake); v2/ch12/web_schema.py(eventKinds·묶음 20); "
               "v2/tests/test_power_settings.py·test_web_schema.py(PINNED)"),
    dict(id="D438", title="2026-11-27 콘솔·화면 글에 '끔·켬·안 함·못 함'을 쓰지 않는다(C, 챔버K W-25 와 같은 말)",
         decision="콘솔 '웹 연결 끔(sim)' → '웹 연결 사용하지 않음(sim)', '주소 없음 — 연결 안 함' → '연결하지 않음'. 의도적 종료·남은 파워 "
                  "'파워(출력)만 끔' → '끄기'. 묶음 글(설정 설명·메모·이름, 키 사이 규칙, 명령 설명, 블록 글, 레시피 열 설명, 안전 규칙 글, 뺀 설정 "
                  "사유)의 '0 = 끔' → '0 = 사용하지 않음', '안 함' → '하지 않음' 등. 사건 글(RF 반사파 대기 끝 'RF 끄기', 두께 설정 경고, 히터 설정 "
                  "읽기 실패, PLC 링크 없음 '쓸 수 없음', PC 0W '확인되지 않음'). 그대로: 주석·독스트링, 공정 txt·v1 대조 시험이 묶은 v1 사유 4개"
                  "(MFC 전송 확인·안정화 중단·히터 RUN·히터 인터락), 윈도우 옵션 이름 '아무것도 안 함', v1 두께 창 '(선택 안 함)'. '~지 못함'(붙여 씀)은 "
                  "맞춤법대로라 그대로(챔버K U 글과 같음). 시험 test_wording_c.py 가 묶음 전체와 v2/ch12 문자열을 본다.",
         reason="사용자 지시 2026-11-27(C)", confirm=False,
         where="v2/ch12(app·resume·safety·safety_rules·pc_stop·plasma_cleaning·process_view·drivers/rf·heater·stm100·heater_setup·heater_profile·"
               "blocks·commands·recipe·process_steps·params/*); v2/tests/test_wording_c.py; golden web_ch12_*.json(columnDoc)"),
    dict(id="D439", title="2026-11-27 영점 대기 표시 — 챔버 상태에 '영점 대기 n s'(Z, 챔버K state.run.waitText 와 같은 뜻)",
         decision="MFC 영점 보호(zeroing_guarded)가 조건을 기다리는 동안 드라이버 zero_wait=(시작 시각, 그때 zero_epoch). "
                  "zero_wait_text() = '영점 대기 n s'(기다린 초, 내림) — 기다림이 끝나면(보냄·건너뜀·폐기 — finally) 바로 None, 대기열 폐기"
                  "(정지 — zero_epoch 가 바뀜)·종료면 기다리던 명령이 깨기 전에도 None. 공정 화면 상태: 1초 행 chN.proc.wait_text(CH1·CH2 만)·"
                  "엔진 state_dict wait_text·웹 state chambers.chN.waitText — 공정이 돌 때만(STOP 요청·정지 순서면 바로 None). 기다리지 않는 "
                  "공정은 늘 null(화면이 지금과 같음). 웹·노트북 화면은 단계 표시 옆에 보인다. 묶음 20.",
         reason="사용자 지시 2026-11-27(Z)", confirm=False,
         where="v2/ch12/drivers/mfc.py(zero_wait·zero_wait_text); drivers/mfc_ops.py(zeroing_guarded); process_view.py(wait_text); "
               "snapshot_fields.py; hub.py(waitText); web_schema.py; v2/tests/test_zero_wait_text.py"),
]

DECISIONS += [
    dict(id="D440", title="2026-12-15 RF 연속 안전장치 A~D(v1 main 3c45884) — v2 와 다른 두 곳",
         decision="v1 의 판정식·문구·설정 10개·기본값을 그대로 옮겼다. 다른 곳 ① A(요구값 상한) = min(운전 상한, max(목표×RF_FOLLOW_MAX_RATIO, "
                  "목표+RF_FOLLOW_MIN_MARGIN_W)) — v1 은 RF_MAX_POWER(600)로 잘랐지만 v2 는 보내는 W 가 운전 상한(RF_OPERATING_MAX_W, D432)까지라 "
                  "그대로면 목표 > 약 276 W 에서 상한에 닿지 않아 A 가 걸리지 않는다. ② HOLD(일시정지, 11-09 C3 — v1 에 없음) 중에는 Ref.p 대기와 "
                  "같이 A 시간을 진행하지 않는다(HOLD 는 목표를 그 순간 출력으로 고정하므로 상한·미달 판정이 뜻이 없다). 직접 모드(Plasma Cleaning·"
                  "CHAMBER_RF_CONT_DIRECT_MODE)는 v1 처럼 해당 없음. 설정은 매번 cfg 에서 읽어(v1 reload_runtime_cfg) 바꾼 값이 다음 판정부터 적용.",
         reason="사용자 지시 2026-12-15(v1 main 기준 맞추기 ■1)", confirm=False,
         where="v2/ch12/drivers/rf.py; v2/ch12/params/rf.py; v2/tests/test_rf_power_guards.py"),
    dict(id="D441", title="2026-12-15 v1 main fb7069b·13640f5·f602691·da1986e 반영 — 설정 위치·화면",
         decision="① PROCESS_POWER_SELECT_AUTO_ENABLED 는 v1 처럼 채널 값 — v2 키 CH1_·CH2_PROCESS_POWER_SELECT_AUTO_ENABLED(기본 true). v1 은 "
                  "settings.json common 구역에만 넣으면 효과 없이 받아들였지만 v2 변환 도구는 '담당 조각 없음' 오류로 알린다(PROCESS_GAS_STEP_LEVELS 와 "
                  "같은 규칙). 꺼짐 로그는 시퀀스(시작·STOP 종료 절차·블록 펼치기)마다 한 번. ② use_thickness 열(process_time 뒤)·E849 시작 거절은 "
                  "v1 그대로, v1 화면의 Process Time 자동 계산·체크박스·두께 창 체크는 Qt 화면이 없는 v2 에서 웹 레시피 편집기 몫(열 설명·검사 규칙은 "
                  "묶음으로 나감). ③ 정상 종료 절차의 RF 연속 끄기는 파워 끄기 중 가장 나중(가스 Flow Off 바로 앞) — STOP·이상 중단 정지 순서 표"
                  "(safety_rules.STOP_SEQUENCE)도 같은 순서로 바꿨다. 긴급 종료(emergency_steps)는 v1 처럼 그대로.",
         reason="사용자 지시 2026-12-15(v1 main 기준 맞추기 ■1)", confirm=False,
         where="v2/ch12/process_steps.py; v2/ch12/params/core.py; v2/ch12/recipe.py; v2/ch12/thickness.py; v2/ch12/safety_rules.py; "
               "v2/tools/convert_v1_config.py; v2/tests/test_power_select_auto.py·test_use_thickness.py·test_power_combo_rules.py"),
]

DECISIONS += [
    dict(id="D442", title="2026-12-15 공정 끝 정리 — DC1·DC2·RF 연속 끄기를 기다림(v1 cleanup 15 s), 한도 넘으면 RF ramp-down 은 그대로 둠",
         decision="cleanup_devices 가 펄스와 함께 이번 런에 쓴 DC1·DC2·RF 연속(돌고 있거나 하강 중·끄기 미확인·이번 런에 켬)에 stop 을 보내고 "
                  "결과를 v1 chamber_runtime 2-B 처럼 15 s(CLEANUP_TIMEOUT_S)까지 기다린다. 한도를 넘거나 0 W 미확인이면 v1 2-C 문구 그대로 "
                  "'⚠ 정리 중 {이름} 출력 OFF 미확인 — 장비 출력 상태 확인 필요'(MAIN 로그·chat). v1 은 한도에서 남은 끄기 task 를 취소하지만 "
                  "v2 는 RF ramp-down 을 끝까지 둔다(취소하면 하강 중인 출력이 그 값에 남는다 — PLC 가 끊겨 있으면 S38 이 돌아온 뒤 다시 끈다).",
         reason="사용자 지시 2026-12-15(■3 a)", confirm=False,
         where="v2/ch12/process_actions.py(cleanup_devices); v2/tests/test_safety_fixes.py"),
    dict(id="D443", title="2026-12-15 DC·RF 연속 SET ON 실패 → 그 스텝 실패(v1 은 목표 도달을 끝없이 기다림)",
         decision="DC1·DC2 SET ON 실패는 E701, RF 연속 SET ON 실패는 E707 로 그 스텝을 실패시킨다(정지 순서로 넘어감 — '시작 실패(사유) — 목표 "
                  "출력에 도달할 수 없음'). 취소(CANCELLED)는 실패로 보지 않는다. v1 은 SET ON 결과를 보지 않아 도달 대기가 끝나지 않았다.",
         reason="사용자 지시 2026-12-15(■3 b)", confirm=False,
         where="v2/ch12/process_actions.py(_start_failed); v2/tests/test_safety_fixes.py"),
    dict(id="D444", title="2026-12-15 worker 콜백·스레드 끝·1초 tick 예외 → INTERNAL_ERROR 사건, 시작 때 시스템 로그",
         decision="worker 의 on_done·on_event 예외는 잡아서 INTERNAL_ERROR 사건(스레드는 계속), 스레드가 오류로 끝나면 connected=False·"
                  "thread_exit 사건(INTERNAL_ERROR)·대기 중 요청은 LINK_DOWN 으로 돌려주고 그 뒤 submit 도 바로 LINK_DOWN. 1초 tick 의 묶기 시작·"
                  "tick 훅·추가 열·닫기·싱크·PLC on_tick 은 system._call 로 감싼다. 프로그램 시작(main)은 outputs/app_log.setup_app_logging 을 "
                  "먼저 부른다(시험 조립은 켜지 않음).",
         reason="사용자 지시 2026-12-15(■3 c)", confirm=False,
         where="v2/common/worker.py; v2/common/snapshot_bus.py; v2/ch12/system.py; v2/ch12/app.py; v2/ch12/outputs/app_log.py; "
               "v2/ch12/web_schema.py(eventKinds internal_error·thread_exit — 묶음 22)"),
    dict(id="D445", title="2026-12-15 웹 명령 잠금은 id 확인·기록에만, STOP·ALL STOP 은 기다리지 않음, 의도적 종료 표시는 파워를 끈 뒤 저장",
         decision="uplink 의 _cmd_lock 은 명령 id 확인(이미 처리·처리 중 중복)과 결과 기록에만 잡는다. 급한 명령(core.LOCK_FREE — PROCESS_STOP·"
                  "PC_STOP·TSP_STOP·ALL_STOP·POWER_OFF_ONLY)은 받은 스레드에서 바로 실행하고, 나머지는 명령 스레드(uplink-cmd)가 받은 순서대로. "
                  "의도적 종료는 저널에 '의도적 종료'를 메모리에만 먼저 적고(note_exit — 그 사이 쓰기가 나가도 이어가지 않게) 파워를 끈 뒤 "
                  "mark_exit 로 저장·동결한다(전: 파워 끄기 전에 저장).",
         reason="사용자 지시 2026-12-15(■3 d)", confirm=False,
         where="v2/ch12/uplink.py; v2/ch12/journal.py; v2/ch12/resume.py(intentional_exit); v2/tests/test_uplink.py; v2/tests/test_shutdown.py"),
    dict(id="D446", title="2026-12-15 재시작 판단 중 — 로봇에는 running·E205, 정지 순서를 되살리지 못하면 그 부분만 끄고 가스 닫기",
         decision="① _restart_pending 동안 그 챔버는 GET_SPUTTER_STATUS 에 running, 그 챔버를 쓰는 로봇 명령(START_SPUTTER·게이트·척 등)은 "
                  "E205 '… 불가 — CHn 재시작 뒤 이어가기 판단 중'(v1 에 없는 상태). PC 는 cleaning. ② _fallback 은 그 부분이 켤 수 있는 D/A·드라이버·"
                  "펄스(CH2 는 히터)만 끄고 가스를 닫는다(CH1·CH2 PLC 가스 밸브 Ar·O₂·N₂·Main 가스, PC 는 CH1 MFC 의 고른 채널 FLOW OFF — CH1 을 "
                  "이어갔으면 건드리지 않음). 이미 이어간 부분은 그대로. ③ 판단은 결과 뒤에 확정(이어가기는 resume_from 성공 뒤) — 그 전 예외는 run 이 "
                  "그 부분을 _fallback.",
         reason="사용자 지시 2026-12-15(■3 f·g)", confirm=False,
         where="v2/ch12/robot_base.py; v2/ch12/assembly.py; v2/ch12/pc_host.py; v2/ch12/resume.py; v2/tests/test_resume.py; v2/tests/test_safety_fixes.py"),
    dict(id="D447", title="2026-12-15 PROCESS_ADJUST 메인 남은 시간 — 펄스 파워 변경으로 나뉜 메인은 전체 남은 시간",
         decision="값 = 메인 전체 남은 시간(앞·뒤 구간 합). 변경 시점 앞(앞 구간이 돌거나 메인 전)이면 앞 구간은 그대로(변경 시점을 지킴), "
                  "뒤 구간 = 값 − 앞 구간 남은 시간 — 값이 더 짧으면 ADJUST_OUT_OF_RANGE. 뒤 구간이 돌면 그 남은 시간 = 값. 확정된 ETA 는 메인 전체 "
                  "남은 시간이 바뀐 만큼 옮긴다(아직 안 온 구간을 바꿀 때도 — 전: 지금 구간만). 메인이 끝났으면 ADJUST_NOT_APPLICABLE. 화면 값 = "
                  "메인 전체 남은 시간, 레시피 값 = 조정 전 메인 길이.",
         reason="사용자 지시 2026-12-15(■3 h)", confirm=False,
         where="v2/ch12/process_adjust.py; v2/tests/test_process_free_control.py"),
    dict(id="D448", title="2026-12-15 S32 즉시 끄기와 ramp-down 경합·끄기 결과 세기·기록 쓰기 실패 사건",
         decision="① RF ramp-down 사슬(_ramp_step·_kick_step)을 stop 때 세대(_gen)에 묶었다 — S32 rf_zero_off·파워만 끄기·새 시작이 세대를 "
                  "올리면 남은 하강 타이머가 0 W 뒤에 하강 값을 다시 쓰지 않고 옛 사슬의 끝 결과도 버린다(확인: 0 W 쓰기 재시도 사이에 89·88 … 을 "
                  "다시 썼다). ② safety.power_off_only·resume.power_off_only 는 콜백 결과를 읽어 끝남(확인)·실패·결과 없음으로 나눠 센다(전: 실패도 "
                  "'끝남') — 미확인이 있으면 S32 released 사건이 warn·이름 목록. ③ 1초 기록(Recorder)·v1 출력(RowFeed 쓰기 스레드) 쓰기 실패·큐 "
                  "가득 참을 E908(디스크 쓰기 실패 — v1 은 정의만) 사건으로: 처음 한 번, 계속되면 60 s 마다 건수와 함께, 다시 되면 write_recovered.",
         reason="사용자 지시 2026-12-15(■3 i)", confirm=False,
         where="v2/ch12/drivers/rf.py; v2/ch12/safety.py(off_ok·off_tally); v2/ch12/resume.py; v2/common/recorder.py(FailNotice); "
               "v2/ch12/outputs/base.py; v2/ch12/system.py; v2/ch12/web_schema.py(eventKinds write_failed·write_recovered — 묶음 22); "
               "v2/tests/test_safety_fixes.py"),
]

DECISIONS += [
    dict(id="D449", title="2026-12-15 로봇 서버 상태 캐시 나이 상한 ROBOT_STATUS_CACHE_MAX_AGE_S(기본 30 s, 0 = 안 씀)",
         decision="제어 프로그램에 연결할 수 없을 때 GET_SPUTTER_STATUS 를 마지막 정상 응답으로 답하는 것은 그 응답이 상한 이하일 때만 — "
                  "넘으면 캐시가 없을 때와 같은 응답 E203 '챔버 런타임 미준비'(RETRY, 상세 '{명령} 불가 — 제어 프로그램 응답 없음(재시작 중)'). "
                  "0 이면 상태 캐시를 저장·사용하지 않는다(늘 E203). 나이 = 마지막으로 정상 응답을 받은 때부터(내용이 같아도 받을 때마다 새로 — "
                  "메모리·단조 시계). 로봇 서버를 다시 켜 디스크에서 읽은 것은 저장 시각(내용이 바뀐 때)부터 — 실제보다 길게 잡혀 E203 쪽. "
                  "저장 시각이 앞날이거나 읽을 수 없으면 E203. GET_RECIPE 캐시에는 상한을 두지 않는다. 상한을 넘어 E203 으로 답하면 서버 로그 "
                  "'… -> E203 (last reply too old: age=Ns > 30s)'.",
         reason="사용자 지시 2026-12-15(■4) — 오래된 상태(예: 어제 저장된 'idle')를 로봇이 지금 상태로 믿지 않게", confirm=False,
         where="v2/robot_server/cache.py; v2/robot_server/server.py; v2/robot_server/app.py; v2/ch12/params/robot.py; "
               "v2/ch12/web_schema.py(묶음 22); v2/tests/test_robot_server.py"),
]


DECISIONS += [
    dict(id="D450", title="2026-12-17 RF 연속 ramp-down 중 start() 거부(STATE_NOT_ALLOWED — 공정 단계 E707)",
         decision="하강 중(ramping_down)에 온 start() 는 SET ON 을 보내지 않고 STATE_NOT_ALLOWED 로 거부한다 — 하강은 끝까지(0 W·SET OFF). "
                  "전: 받아서 세대만 올려 하강 사슬이 끊기고 ramping_down 이 남았다. 그 뒤 SET ON 이 실패하면 중간 출력·SET 래치가 남고 "
                  "stop() 은 'ramping_down 이고 running 아님'이라 바로 돌아왔다. 공정의 RF 켜기 단계는 거부 사유로 E707 실패(_start_failed).",
         reason="사용자 지시 2026-12-17(결함 1)", confirm=False,
         where="v2/ch12/drivers/rf.py; v2/tests/test_verify_fixes.py"),
    dict(id="D451", title="2026-12-17 RF retarget 은 켜진 REF 감시를 끄지 않음·Ref.p 대기 중 retarget 거부",
         decision="retarget 은 ref_armed 를 다시 계산하지 않고 '이미 켜졌으면 그대로, 아니면 start() 와 같은 조건'으로. 전: MAINTAINING 중 "
                  "목표를 Blind 임계(70 W) 위로 올리면 False 로 바뀌어 REF 감시·목표 도달 뒤 비율 한계(B)가 런 끝까지 꺼졌다(Blind 단계는 "
                  "시작 때만 지나간다). Ref.p 안정화 대기(REF_P_WAITING) 중 retarget 은 None(거부) — 공정 중 값 바꾸기는 바꾸기 전에 "
                  "ADJUST_NOT_APPLICABLE('RF Ref.p(반사파) 안정화 대기 중 — 대기가 끝난 뒤 다시')로 거부한다(받으면 '예약'으로만 남았다).",
         reason="사용자 지시 2026-12-17(결함 2)", confirm=False,
         where="v2/ch12/drivers/rf.py; v2/ch12/process_adjust.py(_live_busy); v2/tests/test_verify_fixes.py"),
    dict(id="D452", title="2026-12-17 uplink — 정지류가 큐에서 기다리던 같은 대상 시작류를 대신함(STOP_SUPERSEDED)·멈출 때 남은 명령 CANCELLED",
         decision="정지류(STOP·ALL STOP·파워만 끄기)는 받은 스레드에서 바로, 나머지는 명령 스레드 큐 — 그래서 먼저 받은 START 가 STOP 뒤에 "
                  "실행될 수 있었다. 이제 정지류를 실행하기 전에 큐에서 기다리던 같은 대상의 시작류(PROCESS_START·PROCESS_RESUME = 그 ch, "
                  "PC_START = PC_STOP, TSP_START = TSP_STOP, ALL STOP·파워만 끄기 = 전부)를 빼 실행하지 않고 cmd_result 거부 "
                  "STOP_SUPERSEDED('뒤에 받은 {정지} 를 먼저 실행 — 이 명령은 실행하지 않음')로 끝낸다. 명령 스레드가 꺼낸 직후 온 정지도 "
                  "실행 직전에 다시 본다(꺼낼 때 정지 번호). 실행을 시작한 명령은 그대로(그 뒤 정지가 멈춘다). 이미 처리한 id 로 다시 온 STOP·"
                  "만료된 STOP 은 실행하지 않으므로 큐를 건드리지 않는다. 같은 id 가 다시 오면 같은 결과. uplink 를 멈출 때 큐에 남은 명령과 "
                  "멈추는 중에 온 명령은 실행하지 않고 CANCELLED('웹 연결 종료(프로그램 종료) — 실행하지 않음') — 웹 연결이 끝난 뒤라 보관함에 "
                  "바로 넣어 다음 시작 때 올린다. 사유 STOP_SUPERSEDED 를 더해 웹 묶음 23.",
         reason="사용자 지시 2026-12-17(결함 3)", confirm=False,
         where="v2/ch12/uplink.py; v2/ch12/commands.py(STOP_SUPERSEDED·CANCELLED 설명); v2/ch12/web_schema.py(묶음 23); v2/tests/test_uplink.py"),
    dict(id="D453", title="2026-12-17 worker — 예외 처리 안의 입력 비우기 오류는 끊고 재연결·실행 중 요청은 늘 결과·상시 worker 다시 시작",
         decision="무응답·드라이버 오류·취소 뒤 입력 비우기(reset_input)가 TransportError 를 내면 끊고 재연결(_disconnect) — 전: except 절 "
                  "밖으로 나가 스레드가 죽고 실행 중 요청의 결과(_finish)가 영영 오지 않았다. 본문이 그 밖의 예상 못 한 오류로 끝나도 실행 "
                  "중이던 요청은 LINK_DOWN 결과를 받는다. 상시 worker(PLC·MFC·IG·STM·TSP — system 이 restart_on_crash)는 본문이 오류로 "
                  "끝날 때마다 thread_exit error 사건(INTERNAL_ERROR, 'n번째 — Ns 뒤 연결부터 다시 시작')을 내고 백오프(재연결 시작·최대 "
                  "간격 — 최대 간격 이상 잘 돌다 난 오류면 처음부터) 뒤 연결부터 다시 시작한다. 그 사이 요청은 LINK_DOWN. "
                  "펄스 포트 등은 전처럼 죽은 worker(D454).",
         reason="사용자 지시 2026-12-17(결함 4)", confirm=False,
         where="v2/common/worker.py(_reset_input·_body·_run); v2/ch12/system.py; v2/tests/test_verify_fixes.py"),
    dict(id="D454", title="2026-12-17 죽은 worker 는 not_before 요청을 그 시각에 LINK_DOWN·큐는 더 이른 not_before 가 오면 기다릴 시각을 다시",
         decision="다시 시작하지 않는 worker 의 본문이 오류로 끝나면 포트를 닫고, 스레드는 stop 까지 남아 남은·새 요청을 LINK_DOWN 으로 "
                  "돌려준다 — not_before 가 있으면 그 시각에(없으면 submit 에서 바로). 전: 바로 돌려줘 RF 정지 램프 타이머·ZeroThenOff "
                  "0 W 재시도가 시계가 가지 않은 채 동기 재귀(RecursionError)로 끊겨 출력 OFF 미확인 경고(output_off_unconfirmed·"
                  "power_off_failed)가 나가지 않았다. 지금은 시각대로 다시 시도하다 POWER_OFF_ZERO_DEADLINE_S 뒤 경고. 같이 고침: "
                  "ClockQueue.get 이 기다리는 동안 다른 스레드가 더 이른 not_before 항목을 넣으면 깨어 기다릴 시각을 다시 정한다 — 전에는 "
                  "실제 시계 최대 1 s, 가상 시계는 다른 참가자의 다음 시각까지 늦게 꺼냈다. 죽은 worker 의 running 은 False.",
         reason="사용자 지시 2026-12-17(결함 5)", confirm=False,
         where="v2/common/worker.py(submit·_dead_loop); v2/common/clock.py(ClockQueue.get); v2/tests/test_verify_fixes.py; "
               "v2/tests/test_safety_fixes.py"),
    dict(id="D455", title="2026-12-17 INTERNAL_ERROR 사건 60 s 묶음·1초 행 끊김을 S37 처럼",
         decision="내부 오류 사건(code INTERNAL_ERROR — system._call·장비 worker 콜백·안전·명령 처리)은 system._log 에서 같은 곳(출처·종류 + "
                  "worker 콜백 자리 key·안전 규칙)·같은 예외 종류별로 첫 번째만 바로 내고, 그 뒤는 60 s(INTERNAL_ERROR_EVERY_S) 묶음 — "
                  "묶음 시간 안의 것은 세기만 하고 지나면 '같은 오류 N건 더(지난 60 s 묶음) — 마지막: …' 한 번(recorder FailNotice 방식, "
                  "ErrorThrottle). 1초 tick 이 남은 건수를 낸다(오류가 멈춰도). 셈(internal_errors)은 모두. 작업 스레드 끝(thread_exit)은 "
                  "묶지 않는다(D453 — 매번). 전: 1초 tick 의 같은 예외가 매초 error 사건으로 쌓였다. "
                  "1초 행 끊김: 행 닫기 오류로 행이 만들어지지 않으면 on_row 가 불리지 않아 S37 이 통신 끊김을 셀 수 없었다 — TickLoop 가 "
                  "on_no_row 를 부르고 안전 규칙이 마지막 행부터의 시간을 세어 S37 한도(PLC_COMM_LOSS_ABORT_SEC·MFC_COMM_LOSS_ABORT_SEC "
                  "중 작은 것, 0 은 빼고 — 둘 다 0 이면 끔) 이상이면 S37 판정 구간(전원 켜기 단계 뒤·정지 순서 전)의 챔버 공정·PC 를 경고 "
                  "사건 1번(S37 TICK_ROW_LOST) + abort(TICK_ROW_LOST). 사유 TICK_ROW_LOST('1초 기록 행 끊김')를 더해 웹 묶음 23.",
         reason="사용자 지시 2026-12-17(결함 6)", confirm=False,
         where="v2/common/recorder.py(ErrorThrottle); v2/ch12/system.py(_log·_flush_errors·_no_row); v2/common/snapshot_bus.py(on_no_row); "
               "v2/ch12/safety.py(on_missing_row); v2/common/worker.py(WorkerEvent.key); v2/ch12/commands.py(TICK_ROW_LOST); "
               "v2/ch12/web_schema.py(묶음 23); v2/tests/test_verify_fixes.py"),
    dict(id="D456", title="2026-12-17 E908 — 공정·PC·TSP·로봇 기록 writer 연결·v1 형식 출력이 삼키는 쓰기 실패도 notice",
         decision="system.watch_writer(writer, 'outputs') 로 공정 로그·CSV(proc-chN — ProcessEngine), Plasma Cleaning 로그(pc-runlog), "
                  "TSP 로그·Robot CSV(조립에서는 v1 출력 writer 와 같음 — 따로 만들면 그것) 의 쓰기 실패도 write_failed(E908 — 처음·계속 60 s "
                  "마다)·write_recovered 사건으로. 전: 1초 기록·v1 출력 writer 만 붙어 있었다. 출력 함수가 안에서 삼키는 실패는 "
                  "QueueWriter.notice_for(출력 이름)의 FailNotice 로 — 출력마다 따로 센다(같은 writer 의 다른 출력 성공이 '다시 됨'이 되지 "
                  "않게), 알림은 그 writer 의 notify 로: PLC 코일 CSV·MFC 상태 CSV·장비 응답 시간 CSV 는 매 행 로그 대신(v1 은 매 행 "
                  "'write failed (ignored)' 등), 두께·히터 CSV 는 v1 경고 1회와 별도로, 공정 로그는 긴급 보관 파일은 그대로 쓰되 화면 줄은 "
                  "실패 구간의 처음 한 번, selfwatch 덤프 실패·PC 로그 줄 쓰기 실패(전: 조용히 삼킴)도.",
         reason="사용자 지시 2026-12-17(결함 7)", confirm=False,
         where="v2/ch12/system.py(watch_writer); v2/ch12/outputs/base.py(notice_for·Owned.fail_notice); v2/ch12/outputs/*.py; "
               "v2/ch12/pc_log.py; v2/ch12/process_engine.py; v2/ch12/plasma_cleaning.py; v2/ch12/tsp_engine.py; v2/ch12/assembly.py; "
               "v2/tests/test_verify_fixes.py"),
    dict(id="D457", title="2026-12-17 히터 종료 결과를 on_done(ok) 로 — '인자 없음 = 성공' 규칙 없앰",
         decision="HeaterEngine.shutdown 의 on_done 에 성공 여부를 넘긴다: RUN 이 아니었으면(끌 것 없음) 또는 RUN=0 쓰기 성공이면 True, "
                  "RUN 인데 링크 없음·쓰기 막힘·쓰기 실패면 False. safety.off_ok 는 bool 하나를 그대로 읽고, 인자가 없으면 결과를 모르는 "
                  "것이니 미확인(False). 전: shutdown 이 실패도 인자 없이 불렀고 off_ok 가 '인자 없음 = 성공'이라 파워만 끄기(S32·"
                  "resume.power_off_only)가 히터를 '끝남'으로 셌다. 공정 흐름용 heater_off·after_row 의 on_done(완료 알림)은 그대로.",
         reason="사용자 지시 2026-12-17(결함 8)", confirm=False,
         where="v2/ch12/heater_commands.py(shutdown); v2/ch12/safety.py(off_ok); v2/tests/test_verify_fixes.py; "
               "v2/tests/test_safety_fixes.py; v2/tests/test_inv_heat.py"),
    dict(id="D458", title="2026-12-17 재시작 판단 오류 — 부분별 _fallback 을 따로 감싸고 실패한 부분은 새 시작을 계속 막음",
         decision="ResumeManager._fallback 을 부분마다 try 로 감싼다(_fallback_now) — 한 부분의 비상 끄기·run_end 오류가 다른 부분 정리를 "
                  "막지 않는다. 정리 자체가 실패한 부분(failed)은 판단 기록 result=fallback_failed·error, internal_error 사건(error, "
                  "INTERNAL_ERROR — '새 시작을 막아 둡니다. 장비 출력을 확인한 뒤 프로그램을 다시 켜십시오')과 run_end(정리 실패)를 내고, "
                  "run 끝에서 엔진 _restart_pending 을 그대로 두며(새 시작 RESTART_PENDING 거부) 저널도 풀지 않는다(다음 시작이 다시 판단). "
                  "PC 정지 순서 오류 뒤의 비상 끄기도 같게. 전: 판단 오류 처리의 _fallback 이 예외면 남은 부분은 정리 없이 넘어가고 "
                  "finally 가 모든 엔진의 _restart_pending 을 풀어 새 시작을 받았다.",
         reason="사용자 지시 2026-12-17(결함 9)", confirm=False,
         where="v2/ch12/resume.py(run·_fallback·_part_failed·_stop_pc); v2/tests/test_verify_fixes.py"),
    dict(id="D459", title="2026-12-17 power_on 블록 설명을 실제 켜는 순서(RF 연속 먼저)로",
         decision="blocks.py power_on 의 펼친 스텝 설명을 process_steps.power_on_steps(v1 main fb7069b) 순서로: [RF Pulse 없으면 "
                  "SW_POWER_SELECT OFF] RF_POWER_SET(목표 도달까지) → DC_POWER_SET → DC2_POWER_SET → DC_PULSE_START → [CH2 SW_POWER_SELECT "
                  "ON] RF_PULSE_START, 병렬은 DC1·RF Pulse 만. 웹 묶음 23 의 블록 글이 바뀐다(이력에 적음, PINNED·골든 갱신). 시험이 "
                  "설명의 단계 순서와 power_on_steps 의 순서를 맞춰 본다.",
         reason="사용자 지시 2026-12-17(결함 10)", confirm=False,
         where="v2/ch12/blocks.py; v2/ch12/web_schema.py; v2/tests/golden/web_ch12_*.json; v2/tests/test_verify_fixes.py"),
]
