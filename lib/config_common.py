# lib/config_common.py


import sys
from pathlib import Path


def _exe_base_dir() -> Path:
    """폴백 로그 뿌리의 기준 디렉터리.
    관리자 권한 바로가기의 '시작 위치'가 비면 cwd 가 System32 가 되므로 cwd 를 쓰지 않는다."""
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent
    return Path(__file__).resolve().parents[1]


# =========================================================
# Local fallback paths
# - 폴더는 실제 write 시점에만 생성되도록, 여기서는 Path만 정의
# =========================================================
LOCAL_FALLBACK_ROOT = _exe_base_dir() / "Logs_LocalFallback"

LOCAL_FALLBACK_CH1_DIR = LOCAL_FALLBACK_ROOT / "CH1"
LOCAL_FALLBACK_CH2_DIR = LOCAL_FALLBACK_ROOT / "CH2"
LOCAL_FALLBACK_SERVER_DIR = LOCAL_FALLBACK_ROOT / "Server"
PLC_COIL_LOG_LOCAL_DIR = LOCAL_FALLBACK_ROOT / "PLC_Coil"
LOCAL_FALLBACK_PC_DIR      = LOCAL_FALLBACK_ROOT / "Plasma_Cleaning"
LOCAL_FALLBACK_TSP_DIR     = LOCAL_FALLBACK_ROOT / "TSP"
LOCAL_FALLBACK_ERROR_DIR   = LOCAL_FALLBACK_ROOT / "ERROR"
LOCAL_FALLBACK_DUMP_DIR    = LOCAL_FALLBACK_ROOT / "RUNTIME_DUMP"
LOCAL_FALLBACK_RGA_DIR     = LOCAL_FALLBACK_ROOT / "RGA"
LOCAL_FALLBACK_SYSTEM_DIR  = LOCAL_FALLBACK_ROOT / "SYSTEM"


# === 외부 제어 호스트 서버 설정 ===
HOST_SERVER_HOST = "0.0.0.0"   # 로컬만 쓰면 "127.0.0.1"
HOST_SERVER_PORT = 50070       # 방화벽 인바운드 허용 필요

# === 재고관리 웹앱(Gun Target 자동 불러오기) API ===
# 재고 웹앱이 서브도메인(inventory.vanam.synology.me) →
# 경로기반(vanam.synology.me/inventory)으로 변경됨.
# 이 변수를 선언해 두어야 settings.json "common" 섹션에서 오버라이드 가능.
INVENTORY_API_URL = "https://vanam.synology.me/inventory/api/chamber-slots"

# === 내부 브릿지(메인 공정 프로그램 ↔ 로봇 서버 프록시) 설정 ===
# - 메인 공정 프로그램이 로봇 서버에게 제공하는 "로컬 전용" Host(IPC) 포트
# - 반드시 127.0.0.1 로 고정(외부 접근 차단)
# PROCESS_HOST_HOST = "127.0.0.1"
# PROCESS_HOST_PORT = 50071

# # (추천) 로봇 서버(프록시) → 공정 프로그램(업스트림) 요청 타임아웃
# PROCESS_HOST_CONNECT_TIMEOUT_S = 5.0

# # ✅ 상태 전용(짧게): GET_SPUTTER_STATUS 같은 폴링
# PROCESS_HOST_STATUS_REQUEST_TIMEOUT_S = 5.0

# # ✅ 명령 전용(길게): CHUCK_UP 같이 오래 걸리는 동작
# PROCESS_HOST_CMD_REQUEST_TIMEOUT_S = 900.0

# ===== TCP 유휴재연결(초) =====
IG_INACTIVITY_REOPEN_S  = 0   # 0 → 사용 안함
MFC_INACTIVITY_REOPEN_S = 0
TSP_INACTIVITY_REOPEN_S = 0
DCP_INACTIVITY_REOPEN_S = 0   # dc_pulse가 TCP-Serial이면 동일 적용
RFP_INACTIVITY_REOPEN_S = 0

# ===== TCP Keepalive 사용 여부(대부분 False 권장: Inactivity와 충돌 방지) =====
IG_TCP_KEEPALIVE  = False
MFC_TCP_KEEPALIVE = False
TSP_TCP_KEEPALIVE = False
DCP_TCP_KEEPALIVE = False
RFP_TCP_KEEPALIVE = False

# === 디버그 프린트 여부 ===
DEBUG_PRINT = False

# ===== 종료 시퀀스 대기 정책 =====
SHUTDOWN_STEP_TIMEOUT_MS = 2500   # 각 종료 스텝의 '확인 대기' 최대 시간
SHUTDOWN_STEP_GAP_MS     = 500    # 종료 스텝 간 최소 간격(물리 반영 시간)

# ===== 공통 통신 타이밍/타임아웃 =====
ACK_TIMEOUT_MS         = 2000
QUERY_TIMEOUT_MS       = 4500
RECV_FRAME_TIMEOUT_MS  = 4000
CMD_GAP_MS             = 1500
POST_WRITE_DELAY_MS    = 1500
ACK_FOLLOWUP_GRACE_MS  = 500


# ======================================================================
# RGA (외부 프로그램 실행 + CSV 저장)
# ======================================================================
# ✅ RGA worker 실행/응답 타임아웃(초) - 요청대로 1분
RGA_WORKER_TIMEOUT_S = 60.0

# ✅ RGA 재시도 예산 (device/rga.py 가 호출 시점에 읽는다)
RGA_MAX_ATTEMPTS = 3          # 워커 실행 총 시도 횟수 (최소 1)
RGA_RETRY_DELAY_S = 1.0       # 실패 후 재시도 전 대기(초)


def rga_step_timeout_ms() -> int:
    """RGA_SCAN 스텝이 RGA_OK 토큰을 기다리는 예산(ms).

    = 시도횟수 x 워커 timeout + 재시도 대기 + 5초 여유.
    ⚠ 모듈 전역을 import 시점에 고정하면 settings.json 오버라이드가 반영되지 않으므로,
      호출 시점에 sys.modules 의 현재 속성으로 읽어 계산한다(DEC-033).
    """
    import sys as _sys
    _m = _sys.modules[__name__]
    try:
        n = max(1, int(getattr(_m, "RGA_MAX_ATTEMPTS", 3)))
    except Exception:
        n = 3
    try:
        t = float(getattr(_m, "RGA_WORKER_TIMEOUT_S", 60.0))
    except Exception:
        t = 60.0
    try:
        d = max(0.0, float(getattr(_m, "RGA_RETRY_DELAY_S", 1.0)))
    except Exception:
        d = 1.0
    return int(n * t * 1000 + (n - 1) * d * 1000 + 5000)


# ⚠ 호환용 상수 — 새 코드에서 import 하지 말 것(rga_step_timeout_ms() 를 쓴다).
RGA_STEP_TIMEOUT_MS = int(RGA_WORKER_TIMEOUT_S * 1000) + 5_000

# 채널별 CSV 기본 저장 경로(필요 시 main에서 ch를 선택해 사용)
RGA_XLSX_PATH = {
    "ch1": r"G:\공유 드라이브\VanaM_Sputter\RGA\Ch.1\RGA_spectrums.csv",
    "ch2": r"G:\공유 드라이브\VanaM_Sputter\RGA\Ch.2\RGA_spectrums.csv",
}
RGA_XLSX_SHEET = "Histogram"

# ✅ chamber_runtime.py가 찾는 키는 RGA_CSV_PATH라서 호환 키 추가
#    (dict 형태 허용: ch1/ch2에서 꺼내 쓰게 chamber_runtime에서 처리)
RGA_CSV_PATH = RGA_XLSX_PATH

# (선택) RGA 장비 LAN 접근 정보(외부 앱이 아닌 직접 접근 시 사용)
RGA_NET = {
    "ch1": {"ip": "192.168.1.20", "user": "admin", "password": "admin"},
    "ch2": {"ip": "192.168.1.21", "user": "admin", "password": "admin"},
}


# ======================================================================
# IG (공통 상수; 포트는 채널 파일에서 오버라이드)
# ======================================================================
IG_TCP_HOST = "192.168.1.50"              # IG TCP Host (MOXA/NPort)
IG_TX_EOL   = b"\r"                       # IG 명령 EOL (기본 CR)
IG_SKIP_ECHO = True                       # 장비가 보낸 에코라인을 응답에서 무시

IG_CONNECT_TIMEOUT_S = 3.0                # TCP connect 타임아웃(초)
IG_TIMEOUT_MS = 3000                      # 명령 1회 응답 타임아웃(ms)
IG_GAP_MS = 1000                          # 명령 간 최소 간격(ms)

IG_POLLING_INTERVAL_MS = 10_000           # RDI 폴링 기본 주기(ms)
IG_WATCHDOG_INTERVAL_MS = 2_000           # 연결 상태 체크 주기(ms)
IG_RECONNECT_BACKOFF_START_MS = 1000      # 재연결 backoff 시작(ms)
IG_RECONNECT_BACKOFF_MAX_MS = 20_000      # 재연결 backoff 최대(ms)

IG_WAIT_TIMEOUT = 600                     # base pressure 대기 총 한도(초)
IG_REIGNITE_MAX_ATTEMPTS = 3              # "IG OFF" 자동 재점등 최대 횟수
IG_REIGNITE_BACKOFF_MS = [2000, 5000, 10000]  # 재점등 실패 시 backoff(ms)

IG_DRAIN_TIMEOUT_S = 2.0                  # ★ writer.drain() 최대 대기(초) (멈춤 방지)

IG_FIRST_READ_DELAY_MS = 5000             # (선택) SIG 1 후 첫 RDI 전 대기(ms)

# 스퍼터 공정(CH1·CH2) base 대기 — Plasma Cleaning(PC_DEFAULT_IG_INTERVAL_MS)·TSP 는 쓰지 않는다
#  ⚠ 챔버는 채널 설정(config_ch1/ch2)을 읽는다 — settings.json 은 "ch1"/"ch2" 구역에 넣어야 적용됨
PROCESS_IG_POLL_INTERVAL_MS = 1000        # 스퍼터 base 대기 RDI 주기(ms) — 도달 전 폴링과 유지 측정 모두. IG_POLLING_INTERVAL_MS 와 별개
PROCESS_BASE_PRESSURE_HOLD_S = 20.0       # 목표 도달 뒤 IG 를 켠 채 계속 읽는 시간(초). 마지막 값이 Base Pressure. 0 이하 = 유지 측정 없음(예전 동작)

# IG 수동 ON/OFF·실시간 압력(IgPanel, controller/ig_manual_service.py) — common 키(서비스가 config_common 을 직접 읽음)
#  공정·Plasma Cleaning·TSP 가 IG 를 쓰려 하면 수동은 스스로 끄고(SIG 0) 연결을 닫아 넘겨준다
IG_MANUAL_ENABLED = True                  # False = 수동 서비스·패널을 만들지 않음
IG_MANUAL_POLL_INTERVAL_MS = 1000         # 수동 ON 중 RDI 주기(ms)
IG_MANUAL_REQUIRE_MAIN_VALVE = True       # ON 조건·ON 중 감시: Main Valve 열림(M_V_{ch}_SW AND M_V_{ch}_인터락)
IG_MANUAL_GUARD_PERIOD_S = 5.0            # ON 중 Main Valve 재확인 주기(초). 닫힘이거나 PLC 읽기 3회 연속 실패면 자동 OFF
IG_MANUAL_NO_REPLY_OFF_S = 30.0           # 무응답이 이만큼 이어지면 SIG 0 을 보내고 '통신 끊김 — OFF 미확인'. 공정 사용 중 표시 압력의 '오래된 값' 기준도 같음
IG_MANUAL_YIELD_TIMEOUT_S = 2.5           # 공정 쪽이 연결할 때 수동이 비켜 주는 상한(초). 넘기면 TCP 강제 종료 후 넘김
                                          #  ⚠ Plasma Cleaning 프리플라이트 IG connect 한도(PC_PREFLIGHT_DEVICE_CONNECT_TIMEOUT_S=3초)보다 작아야 함


# ======================================================================
# RF Power 보정 및 제어 설정(공통)
# ======================================================================
RF_MAX_POWER = 600
RF_RAMP_STEP = 1.0
RF_MAINTAIN_STEP = 0.1
RF_TOLERANCE_POWER = 1

# forward power 저출력 감시 파라미터 (UI에서 조정 가능)
RF_LOW_POWER_THRESH_W = 1.0      # 이 W 이하이면 '너무 낮다'로 판단
RF_LOW_POWER_COUNT_MAX_N = 3     # 연속 허용 횟수

# Reflected power 감시 (RF Continuous, rf_power.py)
RF_REFLECTED_THRESHOLD_W    = 20.0   # 이 W 초과 시 REF_P_WAITING 진입
RF_REFLECTED_WAIT_TIMEOUT_S = 60.0   # REF_P_WAITING 최대 대기(s)

# Blind ramp-up (FWD 임계값 도달 전까지 REF.p 감시 OFF)
RF_BLIND_RAMP_FWD_THRESHOLD_W = 70.0   # 0 또는 target_power 이상이면 기능 OFF
RF_BLIND_RAMP_SETTLE_S        = 60.0  # 임계값 도달 후 안정화 대기(s)
RF_BLIND_SETTLE_EARLY_EXIT_REF_W = 1.0    # 안정화 중 REF.p가 이 값 이하면 조기 종료 (0이면 OFF)
RF_BLIND_RAMP_REACH_TIMEOUT_S = 150.0   # FWD가 임계값 도달 못한 채 blind ramp가 이 시간 넘기면 실패 처리(0이면 OFF)

# RF 연속 안전장치(rf_power.py, direct_mode 아닌 경로만) — 각각 False 면 예전 동작(2026-11-27 CH2 SiN_90W 사고)
# A. 요구값 상한 = min(RF_MAX_POWER, max(목표 × RATIO, 목표 + MARGIN)). 상한에 닿은 채 FWD < 목표 − 허용오차 가 WAIT 초 연속이면 실패
RF_FOLLOW_GUARD_ENABLED = True
RF_FOLLOW_MAX_RATIO = 1.3
RF_FOLLOW_MIN_MARGIN_W = 10.0
RF_FOLLOW_WAIT_S = 60.0
# B. 목표 도달 뒤 REF 한계 = min(RF_REFLECTED_THRESHOLD_W, max(목표 × RATIO, MIN_W)) — 도달 전은 RF_REFLECTED_THRESHOLD_W 그대로
RF_REF_RATIO_GUARD_ENABLED = True
RF_REF_RATIO_AFTER_REACH = 0.30
RF_REF_RATIO_MIN_W = 5.0
# C. Blind ramp 도달 = FWD ≥ RF_BLIND_RAMP_FWD_THRESHOLD_W 가 N회 연속(N ≤ 1 이면 1회 — 예전과 같음)
RF_BLIND_REACH_CONSEC_ENABLED = True
RF_BLIND_REACH_CONSEC_N = 3
# D. ramp-down 시작값을 실제 출력(최근 FWD) 기준으로 — 출력 없음이면 ramp 없이 0 W 확인 후 SET OFF
RF_RAMPDOWN_FROM_ACTUAL_ENABLED = True


# 보정계수
RF_PARAM_WATT_TO_DAC = 6.79
RF_OFFSET_WATT_TO_DAC = 6.93
RF_PARAM_ADC_TO_WATT = 0.0236431
RF_OFFSET_ADC_TO_WATT = -1.3362
RF_WATT_PER_VOLT = 63.49


# ======================================================================
# DC Power 보정 및 제어 설정(공통)
# ======================================================================
DC_MAX_POWER = 1000
DC_INTERVAL_MS = 5000
DC_RAMP_STEP = 5
DC_MAINTAIN_STEP = 1
DC_TOLERANCE_POWER = 1

# 저전력/저전류 감시 파라미터 (UI에서 조정 가능)
DC_LOW_W_THRESH = 1.0               # W 이하이면 '사실상 0W'로 간주
DC_LOW_STREAK_N = 3                 # 연속 N회 기준
DC_LOW_CURRENT_THRESH_A = 0.05      # A 이하를 "전류 거의 0"으로 간주
DC_LOW_CURRENT_STREAK_N = 3         # 연속 N회 기준
DC_LOW_CURRENT_LOWP_MAX_W    = 50.0   # 설정 파워가 이 값 이하이면 아래 기준을 쓴다 (0 이하 = 기능 끔, 항상 기존 기준)
DC_LOW_CURRENT_LOWP_THRESH_A = 0.01   # 저파워 구간의 저전류 기준 (A)
DC_WATT_DEADBAND = 0.5              # 연속 전송 억제 데드밴드(W) (init 기본값과 통일)

# --- DC 과전류 인터락 (DC Pulse / DC Power 공용) ---
#  세트포인트 전력 기준 전류 상한(lib/power_limits.py). 2026-09-19 CH2 DC Pulse 190W 설정에
#  ON 직후 2.71A(정상 대비 약 5배) → 타겟 파손이 근거.
#  ENABLE 과 ENABLE_CONT 를 나눈 이유: DC Power/DC2 의 전류는 PLC_DC_I_SCALE(미검증) 을
#  거치므로 별도로 끌 수 있게 분리.
#  ★ settings.json common 단일 출처 — 드라이버(dc_pulse/dc_power)가 config_common 에서 직접 읽음
#    (config_ch1/ch2 는 import 시점 복사본이라 common 변경이 전파되지 않으므로 채널 값은 쓰지 않는다)
DC_OVERCURRENT_ENABLE       = True    # DC Pulse 쪽 인터락 사용
DC_OVERCURRENT_ENABLE_CONT  = True    # DC Power/DC2(PLC 경유) 쪽 인터락 사용
DC_OVERCURRENT_P1_W         = 300.0   # 이 전력 이하는 I1 고정
DC_OVERCURRENT_I1_A         = 1.0
DC_OVERCURRENT_P2_W         = 600.0
DC_OVERCURRENT_I2_A         = 2.0
DC_OVERCURRENT_STREAK_N     = 1       # 연속 N회 초과 시 차단 (1=즉시)
DC_OVERCURRENT_EXTRAPOLATE  = True    # False 면 P2 이상에서 I2 로 클램프
DC_OVERCURRENT_ARM_ON_START   = True   # OUTPUT_ON 직후 활성화 대기(DCP_ACTIVATION_CHECK_DELAY_S) 중에도 과전류 감시
DC_OVERCURRENT_ARM_INTERVAL_S = 0.5    # 그 구간의 확인 주기 (초)

# 보정계수
DC_PARAM_WATT_TO_DAC = 4.0835
DC_OFFSET_WATT_TO_DAC = 5.275
DC_PARAM_ADC_TO_VOLT = 0.076112
DC_OFFSET_ADC_TO_VOLT = -6.8453
DC_PARAM_ADC_TO_AMP  = 0.000150567
DC_OFFSET_ADC_TO_AMP = -0.003118


# ======================================================================
# OES
# ======================================================================
OES_AVG_COUNT = 3
OES_PLOT_MIN_INTERVAL_S = 0.5   # OES 그래프 최소 갱신 간격(초). 이내 연속 수신은 건너뛴다(루프 부하 방지)
OES_LOCAL_DIR = r"C:\VanaM_Logs\OES"   # OES 측정 CSV 저장 폴더(아래 CH1·CH2). NAS 복사는 LOG_SYNC_PAIRS 의 OES 쌍(log_sync)


# ======================================================================
# MFC (공통; 포트는 채널 파일에서 오버라이드)
# ======================================================================
MFC_TCP_HOST = "192.168.1.50"
MFC_TCP_PORT = 4003               # ✅ 기본값(채널 파일에서 오버라이드)

MFC_TX_EOL   = b"\r"
MFC_SKIP_ECHO = True
MFC_CONNECT_TIMEOUT_S = 3.0
MFC_DRAIN_TIMEOUT_S = 2.0          # ✅ writer.drain() 최대 대기(초) (멈춤 방지)

FLOW_ERROR_TOLERANCE = 0.05
FLOW_ERROR_MAX_COUNT = 3

MFC_POST_OPEN_QUIET_MS = 800
MFC_ALLOW_NO_REPLY_DRAIN_MS = 80
MFC_FIRST_CMD_EXTRA_TIMEOUT_MS = 2000
MFC_ZEROING_GAP_MS = 1000          # ✅ MFC_ZEROING 후 대기(ms). 기본은 GAP과 동일하게 유지

MFC_POLLING_INTERVAL_MS       = 3000
MFC_STABILIZATION_INTERVAL_MS = 1000
MFC_WATCHDOG_INTERVAL_MS      = 1500

MFC_RECONNECT_BACKOFF_START_MS = 1000
MFC_RECONNECT_BACKOFF_MAX_MS   = 20_000

MFC_TIMEOUT   = 2000
MFC_GAP_MS    = 1000
MFC_DELAY_MS  = 1000
MFC_DELAY_MS_VALVE = 5000

# 채널별 유량 스케일(필요시 조정)
MFC_SCALE_FACTORS = {1: 1.0, 2: 10.0, 3: 1.0}

# 압력 값 스케일 및 표기
MFC_PRESSURE_SCALE   = 0.1
MFC_PRESSURE_DECIMALS = 3
MFC_SP1_VERIFY_TOL   = 0.1

# ✅ 압력 도달 판정(기본값) - UI 단위(mTorr) 기준
MFC_PRESSURE_TOL_ABS = 0.02
MFC_PRESSURE_TOL_REL = 0.05
MFC_PRESSURE_STABLE_COUNT = 3
MFC_PRESSURE_TIMEOUT_SEC = 60.0
MFC_PRESSURE_CHECK_INTERVAL_SEC = 1.0
MFC_PRESSURE_READ_FAIL_STREAK_MAX = 3

# ✅ 가스 도달 판정 — R60 유량이 목표 ±FLOW_ERROR_TOLERANCE 안에 이 횟수만큼 연속(MFC_STABILIZATION_INTERVAL_MS 간격) 들어와야 FLOW_ON 확정
#    범위 밖·읽기 실패면 0 부터 다시 센다. 1 이상 정수가 아니면 FLOW_ON 을 설정 오류로 실패 처리
#    (mfc1/mfc2 는 채널 모듈(config_ch1/ch2)을 먼저 읽으므로 settings.json 에서는 ch1·ch2 구역에서 바꾼다)
MFC_FLOW_STABLE_COUNT = 3

# 장비 ASCII 명령 템플릿(장비 레이어에서 사용)
MFC_COMMANDS = {
    'SET_ONOFF_MASK': lambda bits: f"L0{bits}",
    'FLOW_ON':  lambda channel: f"L{int(channel)}1",
    'FLOW_OFF': lambda channel: f"L{int(channel)}0",
    'MFC_ZEROING': lambda channel: f"L{4+int(channel)}1",
    'FLOW_SET': lambda channel, value: f"Q{int(channel)} {value}",
    'READ_FLOW_ALL': "R60",
    'READ_FLOW':     lambda channel: f"R6{int(channel)}",
    'READ_MFC_ON_OFF_STATUS': "R69",
    'READ_PRESSURE': "R5",
    'READ_SP1_VALUE': "R1",
    'READ_SP2_VALUE': "R2",
    'READ_SP3_VALUE': "R3",
    'READ_SP4_VALUE': "R4",
    'READ_VALVE_POSITION': "R6",
    'READ_SYSTEM_STATUS': "R7",
    'READ_FLOW_SET': lambda channel: f"R6{4+int(channel)}",
    'VALVE_OPEN': "O",
    'VALVE_CLOSE': "C",
    'PS_ZEROING': "Z1",

    # --- Set-Point 실행/설정 ---
    'SP1_ON':  "D1",
    'SP2_ON':  "D2",
    'SP3_ON':  "D3",
    'SP4_ON':  "D4",
    'SP1_SET': lambda value: f"S1 {value}",
    'SP2_SET': lambda value: f"S2 {value}",
    'SP3_SET': lambda value: f"S3 {value}",
    'SP4_SET': lambda value: f"S4 {value}",
}


# ======================================================================
# DC Pulse (공통 기본값; 주소는 채널 파일에서 필요 시 오버라이드)
# ======================================================================
# (레거시 유지) - 기존 코드 호환용
DCPULSE_PORT = "192.168.1.50:4007"
DCPULSE_BAUD = 9600
DCPULSE_ADDR = 1
DCPULSE_DEFAULT_DELAY_MS = 180

# (권장) dc_pulse.py가 endpoint로 사용하는 키
DCPULSE_TCP_HOST = "192.168.1.50"
DCPULSE_TCP_PORT = 4007

# ----------------------------------------------------------------------
# dc_pulse 런타임 튜닝(공정/통신 안정성 영향) - UI에서 수정 대상
# ----------------------------------------------------------------------
DCP_MAX_POWER_W = 1000

DCP_P_SET_TOL_PCT = 0.05
DCP_P_SET_TOL_W = 15.0
DCP_P_SET_DEVIATE_MAX_N = 3

DCP_I_LOW_THRESH_A = 0.05
DCP_I_LOW_COUNT_MAX_N = 3

DCP_CMD_MAX_RETRIES = 5
DCP_RECOVER_MAX_ATTEMPTS = 5
DCP_WRITE_WORKER_RETRIES = 0
DCP_ENABLE_FAULT_RECOVER = True

DCP_ACTIVATION_CHECK_DELAY_S = 5.0
DCP_POLL_INTERVAL_S = 5.0

# --- DC Pulse: Operation Mode / Arc 알림 (EnerPulse EP5 매뉴얼 품기28-EPPEP102-V08) ---
DCP_REQUIRE_HOST_MODE = True     # p.18: Remote/Local 에서는 시리얼 제어 불가 → HOST 아니면 시작 거부
DCP_ARC_ALERT_RATE_PER_S = 20    # (soft+hard) 초당 아크율이 이 값 이상이고
DCP_ARC_ALERT_RATE_N = 2         #   이 횟수만큼 연속 관측되면 경고
DCP_ARC_ALERT_RUN_TOTAL = 1000   # (사용 안 함) 런 누적 단독 경고는 폐지 — 점화/증착 분리 기준으로 대체

# ── Arc 계측: 점화(ignition) 구간 분리 ─────────────────────────────
DCP_ARC_IGN_WINDOW_S   = 30.0    # OUTPUT_ON 이후 이 시간까지를 '점화 구간'으로 본다
DCP_ARC_FAST_INTERVAL_S = 1.0    # 점화 구간 동안의 고속 폴링 주기(초)
DCP_ARC_IGN_WARN       = 3000    # 점화 구간 아크(soft+hard)가 이 값 이상이면 경고
DCP_ARC_DEPO_WARN      = 500     # 증착 구간 아크(soft+hard)가 이 값 이상이면 경고

# --- RF Pulse(CESAR 1310) ---
RFPULSE_FREQ_MAX_HZ = 30000      # 사양 3-5: RF pulse frequency 1Hz~30kHz (초과 시 W40 출력 차단)
DCP_CONNECT_TIMEOUT_S = 3.0

DCP_TIMEOUT_MS = 2500
DCP_GAP_MS = 150   # 명령 사이 최소 간격(ms). 매뉴얼 권장 100ms↑. gap 실제 적용 후 1000→150 (시퀀스 지연 방지)
DCP_FREQ_SETTLE_MS = 500   # PULSE_FREQ 변경 후 OFF_TIME 전송까지 대기(ms). Off Time은 주파수 종속이라
                           # 재계산 전에 보내면 ACK만 되고 미적용됨 (2026-08-25 실측)
DCP_WATCHDOG_INTERVAL_MS = 1000
DCP_RECONNECT_BACKOFF_START_MS = 1000
DCP_RECONNECT_BACKOFF_MAX_MS = 10000
DCP_FIRST_CMD_EXTRA_TIMEOUT_MS = 2000

DCP_POST_OPEN_QUIET_S = 0.8
DCP_DRAIN_TIMEOUT_S = 1.0

# ----------------------------------------------------------------------
# 스케일/스텝(프로토콜/보정값) - config로 이관 가능하지만 UI 노출은 비추천
# ----------------------------------------------------------------------
# 전압 측정: 장비(0x9A READ_PIV)가 이미 V 단위 정수로 준다 — 2026-09-21 실측 1,624표본에서
# P = V_raw x I 가 성립. 구 1.468815 는 근거 불명(전압이 약 47% 부풀려져 기록됐었음).
DCP_V_MEAS_V_PER_LSB = 1.0
DCP_I_MEAS_A_PER_LSB = 0.01
DCP_P_MEAS_W_PER_LSB = 10.0

DCP_RAMP_MS_PER_LSB = 1.0
DCP_ARC_US_PER_LSB  = 1.0

DCP_V_SET_STEP_V = 1.0
DCP_I_SET_STEP_A = 0.1
DCP_P_SET_STEP_W = 10.0


# ======================================================================
# RF Pulse (공통 기본값)
# ======================================================================
RFPULSE_TCP_HOST = "192.168.1.50"
RFPULSE_TCP_PORT = 4005

RFPULSE_ADDR = 1

# 연결/워치독/재연결
RFPULSE_CONNECT_TIMEOUT_S = 1.5
RFPULSE_DRAIN_TIMEOUT_S = 2.0
RFPULSE_OFF_DEADLINE_S = 20.0      # RF Pulse OFF 확인 최대 시간(재연결 포함). 넘기면 '출력 상태 미확인' 실패
RFPULSE_CLEANUP_OFF_WAIT_S = 8.0   # cleanup 전 OFF 확인 대기(장치 cleanup 전체 15초 제한 안)
RFPULSE_UNUSED_OFF_WAIT_S = 3.0    # 이번 런에서 RF 출력을 켠 적 없을 때 정지 단계 RF_OFF 1회의 응답 대기(초). 응답이 없어도 경고 없이 정지 단계 완료
RFPULSE_RAW_LOG = False   # RF Pulse 원시 프레임 로그. False 면 정주기 폴링 프레임([POLL …])만 생략하고, 설정/제어 명령과 NAK·체크섬 오류는 항상 남는다
RFPULSE_WATCHDOG_INTERVAL_MS = 3000
RFPULSE_RECONNECT_BACKOFF_START_MS = 2000
RFPULSE_RECONNECT_BACKOFF_MAX_MS = 30_000

# 폴링/모니터링(필요시 UI에서 조절)
POLL_INTERVAL_MS = 5_000
POLL_QUERY_TIMEOUT_MS = 9000
POLL_START_DELAY_AFTER_RF_ON_MS = 800

RFPULSE_PULSE_MODE = 1  # 0~5 중 사용(네 장비 프로토콜에 맞게)

RFPULSE_FORP_TOLERANCE_PERCENT = 5.0
RFPULSE_FORP_CONSECUTIVE_LIMIT = 3
RFPULSE_REFP_LIMIT_WATTS = 20.0
RFPULSE_REFP_CONSECUTIVE_LIMIT = 3
RFPULSE_REFP_WARN_WATTS = 0.0   # ← 추가: REFP 경고 임계값(W). 0.0=비활성. CH2는 settings.json에서 5.0으로 오버라이드.


# ======================================================================
#  개발자 모드 (로컬 개발 PC 전용)
#  - True: 챗 웹훅 / 모니터 웹훅 / 구글드라이브 시트 기록 / 장치 자동연결 차단
#  - 장비 PC의 settings.json에서는 반드시 false 유지
# ======================================================================
DEV_MODE = False


# ======================================================================
#  - 프로세스 컨트롤러 기능 지원 플래그 기본값
#  - 실제 장비 구성에 맞춰 채널 파일에서 오버라이드
# ======================================================================
SUPPORTS_DC = True
SUPPORTS_DC2 = False            # DC Power 2호기 (CH2 전용, 기본 OFF)
SUPPORTS_RF_CONT = False
SUPPORTS_RFPULSE = True
SUPPORTS_DCPULSE = True         # DC Pulse (CH1/CH2 공용, 채널별로 끄려면 settings ch 섹션에서 false)
SUPPORTS_HEATER = False         # CH2 히터(PLC 내장 PID). PLC HEATER 프로그램 다운로드 후 settings ch2 에서 true
SUPPORTS_THICKNESS = False      # 두께 모니터(Sycon STM-100). settings ch1/ch2 에서 채널별로 켠다(현재 CH2 만)

# ======================================================================
#  CH2 히터(PLC 내장 PID) — 값은 settings.json 의 "ch2" 섹션에 둔다(config_ch2 가 import 시점에 복사).
#  히터 코드(lib/heater_config.load_heater_config)는 config_ch2 에서 호출 시점에 읽고 래더 규칙으로 클램프한다.
# ======================================================================
HEATER_TEMP_SCALE = 0.1                 # 레지스터 1카운트 = 0.1°C
HEATER_POLL_INTERVAL_S = 1.0            # 상태 폴링 주기(RUN·램프 중, 초)
HEATER_POLL_IDLE_S = 3.0                # 정지 중 폴링·CSV 기록 주기(초)
HEATER_WD_PERIOD_S = 5.0                # 워치독(D114) 갱신 주기(초). 래더는 30초 무변화면 WD_ERR
HEATER_STALE_SEC = 10.0                 # 이 시간 넘게 못 읽으면 '응답 없음'(초)
HEATER_MAX_TEMP = 900.0                 # 화면 목표 입력 상한(°C). CH2 TC 는 기판보다 높게 읽혀 목표가 실제 기판 온도보다 높다(챔버K TC2 와 같은 이유)
HEATER_SV_LIMIT_C = 900.0               # D113 목표 상한(°C, 래더 최대 900). CH2 TC 는 기판보다 높게 읽혀 목표가 실제 기판 온도보다 높다
HEATER_OT_LIMIT_C = 950.0               # D126 과온 트립(°C, 래더 최대 950). TC 기준값이라 실제 기판 온도보다 높다
HEATER_RAMP_RATE_C_PER_MIN = 6.0        # 기본 램프 속도(°C/min, 래더 최소 6 — 챔버K와 동일)
HEATER_HOLDBACK_C = 10.0                # D121 홀드백(°C)
HEATER_SLOW_ZONE_C = 0.0                # D127 래더 감속 구간(°C, 0=끔)
HEATER_SLOW_RATE_C_PER_MIN = 60.0       # D128 래더 감속 속도(°C/min)
HEATER_MV_MIN = 400                     # PID MV 최소(래더 고정 400)
HEATER_MV_ABS_MAX = 1300                # DAC 절대 상한(출력% 분모, 챔버K와 동일)
HEATER_MV_LIMIT = 1200                  # D118 운전 DAC 상한(챔버K와 동일)
HEATER_KP = 3.0                         # D142/D143 Kp(REAL, 0.1~50)
HEATER_TI_S = 300.0                     # D144/D145 Ti(REAL, 10~3000 s)
HEATER_PUSH_CONFIG = True               # 접속·재기동 감지 시 위 한계값을 PLC 에 기록
HEATER_SESSION_MARK_REG = 160           # 세션 마커 레지스터(D160, 0=끔)
HEATER_APPROACH_ZONE_C = 20.0           # 목표 직전 감속 접근 구간(°C)
HEATER_APPROACH_MIN_RATE_C_PER_MIN = 1.0  # 도착 속도(°C/min)
HEATER_APPROACH_LEAD_C = 1.0            # 파이썬 SV 가 D119 보다 앞설 수 있는 한계(°C)
HEATER_SOAK_TOLERANCE = 2.0             # 화면 Δ 녹색 기준(°C)
HEATER_HOLD_MODE = "off"                # 목표 도달 후 유지 모드: "dac"(DAC 상한 고정) / "off". CH2 TC 는 히터 쪽이라 메인 셔터에 흔들리지 않아 도달 후 DAC 고정이 필요 없음(챔버K 는 지그 위 TC1 이 셔터에 급락해서 넣었던 기능). DAC 포화 감시는 따로 계속 동작
HEATER_HOLD_MV_ENTER_TOL_C = 3.0        # 유지 진입: |PV−SV| 허용(°C) (HOLD_MODE=off 면 쓰지 않음)
HEATER_HOLD_MV_ENTER_SEC = 60           # 유지 진입: 연속 시간(초) (HOLD_MODE=off 면 쓰지 않음)
HEATER_HOLD_MV_ARRIVE_TOL_C = 1.0       # 도달 래치 허용(°C) (HOLD_MODE=off 면 쓰지 않음)
HEATER_HOLD_MV_DRIFT_PV_C = 0.5         # 정착 판정 PV 드리프트 하한(°C) (HOLD_MODE=off 면 쓰지 않음)
HEATER_HOLD_MV_DRIFT_MV = 15            # 정착 판정 MV 드리프트 하한(카운트) (HOLD_MODE=off 면 쓰지 않음)
HEATER_MV_SAT_SEC = 120                 # DAC 포화 판정 연속 시간(초)
HEATER_SOAK_TIME_SEC = 60               # 공정 승온 대기: 목표 ±SOAK_TOLERANCE 안에 이만큼 머물면 도달(초). 레시피 heater_soak(분)은 그 뒤에 시간만 세는 SOAK
HEATER_WAIT_TIMEOUT_SEC = 5400          # 공정 승온 대기 기본 한도(초, 챔버K와 동일). 예상 승온 + 30분이 더 길면 그 값(최대 12시간)
HEATER_HOLD_WAIT_SEC = 300              # 작업 압력·플라즈마 조건 유지 모드 측정 최대 대기(초) (HOLD_MODE=off 면 쓰지 않음)
HEATER_HOLD_FAIL_ACTION = "force"       # 유지 측정 실패 시 "force"(강제 고정 후 진행) / "abort"(E833 중단) (HOLD_MODE=off 면 쓰지 않음)
HEATER_LOG_ENABLED = True               # 히터 CSV 기록(하루 1개 파일, 프로그램이 도는 동안 항상)
HEATER_LOG_PERIOD_S = 1.0               # 운전 중 CSV 기록 주기(초)
HEATER_LOG_DIR = ""                     # 비우면 LOG_ROOT_DIR\CH2_Heater
HEATER_RUN_LOG_PERIOD_S = 10.0          # 공정 로그(.txt)에 히터 상태 한 줄을 남기는 간격(초, 0 = 끔)
# 출력 무응답 감시(EL-092) — MV 를 올려도 온도가 반응하지 않으면 히터 OFF(공정 중이면 E832 로 중단)
HEATER_NORESP_ENABLE = True             # 감시 켜기
HEATER_NORESP_MV = 600                  # A '출력 무응답': MV 가 이 값 이상(데드존 약 450 위)·목표보다 5°C 이상 낮은데
HEATER_NORESP_SEC = 300                 #   이 시간(초) 동안 PV 가 평탄하고 운전 시작 뒤 한 번도 데워지지 않으면
HEATER_NORESP_RISE_C = 5.0              #   '데워짐'(운전 시작 뒤 최저 PV 보다 이만큼 오름)·'평탄' 기준(°C)
HEATER_NORESP_LOSS_SEC = 180            # B '출력 끊김': 출력 상한(D118)에서 목표보다 LOSS_BELOW_C 이상 낮은 채 이 시간(초) 동안
HEATER_NORESP_LOSS_BELOW_C = 10.0       #   목표보다 낮은 정도(°C)
HEATER_NORESP_LOSS_FALL_C = 10.0        #   PV 가 이만큼(°C) 이상 떨어지면

# ======================================================================
#  두께 모니터(Sycon STM-100/MF, QCM) — MOXA NPort TCP Server 경유 RS-232 9600-8-N-1.
#  값은 settings.json 의 "ch1"/"ch2" 섹션에 둔다(config_chN 이 import 시점에 복사 — common 에만 두면 채널로 안 넘어감).
#  코드(lib/thickness_config.load_thickness_config)는 호출 시점에 읽고 범위를 클램프한다.
# ======================================================================
THICKNESS_TCP_HOST = "192.168.1.50"     # MOXA IP
THICKNESS_TCP_PORT = 0                  # 채널별 포트(0 = 미설정 — settings ch2 에서 지정)
THICKNESS_POLL_INTERVAL_S = 0.5         # 두께(S)·증착률(T) 읽기 주기(초, 0.25~5)
THICKNESS_SLOW_POLL_S = 5.0             # 주파수(U)·수명(V)·크리스탈 상태(M) 읽기 주기(초)
THICKNESS_STALE_S = 10.0                # 마지막 정상 두께 뒤 이 시간(초)을 넘으면 '응답 없음', Thickness 모드 공정 중이면 시간 대체
THICKNESS_CMD_TIMEOUT_S = 1.0           # 명령 1회 응답 대기(초, 0.3~5). 응답이 없으면 2번 더 보낸다
THICKNESS_LOG_DIR = r"C:\VanaM_Logs\CH1&2\Thickness"   # 연속 기록(그 아래 CH{n}\Thickness_YYYYMMDD.csv) — 공정 중에만 1초 1행. G: 는 쓰지 않는다
THICKNESS_FACTOR_FILE = ""              # tooling·재료값 파일. 비우면 config/thickness_factors_ch{N}.json(exe 옆 config 폴더)
# ── 공정 연동(2단계: Thickness 모드 = use_thickness 켜짐(체크·레시피 T) + SUPPORTS_THICKNESS) — 판정 상수(lib/thickness_config.load_judge_params) ──
#    Time 모드도 SUPPORTS_THICKNESS 채널이면 시작 전 Factor 적용 + 메인 셔터 전 영점(ZERO_CONFIRM_*) 후 기록(실패해도 시작은 막지 않음)
THICKNESS_READY_FRESH_S = 5.0           # 시작 전: 최근 이 시간(초) 안에 정상 두께 값이 있어야 시작
THICKNESS_LIFE_WARN_PCT = 10.0          # 시작 전: 크리스탈 수명(%)이 이보다 낮으면 경고만
THICKNESS_MAX_TIME_RATIO = 2.0          # 최대 시간 상한 = max(예상 × 이 배수, 예상 + MARGIN). 예상 = thickness ÷ dep_rate. 도달하면 공정 실패(E848)
THICKNESS_MAX_TIME_MARGIN_S = 300.0     #   (초)
THICKNESS_ZERO_CONFIRM_NM = 2.0         # 영점 확인(Shutter Delay 뒤·Main Shutter 열기 전 영점 B): 새 값 ≤ 이 값(nm, 음수 포함)을 한 번 보면 기준점 0
THICKNESS_ZERO_CONFIRM_S = 5.0          #   이 시간(초) 안에 확인 안 되면 그때 값을 기준점으로(경고). 값이 하나도 없으면 기준점 없이 시간 대체
THICKNESS_NEG_WARN_NM = 2.0             # 기록만: 유효두께가 −이 값(nm)보다 낮으면 '두께 음수' 경고
THICKNESS_DONE_CONSECUTIVE = 1          # 유효두께(장비 두께 − 기준점) ≥ 목표 인 새 값이 연속 이만큼이면 종료(1 = 도달 즉시, 하나라도 미만이면 다시 셈)
THICKNESS_JUMP_MIN_NM = 1.0             # 기록만: 증가량 > max(이 값 nm, 레시피 dep_rate × JUMP_RATE_K × Δt) 면 '큰 튐'(판정에 영향 없음)
THICKNESS_JUMP_RATE_K = 10.0            #   (배수)
THICKNESS_MEASURED_RATE_MIN_S = 30.0    # 시간 대체 증착률: 측정이 이 시간(초) 이상이면 실측 평균, 아니면 레시피 dep_rate
THICKNESS_RATE_ZERO_WARN_S = 60.0       # 두께가 이 시간(초) 동안 늘지 않으면 경고(기록만)
THICKNESS_RATE_SPIKE_K = 5.0            # 장비 증착률 > 레시피 dep_rate × 이 배수면 경고(기록만)


# ======================================================================
# Chamber Process 공통 기본값
#  - CH1 / CH2에서 동일하게 사용하는 공정 기본값
#  - 채널 파일에는 "다른 값만" 남긴다.
# ======================================================================
PC_PRESSURE_WAIT_TIMEOUT_S = 180.0        # WAIT_PRESSURE 최대 대기 시간(초)
PC_WORKING_PRESSURE_BOOST_TARGET = 10.0   # working_pressure가 이 값보다 작으면 SP2로 먼저 부스팅
PC_RF_PULSE_POST_ON_DELAY_MS = 20_000     # RF Pulse ON 직후 안정화 대기(ms)
PC_POWER_SELECT_SETTLE_MS = 7_000         # SW_RF_SELECT 전환 후 DCP 통신 안정화 대기(ms, 실측 NAK 3~6초)
PROCESS_POWER_SELECT_AUTO_ENABLED = True  # 공정 시퀀스가 SW_POWER_SELECT 를 자동으로 켜고 끔. False = 단계를 만들지 않음(릴레이 그대로)
                                          #  ⚠ process_controller 는 채널 설정(config_ch1/ch2)을 읽는다 — settings.json 은 "ch2" 구역에 넣어야 적용됨
PC_POWER_OFF_TIMEOUT_MS = 240_000         # shutdown 중 power off 토큰 대기 최소(ms)
POWER_OFF_ZERO_DEADLINE_S = 10.0   # PLC D/A 전원(DC1/DC2/RF 연속/PC RF) OFF 때 0W 쓰기 확인 최대 시간
DCP_CLEANUP_OFF_WAIT_S = 8.0       # DC Pulse cleanup 전 OUTPUT_OFF 확인 대기(장치 cleanup 전체 15초 제한 안)
DCP_UNUSED_OFF_WAIT_S = 3.0        # 이번 런에서 DC Pulse 출력을 켠 적 없을 때 정지 단계 OUTPUT_OFF 1회의 응답 대기(초). 응답이 없어도 경고 없이 정지 단계 완료


# ======================================================================
# ROBOT GET_RECIPE (NAS 레시피 폴더 스캔)
# ======================================================================
ROBOT_RECIPE_ROOT_DIR = r"\\VanaM_NAS\VanaM_toShare\JH_Lee\Recipe"

# 허용 폴더(클라이언트가 이 중 하나만 요청 가능)
ROBOT_RECIPE_FOLDERS = ("CH1", "CH2", "ALD")

# 레시피 폴더 스캔 최대 대기(초) — 무한 대기 방지. 평소에는 바로 끝나고, NAS 가 오래 쉬다 깨어날 때만 더 기다림
RECIPE_SCAN_TIMEOUT_S = 20.0


# =========================
# TSP (Turbo/Trap process)
# =========================
TSP_TCP_HOST = "192.168.1.50"
TSP_TCP_PORT = 4004
TSP_ADDR = 0x80
TSP_CONNECT_TIMEOUT_S = 2.0
TSP_WRITE_TIMEOUT_S   = 1.2
TSP_POST_SEND_DELAY_MS = 20

# ✅ keepalive: 기존은 항상 ON이었으니 True로 맞춤
TSP_TCP_KEEPALIVE = True

# ✅ (추가) tsp.py 런타임 제어용
TSP_TOLERATE_SHORT_RESP = True         # 1바이트 ACK/NACK만 오는 구현 허용 여부
TSP_STATUS_POLL_INTERVAL_S = 0.05      # on/off verify 시 status 폴링 주기(초)
TSP_RS232_ADDR = 0x80                  # device/tsp.py의 RS232 고정주소(기본 0x80)

TSP_IG_TCP_PORT = 4001                    # (선택) IG 포트. 없으면 config_ch1.IG_TCP_PORT 사용

TSP_ON_SEC = 120.0                        # TSP ON 유지 시간(초)
TSP_OFF_SEC = 150.0                       # TSP OFF 유지 시간(초)
TSP_POLL_SEC = 10.0                       # IG RDI 폴링 간격(초)
TSP_FIRST_CHECK_DELAY_SEC = 5.0           # IG ON 후 첫 체크까지 대기(초)
TSP_VERIFY_WITH_STATUS = True             # TSP on/off 후 status(예: 205)로 확인 여부

TSP_COOLDOWN_S = 60.0                     # 다른 공정 종료 후 시작 쿨다운(초)
TSP_TOTAL_TIMEOUT_MARGIN_S = 300.0        # 전체 타임아웃 여유(초)

TSP_DAILY_ENABLE = True                   # 매일 자동 실행
TSP_DAILY_HH = 5                          # 자동 실행 시(HH)
TSP_DAILY_MM = 0                          # 자동 실행 분(MM)

# (선택) UI 기본값
TSP_UI_DEFAULT_TARGET = "2.5e-07"         # TSP 페이지 target 기본 표시값
TSP_UI_DEFAULT_CYCLES = 10                # TSP 페이지 cycles 기본 표시값


# ======================================================================
# PLC (Modbus-TCP)
# ======================================================================
PLC_TCP_HOST = "192.168.1.2"
PLC_TCP_PORT = 502
PLC_UNIT = 1

PLC_TIMEOUT_S = 2.0
PLC_CMD_GAP_MS = 150          # plc.py inter_cmd_gap_s(0.15s)와 매칭
# PLC 연결 확인(하트비트) 주기 (초). 실제 주기는 이 값 x0.75.
# PLC(FEnet) 의 '수신 타임아웃/서버 동작시' 가 15초라 그 안에 최소 2회는 요청이 가야 한다.
# PLC 쪽 타임아웃을 늘리면 이 값도 같이 올릴 것. (15.0 → 8.0: 실제 11.25s → 6.0s, 여유 3.75s → 9.0s)
PLC_WATCHDOG_INTERVAL_S = 8.0

PLC_RECONNECT_RETRY = 2
PLC_RECONNECT_DELAY_S = 0.5

# PLC 연결 끊김 → 구글챗 알림 발송까지 대기 시간 (초)
# 끊긴 뒤 이 시간이 지나도 재연결 안 되면 "끊김" 알림 1회 발송
# 링크 끊김/재연결 챗은 link_state 가 전이 즉시 1장씩 보낸다(2026-09-23). 이 값은 하위호환용으로 남기며
# 0 = 즉시(권장). 0 보다 크면 plc._mark_conn_fail 의 UI 로그용 _fire_conn_change 만 그만큼 늦어진다.
PLC_DISCONNECT_ALERT_AFTER_S = 0.0

# --- 구글챗 오류 카드 억제 ---
CHAT_PLC_LINK_SUPPRESS = True        # 링크 다운 중 PLC 연결계 오류 카드 억제 (False 면 기존 동작)
CHAT_PLC_LINK_CODES = ["E401", "E402"]   # 억제 대상 코드 (공정 계열 E3xx 는 절대 막지 않음)
CHAT_ERR_DEDUP_S = 60.0              # 일반 오류 카드 재전송 억제 창 (초, 0=억제 안 함)

PLC_CMD_PULSE_MS = 180

PLC_LOCK_WARN_MS = 2500.0
PLC_IO_WARN_MS = 2500.0

# --- 통합 로그 루트 (PC/Server/ERROR/Dump 공통) ---
# 메인 프로그램은 로컬 C: 에만 쓴다 (빠르고 사라지지 않음).
# NAS 반영은 별도 프로세스 apps/log_sync_service/log_sync.py 가 주기 동기화 (SMB 지연이 UI 에 영향 없음).
LOG_ROOT_DIR = r"C:\VanaM_Logs\CH1&2"

# --- 구글챗 전송 폭주 보호 ---
# (아래 3개는 CHAT_OUTBOX_ENABLED=False 일 때의 예전 전송 경로에서만 쓴다)
CHAT_POST_CONCURRENCY = 4      # 동시 POST 상한
CHAT_PENDING_MAX = 200         # 대기 전송 태스크 상한(초과 카드는 드롭, 다음 카드에 건수 표기). urgent 카드는 통과
CHAT_PENDING_HARD_MAX = 1000   # urgent(공정 실패·인터락) 카드도 넘지 못하는 하드 상한

# --- 구글챗 전송 보관함 (util/chat_outbox.py) — 2026-12-16 네트워크 끊김 때 알림이 기록 없이 사라지던 문제 대책 ---
# 모든 메인 프로그램 구글챗 전송(ChatNotifier·ProcessMonitor·GDrive 아크 경고)이 전용 스레드 1개로 나간다
# (PLC I/O 와 같은 기본 실행기를 쓰지 않음). 실패하면 보관했다가 네트워크가 돌아오면 순서대로 다시 보낸다.
CHAT_OUTBOX_ENABLED = True                     # False = 예전 전송 경로(실패 시 버림)
CHAT_OUTBOX_DIR = r"C:\VanaM_Logs\_chat_outbox"  # 못 보낸 알림 보관 파일(pending.jsonl). 웹훅 주소(키·토큰)가 들어가므로
                                               # log_sync 가 NAS 로 복사하는 폴더(LOG_SYNC_PAIRS 의 src) 밖에 둔다
CHAT_OUTBOX_MAX_PENDING = 500                  # 보관 상한(건). 넘으면 오래된 일반 알림부터 버림(긴급 우선 보존)
CHAT_OUTBOX_MAX_AGE_S = 86400                  # 보관 기간 상한(초). 넘은 알림은 버림
CHAT_OUTBOX_RETRY_MIN_S = 30                   # 실패 중인 방 재시도 첫 간격(초) — 30→60→120→… 두 배씩
CHAT_OUTBOX_RETRY_MAX_S = 300                  # 재시도 간격 상한(초)
CHAT_OUTBOX_MIN_INTERVAL_S = 1.0               # 같은 방(웹훅)에 보내는 최소 간격(초) — 구글챗 방당 전송 제한
CHAT_OUTBOX_HTTP_TIMEOUT_S = 5.0               # 전송 1건 HTTP 타임아웃(초)
CHAT_OUTBOX_LATE_LABEL_S = 30                  # 발생 후 이만큼 지나 보내면 맨 앞에 "⏱ 지연 전송 — 발생 HH:MM:SS"

# --- 프로세스 자기 감시 (util/self_watch.py) — 2026-09-20 0xc0000409 재발 시 원인 확정용 ---
SELFWATCH_ENABLE = True
SELFWATCH_INTERVAL_S = 30.0        # 샘플링 주기(초)
SELFWATCH_DIR = ""                 # 비우면 LOG_ROOT_DIR/selfwatch
SELFWATCH_PRIVATE_MB = 2000        # PrivateBytes(커밋) 임계 (MB)
SELFWATCH_TASKS_MAX = 500          # asyncio 태스크 수 임계
SELFWATCH_HANDLES_MAX = 5000       # 커널 핸들 수 임계
SELFWATCH_USER_OBJ_MAX = 5000      # USER 오브젝트 수 임계
SELFWATCH_DUMP_COOLDOWN_S = 600.0  # 같은 임계 위반 덤프 쿨다운(초)
SELFWATCH_TRACEMALLOC = False      # 원인 추적이 꼭 필요할 때만 True (CPU 수 배·메모리 수십~백 MB 오버헤드). 나머지 감시·덤프는 없이도 동작

# --- 메인 루프 보호 (2026-12-16 16:09 메인 루프 약 32초 정지 → CH2 히터 워치독 트립 대책) ---
# 파일 선택 창을 별도 프로세스(같은 실행 파일 --pick-file)로 띄운다(util/file_pick.py). False = 예전 메인 프로세스 내 창
FILE_PICKER_PROCESS_ENABLED = True
FILE_PICKER_TIMEOUT_S = 600.0      # 이 시간(초) 안에 고르지 않으면 창을 닫고 취소로 처리
# 메인 루프 멈춤 감지기(util/loop_stall_watch.py) — 멈춘 순간 메인 스레드 스택을 LOG_ROOT_DIR/CH1&2_Server/loop_stall_YYYYMMDD.log 에
LOOP_STALL_WATCH_ENABLED = True
LOOP_STALL_WARN_S = 3.0            # 루프 하트비트가 이 시간(초) 이상 끊기면 멈춤으로 기록
# NAS·구글 드라이브 경로 전용 실행기(util/nas_io.py) — PLC I/O 기본 실행기(AppIO)와 분리. 모두 막혀 있으면 즉시 "NAS 응답 없음"
NAS_IO_MAX_WORKERS = 4

# --- PLC COIL CSV LOGGER ---
PLC_COIL_LOG_INTERVAL_S = 5.0
PLC_COIL_LOG_BLOCK_PLAN = 0     # 시작 블록 계획 (0=최소블록 ~ 3=현재와 동일한 안전값)
PLC_COIL_LOG_BUDGET_S   = 4.0   # 한 tick 스냅샷 총 예산(초). INTERVAL_S 보다 작아야 한다
PLC_COIL_LOG_SUMMARY_S  = 60.0  # 스킵 사유 요약 로그 주기(초)
PLC_COIL_LOG_BACKOFF_AFTER = 2  # 저우선 연속 실패 이 횟수부터 로거가 스스로 쉰다 (0=사용 안 함)
PLC_COIL_LOG_PROMOTE_AFTER = 12 # 연속 성공 이 횟수마다 블록 계획 한 단계 승격 (0이면 승격 안 함)
TURBO_OFF_ALERT_S = 3600.0      # CH1/CH2 터보가 이만큼(초) 계속 꺼져 있으면 PLC 끊김 방으로 알림(코일 로거 기준). 0 이하 = 끔
PLC_RECONNECT_BACKOFF_S = 5.0   # 연결 실패 후 이 시간 동안은 재연결을 재시도하지 않는다(0이면 사용 안 함)
PLC_TIMEOUT_CLOSE_AFTER = 3     # 연속 타임아웃이 이 횟수에 도달해야 소켓을 재생성한다(1회로는 유지)
PLC_FG_CONNECT_ATTEMPTS = 1     # 공정/명령 앞단에서의 접속 시도 횟수(백그라운드는 connect_retry+1)
PLC_DIAG_PROBE = True           # 접속 최종 실패 시 원인 진단(소켓 connect_ex + ping)을 수행한다
PLC_DIAG_MIN_INTERVAL_S = 60.0  # 진단 최소 간격(초) — 로그 폭주 방지

# --- 호스트(로봇/스케줄러) 요청 공정 공유 CSV 로그 (ALD 와 공용 파일, 규약 v3.1) ---
HOST_LOG_ENABLED = True
HOST_LOG_NAS_DIR = r"\\VanaM_NAS\VanaM_toShare\JH_Lee\Logs\Robot"
HOST_LOG_LOCAL_DIR = r"C:\VanaM_Logs\Robot"
HOST_LOG_RETRY_S = 30            # NAS 전송 재시도 주기(초)
HOST_LOG_LOCK_STALE_S = 120      # 이 시간보다 오래된 잠금 파일은 죽은 것으로 보고 제거(초)
# age = 내 PC 시각 − NAS mtime 이라 시계 오차에 취약, 잠금 보유는 수십 ms 이므로 120초로 여유
PLC_COIL_LOG_NAS_DIR = r"C:\VanaM_Logs\CH1&2\CH1&2_PLC"
# PLC_COIL_LOG_LOCAL_DIR = r"C:\...\Logs\CH1&2\CH1&2_PLC"   # 필요 시

# --- GPC3000(MFC) 압력·쓰로틀 밸브 위치 상시 CSV 기록 (controller/mfc_state_logger.py) ---
# CH1·CH2 공통(common 에서만 읽는다). 공정과 무관하게 1초마다 저우선(low_priority)·조용한 읽기(R5/R6)로 기록.
# 끄면(False) 기록기를 만들지 않아 MFC 명령 대기열·간격·연결이 기존과 완전히 같다.
MFC_STATE_LOG_ENABLED = False                      # 기본 끔(키가 없으면 기존과 동일). settings.json common 에서 켠다
MFC_STATE_LOG_INTERVAL_S = 1.0                     # 기록 주기(초)
MFC_STATE_LOG_GAP_MS = 100                         # 기록용 읽기 뒤에만 쓰는 명령 간격(ms, MFC_GAP_MS 와 별개)
MFC_STATE_LOG_TIMEOUT_MS = 500                     # 기록용 읽기 응답 대기(ms, MFC_TIMEOUT 과 별개). 재시도·재연결 없음
MFC_STATE_LOG_DIR = r"C:\VanaM_Logs\CH1&2\CH1&2_MFC"  # {CH1|CH2}_YYYYMMDD.csv (NAS 반영은 log_sync 워커)

# ======================================================================
# PLC (Calibration / Scaling)  - UI에서 수정 가능
# ======================================================================

# --- DC Power -> DAC 변환 (PLC power_write/power_apply에서 사용) ---
PLC_DC_POWER_MIN_W = 0.0
PLC_DC_POWER_MAX_W = 1000.0
PLC_DC_DAC_FULL_SCALE = 4000
PLC_DC_DAC_OFFSET = 0
PLC_DC_WRITE_INDEX = 0  # 0→WRITE_0, 1→WRITE_1 ...

# --- DC READ 스케일 (power_read에서 사용: raw * scale) ---
PLC_DC_V_SCALE = 0.50316
PLC_DC_I_SCALE = 0.00097405

# --- RF Feedback 보정 (rf_read_fwd_ref에서 사용: a*raw + b) ---
# CH1
PLC_RF_CH1_FWD_A = 0.1503488383
PLC_RF_CH1_FWD_B = 3.0664228165
PLC_RF_CH1_REF_A = 0.1565388751
PLC_RF_CH1_REF_B = 12.2067054791

# CH2
PLC_RF_CH2_FWD_A = 0.15059
PLC_RF_CH2_FWD_B = -0.598
PLC_RF_CH2_REF_A = 0.12940
PLC_RF_CH2_REF_B = -0.267

# --- RF 제로 오프셋(패널 idle 보정) ---
PLC_RF_FORWARD_ZERO_W = 4.0
PLC_RF_REFLECTED_ZERO_W = 14.0


# ======================================================================
# chamber_runtime.py 공통 런타임 기본값
# - 현재 chamber_runtime.py의 하드코딩 값을 그대로 이관
# - 동작 변경 없이, 나중에 UI/외부설정으로 조정하기 위한 준비
# ======================================================================

PROCESS_LIST_START_DIR = r"\\VanaM_NAS\VanaM_toShare"
SPUTTER_CALIB_DB_DIR = r"G:\공유 드라이브\VanaM_Sputter\Sputter\Calib\Database"

CHAMBER_OES_USB_INDEX_CH1 = 0
CHAMBER_OES_USB_INDEX_CH2 = 1

CHAMBER_RF_CONT_POLL_INTERVAL_MS = 1000
CHAMBER_RF_CONT_RAMPDOWN_INTERVAL_MS = 1000
CHAMBER_RF_CONT_DIRECT_MODE = False
CHAMBER_RF_CONT_ZEROING = False
CHAMBER_RF_CONT_WRITE_INV_A = 1.6546
CHAMBER_RF_CONT_WRITE_INV_B = 2.6323

CHAMBER_GATE_RECHECK_COUNT = 5
CHAMBER_GATE_READ_TIMEOUT_S = 0.6
CHAMBER_GATE_RECHECK_INTERVAL_S = 0.2

# Main Valve 시작 인터락: 공정 시작 전 Main Valve(M_V) 열림 확인 (M_V_SW AND M_V_인터락)
CHAMBER_MAINVALVE_RECHECK_COUNT = 5         # 열림 재확인 최대 횟수
CHAMBER_MAINVALVE_READ_TIMEOUT_S = 0.6      # 코일 1개 읽기 타임아웃 (초)
CHAMBER_MAINVALVE_RECHECK_INTERVAL_S = 0.2  # 재확인 간격 (초)

CHAMBER_CHUCK_MOVE_TIMEOUT_S = 120.0
CHAMBER_CHUCK_POWER_ON_SETTLE_S = 0.2
CHAMBER_CHUCK_POLL_INTERVAL_S = 0.3

# 호스트 척 이동 명령(CHx_CHUCK_UP=MID)에서 위치 불명
# (UP/MID/DOWN 램프 모두 OFF 또는 중복 ON) 시 즉시 실패(E318)하지 않고
# 위치가 확정될 때까지 기다리는 최대 시간.
# Z-MOTION 래더의 LOCATION 램프는 센서 3초 안정 후에만 점등되며(T0004~T0006),
# 이동 중에는 세 램프가 모두 OFF가 되는 데드윈도우가 설계상 존재한다.
# 척 전체 이동시간(~70s) + 램프 안정화(3s) + 여유를 반영해 90s.
CHUCK_POSITION_RESOLVE_TIMEOUT_S = 90.0

CHAMBER_PULSE_RECONNECT_TIMEOUT_S = 2.0
CHAMBER_PREFLIGHT_TIMEOUT_S = 8.0
CHAMBER_PREFLIGHT_TIMEOUT_WITH_PULSE_S = 10.0
CHAMBER_OES_INIT_TIMEOUT_S = 20.0
CHAMBER_HOST_START_WAIT_TIMEOUT_S = 20.0


# ======================================================================
# process_controller.py의 파라미터
# ======================================================================

PROCESS_GAS_INFO = {
    "AR": {"channel": 1},
    "O2": {"channel": 2},
    "N2": {"channel": 3},
}

# 가스 단계 설정: {가스 이름: [거쳐 갈 중간 유량(sccm), ...]} — 레시피 목표보다 작은 값만 작은 순서대로 먼저 설정·도달(3회 연속) 후 다음 단계
# 키는 PROCESS_GAS_INFO 의 가스 이름, 값은 0 보다 큰 숫자 오름차순(중복 없음). 어기면 공정 시작 거부. 비우면({}) 단계 없음(CH1 기본)
PROCESS_GAS_STEP_LEVELS = {}

PROCESS_DEFAULT_BASE_PRESSURE = 1e-5
PROCESS_DEFAULT_OES_INTEGRATION_MS = 60


# ======================================================================
# plasma_cleaning_runtime.py 공통 런타임 기본값
# - 현재 plasma_cleaning_runtime.py의 하드코딩 값을 그대로 이관
# - 동작 변경 없이, 나중에 UI/외부설정으로 조정하기 위한 준비
# ======================================================================

# Plasma Cleaning 기본 fallback 값
PC_DEFAULT_GAS_IDX = 3
PC_DEFAULT_GAS_FLOW_SCCM = 0.0
PC_DEFAULT_TARGET_PRESSURE_TORR = 5.0e-6
PC_DEFAULT_TOL_MTORR = 0.2
PC_DEFAULT_WAIT_TIMEOUT_S = 90.0
PC_DEFAULT_SP4_SETPOINT_MTORR = 2.0
PC_DEFAULT_RF_POWER_W = 100.0
PC_DEFAULT_PROCESS_TIME_MIN = 1.0
PC_DEFAULT_GV_OPEN_LAMP_DELAY_S = 5.0
PC_DEFAULT_IG_INTERVAL_MS = 10_000

# Plasma Cleaning 프리플라이트
PC_PREFLIGHT_TIMEOUT_S = 10.0
PC_PREFLIGHT_PLC_HANDSHAKE_TIMEOUT_S = 1.0
PC_PREFLIGHT_DEVICE_CONNECT_TIMEOUT_S = 3.0
PC_PREFLIGHT_CONNECT_POLL_INTERVAL_S = 0.5

# Plasma Cleaning RF (PLC DCV ch=1 경로)
PC_RF_POLL_INTERVAL_MS = 1000
PC_RF_RAMPDOWN_INTERVAL_MS = 50
PC_RF_DIRECT_MODE = True
PC_RF_WRITE_INV_A = 1.74
PC_RF_WRITE_INV_B = 0.0

PC_RF_TARGET_WAIT_TIMEOUT_S = 120.0  # 50W→300W@3W/s ≈ 83s + 여유 → 120s
PC_RF_TARGET_WAIT_EXTRA_S = 5.0
PC_RF_FAIL_REF_THRESHOLD_W = 20.0

# Plasma Cleaning RF kick+ramp (target > threshold 일 때)
PC_RF_RAMP_KICK_THRESHOLD_W = 100.0  # 이 값 초과 시 kick+ramp 방식 적용
PC_RF_RAMP_INITIAL_KICK_W   = 50.0   # 첫 kick 전송값(W)
PC_RF_RAMP_STEP             = 50.0   # ramp-up 증가량(W/poll, poll=1000ms → 50W/s)
PC_RF_RAMP_DOWN_STEP        = 1.0    # overshoot 시 ramp-down 감소량(W/poll → 1W/s)
PC_RF_RAMP_SHUTDOWN_CUT_W   = 50.0   # 종료 ramp-down 중 이 값 이하 도달 시 즉시 OFF(W)
PC_RF_RAMP_FINE_UP_STEP     = 3.0    # setpoint 도달 후 FWD 못 미칠 때 상승 단계(W)

# Plasma Cleaning 기타 timeout
PC_RF_CLEANUP_TIMEOUT_S = 5.0
PC_RF_WAIT_POWER_OFF_TIMEOUT_S = 15.0
PC_HOST_START_WAIT_TIMEOUT_S = 20.0

# ======================================================================
# Google Drive 공정 로그 저장 설정
# ======================================================================
GDRIVE_LOG_DIR       = "G:/공유 드라이브/VanaM_Sputter/Process_log"
GDRIVE_ARC_ALERT_THRESH = 5000   # Arc 런 누적 이 값 이상 시 Chat 알림 (점화 아크 포함 총합 기준)
GDRIVE_REF_P_WARN_W     = 20.0  # Reflected Power 경고 기준 (W)

# ======================================================================
# 공정 모니터링 (Main Shutter open 후 gas/pressure 편차 알림)
# ======================================================================
PROCESS_MONITOR_TOLERANCE_FLOW_SCCM     = 0.3   # 가스 유량 ±sccm
PROCESS_MONITOR_TOLERANCE_PRESSURE_MTORR = 0.3  # 작업압 ±mTorr
# 편차 알림은 항목별 '사건' 단위 — 처음 벗어날 때 즉시 1건, 아래 간격으로만 추가 알림
PROCESS_MONITOR_REPEAT_S  = 300.0   # 벗어난 채로 계속이면 이 간격(초)마다 요약 1건 (0 = 요약 없음)
PROCESS_MONITOR_RECOVER_S = 30.0    # 범위 안으로 이 시간(초) 이상 계속 들어와 있으면 '정상 복귀' 1건


# ======================================================================
# 로봇 ETA (예상 종료 시간) 전달 설정
# ======================================================================
# START_SPUTTER 응답의 min_total_s, GET_SPUTTER_STATUS 응답의 eta.CHn.remaining_s
# 계산에 사용된다. 문제 발생 시 ETA_ENABLED=false 로 두면 항상 null이 나가서
# 기존 동작(로봇이 idle 폴링)으로 즉시 복귀한다.
ETA_ENABLED = True

# 메인 공정 종료 -> Chamber_n 이 idle 로 바뀔 때까지 걸리는 시간(초).
# 파워 ramp-down + 가스 OFF + CLEANUP + COOLDOWN(60s) 포함. 채널별 실측값 사용.
ETA_TAIL_S = 120.0

# START_SPUTTER 의 min_total_s(하한 보증) 계산용 tail(초).
# "절대 이보다 빨리 끝나지 않는다"를 보장해야 하므로 ETA_TAIL_S보다 짧게 잡는다.
ETA_TAIL_MIN_S = 90.0


# ======================================================================
# 카메라 사진 저장 (로컬)
# ======================================================================
CAMERA_LOG_ROOT    = r"C:\VanaM_Logs\Camera_Logs"   # 카메라 사진 저장 루트(로컬)
CAMERA_MIN_FREE_GB = 20.0                            # 이 값 미만이면 촬영 시작 안 함 (GB)

# RF 디스플레이 판독 워커 (apps/rf_service/rf_worker.py)
RF_READER_STATE_DIR = r"C:\VanaM_Logs\Camera_Logs\_state"   # 판독 매니페스트/로그
RF_READER_CSV_DIR   = r"C:\VanaM_Logs\Camera_Logs\_csv"     # 판독 결과 CSV(로컬 정본)
RF_READER_STALE_MIN = 10.0                                   # 이 분 내 수정된 세션은 진행 중으로 보고 보류
RF_READER_NAS_DIR           = r"\\VanaM_NAS\VanaM_Sputter\Sputter\Logs\CH1&2\Camera_Logs"  # CSV 사본 전송 대상
RF_READER_RETENTION_DAYS    = 14      # 판독 완료 세션 폴더 보관 기간(일)
RF_READER_MIN_FREE_GB       = 20.0    # 이 값 미만이면 보관 기간 무시하고 오래된 것부터 정리
RF_READER_UPLOAD_ALERT_DAYS = 2       # 미전송 CSV 가 이 일수 이상 밀리면 알림

# ======================================================================
# 로컬 로그 → NAS 주기 동기화 워커 (apps/log_sync_service/log_sync.py)
# ======================================================================
LOG_SYNC_ENABLED = True
LOG_SYNC_PAIRS = [                                  # [src(로컬), dst(NAS)] — 단방향 증분 복사, dst 삭제 없음
    [r"C:\VanaM_Logs\CH1&2", r"\\VanaM_NAS\VanaM_Sputter\Sputter\Logs\CH1&2"],
    [r"C:\VanaM_Logs\OES", r"\\VanaM_NAS\VanaM_Sputter\OES"],     # OES 측정 CSV(OES_LOCAL_DIR) — 예전 G: 복사 대상과 같은 NAS 폴더
]
LOG_SYNC_STATE_DIR = r"C:\VanaM_Logs\_sync_state"   # state.json / run.log
LOG_SYNC_ALERT_AFTER_FAILS = 6                       # 연속 실패 이 횟수 이상이면 알림(10분 주기 기준 1시간)
