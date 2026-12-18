# ui/ig_panel.py
# -*- coding: utf-8 -*-
"""이온게이지(IG) 수동 ON/OFF + 실시간 압력 패널 — 코드로 만든 QFrame(HeaterPanel·ThicknessPanel 과 같은 방식).

한 패널에 CH1·CH2 두 줄. 줄마다: 상태 램프, 압력("3.20e-06 Torr"), 읽은 지 n초, [ON] [OFF], 사유 한 줄.
서비스(controller/ig_manual_service.IgManualService)가 리스너로 주는 상태 dict 로만 그린다.
스타일시트는 값이 바뀔 때만 다시 넣는다.
"""
from __future__ import annotations

import contextlib
from typing import Any, Dict, Optional

from PySide6.QtCore import QRect, Qt
from PySide6.QtWidgets import QFrame, QLabel, QPushButton, QWidget

PANEL_W = 240
ROW_H = 104
PANEL_H = 30 + 2 * ROW_H + 6          # 제목 + 2줄 = 244

_BTN_CSS = ("QPushButton {background: #ebebe9; color: black; border-radius: 4px; border: 1px solid #cccccc;}"
            "QPushButton:disabled {background: #f3f4f6; color: #b0b7be; border: 1px solid #e0e3e7;}")

# 상태 → (배경, 글자색)
_LAMP = {
    "on": ("#e8f5e9", "#2e7d32"),
    "starting": ("#fff8e1", "#b26a00"),
    "stopping": ("#fff8e1", "#b26a00"),
    "in_use": ("#e3f2fd", "#1565c0"),
    "auto_off": ("#fff3e0", "#e65100"),
    "unconfirmed": ("#ffebee", "#c62828"),
    "off": ("#eef1f4", "#6b7280"),
}
_REASON_CSS = "QLabel {border: none; color: #6b7280; font-size: 8pt;}"
_REASON_RED_CSS = "QLabel {border: none; color: #c62828; font-size: 8pt; font-weight: bold;}"


def fmt_pressure(p: Optional[float]) -> str:
    """압력 표시. None → '---'."""
    if p is None:
        return "--- Torr"
    try:
        return f"{float(p):.2e} Torr"
    except (TypeError, ValueError):
        return "--- Torr"


def fmt_age(age: Optional[float]) -> str:
    """읽은 지 n초."""
    if age is None:
        return ""
    return f"{int(max(0.0, age))}초 전"


class _Row:
    """채널 1줄의 위젯 묶음."""

    def __init__(self, parent: QWidget, ch: int, y: int) -> None:
        self.box = QFrame(parent)
        self.box.setObjectName(f"ig_row_{ch}")
        self.box.setGeometry(QRect(10, y, 220, ROW_H - 8))
        self.box.setStyleSheet(f"QFrame#ig_row_{ch} {{background: #f7f8fa; border: 1px solid #dfe3e8; border-radius: 6px;}}")
        self.ch_label = QLabel(f"CH{ch}", self.box)
        self.ch_label.setGeometry(QRect(8, 6, 34, 20))
        self.ch_label.setStyleSheet("QLabel {border: none; background: transparent; color: #333333; font-weight: bold;}")
        self.lamp = QLabel("OFF", self.box)
        self.lamp.setGeometry(QRect(44, 6, 168, 20))
        self.lamp.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.pressure = QLabel("--- Torr", self.box)
        self.pressure.setGeometry(QRect(8, 30, 140, 22))
        self.pressure.setStyleSheet("QLabel {border: none; background: transparent; color: #111111; font-size: 11pt; font-weight: bold;}")
        self.age = QLabel("", self.box)
        self.age.setGeometry(QRect(150, 32, 62, 18))
        self.age.setAlignment(Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)
        self.age.setStyleSheet("QLabel {border: none; background: transparent; color: #6b7280; font-size: 8pt;}")
        self.btn_on = QPushButton("ON", self.box)
        self.btn_on.setGeometry(QRect(8, 54, 100, 22))
        self.btn_on.setStyleSheet(_BTN_CSS)
        self.btn_off = QPushButton("OFF", self.box)
        self.btn_off.setGeometry(QRect(112, 54, 100, 22))
        self.btn_off.setStyleSheet(_BTN_CSS)
        self.reason = QLabel("", self.box)
        self.reason.setGeometry(QRect(8, 78, 204, 16))
        self.reason.setStyleSheet(_REASON_CSS)


class IgPanel(QFrame):
    """CH1·CH2 IG 수동 제어 패널. services: {ch: IgManualService}(없는 채널은 줄을 비활성으로 둔다)."""

    def __init__(self, services: Dict[int, Any], parent: Optional[QWidget] = None) -> None:
        super().__init__(parent)
        self._svcs = dict(services)
        self._styles: dict = {}
        self._last: Dict[int, dict] = {}

        self.setObjectName("ig_panel")
        self.resize(PANEL_W, PANEL_H)
        self.setFrameShape(QFrame.Shape.StyledPanel)
        self.setStyleSheet("QFrame#ig_panel {background: #ffffff; border: 2px solid #cccccc; border-radius: 8px;}")
        self.title = QLabel("Ion Gauge (수동)", self)
        self.title.setGeometry(QRect(10, 6, 220, 20))
        self.title.setStyleSheet("QLabel {border: none; color: #333333; font-weight: bold;}")

        self.rows: Dict[int, _Row] = {}
        for i, ch in enumerate((1, 2)):
            r = _Row(self, ch, 30 + i * ROW_H)
            self.rows[ch] = r
            svc = self._svcs.get(ch)
            if svc is None:
                r.btn_on.setEnabled(False)
                r.btn_off.setEnabled(False)
                r.reason.setText("사용 안 함")
                continue
            r.btn_on.clicked.connect(lambda _=False, s=svc: s.request_on())
            r.btn_off.clicked.connect(lambda _=False, s=svc: s.request_off())
            with contextlib.suppress(Exception):
                self.update_status(svc.status())

    def update_status(self, st: dict) -> None:
        """서비스 상태 dict 로 해당 채널 줄을 다시 그린다."""
        try:
            ch = int(st.get("ch", 0))
        except (TypeError, ValueError):
            return
        r = self.rows.get(ch)
        if r is None:
            return
        self._last[ch] = dict(st)
        state = str(st.get("state") or "off")
        bg, fg = _LAMP.get(state, _LAMP["off"])
        r.lamp.setText(str(st.get("state_text") or state))
        self._set_css(r.lamp, f"QLabel {{border: 1px solid {fg}; background: {bg}; color: {fg};"
                              " border-radius: 4px; font-weight: bold;}")
        r.pressure.setText(fmt_pressure(st.get("pressure")))
        r.age.setText(fmt_age(st.get("age_s")))
        r.btn_on.setEnabled(bool(st.get("can_on")))
        r.btn_off.setEnabled(bool(st.get("can_off")))
        reason = str(st.get("reason") or "")
        if state == "auto_off":
            reason = "자동 OFF — " + reason if reason else "자동 OFF"
        r.reason.setText(reason)
        r.reason.setToolTip(reason)
        self._set_css(r.reason, _REASON_RED_CSS if st.get("reason_red") else _REASON_CSS)

    def last_status(self, ch: int) -> dict:
        """마지막으로 그린 상태(테스트·확인용)."""
        return dict(self._last.get(ch, {}))

    def _set_css(self, w: QWidget, css: str) -> None:
        if self._styles.get(id(w)) != css:
            self._styles[id(w)] = css
            w.setStyleSheet(css)

    def shutdown(self) -> None:
        """리스너 해제."""
        for svc in self._svcs.values():
            with contextlib.suppress(Exception):
                svc.remove_listener(self.update_status)
