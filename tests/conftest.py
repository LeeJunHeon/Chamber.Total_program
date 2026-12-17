# tests/conftest.py
# -*- coding: utf-8 -*-
"""모든 테스트 공통: 구글챗 보관함(util/chat_outbox) 싱글턴을 격리한다.
어떤 테스트가 알림기를 거쳐 전송하더라도 실제 웹훅·네트워크·C:\\VanaM_Logs\\_chat_outbox 를 건드리지 않게
가짜 전송 함수와 임시 폴더를 쓰는 보관함으로 바꾼다(처음 쓸 때만 만들어진다)."""
import os
import sys

import pytest

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)


@pytest.fixture(autouse=True)
def _sandbox_chat_outbox(tmp_path_factory):
    try:
        from util import chat_outbox as CO
    except Exception:
        yield
        return
    made = []
    d = None

    def _factory():
        nonlocal d
        d = d or str(tmp_path_factory.mktemp("chat_outbox"))
        ob = CO.ChatOutbox(send_fn=lambda url, body, timeout: (200, None, "", ""), out_dir=d,
                           log=lambda m: None)
        made.append(ob)
        return ob

    CO._reset_for_tests(_factory)
    try:
        yield
    finally:
        CO._reset_for_tests(None)
        for ob in made:
            try:
                ob.close(0.2)
            except Exception:
                pass
