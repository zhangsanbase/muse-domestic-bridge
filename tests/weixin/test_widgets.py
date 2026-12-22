"""Offline regressions for Muse option widgets and non-file presentation cards.

No test contacts a real network or reads credentials.
"""
from __future__ import annotations

import json
import threading
import time
from types import SimpleNamespace

import pytest
from muse_cli.gateway import ServiceFrame

from muse_weixin_bridge import approvals, muse, widgets
from muse_weixin_bridge.config import Config, ConfigurationError, write_private_json
from muse_weixin_bridge.runtime import WeixinBridge
from muse_weixin_bridge.weixin_state import WeixinState


def _wx_msg(mid=1, text="hello", **extra):
    return dict({
        "message_id": mid,
        "from_user_id": "owner",
        "message_type": 1,
        "message_state": 2,
        "create_time_ms": 2000,
        "context_token": f"ctx-{mid}",
        "item_list": [{"type": 1, "text_item": {"text": text}}],
    }, **extra)


def _make_state(tmp_path, clock=time.time):
    state = WeixinState(tmp_path / "state", clock=clock)
    state.initialize({"user_id": "owner"}, 100)
    state.put("enabled_at", 1)
    return state


def test_widget_extraction_json_strings_placeholders_and_presentations():
    text = "你想先看哪一部分？\n[hatch_widget:w-1]\n\n[[hatch_widget:w-2]]"
    assert widgets.strip_widget_placeholders(text) == "你想先看哪一部分？"

    payload = {
        "widgets": [
            {
                "widget_id": "w-1",
                "kind": "option",
                "data": json.dumps({"options": ["方案 A", "方案 B"], "title": "请选择方案"}),
                "state": json.dumps({"version": 2, "data": {}}),
            },
            {
                "widget_id": "w-2",
                "kind": "option",
                "data": {"options": ["旧选项1", "旧选项2"]},
                "state": {"version": 1, "data": {"selectedText": "旧选项1"}},
            },
            {"widget_id": "w-3", "kind": "unknown", "data": {"options": ["ignored"]}},
        ]
    }
    extracted = widgets.extract_option_widgets(payload)
    assert len(extracted) == 2
    assert extracted[0] == {
        "widget_id": "w-1",
        "title": "请选择方案",
        "options": ["方案 A", "方案 B"],
        "selected": None,
        "version": 2,
    }
    assert extracted[1]["selected"] == "旧选项1"

    suffix, primary = widgets.format_option_widget_suffix(extracted, body_text="你想先看哪一部分？")
    assert "【可选回复】" in suffix and "1. 方案 A" in suffix and "2. 方案 B" in suffix
    assert "（已选择：旧选项1）" in suffix
    assert primary is extracted[0]

    # Presentation cards: internal_link_action_card, html fallback, voice_options, and skipped browser_task
    card_ev = {
        "seq": 210,
        "event_name": "delta.presentation",
        "payload": {
            "id": "p-1",
            "message_id": "m-210",
            "role": "assistant",
            "kind": "internal_link_action_card",
            "data": {
                "title": "\u2068项目报告\u2069",
                "subtitle": "点击查看完整内容",
                "data": {"url": "https://muse.ai/space/demo"},
            },
        },
    }
    row = widgets.extract_presentation_widget(card_ev, source="history")
    assert row is not None
    assert row["event_id"] == "pres:m-210:p-1"
    assert row["kind"] == "presentation"
    assert "项目报告" in row["text"] and "https://muse.ai/space/demo" in row["text"]

    html_ev = {
        "seq": 211,
        "event_name": "delta.presentation",
        "payload": {
            "id": "p-html",
            "message_id": "m-211",
            "role": "assistant",
            "kind": "html",
            "fallback_text": "表单摘要：请确认收件人地址",
            "data": {"html": "<form>...</form>"},
        },
    }
    html_row = widgets.extract_presentation_widget(html_ev, source="history")
    assert html_row is not None and "表单摘要" in html_row["text"]

    browser_ev = {
        "seq": 212,
        "event_name": "delta.presentation",
        "payload": {
            "id": "p-bt",
            "message_id": "m-212",
            "role": "assistant",
            "kind": "browser_task",
            "display_text": "Working...",
            "data": {"display_state": "running"},
        },
    }
    assert widgets.extract_presentation_widget(browser_ev, source="history") is None


def test_muse_client_option_stream_state_update_and_best_effort_persist(monkeypatch):
    class FakeGateway:
        def __init__(self, handler):
            self.handler = handler
            self.calls = []
            self.closed = False

        def call_json(self, method, **kwargs):
            self.calls.append((method, kwargs))
            return self.handler(method, kwargs)

        def close(self):
            self.closed = True

    # 1. History normalizes widget-only assistant message and strips placeholder
    hist_gw = FakeGateway(lambda m, kw: {
        "chat_events": [
            {
                "seq": 300,
                "event_name": "message.assistant",
                "payload": {
                    "message_id": "m-300",
                    "display_text": "选一个吧 [hatch_widget:w-300]",
                    "status": "completed",
                    "widgets": [{"widget_id": "w-300", "kind": "option", "data": {"options": ["东", "西"]}}],
                },
            },
            {
                "seq": 301,
                "event_name": "message.assistant",
                "payload": {
                    "message_id": "m-301",
                    "display_text": "",
                    "status": "completed",
                    "widgets": [{"widget_id": "w-301", "kind": "option", "data": {"options": ["继续", "停止"]}}],
                },
            },
        ]
    })
    client = muse.MainChatClient(lambda: "hatch_sess=fake", lambda e: None)
    monkeypatch.setattr(client, "_connect", lambda stop_event=None: hist_gw)
    rows = client.history(after_seq=200)
    assert len(rows) == 2
    assert rows[0]["text"] == "选一个吧" and rows[0]["widgets"][0]["options"] == ["东", "西"]
    assert rows[1]["text"] == "" and rows[1]["widgets"][0]["options"] == ["继续", "停止"]

    # 2. send_option_selection sends message_origin metadata and tolerates 403 on widgets.state.set
    gateways = []

    def next_gw(stop_event=None):
        def handle(method, kw):
            if method == "chat.stream":
                return {"message_id": "ack-opt-1"}
            if method == "widgets.state.set":
                raise muse._UpstreamGatewayError(403, "forbidden")
            raise AssertionError(method)
        gw = FakeGateway(handle)
        gateways.append(gw)
        return gw

    monkeypatch.setattr(client, "_connect", next_gw)
    ack = client.send_option_selection(
        "方案 B",
        {"widget_id": "w-300", "message_id": "m-300", "version": 2},
        1,
        "req-opt-1",
    )
    assert ack["status"] == "accepted" and ack["message_id"] == "ack-opt-1"
    chat_body = gateways[0].calls[0][1]["body"]
    assert chat_body["items"] == [{"type": "text", "text": "方案 B"}]
    origin = chat_body["metadata"]["message_origin"]
    assert origin["kind"] == "options_widget"
    assert origin["widget_id"] == "w-300"
    assert origin["message_id"] == "m-300"
    assert origin["option_index"] == 1
    assert isinstance(origin["interaction_id"], str) and origin["interaction_id"]
    assert gateways[1].calls[0][0] == "widgets.state.set"
    assert gateways[1].calls[0][1]["body"]["state"] == {"selectedText": "方案 B"}

    # 3. widget.state_updated live event invokes on_widget_state_updated callback
    updates = []
    stop = threading.Event()

    def on_update(wid, picked, ver):
        updates.append((wid, picked, ver))
        stop.set()

    stream_client = muse.MainChatClient(
        lambda: "hatch_sess=fake",
        lambda e: None,
        on_widget_state_updated=on_update,
    )

    class FakeStream:
        def __init__(self, frames):
            self.frames = list(frames)
            self.closed = False

        def _open(self, method, **kwargs):
            return 1

        def _read_frame(self):
            if self.frames:
                return self.frames.pop(0)
            while not stop.is_set():
                time.sleep(0.005)
            raise muse._Cancelled()

        def close(self):
            self.closed = True

    resp = ServiceFrame(stream_id=1)
    resp.response.status = 200
    chunk = ServiceFrame(stream_id=1)
    chunk.body_chunk.data = (
        json.dumps({
            "type": "event",
            "event": "widget.state_updated",
            "payload": {
                "widget_id": "w-300",
                "state": {"version": 3, "data": {"selectedText": "东"}},
            },
        }) + "\n"
    ).encode()
    monkeypatch.setattr(stream_client, "_connect", lambda stop_event=None: FakeStream([resp, chunk]))
    monkeypatch.setattr(stream_client, "_history", lambda *args: [])
    stream_client.watch(stop)
    assert updates == [("w-300", "东", 3)]


def test_bridge_option_widget_end_to_end_priority_and_pick_command(tmp_path):
    now = [5000.0]
    state = _make_state(tmp_path, clock=lambda: now[0])
    secrets_path = tmp_path / "secrets.json"
    write_private_json(secrets_path, {"muse_cookie": "hatch_sess=fake"})
    config = Config(
        path=tmp_path / "config.json",
        app_id="",
        secrets_file=secrets_path,
        data_dir=tmp_path / "state",
    )

    class FakeMuse:
        def __init__(self):
            self.option_sends = []
            self.text_sends = []

        def send_option_selection(self, text, widget, option_index, request_id):
            self.option_sends.append((text, widget["widget_id"], option_index))
            return {"status": "accepted", "message_id": "m-ack"}

        def send_text(self, text, request_id):
            self.text_sends.append(text)
            return {"status": "accepted", "message_id": "m-txt"}

    fake_muse = FakeMuse()
    bridge = WeixinBridge(config, state, fake_muse, SimpleNamespace())
    try:
        # 1. Pre-baseline presentation card is suppressed on upgrade
        bridge.receive_muse({
            "message_id": "m-old",
            "event_id": "pres:m-old:p-old",
            "seq": 50,
            "role": "assistant",
            "kind": "presentation",
            "text": "old card",
            "completed": True,
            "source": "history",
        })
        assert state.claim_outgoing() is None

        # 2. New assistant message with option widget registers active choice and renders options
        bridge.receive_muse({
            "message_id": "m-101",
            "seq": 101,
            "role": "assistant",
            "text": "接下来想做什么？",
            "widgets": [{
                "widget_id": "w-101",
                "title": None,
                "options": ["生成总结", "导出 PDF", "结束任务"],
                "selected": None,
                "version": 0,
            }],
            "completed": True,
            "source": "live",
        })
        out = state.claim_outgoing()
        assert out is not None
        assert "接下来想做什么？" in out["text"]
        assert "【可选回复】" in out["text"]
        assert "2. 导出 PDF" in out["text"]
        assert state.active_option_widget()["widget_id"] == "w-101"

        # 3. Bare "2" selects option index 1 ("导出 PDF") into inbox kind='option' and clears widget
        state.ingest({"msgs": [_wx_msg(10, "2")]}, "owner")
        inbox_row = state.claim_incoming()
        assert inbox_row is not None
        assert inbox_row["kind"] == "option" and inbox_row["text"] == "导出 PDF"
        payload = json.loads(inbox_row["payload"])
        assert payload["widget_id"] == "w-101" and payload["option_index"] == 1
        assert state.active_option_widget() is None

        # 4. Priority check: when BOTH an approval and an option widget exist, bare "1" routes to approval!
        state.set_active_option_widget({"widget_id": "w-102", "options": ["A", "B"], "version": 0}, message_id="m-102")
        state.sync_approvals([
            approvals.approval_row(
                {
                    "approval_id": "appr-prio",
                    "status": "pending",
                    "request_expires_at_ms": int((now[0] + 300) * 1000),
                    "decision_options": [{"kind": "allow_once", "label_text": "Allow"}, {"kind": "deny", "label_text": "Deny"}],
                },
                int(now[0] * 1000),
            )
        ])
        approval_calls = []
        state.ingest(
            {"msgs": [_wx_msg(11, "1")]},
            "owner",
            on_approval_command=lambda args, key, chat: approval_calls.append(args),
        )
        assert approval_calls == ["1"]
        assert state.claim_incoming() is None

        # 5. Once approval resolves, /pick 2 picks option B; free text clears widget; state update clears widget
        state.mark_approval_resolved("appr-prio")
        state.ingest({"msgs": [_wx_msg(12, "/pick 2")]}, "owner")
        pick_row = state.claim_incoming()
        assert pick_row is not None and pick_row["kind"] == "option" and pick_row["text"] == "B"

        # widget.state_updated from web clears active widget
        state.set_active_option_widget({"widget_id": "w-103", "options": ["X", "Y"], "version": 0}, message_id="m-103")
        bridge._on_widget_state_updated("w-103", "X", 1)
        assert state.active_option_widget() is None
        state.ingest({"msgs": [_wx_msg(13, "1")]}, "owner")
        plain_row = state.claim_incoming()
        assert plain_row is not None and plain_row["kind"] == "text" and plain_row["text"] == "1"
    finally:
        state.close()


def test_config_reserves_pick_command(tmp_path):
    bad = tmp_path / "bad_pick.json"
    bad.write_text(json.dumps({"commands": {"pick": {"url": "http://127.0.0.1:9000/p"}}}), encoding="utf-8")
    with pytest.raises(ConfigurationError):
        Config.load(bad)
