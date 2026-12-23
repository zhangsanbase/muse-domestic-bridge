"""Offline regressions for /stop cancellation and multi-session switching.

No test contacts Muse or reads real credentials.
"""
from __future__ import annotations

import json
import threading
import time
from types import SimpleNamespace

import pytest
from muse_cli.gateway import ServiceFrame

from muse_weixin_bridge import muse
from muse_weixin_bridge.config import Config, ConfigurationError, write_private_json
from muse_weixin_bridge.runtime import WeixinBridge
from muse_weixin_bridge.weixin_state import WeixinState


def _wx_msg(mid=1, text="hello"):
    return {
        "message_id": mid,
        "from_user_id": "owner",
        "message_type": 1,
        "message_state": 2,
        "create_time_ms": 2000,
        "context_token": f"ctx-{mid}",
        "item_list": [{"type": 1, "text_item": {"text": text}}],
    }


def _make_state(tmp_path, clock=time.time):
    state = WeixinState(tmp_path / "state", clock=clock)
    state.initialize({"user_id": "owner"}, 100)
    state.put("enabled_at", 1)
    return state


def test_muse_client_cancel_sessions_and_scoped_history(monkeypatch):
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

    calls_log = []

    def handler(method, kwargs):
        calls_log.append((method, kwargs))
        if method == "chat.cancel":
            return {"cancelled": True, "message_id": "m-stop"}
        if method == "sessions.list":
            return {
                "sessions": [
                    {"session_id": "s-archived", "title": "旧归档", "is_thread": True, "archived": True, "updated_at_ms": 999},
                    {"session_id": "s-1", "title": "论文讨论", "is_thread": True, "archived": False, "pinned": False, "updated_at_ms": 200},
                    {"session_id": "s-pin", "title": "置顶项目", "is_thread": True, "archived": False, "pinned": True, "updated_at_ms": 100},
                    {"session_id": "s-main", "title": "呼叫 Muse", "is_thread": False, "archived": False, "updated_at_ms": 300},
                ]
            }
        if method == "session.start":
            return {"session_id": "s-new-1"}
        if method == "session.rename":
            return {"ok": True}
        if method == "chat.history":
            return {
                "chat_events": [
                    {
                        "seq": 500,
                        "event_name": "message.assistant",
                        "payload": {
                            "message_id": "m-side-500",
                            "display_text": "侧边会话回复",
                            "status": "completed",
                            "is_thread": True,
                            "session_id": "s-1",
                        },
                    }
                ]
            }
        if method == "chat.stream":
            return {"message_id": "ack-side-1"}
        raise AssertionError(method)

    client = muse.MainChatClient(lambda: "hatch_sess=fake", lambda e: None)
    monkeypatch.setattr(client, "_connect", lambda stop_event=None: FakeGateway(handler))

    # 1. cancel_chat with and without session_id
    r_main = client.cancel_chat()
    assert r_main == {"cancelled": True, "message_id": "m-stop"}
    assert calls_log[-1] == ("chat.cancel", {"body": {}, "timeout": muse.CALL_TIMEOUT})
    r_side = client.cancel_chat(session_id="s-1")
    assert r_side["cancelled"] is True
    assert calls_log[-1][1]["body"] == {"session_id": "s-1"}

    # 2. list_sessions sorts main chat first, then pinned, then newest, excluding archived
    sessions = client.list_sessions()
    assert [(s["session_id"], s["title"]) for s in sessions] == [
        (None, "呼叫 Muse"),
        ("s-pin", "置顶项目"),
        ("s-1", "论文讨论"),
    ]

    # 3. start_session creates and renames
    created = client.start_session("新主题")
    assert created == {"session_id": "s-new-1", "title": "新主题", "renamed": True}
    assert calls_log[-2][0] == "session.start"
    assert calls_log[-1] == ("session.rename", {"body": {"session_id": "s-new-1", "title": "新主题"}, "timeout": muse.CALL_TIMEOUT})

    # 4. history(session_id=...) includes is_thread=True rows marked session_scoped=True
    assert client.history(after_seq=0) == []  # main chat still excludes is_thread=True!
    side_rows = client.history(after_seq=0, session_id="s-1")
    assert len(side_rows) == 1
    assert side_rows[0]["text"] == "侧边会话回复"
    assert side_rows[0]["session_scoped"] is True and side_rows[0]["session_id"] == "s-1"

    # 5. send_text(..., session_id="s-1") attaches session_id; main chat omits it
    client.send_text("hello side", "req-side-1", session_id="s-1")
    assert calls_log[-1][1]["body"]["session_id"] == "s-1"
    client.send_text("hello main", "req-main-1")
    assert "session_id" not in calls_log[-1][1]["body"]


def test_stream_sessions_updated_invokes_on_session_hint(monkeypatch):
    hints = []
    stop = threading.Event()

    def on_hint(sid):
        hints.append(sid)
        stop.set()

    client = muse.MainChatClient(lambda: "hatch_sess=fake", lambda e: None, on_session_hint=on_hint)

    class FakeStream:
        def __init__(self, frames):
            self.frames = list(frames)

        def _open(self, method, **kwargs):
            return 1

        def _read_frame(self):
            if self.frames:
                return self.frames.pop(0)
            while not stop.is_set():
                time.sleep(0.005)
            raise muse._Cancelled()

        def close(self):
            pass

    resp = ServiceFrame(stream_id=1)
    resp.response.status = 200
    chunk = ServiceFrame(stream_id=1)
    chunk.body_chunk.data = (
        json.dumps({"type": "event", "event": "sessions.updated", "payload": {"session_id": "s-42"}}) + "\n"
    ).encode()
    monkeypatch.setattr(client, "_connect", lambda stop_event=None: FakeStream([resp, chunk]))
    monkeypatch.setattr(client, "_history", lambda *args: [])
    client.watch(stop)
    assert hints == ["s-42"]


def test_bridge_sessions_switch_new_stop_rename_and_routing(tmp_path):
    state = _make_state(tmp_path)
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
            self.cancelled = []
            self.renamed = []
            self.sent = []
            self.side_history = [
                {
                    "message_id": "m-old-side",
                    "seq": 200,
                    "role": "assistant",
                    "text": "上次的旧结论",
                    "completed": True,
                    "source": "history",
                    "is_thread": True,
                    "session_id": "s-vps",
                    "session_scoped": True,
                }
            ]

        def cancel_chat(self, session_id=None, stop_event=None):
            self.cancelled.append(session_id)
            return {"cancelled": True, "message_id": "m-9"}

        def list_sessions(self, include_archived=False, stop_event=None):
            return [
                {"session_id": None, "title": "主聊天", "is_thread": False, "pinned": False, "updated_at_ms": 300},
                {"session_id": "s-vps", "title": "讨论我的vps服务器", "is_thread": True, "pinned": False, "updated_at_ms": 200},
                {"session_id": "s-paper", "title": "硕士第二个工作", "is_thread": True, "pinned": True, "updated_at_ms": 100},
            ]

        def start_session(self, title=None, stop_event=None):
            return {"session_id": "s-created", "title": title or "新会话", "renamed": bool(title)}

        def rename_session(self, session_id, title, stop_event=None):
            self.renamed.append((session_id, title))
            return {"session_id": session_id, "title": title}

        def history(self, after_seq=0, limit=30, *, session_id=None):
            if session_id == "s-vps":
                return [r for r in self.side_history if r["seq"] > after_seq]
            return []

        def send_text(self, text, request_id, *, session_id=None):
            self.sent.append((text, session_id))
            return {"status": "accepted", "message_id": "ack-" + request_id}

    fake_muse = FakeMuse()
    bridge = WeixinBridge(config, state, fake_muse, SimpleNamespace())

    def wait_outbox(prefix: str) -> str:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            row = state.db.execute(
                "SELECT text FROM outbox WHERE id LIKE ? ORDER BY rowid DESC LIMIT 1",
                (prefix + "%",),
            ).fetchone()
            if row:
                return row["text"]
            time.sleep(0.02)
        raise AssertionError(f"timed out waiting for {prefix}")

    try:
        # 1. /session (singular alias) and /sessions list main chat + side sessions
        state.ingest({"msgs": [_wx_msg(1, "/session")]}, "owner", on_session_command=bridge._handle_session_command)
        list_reply = wait_outbox("session:wx:1:0")
        assert "0. 主聊天 👈 当前" in list_reply
        assert "1. 讨论我的vps服务器" in list_reply
        assert "2. 📌 硕士第二个工作" in list_reply

        # 2. /session 1 (or /switch 1) switches to s-vps, sets baseline=200 (doesn't dump old history), shows preview
        state.ingest({"msgs": [_wx_msg(2, "/session 1")]}, "owner", on_session_command=bridge._handle_session_command)
        sw_reply = wait_outbox("session:wx:2:0")
        assert "讨论我的vps服务器" in sw_reply and "上次的旧结论" in sw_reply
        assert state.active_session() == {"session_id": "s-vps", "title": "讨论我的vps服务器"}
        assert state.session_baseline("s-vps") == 200
        assert "讨论我的vps服务器" in bridge._format_status()

        # 3. Normal text sent while in s-vps captures session_id='s-vps' in inbox payload
        state.ingest({"msgs": [_wx_msg(3, "查下磁盘占用")]}, "owner", on_session_command=bridge._handle_session_command)
        in_row = state.claim_incoming()
        assert in_row is not None and json.loads(in_row["payload"])["session_id"] == "s-vps"

        # 4. Side session poll delivers ONLY new reply (seq > 200) without 【主聊天】 prefix;
        #    Main-chat proactive message while in side session gets 【主聊天】 prefix!
        fake_muse.side_history.append({
            "message_id": "m-new-side",
            "seq": 205,
            "role": "assistant",
            "text": "磁盘还有 50% 空余",
            "completed": True,
            "source": "history",
            "is_thread": True,
            "session_id": "s-vps",
            "session_scoped": True,
        })
        bridge._poll_side_session_once()
        side_out = state.db.execute("SELECT text FROM outbox WHERE id='muse:m-new-side:0'").fetchone()
        assert side_out is not None and side_out["text"] == "磁盘还有 50% 空余"
        assert state.db.execute("SELECT 1 FROM outbox WHERE id='muse:m-old-side:0'").fetchone() is None

        bridge.receive_muse({
            "message_id": "m-main-proactive",
            "seq": 206,
            "role": "assistant",
            "text": "定时提醒：喝水啦",
            "completed": True,
            "source": "live",
        })
        main_out = state.db.execute("SELECT text FROM outbox WHERE id='muse:m-main-proactive:0'").fetchone()
        assert main_out is not None and main_out["text"].startswith("【主聊天】\n")

        # 5. /stop cancels active side session; /rename renames it; /new creates & switches; /main returns
        state.ingest({"msgs": [_wx_msg(4, "/stop")]}, "owner", on_session_command=bridge._handle_session_command)
        stop_reply = wait_outbox("session:wx:4:0")
        assert "已停止" in stop_reply and fake_muse.cancelled == ["s-vps"]

        state.ingest({"msgs": [_wx_msg(5, "/rename 服务器运维")]}, "owner", on_session_command=bridge._handle_session_command)
        ren_reply = wait_outbox("session:wx:5:0")
        assert "服务器运维" in ren_reply and state.active_session()["title"] == "服务器运维"

        state.ingest({"msgs": [_wx_msg(6, "/new 临时实验")]}, "owner", on_session_command=bridge._handle_session_command)
        new_reply = wait_outbox("session:wx:6:0")
        assert "临时实验" in new_reply and state.active_session() == {"session_id": "s-created", "title": "临时实验"}

        state.ingest({"msgs": [_wx_msg(7, "/main")]}, "owner", on_session_command=bridge._handle_session_command)
        main_reply = wait_outbox("session:wx:7:0")
        assert "已切回 Muse 主聊天" in main_reply and state.active_session()["session_id"] is None
    finally:
        state.close()


def test_config_reserves_stop_and_session_commands(tmp_path):
    for name in ("stop", "cancel", "session", "sessions", "new", "switch", "main", "rename"):
        bad = tmp_path / f"bad_{name}.json"
        bad.write_text(json.dumps({"commands": {name: {"url": "http://127.0.0.1:9000/x"}}}), encoding="utf-8")
        with pytest.raises(ConfigurationError):
            Config.load(bad)
