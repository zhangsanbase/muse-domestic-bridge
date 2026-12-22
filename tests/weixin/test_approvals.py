"""Offline regressions for Muse sentinel approvals sync and WeChat /approve commands.

No test accesses a real network or credential file.
"""
from __future__ import annotations

import json
import queue
import threading
import time
from types import SimpleNamespace

import pytest
from muse_cli.gateway import ServiceFrame

from muse_weixin_bridge import approvals, muse
from muse_weixin_bridge.config import Config, ConfigurationError, write_private_json
from muse_weixin_bridge.runtime import WeixinBridge
from muse_weixin_bridge.weixin_state import WeixinState


def _raw_approval(
    aid: str = "appr-001",
    *,
    status: str = "pending",
    revision: int = 3,
    requested_at_ms: int = 1_000_000,
    expires_at_ms: int = 2_000_000,
    host: str = "api.example.com",
    method: str = "POST",
    path: str = "/v1/send",
    options=None,
):
    if options is None:
        options = [
            {"kind": "allow_once", "label_text": "Allow once"},
            {
                "kind": "allow_always_scoped",
                "label_text": "Allow always for api.example.com",
                "scope": "destination_domain",
            },
            {"kind": "deny", "label_text": "Deny"},
        ]
    return {
        "approval_id": aid,
        "status": status,
        "message_revision": revision,
        "requested_at_ms": requested_at_ms,
        "request_expires_at_ms": expires_at_ms,
        "host": host,
        "method": method,
        "path": path,
        "display": {
            "permission_question": {"text": "{assistant} wants to contact \u2068api.example.com\u2069"},
            "short_explanation": "Muse wants to send a webhook request",
            "action_description": f"{method} {host}{path}",
            "request_preview_document": {
                "blocks": [
                    {
                        "rows": [
                            {"label": "Target", "value": f"https://{host}{path}"},
                            {"label": "Method", "value": method},
                        ]
                    }
                ]
            },
        },
        "decision_options": options,
    }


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


def test_normalize_approvals_filters_dedups_and_formats():
    now_ms = 1_500_000
    payload = {
        "pending_approvals": [
            _raw_approval("appr-old", expires_at_ms=1_400_000),
            _raw_approval("appr-done", status="approved"),
            _raw_approval("appr-1", revision=1, requested_at_ms=1_100_000),
            _raw_approval("appr-1", revision=2, requested_at_ms=1_200_000),
            _raw_approval("appr-2", revision=5, requested_at_ms=1_050_000, options=[{"kind": "allow_once"}, {"kind": "deny"}]),
        ]
    }
    rows = approvals.normalize_approvals(payload, now_ms=now_ms)
    assert [r["id"] for r in rows] == ["appr-2", "appr-1"]
    assert rows[1]["revision"] == 2
    assert "\u2068" not in rows[1]["title"]
    assert rows[1]["title"] == "Muse wants to contact api.example.com"
    assert rows[1]["details"][0] == {"label": "Target", "value": "https://api.example.com/v1/send"}

    # Build decision body for scoped allow_always_scoped vs allow_always
    scoped_opt = rows[1]["options"][1]
    body = approvals.build_decision_body(rows[1], scoped_opt)
    assert body == {
        "approval_id": "appr-1",
        "decision": "allow_always_scoped",
        "notification_channel": "ui",
        "expected_message_revision": 2,
        "always_scope": "destination_domain",
    }
    always_body = approvals.build_decision_body(
        rows[1], {"kind": "allow_always", "label": "Allow always", "scope": "tool"}
    )
    assert always_body["always_scope"] == "tool"
    assert always_body["allow_always_scope"] == "tool"

    # Option resolution by index, kind, and Chinese/English aliases
    opts = rows[1]["options"]
    assert approvals.resolve_option(opts, "1")["kind"] == "allow_once"
    assert approvals.resolve_option(opts, "允许")["kind"] == "allow_once"
    assert approvals.resolve_option(opts, "始终")["kind"] == "allow_always_scoped"
    assert approvals.resolve_option(opts, "拒绝")["kind"] == "deny"
    assert approvals.resolve_option(opts, "99") is None

    prompt = approvals.format_approval_prompt(rows[1], "1", now_ms=now_ms, single_pending=True)
    assert "【Muse 待审批 #1" in prompt
    assert "目标：POST https://api.example.com/v1/send" in prompt
    assert "1. 允许一次（Allow once）" in prompt
    assert "直接回数字 1~3" in prompt
    assert "/approve #1 看详情" in prompt

    verbose_prompt = approvals.format_approval_prompt(rows[1], "1", now_ms=now_ms, single_pending=True, verbose=True)
    assert "Target：https://api.example.com/v1/send" in verbose_prompt
    assert "Method：POST" in verbose_prompt


def test_muse_client_list_decide_and_snapshot_hint(monkeypatch):
    class FakeGateway:
        def __init__(self, result=None, error=None):
            self.result, self.error = result, error
            self.calls = []
            self.closed = False

        def call_json(self, method, **kwargs):
            self.calls.append((method, kwargs))
            if self.error is not None:
                raise self.error
            return self.result

        def close(self):
            self.closed = True

    now_ms = int(time.time() * 1000)
    raw_row = _raw_approval("appr-xyz", revision=7, expires_at_ms=now_ms + 300_000)
    gw_list = FakeGateway({"pending_approvals": [raw_row]})
    client = muse.MainChatClient(lambda: "hatch_sess=fake", lambda e: None)
    monkeypatch.setattr(client, "_connect", lambda stop_event=None: gw_list)
    rows = client.list_approvals()
    assert len(rows) == 1 and rows[0]["id"] == "appr-xyz"
    assert gw_list.calls[0][0] == "egress.approvals"
    assert gw_list.closed

    # 501 maps to ApprovalsUnsupported
    gw_501 = FakeGateway(error=muse._UpstreamGatewayError(501, "private-not-implemented"))
    monkeypatch.setattr(client, "_connect", lambda stop_event=None: gw_501)
    with pytest.raises(muse.ApprovalsUnsupported) as exc_501:
        client.list_approvals()
    assert exc_501.value.http_status == 501 and "private" not in str(exc_501.value)

    # decide_approval passes path_params and body
    gw_decide = FakeGateway({"ok": True})
    monkeypatch.setattr(client, "_connect", lambda stop_event=None: gw_decide)
    client.decide_approval(rows[0], rows[0]["options"][0])
    assert gw_decide.calls[0][0] == "egress.approval.decide"
    assert gw_decide.calls[0][1]["path_params"] == {"approval_id": "appr-xyz"}
    assert gw_decide.calls[0][1]["body"]["expected_message_revision"] == 7
    assert gw_decide.closed

    # 409 conflict maps to non-retryable MuseError preserving http_status
    gw_409 = FakeGateway(error=muse._UpstreamGatewayError(409, "private-conflict"))
    monkeypatch.setattr(client, "_connect", lambda stop_event=None: gw_409)
    with pytest.raises(muse.MuseError) as exc_409:
        client.decide_approval(rows[0], rows[0]["options"][0])
    assert exc_409.value.http_status == 409 and exc_409.value.retryable is False
    assert "private" not in str(exc_409.value)

    # approvals.snapshot live stream event triggers on_approval_hint callback
    hints = []
    stop = threading.Event()

    def on_hint():
        hints.append(True)
        stop.set()

    stream_client = muse.MainChatClient(lambda: "hatch_sess=fake", lambda e: None, on_approval_hint=on_hint)

    class FakeStream(FakeGateway):
        def __init__(self, frames):
            super().__init__()
            self.frames = list(frames)

        def _open(self, method, **kwargs):
            return 1

        def _read_frame(self):
            if self.frames:
                return self.frames.pop(0)
            while not stop.is_set():
                time.sleep(0.005)
            raise muse._Cancelled()

    resp_frame = ServiceFrame(stream_id=1)
    resp_frame.response.status = 200
    body_frame = ServiceFrame(stream_id=1)
    body_frame.body_chunk.data = (json.dumps({"type": "event", "event": "approvals.snapshot"}) + "\n").encode()
    monkeypatch.setattr(stream_client, "_connect", lambda stop_event=None: FakeStream([resp_frame, body_frame]))
    monkeypatch.setattr(stream_client, "_history", lambda *args: [])
    stream_client.watch(stop)
    assert hints == [True]


def test_bridge_approval_poll_dedup_revision_and_resolve_expiry(tmp_path):
    now = [1000.0]
    state = _make_state(tmp_path, clock=lambda: now[0])
    # Even if user paused external /notify off, Muse approvals must still notify!
    state.put("notify_enabled", False)

    secrets_path = tmp_path / "secrets.json"
    write_private_json(secrets_path, {"muse_cookie": "hatch_sess=fake"})
    config = Config(
        path=tmp_path / "config.json",
        app_id="",
        secrets_file=secrets_path,
        data_dir=tmp_path / "state",
    )

    pending_box = [[
        approvals.approval_row(
            _raw_approval("appr-1", revision=1, expires_at_ms=int((now[0] + 300) * 1000)),
            int(now[0] * 1000),
        )
    ]]

    class FakeMuse:
        def __init__(self):
            self.decided = []

        def list_approvals(self, stop_event=None):
            return list(pending_box[0])

        def decide_approval(self, approval, option, stop_event=None):
            self.decided.append((approval["id"], approval["revision"], option["kind"]))
            return {"ok": True}

    fake_muse = FakeMuse()
    bridge = WeixinBridge(config, state, fake_muse, SimpleNamespace())
    try:
        # 1. First poll notifies #1
        bridge._poll_approvals_once(notify=True)
        out1 = state.claim_outgoing()
        assert out1 is not None and "【Muse 待审批 #1" in out1["text"]
        assert state.claim_outgoing() is None

        # 2. Second poll with identical revision produces no duplicate notification
        bridge._poll_approvals_once(notify=True)
        assert state.claim_outgoing() is None

        # 3. Revision bump keeps code #1 and sends updated notification
        pending_box[0] = [
            approvals.approval_row(
                _raw_approval("appr-1", revision=2, expires_at_ms=int((now[0] + 300) * 1000)),
                int(now[0] * 1000),
            )
        ]
        bridge._poll_approvals_once(notify=True)
        row_rev2 = state.db.execute(
            "SELECT id, text, state FROM outbox WHERE state='pending' ORDER BY rowid DESC LIMIT 1"
        ).fetchone()
        assert row_rev2 is not None and "【Muse 待审批（已更新） #1" in row_rev2["text"]

        # 4. If resolved elsewhere (disappears from sentinel), unsent outbox prompt expires cleanly
        #    and short code resets back to #1 for the next brand-new approval!
        pending_box[0] = []
        bridge._poll_approvals_once(notify=True)
        assert state.claim_outgoing() is None
        expired = state.db.execute("SELECT state, error FROM outbox WHERE id=?", (row_rev2["id"],)).fetchone()
        assert (expired["state"], expired["error"]) == ("expired", "approval_resolved")

        pending_box[0] = [
            approvals.approval_row(
                _raw_approval("appr-brand-new", revision=1, expires_at_ms=int((now[0] + 300) * 1000)),
                int(now[0] * 1000),
            )
        ]
        bridge._poll_approvals_once(notify=True)
        out_next = state.claim_outgoing()
        assert out_next is not None and "【Muse 待审批 #1" in out_next["text"]
    finally:
        state.close()


def test_weixin_approve_commands_decide_stale_guard_and_filter(tmp_path):
    now = [2000.0]
    state = _make_state(tmp_path, clock=lambda: now[0])
    secrets_path = tmp_path / "secrets.json"
    write_private_json(secrets_path, {"muse_cookie": "hatch_sess=fake"})
    wl = tmp_path / "filter_words.txt"
    wl.write_text("SecretHost\n", encoding="utf-8")
    config = Config(
        path=tmp_path / "config.json",
        app_id="",
        secrets_file=secrets_path,
        data_dir=tmp_path / "state",
        filter_words_file=wl,
    )

    r1 = approvals.approval_row(
        _raw_approval("appr-alpha", revision=4, expires_at_ms=int((now[0] + 300) * 1000)),
        int(now[0] * 1000),
    )
    r2 = approvals.approval_row(
        _raw_approval("appr-beta", revision=1, host="SecretHost.internal", expires_at_ms=int((now[0] + 300) * 1000)),
        int(now[0] * 1000),
    )
    pending_box = [[r1]]

    class FakeMuse:
        def __init__(self):
            self.decided = []

        def list_approvals(self, stop_event=None):
            return list(pending_box[0])

        def decide_approval(self, approval, option, stop_event=None):
            self.decided.append((approval["id"], approval["revision"], option["kind"]))
            return {"ok": True}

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
        raise AssertionError(f"timed out waiting for outbox {prefix}")

    try:
        # Initial poll registers #1 (appr-alpha, rev 4)
        bridge._poll_approvals_once(notify=True)
        assert "待处理 1 项" in bridge._format_status()
        assert "/approve" in bridge._format_help()

        # 1. Revision changes before user sends /approve 1 -> refuses stale decision & prompts re-review
        pending_box[0] = [
            approvals.approval_row(
                _raw_approval("appr-alpha", revision=5, expires_at_ms=int((now[0] + 300) * 1000)),
                int(now[0] * 1000),
            )
        ]
        state.ingest({"msgs": [_wx_msg(10, "/approve 1")]}, "owner", on_approval_command=bridge._handle_approval_command)
        stale_reply = wait_outbox("approve:wx:10:0")
        assert "内容已更新" in stale_reply and fake_muse.decided == []

        # 2. Now user confirms /approve 1 against rev 5 -> succeeds!
        state.ingest({"msgs": [_wx_msg(11, "/approve 1")]}, "owner", on_approval_command=bridge._handle_approval_command)
        ok_reply = wait_outbox("approve:wx:11:0")
        assert "已提交审批 #1" in ok_reply
        assert fake_muse.decided == [("appr-alpha", 5, "allow_once")]
        assert state.active_approvals() == []

        # 3. Multiple pending approvals + outbound filter check on SecretHost
        pending_box[0] = [r1, r2]
        bridge._poll_approvals_once(notify=True)
        # r2's proactive prompt should be safely replaced by filter notice mentioning #2
        filtered_rows = list(state.db.execute("SELECT text FROM outbox WHERE text LIKE '%命中出站过滤规则%'"))
        assert any("#2" in row["text"] for row in filtered_rows)

        # Single-arg /approve 1 is rejected as ambiguous when 2 approvals are pending
        state.ingest({"msgs": [_wx_msg(12, "/approve 1")]}, "owner", on_approval_command=bridge._handle_approval_command)
        amb_reply = wait_outbox("approve:wx:12:0")
        assert "有多条待审批" in amb_reply

        # Explicit /approve #2 拒绝 succeeds
        state.ingest({"msgs": [_wx_msg(13, "/approve #2 拒绝")]}, "owner", on_approval_command=bridge._handle_approval_command)
        deny_reply = wait_outbox("approve:wx:13:0")
        assert "已提交审批 #2" in deny_reply
        assert fake_muse.decided[-1] == ("appr-beta", 1, "deny")
    finally:
        state.close()


def test_config_approvals_toggle_and_reserved_command_guard(tmp_path):
    cfg_path = tmp_path / "config.json"
    cfg_path.write_text(json.dumps({"approvals_enabled": False}), encoding="utf-8")
    assert Config.load(cfg_path).approvals_enabled is False

    bad_cmd = tmp_path / "bad_approve.json"
    bad_cmd.write_text(json.dumps({"commands": {"approve": {"url": "http://127.0.0.1:9000/a"}}}), encoding="utf-8")
    with pytest.raises(ConfigurationError):
        Config.load(bad_cmd)


def test_approvals_loop_handles_unsupported_gracefully_without_crashing(tmp_path):
    state = _make_state(tmp_path)
    secrets_path = tmp_path / "secrets.json"
    write_private_json(secrets_path, {"muse_cookie": "hatch_sess=fake"})
    config = Config(
        path=tmp_path / "config.json",
        app_id="",
        secrets_file=secrets_path,
        data_dir=tmp_path / "state",
    )
    called = threading.Event()

    class UnsupportedMuse:
        on_approval_hint = None

        def list_approvals(self, stop_event=None):
            called.set()
            raise muse.ApprovalsUnsupported("approvals_unsupported", "approvals", retryable=False, http_status=501)

    bridge = WeixinBridge(config, state, UnsupportedMuse(), SimpleNamespace())
    bridge.baseline_ready.set()
    t = threading.Thread(target=bridge._approvals_loop, daemon=True)
    t.start()
    try:
        assert called.wait(timeout=3.0)
        # Wait briefly for health state update, then verify loop stays alive until stopped
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and bridge.health.get("approvals") != "unsupported":
            time.sleep(0.02)
        assert bridge.health.get("approvals") == "unsupported"
        assert t.is_alive()
        assert "账号暂不支持" in bridge._format_status()
    finally:
        bridge.stop_event.set()
        bridge._approvals_wake.set()
        t.join(timeout=2.0)
        assert not t.is_alive()
        state.close()


def test_direct_numeric_and_quote_reply_approval_shortcuts(tmp_path):
    now = [3000.0]
    state = _make_state(tmp_path, clock=lambda: now[0])
    secrets_path = tmp_path / "secrets.json"
    write_private_json(secrets_path, {"muse_cookie": "hatch_sess=fake"})
    config = Config(
        path=tmp_path / "config.json",
        app_id="",
        secrets_file=secrets_path,
        data_dir=tmp_path / "state",
    )
    r1 = approvals.approval_row(
        _raw_approval("appr-one", revision=1, expires_at_ms=int((now[0] + 300) * 1000)),
        int(now[0] * 1000),
    )
    r2 = approvals.approval_row(
        _raw_approval("appr-two", revision=1, host="two.example.com", expires_at_ms=int((now[0] + 300) * 1000)),
        int(now[0] * 1000),
    )
    pending_box = [[]]

    class FakeMuse:
        def __init__(self):
            self.decided = []

        def list_approvals(self, stop_event=None):
            return list(pending_box[0])

        def decide_approval(self, approval, option, stop_event=None):
            self.decided.append((approval["id"], option["kind"]))
            return {"ok": True}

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
        # 1. With NO active approval, bare "1" goes to normal Muse inbox
        state.ingest({"msgs": [_wx_msg(1, "1")]}, "owner", on_approval_command=bridge._handle_approval_command)
        normal = state.claim_incoming()
        assert normal is not None and normal["text"] == "1"

        # 2. With 1 active approval, bare "1" directly decides it (does NOT enter inbox!)
        pending_box[0] = [r1]
        bridge._poll_approvals_once(notify=True)
        out_prompt = state.claim_outgoing()
        state.outgoing_sent(out_prompt["id"], "wx-appr-1")

        state.ingest({"msgs": [_wx_msg(2, "1")]}, "owner", on_approval_command=bridge._handle_approval_command)
        assert state.claim_incoming() is None
        reply = wait_outbox("approve:wx:2:0")
        assert "已提交审批 #1" in reply
        assert fake_muse.decided == [("appr-one", "allow_once")]

        # 3. With 2 active approvals, bare "1" is intercepted safely (NOT sent to Muse inbox, NOT mis-approved!)
        pending_box[0] = [r1, r2]
        bridge._poll_approvals_once(notify=True)
        # Deliver both prompts and record remote_id for #2
        rem_for_2 = None
        while True:
            out = state.claim_outgoing()
            if not out:
                break
            rid = "wx-rem-" + out["id"]
            state.outgoing_sent(out["id"], rid)
            if "【Muse 待审批 #2" in out["text"]:
                rem_for_2 = rid
        assert rem_for_2 is not None

        state.ingest({"msgs": [_wx_msg(30, "1")]}, "owner", on_approval_command=bridge._handle_approval_command)
        assert state.claim_incoming() is None
        bare_amb = wait_outbox("approve:wx:30:0")
        assert "有多条待审批" in bare_amb and "#1" in bare_amb and "#2" in bare_amb
        assert fake_muse.decided == [("appr-one", "allow_once")]

        # 4. Quoting prompt #2 and replying "3" decides #2 without ambiguity
        quote_msg = {
            "message_id": 3,
            "from_user_id": "owner",
            "message_type": 1,
            "message_state": 2,
            "create_time_ms": 2000,
            "context_token": "ctx-3",
            "item_list": [{
                "type": 1,
                "text_item": {"text": "3"},
                "ref_msg": {"message_item": {"msg_id": rem_for_2}},
            }],
        }
        state.ingest({"msgs": [quote_msg]}, "owner", on_approval_command=bridge._handle_approval_command)
        assert state.claim_incoming() is None
        q_reply = wait_outbox("approve:wx:3:0")
        assert "已提交审批 #2" in q_reply
        assert fake_muse.decided[-1] == ("appr-two", "deny")
    finally:
        state.close()


