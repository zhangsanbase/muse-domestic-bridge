# SPDX-License-Identifier: Apache-2.0
# Sentinel approval normalization adapted from nikships/muse-cli (MIT).
# See THIRD_PARTY_NOTICES.md and licenses/muse-cli-MIT.txt.
"""Normalize, format, and resolve Muse sentinel human-in-the-loop approvals."""
from __future__ import annotations

import hashlib
import time
from typing import Any

MAX_DETAIL_ROWS = 5
MAX_FIELD_CHARS = 300
MAX_DETAIL_VALUE_CHARS = 180

_ALLOW_ONCE_ALIASES = frozenset({
    "y", "yes", "ok", "allow", "once", "allow_once",
    "允许", "允许一次", "同意", "确认", "批准", "通过",
})
_ALLOW_ALWAYS_ALIASES = frozenset({
    "always", "all", "allow_always", "allow_always_scoped",
    "始终", "总是", "永久", "始终允许", "永久允许", "一直允许",
})
_DENY_ALIASES = frozenset({
    "n", "no", "deny", "reject", "cancel", "block",
    "拒绝", "取消", "否", "不同意", "驳回",
})

_KIND_HINTS = {
    "allow_once": "允许一次",
    "allow_always": "始终允许",
    "allow_always_scoped": "按范围始终允许",
    "deny": "拒绝",
}


def _plain(value: Any) -> str:
    # Display text wraps names in Unicode isolate characters (U+2068 ... U+2069).
    if not isinstance(value, str):
        return ""
    return value.replace("\u2068", "").replace("\u2069", "").strip()


def _text(value: Any) -> str | None:
    cleaned = _plain(value)
    return cleaned or None


def _num(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _truncate(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    return text[: max(1, limit - 1)].rstrip() + "…"


def _has_cjk(text: str) -> bool:
    return any("\u4e00" <= ch <= "\u9fff" for ch in text)


def _preview(value: Any) -> str | None:
    """Extract a readable summary field from a payload preview without dumping JSON."""
    if isinstance(value, str):
        return _text(value)
    if isinstance(value, dict):
        for key in (
            "action_label", "action_description", "title", "summary",
            "description", "display_name", "action", "name",
        ):
            found = _text(value.get(key))
            if found:
                return found
    return None


def _option(raw: Any) -> dict | None:
    if isinstance(raw, str):
        cleaned = _plain(raw)
        if not cleaned:
            return None
        return {"kind": cleaned, "label": cleaned.replace("_", " "), "scope": None}
    if not isinstance(raw, dict):
        return None
    kind = _text(raw.get("kind"))
    if not kind:
        return None
    label_text = _text(raw.get("label_text"))
    label_obj = raw.get("label") if isinstance(raw.get("label"), dict) else {}
    scope = _text(raw.get("scope")) or _text(label_obj.get("scope"))
    label = label_text or _text(label_obj.get("kind")) or kind.replace("_", " ")
    return {"kind": kind, "label": label, "scope": scope}


def _rows(items: Any) -> list[dict[str, str]]:
    out: list[dict[str, str]] = []
    if not isinstance(items, list):
        return out
    for row in items:
        if not isinstance(row, dict):
            continue
        label = _text(row.get("label"))
        value = _text(row.get("value"))
        if label and value:
            out.append({"label": label, "value": value})
    return out


def _details(display: dict) -> list[dict[str, str]]:
    doc = display.get("request_preview_document")
    blocks = doc.get("blocks") if isinstance(doc, dict) else None
    rows: list[dict[str, str]] = []
    if isinstance(blocks, list):
        for block in blocks:
            if isinstance(block, dict):
                rows.extend(_rows(block.get("rows")))
    return rows or _rows(display.get("detail_rows"))


def is_approval_expired(row: dict, now_ms: int | None = None) -> bool:
    deadline = _num(row.get("expires_at_ms"))
    if deadline is None or deadline <= 0:
        return False
    current = int(time.time() * 1000) if now_ms is None else int(now_ms)
    return deadline <= current


def approval_row(raw: Any, now_ms: int) -> dict | None:
    """Normalize one sentinel approval record into a stable bridge representation."""
    if not isinstance(raw, dict):
        return None
    status = raw.get("status")
    if status is not None and status != "pending":
        return None
    aid = _text(raw.get("approval_id"))
    if not aid:
        return None
    exp = _num(raw.get("request_expires_at_ms"))
    if exp is None:
        exp = _num(raw.get("expires_at_ms"))
    if exp is not None and 0 < exp <= now_ms:
        return None

    display = raw.get("display") if isinstance(raw.get("display"), dict) else {}
    scope = raw.get("scope") if isinstance(raw.get("scope"), dict) else {}
    host = _text(raw.get("host"))
    method = _text(raw.get("method"))
    path = _text(raw.get("path"))
    preview_action = _preview(raw.get("payload_preview") or raw.get("payload"))

    summary = (
        _text(display.get("short_explanation"))
        or _text(display.get("purpose_summary"))
        or _text(display.get("rich_explanation"))
        or _text(display.get("scope_summary"))
        or _text(raw.get("purpose_summary"))
        or _text(raw.get("short_explanation"))
        or _text(raw.get("rich_explanation"))
        or preview_action
        or _text(display.get("reason"))
        or _text(raw.get("reason"))
        or ""
    )
    action = (
        _text(display.get("action_description"))
        or _text(display.get("action_label"))
        or _text(raw.get("action_description"))
        or _text(raw.get("action_label"))
        or preview_action
    )
    if not action and host:
        action = f"{method + ' ' if method else ''}{host}{path or ''}"
    action = (
        action
        or _text(display.get("display_name"))
        or _text(raw.get("display_name"))
        or _text(display.get("reason"))
        or _text(raw.get("reason"))
        or "需要确认的操作"
    )
    question = display.get("permission_question")
    title = _text(question.get("text")) if isinstance(question, dict) else None
    if title:
        name = summary.split(" wants ", 1)[0] if " wants " in summary else "Muse"
        title = title.replace("{assistant}", name)
    title = title or _text(display.get("summary_title")) or action

    raw_opts = raw.get("decision_options")
    opts: list[dict] = []
    if isinstance(raw_opts, list):
        seen: set[tuple[str, str | None]] = set()
        for item in raw_opts:
            opt = _option(item)
            if opt is not None:
                key = (opt["kind"], opt.get("scope"))
                if key not in seen:
                    seen.add(key)
                    opts.append(opt)
    elif "decision_options" not in raw:
        opts = [
            {"kind": "allow_once", "label": "Allow", "scope": None},
            {"kind": "deny", "label": "Deny", "scope": None},
        ]

    rev = _num(raw.get("message_revision"))
    if rev is not None and rev < 0:
        rev = None

    session_id = (
        _text(raw.get("session_scope_id"))
        or _text(raw.get("session_id"))
        or _text(scope.get("session_scope_id"))
        or _text(scope.get("session_id"))
    )
    return {
        "id": aid,
        "session_id": session_id,
        "title": title,
        "action": action,
        "summary": summary,
        "details": _details(display),
        "expires_at_ms": exp,
        "revision": rev,
        "options": opts,
    }


def normalize_approvals(payload: Any, now_ms: int | None = None) -> list[dict]:
    """Keep active pending, unexpired approvals; the newest row wins per approval_id."""
    if not isinstance(payload, dict):
        return []
    current_ms = int(time.time() * 1000) if now_ms is None else int(now_ms)
    rows = payload.get("pending_approvals")
    if not isinstance(rows, list):
        rows = payload.get("pending")
    if not isinstance(rows, list):
        return []
    newest: dict[str, tuple[int, dict]] = {}
    for entry in rows:
        if not isinstance(entry, dict):
            continue
        aid = _text(entry.get("approval_id"))
        if not aid:
            continue
        requested_at = _num(entry.get("requested_at_ms")) or 0
        if aid not in newest or requested_at >= newest[aid][0]:
            newest[aid] = (requested_at, entry)
    result: list[dict] = []
    for _, raw in sorted(newest.values(), key=lambda pair: pair[0]):
        row = approval_row(raw, current_ms)
        if row is not None:
            result.append(row)
    return result


def build_decision_body(row: dict, option: dict) -> dict:
    """Build the POST /approvals/{approval_id}/decide JSON body."""
    aid = _text(row.get("id"))
    decision = _text(option.get("kind"))
    if not aid or not decision:
        raise ValueError("invalid_approval_decision")
    body: dict[str, Any] = {
        "approval_id": aid,
        "decision": decision,
        "notification_channel": "ui",
    }
    rev = _num(row.get("revision"))
    if rev is not None and rev >= 0:
        body["expected_message_revision"] = rev
    scope = _text(option.get("scope"))
    if scope:
        body["always_scope"] = scope
        if decision == "allow_always":
            body["allow_always_scope"] = scope
    return body


def approval_dedup_key(approval_id: str, revision: int | None) -> str:
    rev_tag = "none" if revision is None else str(revision)
    digest = hashlib.sha256(f"{approval_id}:{rev_tag}".encode("utf-8")).hexdigest()[:24]
    return f"approval-{digest}"


def approval_replace_key(approval_id: str) -> str:
    digest = hashlib.sha256(approval_id.encode("utf-8")).hexdigest()[:24]
    return f"approval:{digest}"


def resolve_option(options: list[dict], choice: str) -> dict | None:
    """Resolve a 1-based option index, exact kind, or common Chinese/English alias."""
    if not isinstance(options, list) or not options or not isinstance(choice, str):
        return None
    token = choice.strip()
    if not token:
        return None
    if token.isdecimal():
        index = int(token)
        if 1 <= index <= len(options):
            return options[index - 1]
        return None
    low = token.lower()
    for opt in options:
        if str(opt.get("kind", "")).lower() == low:
            return opt
    if low in _ALLOW_ONCE_ALIASES:
        for opt in options:
            if opt.get("kind") == "allow_once":
                return opt
        for opt in options:
            kind = str(opt.get("kind", "")).lower()
            if kind.startswith("allow") and "always" not in kind:
                return opt
        for opt in options:
            if str(opt.get("kind", "")).lower().startswith("allow"):
                return opt
    if low in _ALLOW_ALWAYS_ALIASES:
        for opt in options:
            if opt.get("kind") in ("allow_always", "allow_always_scoped"):
                return opt
        for opt in options:
            if "always" in str(opt.get("kind", "")).lower():
                return opt
    if low in _DENY_ALIASES:
        for opt in options:
            if opt.get("kind") == "deny":
                return opt
        for opt in options:
            kind = str(opt.get("kind", "")).lower()
            if "deny" in kind or "reject" in kind:
                return opt
    return None


def format_option_label(option: dict) -> str:
    label = _plain(option.get("label")) or _plain(option.get("kind")) or "选项"
    kind = _plain(option.get("kind"))
    hint = _KIND_HINTS.get(kind)
    if hint and not _has_cjk(label):
        return f"{hint}（{label}）"
    return label


def format_remaining(expires_at_ms: int | None, now_ms: int | None = None) -> str | None:
    deadline = _num(expires_at_ms)
    if deadline is None or deadline <= 0:
        return None
    current = int(time.time() * 1000) if now_ms is None else int(now_ms)
    seconds = max(0, (deadline - current) // 1000)
    if seconds < 60:
        return "不足 1 分钟"
    minutes = (seconds + 30) // 60
    if minutes < 60:
        return f"约 {minutes} 分钟"
    hours, rem = divmod(minutes, 60)
    return f"约 {hours} 小时 {rem} 分钟" if rem else f"约 {hours} 小时"


def _compact_detail_line(row: dict, title: str) -> str | None:
    details = row.get("details") if isinstance(row.get("details"), list) else []
    detail_map: dict[str, str] = {}
    pairs: list[tuple[str, str]] = []
    for item in details:
        if not isinstance(item, dict):
            continue
        label = _plain(item.get("label"))
        val = _plain(item.get("value"))
        if label and val:
            detail_map.setdefault(label.lower(), val)
            pairs.append((label, val))

    host = detail_map.get("host") or detail_map.get("domain") or detail_map.get("target")
    if host:
        method = detail_map.get("method")
        path = detail_map.get("path")
        target = host
        if path and not target.endswith(path) and "://" not in target:
            target = f"{target}{path}"
        if method and not target.upper().startswith(method.upper() + " "):
            target = f"{method} {target}"
        return f"目标：{_truncate(target, 120)}"

    if pairs:
        joined = "｜".join(f"{k}: {_truncate(v, 50)}" for k, v in pairs[:2])
        return _truncate(joined, 120)

    action = _plain(row.get("action"))
    if action and action != title:
        return f"操作：{_truncate(action, 100)}"
    summary = _plain(row.get("summary"))
    if summary and summary != title:
        return f"说明：{_truncate(summary, 100)}"
    return None


def format_approval_prompt(
    row: dict,
    code: str,
    *,
    now_ms: int | None = None,
    single_pending: bool = True,
    updated: bool = False,
    verbose: bool = False,
) -> str:
    remaining = format_remaining(row.get("expires_at_ms"), now_ms)
    rem_suffix = f" · 剩余{remaining}" if remaining else ""
    if updated:
        header = f"【Muse 待审批（已更新） #{code}{rem_suffix}】"
    else:
        header = f"【Muse 待审批 #{code}{rem_suffix}】"
    lines = [header]
    title = _truncate(_plain(row.get("title")) or "需要确认的操作", MAX_FIELD_CHARS if verbose else 160)
    lines.append(title)

    if verbose:
        action = _truncate(_plain(row.get("action")), MAX_FIELD_CHARS)
        summary = _truncate(_plain(row.get("summary")), MAX_FIELD_CHARS)
        if action and action != title:
            lines.append(f"• 操作：{action}")
        if summary and summary not in (title, action):
            lines.append(f"• 说明：{summary}")
        details = row.get("details")
        if isinstance(details, list):
            shown = 0
            for item in details:
                if shown >= MAX_DETAIL_ROWS:
                    break
                if not isinstance(item, dict):
                    continue
                d_label = _plain(item.get("label"))
                d_val = _plain(item.get("value"))
                if d_label and d_val:
                    lines.append(f"• {d_label}：{_truncate(d_val, MAX_DETAIL_VALUE_CHARS)}")
                    shown += 1
    else:
        compact = _compact_detail_line(row, title)
        if compact:
            lines.append(compact)

    options = row.get("options") if isinstance(row.get("options"), list) else []
    if options:
        for idx, opt in enumerate(options, 1):
            lines.append(f"{idx}. {format_option_label(opt)}")
        if single_pending:
            range_hint = f"1~{len(options)}" if len(options) > 1 else "1"
            detail_hint = "" if verbose else f"（/approve #{code} 看详情）"
            lines.append(f"直接回数字 {range_hint} 确认{detail_hint}")
        else:
            lines.append(f"引用本条回数字，或发 /approve #{code} <序号>")
    else:
        lines.append("暂未提供快捷选项，请前往 Muse 网页或 App 处理。")
    return "\n".join(lines)


def format_approval_list(items: list[tuple[str, dict]], *, now_ms: int | None = None) -> str:
    if not items:
        return "当前没有等待处理的 Muse 审批。"
    if len(items) == 1:
        code, row = items[0]
        return format_approval_prompt(row, code, now_ms=now_ms, single_pending=True)
    lines = [f"【Muse 待审批（共 {len(items)} 项）】"]
    for code, row in items:
        title = _truncate(_plain(row.get("title")) or _plain(row.get("action")) or "需要确认的操作", 120)
        remaining = format_remaining(row.get("expires_at_ms"), now_ms)
        rem_tag = f"（剩余{remaining}）" if remaining else ""
        lines.append(f"#{code} {title}{rem_tag}")
        options = row.get("options") if isinstance(row.get("options"), list) else []
        opt_summary = " / ".join(f"{idx}.{format_option_label(opt)}" for idx, opt in enumerate(options, 1))
        if opt_summary:
            lines.append(f"  {opt_summary}")
    lines.append("引用对应通知回数字，或发 /approve #<编号> <序号>（如 /approve #1 1）")
    return "\n".join(lines)
