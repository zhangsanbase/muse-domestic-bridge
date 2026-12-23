# SPDX-License-Identifier: Apache-2.0
# Option widget and presentation card conventions referenced from
# facebookincubator/muse-gadget-sdk (Apache-2.0) and nikships/muse-cli (MIT).
# See THIRD_PARTY_NOTICES.md.
"""Normalize and render Muse quick-reply option widgets and presentation cards."""
from __future__ import annotations

import json
import re
from typing import Any

_WIDGET_PLACEHOLDER_RE = re.compile(r"[ \t]*\[\[?hatch_widget:[^\]\s]+\]\]?")
_LINK_RE = re.compile(r"\[([^\]]+)\]\((https?://[^)\s]+)\)")

MAX_OPTION_ITEMS = 20
MAX_CARD_TEXT_CHARS = 1200


def _plain(value: Any) -> str:
    # Muse display text wraps names in Unicode isolate characters (U+2068 ... U+2069).
    if not isinstance(value, str):
        return ""
    return value.replace("\u2068", "").replace("\u2069", "").strip()


def _decode_json_dict(value: Any) -> dict:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            decoded = json.loads(value)
        except (ValueError, RecursionError):
            return {}
        return decoded if isinstance(decoded, dict) else {}
    return {}


def _int_or_zero(value: Any) -> int:
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    return 0


def strip_widget_placeholders(text: str) -> str:
    if not isinstance(text, str) or not text:
        return ""
    cleaned = _WIDGET_PLACEHOLDER_RE.sub("", text)
    # Collapse excess blank lines left behind where placeholders stood on their own lines.
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned.strip()


def _extract_selected_text(state_obj: dict) -> str | None:
    inner = state_obj.get("data")
    if isinstance(inner, dict):
        picked = inner.get("selectedText")
        if isinstance(picked, str) and picked.strip():
            return picked.strip()
    picked = state_obj.get("selectedText")
    if isinstance(picked, str) and picked.strip():
        return picked.strip()
    return None


def _normalize_option_strings(raw_options: Any) -> list[str]:
    if not isinstance(raw_options, list):
        return []
    out: list[str] = []
    for item in raw_options[:MAX_OPTION_ITEMS]:
        if isinstance(item, str) and item.strip():
            out.append(item.strip())
        elif isinstance(item, dict):
            label = item.get("label") or item.get("text") or item.get("title") or item.get("value")
            if isinstance(label, str) and label.strip():
                out.append(label.strip())
    return out


def extract_option_widgets(payload: dict) -> list[dict]:
    """Extract kind='option' quick-reply widgets attached to an assistant message."""
    raw_widgets = payload.get("widgets")
    if not isinstance(raw_widgets, list):
        return []
    result: list[dict] = []
    for entry in raw_widgets:
        if not isinstance(entry, dict):
            continue
        if entry.get("kind") != "option":
            continue
        wid = entry.get("widget_id") or entry.get("id")
        if not isinstance(wid, str) or not wid.strip():
            continue
        data = _decode_json_dict(entry.get("data"))
        options = _normalize_option_strings(data.get("options"))
        if not options:
            continue
        state = _decode_json_dict(entry.get("state"))
        title = _plain(entry.get("title")) or _plain(data.get("title")) or _plain(data.get("question")) or None
        result.append({
            "widget_id": wid.strip(),
            "title": title,
            "options": options,
            "selected": _extract_selected_text(state),
            "version": _int_or_zero(state.get("version")),
        })
    return result


def _card_text(payload: dict) -> str:
    kind = payload.get("kind")
    data = _decode_json_dict(payload.get("data"))
    shown = _plain(payload.get("display_text"))
    fallback = _plain(payload.get("fallback_text"))
    link = _LINK_RE.search(shown) or _LINK_RE.search(fallback)
    title = link.group(1).strip() if link else shown
    subtitle = ""
    url = ""

    if kind == "external_link":
        url = data.get("url") if isinstance(data.get("url"), str) else (link.group(2) if link else "")
    elif kind == "internal_link_action_card":
        title = _plain(data.get("title")) or title
        subtitle = _plain(data.get("subtitle"))
        inner = _decode_json_dict(data.get("data"))
        url = inner.get("url") if isinstance(inner.get("url"), str) else ""
    elif kind == "space_build_completed":
        title = _plain(data.get("display_name")) or shown or title
        subtitle = _plain(data.get("summary"))
        if title and subtitle.startswith(title):
            subtitle = subtitle[len(title):].lstrip(" \u2014-–:,.")
        url = link.group(2) if link else ""
    else:
        if fallback and (not shown or kind == "html"):
            title = fallback
        elif shown:
            head, _, rest = shown.partition("\n")
            title, subtitle = (head.strip(), rest.strip()) if head.strip() else (shown, "")

    parts: list[str] = []
    if title:
        parts.append(title)
    if subtitle and subtitle != title:
        parts.append(subtitle)
    if url and url not in title and url not in subtitle:
        parts.append(url)
    combined = "\n".join(parts).strip()
    if len(combined) > MAX_CARD_TEXT_CHARS:
        combined = combined[: MAX_CARD_TEXT_CHARS - 1].rstrip() + "…"
    return combined


def extract_presentation_widget(event: dict, *, source: str, allow_thread: bool = False) -> dict | None:
    """Normalize non-file/non-image delta.presentation events into bridge rows."""
    payload = event.get("payload")
    if not isinstance(payload, dict):
        return None
    kind = payload.get("kind")
    if kind in ("file", "image", "browser_task", None, ""):
        return None
    if not allow_thread and payload.get("is_thread", event.get("is_thread")) is True:
        return None
    role = payload.get("role")
    if source == "live":
        if role not in (None, "", "assistant"):
            return None
    elif role != "assistant":
        return None

    mid = payload.get("message_id") or event.get("message_id") or payload.get("id")
    if not isinstance(mid, str) or not mid:
        return None
    widget_id = payload.get("id") or payload.get("widget_id")
    if not isinstance(widget_id, str) or not widget_id:
        return None

    seq = None
    for candidate in (event.get("seq"), payload.get("seq"), payload.get("message_seq")):
        if isinstance(candidate, int) and not isinstance(candidate, bool):
            seq = candidate
            break
        if isinstance(candidate, str) and candidate.isdecimal():
            seq = int(candidate)
            break
    if seq is None or seq < 1:
        return None

    data = _decode_json_dict(payload.get("data"))
    if kind in ("option", "voice_options"):
        options = _normalize_option_strings(data.get("options"))
        if options:
            state = _decode_json_dict(payload.get("state"))
            title = _plain(payload.get("display_text")) or _plain(data.get("title")) or _plain(data.get("question")) or None
            widget = {
                "widget_id": widget_id,
                "title": title,
                "options": options,
                "selected": _extract_selected_text(state),
                "version": _int_or_zero(state.get("version")),
            }
            return {
                "message_id": mid,
                "event_id": f"pres:{mid}:{widget_id}",
                "seq": seq,
                "role": "assistant",
                "kind": "presentation",
                "text": title or "",
                "widgets": [widget],
                "completed": True,
                "source": source,
                "is_thread": False,
            }

    text = _card_text(payload)
    if not text:
        return None
    return {
        "message_id": mid,
        "event_id": f"pres:{mid}:{widget_id}",
        "seq": seq,
        "role": "assistant",
        "kind": "presentation",
        "text": text,
        "completed": True,
        "source": source,
        "is_thread": False,
    }


def format_option_widget_suffix(
    widgets: list[dict],
    *,
    body_text: str = "",
) -> tuple[str, dict | None]:
    """Render option widgets into WeChat text and return the active unanswered widget."""
    if not isinstance(widgets, list) or not widgets:
        return ("", None)
    blocks: list[str] = []
    primary: dict | None = None
    body_norm = body_text.strip()

    for widget in widgets:
        if not isinstance(widget, dict):
            continue
        options = widget.get("options")
        if not isinstance(options, list) or not options:
            continue
        selected = widget.get("selected")
        title = _plain(widget.get("title"))
        if isinstance(selected, str) and selected.strip():
            blocks.append(f"（已选择：{selected.strip()}）")
            continue
        lines = ["【可选回复】"]
        if title and title not in body_norm:
            lines.append(title)
        for idx, opt in enumerate(options, 1):
            lines.append(f"{idx}. {opt}")
        range_hint = f"1~{len(options)}" if len(options) > 1 else "1"
        lines.append(f"直接回数字 {range_hint} 选择（或直接打字回复）")
        blocks.append("\n".join(lines))
        primary = widget

    return ("\n\n".join(blocks), primary)


def build_option_message_origin(widget: dict, option_index: int, interaction_id: str) -> dict:
    origin: dict[str, Any] = {
        "kind": "options_widget",
        "widget_id": str(widget["widget_id"]),
        "option_index": int(option_index),
        "interaction_id": str(interaction_id),
    }
    if isinstance(widget.get("message_id"), str) and widget["message_id"]:
        origin["message_id"] = widget["message_id"]
    return origin
