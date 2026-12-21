# SPDX-License-Identifier: Apache-2.0
"""Generic external slash-command executor (HTTP or local read-only file).

Allows configuring commands like /news, /weather, /ops in config.json without
hardcoding any specific upstream service in the bridge.
Never logs response content or credentials.
"""
from __future__ import annotations

import json
import logging
import time
import requests

from .config import CommandConfig, Secrets

LOG = logging.getLogger(__name__)

MAX_COMMAND_RESPONSE_BYTES = 256 * 1024
MAX_RENDERED_ITEMS = 30


class CommandError(RuntimeError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _format_item(idx: int, item: object, *, strip_links: bool = False) -> str | None:
    if isinstance(item, str):
        text = item.strip()
        return f"{idx}. {text}" if text else None
    if not isinstance(item, dict):
        return None
    title = str(item.get("title") or item.get("name") or item.get("headline") or "").strip()
    summary = str(item.get("summary") or item.get("description") or item.get("snippet") or "").strip()
    source = str(item.get("source") or item.get("platform") or "").strip()
    url = str(item.get("url") or item.get("link") or "").strip()
    if not title and not summary:
        return None
    head = title or summary
    if source:
        head = f"{head}（{source}）"
    lines = [f"{idx}. {head}"]
    if title and summary:
        lines.append(f"   {summary}")
    if url and not strip_links:
        lines.append(f"   {url}")
    return "\n".join(lines)


def extract_command_text(raw: bytes, content_type: str = "", *, strip_links: bool = False) -> str:
    try:
        text = raw.decode("utf-8").replace("\r\n", "\n").replace("\r", "\n")
    except UnicodeDecodeError:
        raise CommandError("invalid_encoding") from None
    stripped = text.strip()
    if not stripped:
        return ""
    is_json = "json" in (content_type or "").lower() or stripped.startswith(("{", "["))
    if is_json:
        try:
            data = json.loads(stripped)
        except ValueError:
            if "json" in (content_type or "").lower():
                raise CommandError("invalid_json_response") from None
            return stripped
        return _render_json_payload(data, strip_links=strip_links)
    return stripped


def _render_json_payload(data: object, *, strip_links: bool = False) -> str:
    if isinstance(data, str):
        return data.strip()
    if isinstance(data, list):
        rendered = [
            line
            for idx, item in enumerate(data[:MAX_RENDERED_ITEMS], 1)
            if (line := _format_item(idx, item, strip_links=strip_links))
        ]
        return "\n".join(rendered)
    if not isinstance(data, dict):
        return ""
    title = str(data.get("title") or "").strip()
    footer = str(data.get("footer") or "").strip()
    for key in ("text", "content", "markdown", "summary", "message"):
        val = data.get(key)
        if isinstance(val, str) and val.strip():
            body = val.strip()
            if title and not body.startswith(f"【{title}】"):
                body = f"【{title}】\n{body}"
            return f"{body}\n\n{footer}" if footer else body
    for list_key in ("items", "news", "results", "data", "entries"):
        items = data.get(list_key)
        if isinstance(items, list):
            rendered = [
                line
                for idx, item in enumerate(items[:MAX_RENDERED_ITEMS], 1)
                if (line := _format_item(idx, item, strip_links=strip_links))
            ]
            if rendered:
                body = "\n".join(rendered)
                if title:
                    body = f"【{title}】\n{body}"
                return f"{body}\n\n{footer}" if footer else body
    return ""


def _read_file_command(cmd_cfg: CommandConfig, args: str, max_bytes: int) -> str:
    assert cmd_cfg.path is not None
    try:
        st = cmd_cfg.path.stat()
    except OSError:
        raise CommandError("source_not_found") from None
    if not cmd_cfg.path.is_file():
        raise CommandError("source_not_found")
    if st.st_size > max_bytes:
        raise CommandError("response_too_large")
    try:
        raw = cmd_cfg.path.read_bytes()
    except OSError:
        raise CommandError("source_read_failed") from None
    text = extract_command_text(
        raw,
        "application/json" if cmd_cfg.path.suffix.lower() == ".json" else "text/plain",
        strip_links=cmd_cfg.strip_links,
    )
    if not text:
        return "暂无可用内容。"
    keywords = [token.casefold() for token in args.split() if token.strip()]
    if not keywords:
        return text
    blocks = [b.strip() for b in text.split("\n\n") if b.strip()]
    units = blocks if len(blocks) > 1 else [line.strip() for line in text.splitlines() if line.strip()]
    matched = [unit for unit in units if all(kw in unit.casefold() for kw in keywords)]
    if not matched:
        return f"未找到与「{args.strip()}」相关的内容。"
    return "\n\n".join(matched) if len(blocks) > 1 else "\n".join(matched)


def _read_bounded(response: requests.Response, max_bytes: int, deadline: float) -> bytes:
    raw_len = response.headers.get("Content-Length")
    if raw_len:
        try:
            if int(raw_len) > max_bytes:
                raise CommandError("response_too_large")
        except ValueError:
            pass
    chunks: list[bytes] = []
    total = 0
    for chunk in response.iter_content(16384):
        total += len(chunk)
        if total > max_bytes:
            raise CommandError("response_too_large")
        if time.monotonic() > deadline:
            raise CommandError("timeout")
        chunks.append(chunk)
    return b"".join(chunks)


def _execute_http_command(cmd_cfg: CommandConfig, args: str, secrets: Secrets | None, max_bytes: int) -> str:
    assert cmd_cfg.url is not None
    headers = {
        "Accept": "application/json, text/markdown, text/plain;q=0.9",
        "User-Agent": "MuseWeixinBridge/1.0",
    }
    if cmd_cfg.token_secret:
        token = secrets.secret(cmd_cfg.token_secret) if secrets is not None else None
        if not token:
            raise CommandError("command_token_missing")
        headers["Authorization"] = "Bearer " + token

    connect_timeout = min(5.0, cmd_cfg.timeout_seconds)
    deadline = time.monotonic() + cmd_cfg.timeout_seconds
    session = requests.Session()
    session.trust_env = False
    try:
        if cmd_cfg.method == "POST":
            req_kwargs = {
                "json": {"command": cmd_cfg.name, "args": args, "query": args},
            }
        else:
            req_kwargs = {
                "params": {cmd_cfg.query_param: args} if args else None,
            }
        with session.request(
            cmd_cfg.method,
            cmd_cfg.url,
            headers=headers,
            timeout=(connect_timeout, cmd_cfg.timeout_seconds),
            allow_redirects=False,
            stream=True,
            **req_kwargs,
        ) as response:
            if not 200 <= response.status_code < 300:
                raise CommandError(f"http_{response.status_code}")
            raw = _read_bounded(response, max_bytes, deadline)
            content_type = response.headers.get("Content-Type", "")
    except CommandError:
        raise
    except requests.Timeout:
        raise CommandError("timeout") from None
    except requests.RequestException:
        raise CommandError("network_error") from None
    finally:
        session.close()

    rendered = extract_command_text(raw, content_type, strip_links=cmd_cfg.strip_links)
    return rendered if rendered else "暂无可用内容。"


def execute_external_command(
    cmd_cfg: CommandConfig,
    args: str = "",
    *,
    secrets: Secrets | None = None,
    max_bytes: int = MAX_COMMAND_RESPONSE_BYTES,
) -> str:
    cleaned_args = args.strip() if isinstance(args, str) else ""
    if cmd_cfg.kind == "file":
        return _read_file_command(cmd_cfg, cleaned_args, max_bytes)
    return _execute_http_command(cmd_cfg, cleaned_args, secrets, max_bytes)
