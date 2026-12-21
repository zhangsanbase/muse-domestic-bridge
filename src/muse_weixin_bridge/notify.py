# SPDX-License-Identifier: Apache-2.0
"""Generic loopback-only HTTP gateway for external notifications.

Never logs payload content or authentication tokens.
"""
from __future__ import annotations

from collections import deque
from collections.abc import Callable
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import threading
import time
from urllib.parse import parse_qs, urlparse

from .config import NotifyConfig
from .weixin_state import normalize_source_slug

LOG = logging.getLogger(__name__)

MAX_TTL_SECONDS = 7 * 86400
MAX_KEY_LEN = 128


class NotifyPayloadError(ValueError):
    def __init__(self, code: str, status: int = 400):
        self.code = code
        self.status = status
        super().__init__(code)


class RateLimiter:
    def __init__(self, max_per_minute: int, clock: Callable[[], float] = time.monotonic):
        self.max_per_minute = max(1, int(max_per_minute))
        self.clock = clock
        self._lock = threading.Lock()
        self._events: deque[float] = deque()

    def allow(self) -> bool:
        now = self.clock()
        cutoff = now - 60.0
        with self._lock:
            while self._events and self._events[0] <= cutoff:
                self._events.popleft()
            if len(self._events) >= self.max_per_minute:
                return False
            self._events.append(now)
            return True


def _extract_text_field(data: dict) -> str:
    for key in ("text", "content", "markdown", "message", "body"):
        val = data.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
        if isinstance(val, dict):
            for nested in ("content", "text", "markdown", "body"):
                inner = val.get(nested)
                if isinstance(inner, str) and inner.strip():
                    return inner.strip()
    return ""


def _clean_key(value: object, name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise NotifyPayloadError(f"invalid_{name}")
    cleaned = value.strip()
    if not cleaned:
        return None
    if len(cleaned) > MAX_KEY_LEN or any(ord(ch) < 32 for ch in cleaned):
        raise NotifyPayloadError(f"invalid_{name}")
    return cleaned


def extract_notification_payload(
    data: object,
    *,
    path_source: str | None = None,
    default_ttl_seconds: int = 21600,
    default_format_markdown: bool = True,
    default_strip_links: bool = False,
    max_chars: int = 20000,
) -> dict:
    if not isinstance(data, dict):
        raise NotifyPayloadError("invalid_json_object")
    body_text = _extract_text_field(data)
    title_raw = data.get("title") or data.get("subject")
    title = title_raw.strip() if isinstance(title_raw, str) and title_raw.strip() else ""
    if not body_text and not title:
        raise NotifyPayloadError("empty_notification")
    if title and body_text:
        header = f"【{title}】"
        text = body_text if body_text.startswith(header) else f"{header}\n{body_text}"
    else:
        text = body_text or f"【{title}】"
    if len(text) > max_chars:
        raise NotifyPayloadError("message_too_long")

    raw_source = path_source if path_source is not None else data.get("source")
    if raw_source is None or (isinstance(raw_source, str) and not raw_source.strip()):
        source = "external"
    else:
        source = normalize_source_slug(str(raw_source))
        if not source:
            raise NotifyPayloadError("invalid_source")

    replace_key = _clean_key(data.get("replace_key"), "replace_key")
    if replace_key is None and data.get("replace") is True:
        replace_key = f"source:{source}"
    dedup_key = _clean_key(data.get("dedup_key"), "dedup_key")

    raw_ttl = data.get("ttl_seconds")
    if raw_ttl is None:
        ttl_seconds: float | None = float(default_ttl_seconds) if default_ttl_seconds > 0 else None
    elif isinstance(raw_ttl, bool) or not isinstance(raw_ttl, (int, float)):
        raise NotifyPayloadError("invalid_ttl_seconds")
    else:
        if raw_ttl < 0 or raw_ttl > MAX_TTL_SECONDS:
            raise NotifyPayloadError("invalid_ttl_seconds")
        ttl_seconds = float(raw_ttl) if raw_ttl > 0 else None

    raw_fmt = data.get("format_markdown")
    if raw_fmt is None:
        format_markdown = default_format_markdown
    elif isinstance(raw_fmt, bool):
        format_markdown = raw_fmt
    else:
        raise NotifyPayloadError("invalid_format_markdown")

    raw_strip = data.get("strip_links")
    if raw_strip is None:
        strip_links = default_strip_links
    elif isinstance(raw_strip, bool):
        strip_links = raw_strip
    else:
        raise NotifyPayloadError("invalid_strip_links")

    return {
        "text": text,
        "source": source,
        "replace_key": replace_key,
        "dedup_key": dedup_key,
        "ttl_seconds": ttl_seconds,
        "format_markdown": format_markdown,
        "strip_links": strip_links,
    }


class _BridgeHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


class LocalNotifyServer:
    """Loopback HTTP server exposing POST /v1/notify[/<source>] and GET /v1/health."""

    def __init__(
        self,
        config: NotifyConfig,
        *,
        token_provider: Callable[[], str | None],
        submitter: Callable[[dict], dict],
        health_provider: Callable[[], dict],
        max_chars: int = 20000,
        default_format_markdown: bool = True,
        default_strip_links: bool | None = None,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.config = config
        self.token_provider = token_provider
        self.submitter = submitter
        self.health_provider = health_provider
        self.max_chars = max_chars
        self.default_format_markdown = default_format_markdown
        self.default_strip_links = config.strip_links if default_strip_links is None else bool(default_strip_links)
        self.rate_limiter = RateLimiter(config.max_per_minute, clock=clock)
        self._server = _BridgeHTTPServer((config.host, config.port), self._build_handler())
        self._thread: threading.Thread | None = None

    @property
    def address(self) -> tuple[str, int]:
        host, port = self._server.server_address[:2]
        return (str(host), int(port))

    def _authenticate(self, headers, query: str = "") -> tuple[bool, int, str]:
        expected = self.token_provider()
        if not expected:
            return (False, 503, "notify_token_not_configured")
        supplied = ""
        auth = headers.get("Authorization", "")
        if isinstance(auth, str) and auth[:7].lower() == "bearer ":
            supplied = auth[7:].strip()
        if not supplied:
            alt = headers.get("X-Bridge-Token", "")
            if isinstance(alt, str):
                supplied = alt.strip()
        if not supplied and query:
            values = parse_qs(query, keep_blank_values=False).get("token")
            if values and isinstance(values[0], str):
                supplied = values[0].strip()
        if not supplied or not hmac.compare_digest(supplied, expected):
            return (False, 401, "unauthorized")
        return (True, 200, "ok")

    def _build_handler(self):
        gateway = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                # Never log paths, headers, or payload fragments to stderr.
                return

            def _send_json(self, status: int, body: dict) -> None:
                raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:
                parsed_url = urlparse(self.path)
                path = parsed_url.path.rstrip("/") or "/"
                if path != "/v1/health":
                    self._send_json(404, {"ok": False, "error": "not_found"})
                    return
                ok, status, err = gateway._authenticate(self.headers, parsed_url.query)
                if not ok:
                    self._send_json(status, {"ok": False, "error": err})
                    return
                try:
                    snapshot = gateway.health_provider()
                except Exception:
                    LOG.warning("notify_health_failed")
                    self._send_json(500, {"ok": False, "error": "internal_error"})
                    return
                self._send_json(200, {"ok": True, **snapshot})

            def do_POST(self) -> None:
                parsed_url = urlparse(self.path)
                path = parsed_url.path.rstrip("/") or "/"
                path_source: str | None = None
                if path == "/v1/notify":
                    path_source = None
                elif path.startswith("/v1/notify/"):
                    segment = path[len("/v1/notify/"):]
                    if "/" in segment or not segment:
                        self._send_json(404, {"ok": False, "error": "not_found"})
                        return
                    path_source = segment
                else:
                    self._send_json(404, {"ok": False, "error": "not_found"})
                    return

                ok, status, err = gateway._authenticate(self.headers, parsed_url.query)
                if not ok:
                    self._send_json(status, {"ok": False, "error": err})
                    return
                if not gateway.rate_limiter.allow():
                    LOG.warning("notify_rate_limited")
                    self._send_json(429, {"ok": False, "error": "rate_limited"})
                    return

                raw_len = self.headers.get("Content-Length")
                if raw_len is None:
                    self._send_json(411, {"ok": False, "error": "content_length_required"})
                    return
                try:
                    length = int(raw_len)
                except ValueError:
                    self._send_json(400, {"ok": False, "error": "invalid_content_length"})
                    return
                if length <= 0:
                    self._send_json(400, {"ok": False, "error": "empty_body"})
                    return
                if length > gateway.config.max_body_bytes:
                    self._send_json(413, {"ok": False, "error": "payload_too_large"})
                    return

                try:
                    raw_body = self.rfile.read(length)
                    parsed = json.loads(raw_body.decode("utf-8"))
                except (OSError, UnicodeDecodeError, ValueError):
                    self._send_json(400, {"ok": False, "error": "invalid_json"})
                    return

                try:
                    payload = extract_notification_payload(
                        parsed,
                        path_source=path_source,
                        default_ttl_seconds=gateway.config.default_ttl_seconds,
                        default_format_markdown=gateway.default_format_markdown,
                        default_strip_links=gateway.default_strip_links,
                        max_chars=gateway.max_chars,
                    )
                except NotifyPayloadError as error:
                    self._send_json(error.status, {"ok": False, "error": error.code})
                    return

                try:
                    result = gateway.submitter(payload)
                except Exception:
                    LOG.warning("notify_submit_failed")
                    self._send_json(500, {"ok": False, "error": "internal_error"})
                    return

                status_code = 202 if result.get("status") == "queued" else 200
                if result.get("status") == "owner_not_bound":
                    status_code = 503
                self._send_json(status_code, {"ok": status_code < 400, **result})

        return Handler

    def serve_forever(self) -> None:
        self._server.serve_forever(poll_interval=0.5)

    def start_thread(self) -> threading.Thread:
        thread = threading.Thread(target=self.serve_forever, name="weixin-notify", daemon=True)
        self._thread = thread
        thread.start()
        host, port = self.address
        LOG.info("weixin_notify_server_started host=%s port=%d", host, port)
        return thread

    def shutdown(self) -> None:
        try:
            self._server.shutdown()
        except Exception:
            pass
        try:
            self._server.server_close()
        except Exception:
            pass
