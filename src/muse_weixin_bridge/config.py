# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import re
import stat
from urllib.parse import urlparse


RESERVED_COMMANDS = frozenset({
    "status", "help", "filter", "wake", "notify", "bind",
    "approve", "approvals", "pick",
    "stop", "cancel", "session", "sessions", "chats", "new", "switch", "chat", "main", "rename",
})
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})
_COMMAND_NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{0,31}$")
_SECRET_KEY_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")


class ConfigurationError(RuntimeError):
    """A safe error that never contains configuration values."""


def private_directory(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    if os.name != "nt":
        os.chmod(path, 0o700)


def write_private_json(path: Path, value: dict) -> None:
    private_directory(path.parent)
    temporary = path.with_name(path.name + ".new")
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump(value, stream, ensure_ascii=False, indent=2)
            stream.flush()
            os.fsync(stream.fileno())
        if os.name != "nt":
            os.chmod(temporary, 0o600)
        os.replace(temporary, path)
    except BaseException:
        # Preserve any previous credential file on failure.
        raise ConfigurationError("private_configuration_write_failed") from None


def _validate_command_url(url: str) -> str:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    if not host or parsed.username or parsed.password:
        raise ConfigurationError("command_url_rejected")
    if parsed.scheme == "https":
        return url
    if parsed.scheme == "http" and host in LOOPBACK_HOSTS:
        return url
    raise ConfigurationError("command_url_rejected")


@dataclass(frozen=True)
class NotifyConfig:
    enabled: bool = False
    host: str = "127.0.0.1"
    port: int = 8788
    token_secret: str = "notify_token"
    default_ttl_seconds: int = 21600
    max_per_minute: int = 10
    max_body_bytes: int = 65536
    strip_links: bool = False

    @classmethod
    def from_raw(cls, raw: object) -> "NotifyConfig":
        if raw is None:
            return cls()
        if not isinstance(raw, dict):
            raise ConfigurationError("notify_configuration_invalid")
        enabled = bool(raw.get("enabled", False))
        host = str(raw.get("host", "127.0.0.1")).strip().lower()
        port = int(raw.get("port", 8788))
        token_secret = str(raw.get("token_secret", "notify_token")).strip()
        default_ttl = int(raw.get("default_ttl_seconds", 21600))
        max_per_minute = int(raw.get("max_per_minute", 10))
        max_body_bytes = int(raw.get("max_body_bytes", 65536))
        strip_links = bool(raw.get("strip_links", False))
        if host not in LOOPBACK_HOSTS:
            raise ConfigurationError("notify_host_must_be_loopback")
        if not 0 <= port <= 65535:
            raise ConfigurationError("notify_port_invalid")
        if not _SECRET_KEY_RE.fullmatch(token_secret):
            raise ConfigurationError("notify_token_secret_invalid")
        if not 0 <= default_ttl <= 7 * 86400:
            raise ConfigurationError("notify_ttl_invalid")
        if not 1 <= max_per_minute <= 120:
            raise ConfigurationError("notify_rate_limit_invalid")
        if not 1024 <= max_body_bytes <= 512 * 1024:
            raise ConfigurationError("notify_body_limit_invalid")
        return cls(
            enabled=enabled,
            host=host,
            port=port,
            token_secret=token_secret,
            default_ttl_seconds=default_ttl,
            max_per_minute=max_per_minute,
            max_body_bytes=max_body_bytes,
            strip_links=strip_links,
        )


@dataclass(frozen=True)
class CommandConfig:
    name: str
    kind: str = "http"
    url: str | None = None
    method: str = "GET"
    query_param: str = "q"
    path: Path | None = None
    token_secret: str | None = None
    timeout_seconds: float = 15.0
    description: str = ""
    allow_ask: bool = False
    format_markdown: bool = True
    strip_links: bool = False

    @classmethod
    def from_raw(cls, name: str, raw: object, base: Path) -> "CommandConfig":
        if not isinstance(name, str):
            raise ConfigurationError("command_name_invalid")
        norm = name.strip().lower()
        if not _COMMAND_NAME_RE.fullmatch(norm) or norm in RESERVED_COMMANDS:
            raise ConfigurationError("command_name_reserved_or_invalid")
        if not isinstance(raw, dict):
            raise ConfigurationError("command_configuration_invalid")
        kind = str(raw.get("kind", "http")).strip().lower()
        if kind not in ("http", "file"):
            raise ConfigurationError("command_kind_invalid")
        url: str | None = None
        file_path: Path | None = None
        method = str(raw.get("method", "GET")).strip().upper()
        query_param = str(raw.get("query_param", "q")).strip() or "q"
        if kind == "http":
            raw_url = raw.get("url")
            if not isinstance(raw_url, str) or not raw_url.strip():
                raise ConfigurationError("command_url_missing")
            url = _validate_command_url(raw_url.strip())
            if method not in ("GET", "POST"):
                raise ConfigurationError("command_method_invalid")
        else:
            raw_path = raw.get("path")
            if not isinstance(raw_path, str) or not raw_path.strip():
                raise ConfigurationError("command_file_path_missing")
            file_path = (base / raw_path.strip()).resolve()
        raw_secret = raw.get("token_secret")
        token_secret: str | None = None
        if raw_secret is not None and str(raw_secret).strip():
            token_secret = str(raw_secret).strip()
            if not _SECRET_KEY_RE.fullmatch(token_secret):
                raise ConfigurationError("command_token_secret_invalid")
        timeout = float(raw.get("timeout_seconds", 15.0))
        if not 1.0 <= timeout <= 30.0:
            raise ConfigurationError("command_timeout_invalid")
        description = str(raw.get("description", "")).strip()[:120]
        return cls(
            name=norm,
            kind=kind,
            url=url,
            method=method,
            query_param=query_param,
            path=file_path,
            token_secret=token_secret,
            timeout_seconds=timeout,
            description=description,
            allow_ask=bool(raw.get("allow_ask", False)),
            format_markdown=bool(raw.get("format_markdown", True)),
            strip_links=bool(raw.get("strip_links", False)),
        )


@dataclass(frozen=True)
class Config:
    path: Path
    app_id: str
    secrets_file: Path
    data_dir: Path
    history_limit: int = 500
    max_message_chars: int = 20000
    outbound_chunk_chars: int = 2500
    format_markdown: bool = True
    approvals_enabled: bool = True
    filter_words_file: Path | None = None
    filter_notice: str = "命中规则，无法显示"
    notify: NotifyConfig = field(default_factory=NotifyConfig)
    commands: dict[str, CommandConfig] = field(default_factory=dict)

    @classmethod
    def load(cls, path: str | Path) -> "Config":
        path = Path(path).resolve()
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise ValueError()
            base = path.parent
            resolve = lambda value: (base / value).resolve()
            if "filter_words_file" in raw:
                raw_filter = raw["filter_words_file"]
                filter_path = resolve(raw_filter) if isinstance(raw_filter, str) and raw_filter.strip() else None
            else:
                filter_path = resolve("filter_words.txt")
            raw_notice = raw.get("filter_notice", "命中规则，无法显示")
            notice = str(raw_notice).strip() if isinstance(raw_notice, str) and raw_notice.strip() else "命中规则，无法显示"
            notify = NotifyConfig.from_raw(raw.get("notify"))
            raw_commands = raw.get("commands")
            commands: dict[str, CommandConfig] = {}
            if raw_commands is not None:
                if not isinstance(raw_commands, dict):
                    raise ConfigurationError("commands_configuration_invalid")
                if len(raw_commands) > 32:
                    raise ConfigurationError("too_many_commands")
                for cmd_name, cmd_raw in raw_commands.items():
                    cmd_cfg = CommandConfig.from_raw(cmd_name, cmd_raw, base)
                    commands[cmd_cfg.name] = cmd_cfg
            config = cls(
                path=path, app_id=str(raw.get("app_id", "")),
                secrets_file=resolve(raw.get("secrets_file", "secrets.json")),
                data_dir=resolve(raw.get("data_dir", "state")),
                history_limit=int(raw.get("history_limit", 500)),
                max_message_chars=int(raw.get("max_message_chars", 20000)),
                outbound_chunk_chars=int(raw.get("outbound_chunk_chars", 2500)),
                format_markdown=bool(raw.get("format_markdown", True)),
                approvals_enabled=bool(raw.get("approvals_enabled", True)),
                filter_words_file=filter_path,
                filter_notice=notice,
                notify=notify,
                commands=commands,
            )
        except ConfigurationError:
            raise
        except (OSError, ValueError, TypeError, KeyError):
            raise ConfigurationError("configuration_missing_or_invalid") from None
        if not 20 <= config.history_limit <= 1000 or not 100 <= config.outbound_chunk_chars <= 3000 or not 1 <= config.max_message_chars <= 20000:
            raise ConfigurationError("configuration_limits_invalid")
        return config


class Secrets:
    def __init__(self, path: Path):
        self.path = path

    def read(self) -> dict:
        try:
            if os.name != "nt" and stat.S_IMODE(self.path.stat().st_mode) & 0o077:
                raise ConfigurationError("secrets_permissions_must_be_0600")
            data = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                raise ValueError()
            return data
        except ConfigurationError:
            raise
        except (OSError, ValueError):
            raise ConfigurationError("secrets_missing_or_invalid") from None

    def secret(self, name: str) -> str | None:
        if not name or not _SECRET_KEY_RE.fullmatch(name):
            return None
        value = self.read().get(name)
        if not isinstance(value, str):
            return None
        value = value.strip()
        return value if value else None

    def notify_token(self, key: str = "notify_token") -> str | None:
        return self.secret(key)

    def cookie(self) -> str:
        cookie = self.read().get("muse_cookie", "")
        if not isinstance(cookie, str) or "hatch_sess=" not in cookie:
            raise ConfigurationError("muse_cookie_not_configured")
        return cookie

    def app_secret(self) -> str:
        value = self.read().get("feishu_app_secret", "")
        if not isinstance(value, str) or not value:
            raise ConfigurationError("feishu_secret_not_configured")
        return value
