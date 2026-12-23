# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json
from contextlib import nullcontext
import logging
import threading
import time
import uuid

from .approvals import (
    approval_dedup_key,
    approval_replace_key,
    format_approval_list,
    format_approval_prompt,
    format_option_label,
    resolve_option,
)
from .bridge import Bridge
from .commands import CommandError, execute_external_command
from .config import ConfigurationError, Secrets, write_private_json
from .content_filter import DEFAULT_FILTER_NOTICE, OutboundContentFilter
from .files import FileError, MAX_FILE_BYTES
from .formatting import format_for_weixin, split_weixin_text
from .muse import ApprovalsUnsupported, AuthExpired, MuseError
from .notify import LocalNotifyServer
from .transport import ChannelError
from .widgets import format_option_widget_suffix

LOG = logging.getLogger(__name__)

TYPING_REFRESH_SECONDS = 20.0
TYPING_MAX_SECONDS = 120.0
HEALTH_WRITE_INTERVAL = 30.0
CHECKPOINT_INTERVAL = 1800.0
APPROVALS_FAST_INTERVAL = 5.0
APPROVALS_IDLE_INTERVAL = 30.0
APPROVALS_FAST_WINDOW_SECONDS = 180.0
APPROVALS_UNSUPPORTED_RETRY_SECONDS = 1800.0
SESSION_POLL_FAST_INTERVAL = 2.5
SESSION_POLL_IDLE_INTERVAL = 15.0
SESSION_FAST_WINDOW_SECONDS = 180.0
SESSION_POLL_LIMIT = 30


def _format_age(ts: float | None) -> str:
    if not ts:
        return "暂无"
    delta = max(0, int(time.time() - ts))
    if delta < 60:
        return f"{delta} 秒前"
    if delta < 3600:
        return f"{delta // 60} 分钟前"
    if delta < 86400:
        return f"{delta // 3600} 小时前"
    return f"{delta // 86400} 天前"


class WeixinBridge(Bridge):
    def __init__(self, config, state, muse, feishu):
        super().__init__(config, state, muse, feishu)
        self._typing_lock = threading.Lock()
        self._typing_active = False
        self._typing_deadline = 0.0
        self._typing_wake = threading.Event()
        self._wake_lock = threading.Lock()
        self._wake_in_flight = False
        self._ext_cmd_sem = threading.Semaphore(4)
        self._approval_cmd_sem = threading.Semaphore(2)
        self._session_cmd_sem = threading.Semaphore(2)
        self._approvals_sync_lock = threading.Lock()
        self._approvals_wake = threading.Event()
        self._approvals_fast_until = 0.0
        self._session_sync_lock = threading.Lock()
        self._session_wake = threading.Event()
        self._session_fast_until = 0.0
        self.health['approvals'] = 'starting'
        self.health['approvals_pending'] = 0
        self.secrets = Secrets(config.secrets_file)
        self.notify_server: LocalNotifyServer | None = None
        self.content_filter = OutboundContentFilter(
            getattr(config, 'filter_words_file', None),
            getattr(config, 'filter_notice', DEFAULT_FILTER_NOTICE),
        )

    def _read_notify_token(self) -> str | None:
        notify_cfg = getattr(self.config, 'notify', None)
        secret_key = notify_cfg.token_secret if notify_cfg is not None else 'notify_token'
        try:
            return self.secrets.notify_token(secret_key)
        except ConfigurationError:
            return None

    def _notify_health_snapshot(self) -> dict:
        return {
            'owner_bound': bool(self.state.owner()),
            'notify_enabled': self.state.notify_enabled(),
            'muted_sources': self.state.muted_sources(),
            'queues': self.state.counts(),
        }

    def submit_notification(self, payload: dict) -> dict:
        source = payload.get('source') or 'external'
        if not self.state.notify_enabled():
            LOG.info('weixin_notify_muted source=%s reason=global', source)
            return {'status': 'muted', 'reason': 'global_muted', 'source': source, 'chunks': 0}
        if self.state.is_source_muted(source):
            LOG.info('weixin_notify_muted source=%s reason=source', source)
            return {'status': 'muted', 'reason': 'source_muted', 'source': source, 'chunks': 0}

        text = payload['text']
        filtered = False
        if self._filter_enabled() and self.content_filter.matches(text):
            LOG.info('weixin_notify_filtered source=%s', source)
            chunks = [self.content_filter.notice]
            filtered = True
        else:
            use_fmt = payload.get('format_markdown', getattr(self.config, 'format_markdown', True))
            strip_links = bool(payload.get('strip_links', False))
            formatted = format_for_weixin(text, strip_links=strip_links) if use_fmt else text
            chunks = split_weixin_text(formatted, self.config.outbound_chunk_chars)

        ttl_seconds = payload.get('ttl_seconds')
        expires_at = (self.state.clock() + float(ttl_seconds)) if ttl_seconds else None
        result = self.state.enqueue_notification(
            uuid.uuid4().hex,
            chunks,
            source=source,
            replace_key=payload.get('replace_key'),
            expires_at=expires_at,
            dedup_key=payload.get('dedup_key'),
        )
        result['source'] = source
        result['filtered'] = filtered
        LOG.info(
            'weixin_notify_result source=%s status=%s chunks=%d replaced=%d filtered=%s',
            source,
            result.get('status'),
            result.get('chunks', 0),
            result.get('replaced', 0),
            filtered,
        )
        return result

    def _format_notify_status(self, action: str = 'status', target: str | None = None) -> str:
        notify_cfg = getattr(self.config, 'notify', None)
        if notify_cfg is not None and notify_cfg.enabled:
            if self.notify_server is not None:
                host, port = self.notify_server.address
                gateway_label = f'已监听 {host}:{port}'
            else:
                gateway_label = f'已配置 {notify_cfg.host}:{notify_cfg.port}'
        else:
            gateway_label = '未启用（需在 config.json 开启 notify.enabled）'
        enabled = self.state.notify_enabled()
        muted = self.state.muted_sources()
        muted_label = '、'.join(muted) if muted else '无'
        if action == 'on':
            header = '【外部直推（已开启）】'
        elif action == 'off':
            header = '【外部直推（已暂停）】'
        elif action == 'mute' and target:
            header = f'【外部直推（已静音：{target}）】'
        elif action == 'unmute' and target:
            header = f'【外部直推（已恢复：{target}）】'
        else:
            header = '【外部直推】'
        return (
            f'{header}\n'
            f'• 推送口：{gateway_label}\n'
            f'• 总开关：{"已开启" if enabled else "已暂停（关闭期间新推送直接忽略，不积压）"}\n'
            f'• 已静音来源：{muted_label}\n'
            f'• 指令：/notify on｜/notify off｜/notify off <来源>｜/notify on <来源>'
        )

    def _format_help(self) -> str:
        lines = [
            '【Muse 微信桥指令】',
            '• /status — 查看连接、当前会话与队列状态',
            '• /stop — 立即中止 Muse 当前正在生成的回复',
            '• /sessions — 查看 Muse 会话列表',
            '• /new [标题] — 新建并切换到独立侧边会话',
            '• /switch <编号|关键词> — 切换会话（/main 切回主聊天，/rename 改标题）',
            '• /approve — 查看或处理 Muse 待审批弹窗（单条待审批时直接回数字 1/2/3 即可）',
            '• /pick — 查看或选择 Muse 对话选项卡片（直接回数字也可选择）',
            '• /notify — 查看或开关外部直推（/notify on|off [来源]）',
            '• /filter — 查看或开关出站过滤（/filter on|off|reload）',
            '• /wake — 立即唤醒 Muse VM',
            '• /help — 查看此帮助',
        ]
        commands = getattr(self.config, 'commands', None) or {}
        if commands:
            lines.append('【外部查询指令】')
            for name in sorted(commands):
                cmd_cfg = commands[name]
                desc = cmd_cfg.description or '查询外部服务内容'
                ask_hint = f'（支持 /{name} ask <问题> 转交 Muse）' if cmd_cfg.allow_ask else ''
                lines.append(f'• /{name} — {desc}{ask_hint}')
        lines.append('支持：文字、引用回复、语音（自动转文字）、图片（单批最多 10 张）、普通文件（≤ 200 MiB）。')
        return '\n'.join(lines)

    def _filter_enabled(self) -> bool:
        return bool(self.state.get('filter_enabled', True))

    def _format_filter_status(self, action: str = 'status') -> str:
        if action == 'reload':
            self.content_filter.reload(force=True)
        stats = self.content_filter.stats()
        enabled = self._filter_enabled()
        state_label = '已开启' if enabled else '已暂停'
        file_label = '已加载' if stats['exists'] else '未创建词库文件'
        extra = f'（忽略无效正则 {stats["invalid"]} 条）' if stats['invalid'] else ''
        header = '【出站内容过滤（已重载）】' if action == 'reload' else '【出站内容过滤】'
        return (
            f'{header}\n'
            f'• 状态：{state_label}（{file_label}）\n'
            f'• 规则：共 {stats["total"]} 条（关键词 {stats["keywords"]}｜正则 {stats["regexes"]}）{extra}\n'
            f'• 命中替换：{self.content_filter.notice}\n'
            f'• 指令：/filter on｜/filter off｜/filter reload'
        )

    def _start_typing(self) -> None:
        if not hasattr(self.feishu, 'send_typing'):
            return
        with self._typing_lock:
            self._typing_active = True
            self._typing_deadline = time.monotonic() + TYPING_MAX_SECONDS
            self._typing_wake.set()

    def _stop_typing(self) -> None:
        if not hasattr(self.feishu, 'send_typing'):
            return
        with self._typing_lock:
            if not self._typing_active:
                return
            self._typing_active = False
            self._typing_wake.set()

    def _typing_loop(self) -> None:
        was_active = False
        next_refresh = 0.0
        while not self.stop_event.is_set():
            with self._typing_lock:
                active = self._typing_active
                deadline = self._typing_deadline
            now = time.monotonic()
            if active and now >= deadline:
                with self._typing_lock:
                    self._typing_active = False
                    active = False
            owner = self.state.owner() if (active or was_active) else None
            chat_id = owner['chat_id'] if owner else None
            if active and chat_id:
                if not was_active or now >= next_refresh:
                    try:
                        self.feishu.send_typing(chat_id, typing=True)
                    except Exception:
                        pass
                    was_active = True
                    next_refresh = time.monotonic() + TYPING_REFRESH_SECONDS
                wait_for = max(0.2, min(1.0, next_refresh - time.monotonic()))
            else:
                if was_active and chat_id:
                    try:
                        self.feishu.send_typing(chat_id, typing=False)
                    except Exception:
                        pass
                    was_active = False
                wait_for = 1.0
            self._typing_wake.wait(wait_for)
            self._typing_wake.clear()
        if was_active:
            owner = self.state.owner()
            if owner:
                try:
                    self.feishu.send_typing(owner['chat_id'], typing=False)
                except Exception:
                    pass

    def wake_approvals_poll(self, *, fast: bool = True) -> None:
        if fast:
            self._approvals_fast_until = max(
                self._approvals_fast_until,
                time.monotonic() + APPROVALS_FAST_WINDOW_SECONDS,
            )
        self._approvals_wake.set()

    def _filter_approval_text(self, text: str, code: str | None = None) -> str:
        if self._filter_enabled() and self.content_filter.matches(text):
            LOG.info('weixin_approval_filtered')
            if code:
                return f'【Muse 待审批 #{code}】内容命中出站过滤规则，请前往 Muse 网页或 App 查看并处理。'
            return '【Muse 待审批】内容命中出站过滤规则，请前往 Muse 网页或 App 查看并处理。'
        return text

    def _poll_approvals_once(self, *, notify: bool = True, suppress_ids: set[str] | None = None) -> list[dict]:
        with self._approvals_sync_lock:
            rows = self.muse.list_approvals(self.stop_event)
            to_notify, _resolved = self.state.sync_approvals(rows)
            with self.health_lock:
                self.health['approvals'] = 'pending' if rows else 'idle'
                self.health['approvals_pending'] = len(rows)
            suppressed = suppress_ids or set()
            pending_prompts = [(c, r, u) for c, r, u in to_notify if r.get('id') not in suppressed]
            if notify and pending_prompts:
                self._stop_typing()
                now_ms = int(self.state.clock() * 1000)
                single_pending = len(rows) == 1
                for code, row, is_update in pending_prompts:
                    prompt = format_approval_prompt(
                        row,
                        code,
                        now_ms=now_ms,
                        single_pending=single_pending,
                        updated=is_update,
                    )
                    prompt = self._filter_approval_text(prompt, code)
                    chunks = split_weixin_text(prompt, self.config.outbound_chunk_chars)
                    expires_at = (row['expires_at_ms'] / 1000.0) if row.get('expires_at_ms') else None
                    self.state.enqueue_notification(
                        uuid.uuid4().hex,
                        chunks,
                        source='muse-approval',
                        replace_key=approval_replace_key(row['id']),
                        expires_at=expires_at,
                        dedup_key=approval_dedup_key(row['id'], row.get('revision')),
                    )
                    LOG.info(
                        'weixin_approval_notified code=%s updated=%s options=%d',
                        code,
                        is_update,
                        len(row.get('options') or ()),
                    )
            return rows

    def _approvals_loop(self) -> None:
        failures = 0
        unsupported_logged = False
        while not self.stop_event.is_set():
            if not self.baseline_ready.wait(1):
                continue
            if not self.state.owner():
                self.stop_event.wait(1)
                continue
            try:
                rows = self._poll_approvals_once(notify=True)
                failures = 0
                unsupported_logged = False
                if rows or time.monotonic() < self._approvals_fast_until:
                    wait_for = APPROVALS_FAST_INTERVAL
                else:
                    wait_for = APPROVALS_IDLE_INTERVAL
            except ApprovalsUnsupported:
                with self.health_lock:
                    self.health['approvals'] = 'unsupported'
                    self.health['approvals_pending'] = 0
                if not unsupported_logged:
                    LOG.info('muse_approvals_unsupported')
                    unsupported_logged = True
                wait_for = APPROVALS_UNSUPPORTED_RETRY_SECONDS
            except AuthExpired:
                with self.health_lock:
                    self.health['approvals'] = 'auth_required'
                self.authentication_failed()
                wait_for = 60.0
            except Exception as error:
                failures += 1
                with self.health_lock:
                    self.health['approvals'] = 'retrying'
                LOG.warning('muse_approvals_poll_failed type=%s', type(error).__name__)
                wait_for = min(120.0, 10.0 * 2 ** min(failures - 1, 4))
            if self.stop_event.is_set():
                break
            self._approvals_wake.wait(wait_for)
            self._approvals_wake.clear()

    def _handle_approval_command(self, args: str, key: str, chat_id: str) -> None:
        if not getattr(self.config, 'approvals_enabled', True) or not hasattr(self.muse, 'list_approvals'):
            self.state.queue_text('approve:' + key, chat_id, '当前未启用 Muse 审批功能。')
            return
        if not self._approval_cmd_sem.acquire(blocking=False):
            self.state.queue_text('approve-busy:' + key, chat_id, '上一条审批指令仍在处理中，请稍候。')
            return

        def _reply(text: str, *, code: str | None = None) -> None:
            safe = self._filter_approval_text(text, code)
            chunks = split_weixin_text(safe, self.config.outbound_chunk_chars)
            self.state.queue_text_chunks('approve:' + key, chat_id, chunks, source='muse-approval')

        def _run() -> None:
            try:
                stripped = args.strip()
                if not stripped or stripped.lower() in ('list', 'ls', 'status', 'refresh'):
                    self._poll_approvals_once(notify=False)
                    active = self.state.active_approvals()
                    _reply(format_approval_list(active, now_ms=int(self.state.clock() * 1000)))
                    return

                tokens = stripped.split()
                if len(tokens) == 1 and tokens[0].startswith('#'):
                    self._poll_approvals_once(notify=False)
                    code, row, err = self.state.find_approval(tokens[0])
                    if err or row is None or code is None:
                        _reply(f'未找到编号为 {tokens[0]} 的待审批项，请发送 /approve 查看当前列表。')
                        return
                    active = self.state.active_approvals()
                    _reply(
                        format_approval_prompt(
                            row,
                            code,
                            now_ms=int(self.state.clock() * 1000),
                            single_pending=(len(active) == 1),
                            verbose=True,
                        ),
                        code=code,
                    )
                    return

                if len(tokens) == 1:
                    target, choice_token = None, tokens[0]
                elif len(tokens) == 2:
                    target, choice_token = tokens[0], tokens[1]
                else:
                    _reply('用法：/approve 查看待审批列表；/approve <选项序号> 或 /approve #<编号> <选项序号> 提交决定。')
                    return

                # Capture what the user last saw before refreshing so revision drift is caught safely.
                expected_code, expected_row, expected_err = self.state.find_approval(target)
                suppress_ids = {expected_row['id']} if expected_row is not None else set()
                rows = self._poll_approvals_once(notify=True, suppress_ids=suppress_ids)
                now_ms = int(self.state.clock() * 1000)

                if expected_err == 'ambiguous' and target is None:
                    active_now = self.state.active_approvals()
                    if not active_now:
                        _reply('当前待审批已过期或已在其他端处理，无需再操作。')
                    elif len(active_now) == 1:
                        rem_code, rem_row = active_now[0]
                        _reply(
                            '待审批列表刚有变化，目前仅剩 1 项，请核对后直接回复数字：\n\n'
                            + format_approval_prompt(rem_row, rem_code, now_ms=now_ms, single_pending=True),
                            code=rem_code,
                        )
                    else:
                        _reply(
                            '当前有多条待审批，为避免误操作未直接提交。请长按引用对应通知回复数字，或发送 /approve #<编号> <序号>：\n\n'
                            + format_approval_list(active_now, now_ms=now_ms)
                        )
                    return

                if expected_row is not None:
                    fresh_row = next((r for r in rows if r.get('id') == expected_row.get('id')), None)
                    code = expected_code
                    if fresh_row is None:
                        _reply(f'审批 #{code} 已过期或已在其他端处理，无需再操作。')
                        return
                    if fresh_row.get('revision') != expected_row.get('revision'):
                        updated_prompt = format_approval_prompt(
                            fresh_row,
                            code,
                            now_ms=now_ms,
                            single_pending=(len(rows) == 1),
                            updated=True,
                        )
                        _reply('该审批内容已更新，请重新核对后再选择：\n\n' + updated_prompt, code=code)
                        return
                else:
                    code, fresh_row, err = self.state.find_approval(target)
                    if err == 'empty':
                        _reply('当前没有等待处理的 Muse 审批。')
                        return
                    if err == 'ambiguous':
                        active_now = self.state.active_approvals()
                        _reply(
                            '当前有多条待审批，请指定编号，例如：/approve #1 1（或长按引用单条通知回数字）：\n\n'
                            + format_approval_list(active_now, now_ms=now_ms)
                        )
                        return
                    if err or fresh_row is None or code is None:
                        _reply(f'未找到编号为 {target} 的待审批项，请发送 /approve 查看当前列表。')
                        return

                options = fresh_row.get('options') if isinstance(fresh_row.get('options'), list) else []
                if not options:
                    _reply(f'审批 #{code} 未提供可选操作，请前往 Muse 网页或 App 处理。')
                    return
                option = resolve_option(options, choice_token)
                if option is None:
                    option_lines = [f'{idx}. {format_option_label(opt)}' for idx, opt in enumerate(options, 1)]
                    _reply(
                        f'审批 #{code} 不支持选项「{choice_token}」。可用选项：\n'
                        + '\n'.join(option_lines)
                        + f'\n请回复 /approve #{code} <序号>。'
                    )
                    return

                self.muse.decide_approval(fresh_row, option, self.stop_event)
                self.state.mark_approval_resolved(fresh_row['id'])
                remaining_active = self.state.active_approvals()
                with self.health_lock:
                    self.health['approvals'] = 'pending' if remaining_active else 'idle'
                    self.health['approvals_pending'] = len(remaining_active)
                self._start_typing()
                self.wake_approvals_poll(fast=True)
                LOG.info('weixin_approval_decided code=%s kind=%s', code, option.get('kind'))
                _reply(f'已提交审批 #{code}：{format_option_label(option)}。Muse 将继续执行。')
            except AuthExpired:
                self.authentication_failed()
                _reply('Muse 登录信息已失效，无法处理审批，需要更新 Cookie。')
            except ApprovalsUnsupported:
                _reply('当前 Muse 账号暂不支持远程审批接口，请前往 Muse 网页或 App 处理。')
            except MuseError as error:
                if error.http_status == 404:
                    if 'fresh_row' in locals() and isinstance(fresh_row, dict) and fresh_row.get('id'):
                        self.state.mark_approval_resolved(fresh_row['id'])
                    _reply('该审批已过期或已在其他端处理。')
                elif error.http_status == 409:
                    self.wake_approvals_poll(fast=True)
                    _reply('该审批内容刚发生变更，请发送 /approve 查看最新内容后再选择。')
                else:
                    LOG.warning('weixin_approval_decide_failed code=%s status=%s', error.code, error.http_status)
                    _reply('提交审批时遇到服务异常，请稍后重试或发送 /approve 核对状态。')
            except Exception as error:
                LOG.warning('weixin_approval_command_failed type=%s', type(error).__name__)
                _reply('处理审批指令时遇到异常，请稍后重试。')
            finally:
                self._approval_cmd_sem.release()

        threading.Thread(target=_run, name='muse-approval-cmd', daemon=True).start()

    def wake_session_poll(self, session_id: str | None = None, *, fast: bool = True) -> None:
        active_sid = self.state.active_session().get('session_id') if hasattr(self.state, 'active_session') else None
        if not active_sid:
            return
        if session_id is not None and session_id != active_sid:
            return
        if fast:
            self._session_fast_until = max(
                self._session_fast_until,
                time.monotonic() + SESSION_FAST_WINDOW_SECONDS,
            )
        self._session_wake.set()

    def _poll_side_session_once(self) -> bool:
        with self._session_sync_lock:
            sess = self.state.active_session() if hasattr(self.state, 'active_session') else {'session_id': None}
            sid = sess.get('session_id')
            if not sid:
                return False
            baseline = self.state.session_baseline(sid) if hasattr(self.state, 'session_baseline') else 0
            rows = self.muse.history(after_seq=baseline, limit=SESSION_POLL_LIMIT, session_id=sid)
            for row in rows:
                if row.get('role') == 'assistant' and row.get('completed'):
                    self.receive_muse(row)
            return True

    def _session_watch_loop(self) -> None:
        failures = 0
        while not self.stop_event.is_set():
            if not self.baseline_ready.wait(1):
                continue
            if not self.state.owner():
                self.stop_event.wait(1)
                continue
            sess = self.state.active_session() if hasattr(self.state, 'active_session') else {'session_id': None}
            sid = sess.get('session_id')
            if not sid:
                failures = 0
                self._session_wake.wait(5.0)
                self._session_wake.clear()
                continue
            try:
                self._poll_side_session_once()
                failures = 0
                wait_for = (
                    SESSION_POLL_FAST_INTERVAL
                    if time.monotonic() < self._session_fast_until
                    else SESSION_POLL_IDLE_INTERVAL
                )
            except AuthExpired:
                self.authentication_failed()
                wait_for = 60.0
            except MuseError as error:
                if error.http_status == 404:
                    self.state.set_active_session(None, '主聊天')
                    self._stop_typing()
                    self.notify_owner(
                        'session-gone:' + sid,
                        f'侧边会话「{sess.get("title", "未命名会话")}」已不存在，已自动切回 Muse 主聊天。',
                    )
                    failures = 0
                    continue
                failures += 1
                LOG.warning('muse_side_session_poll_failed code=%s status=%s', error.code, error.http_status)
                wait_for = min(60.0, 5.0 * 2 ** min(failures - 1, 3))
            except Exception as error:
                failures += 1
                LOG.warning('muse_side_session_poll_failed type=%s', type(error).__name__)
                wait_for = min(60.0, 5.0 * 2 ** min(failures - 1, 3))
            if self.stop_event.is_set():
                break
            self._session_wake.wait(wait_for)
            self._session_wake.clear()

    def _format_sessions_list(self, rows: list[dict], active_sid: str | None) -> str:
        cached = self.state.cache_session_list(rows) if hasattr(self.state, 'cache_session_list') else []
        main_mark = ' 👈 当前' if active_sid is None else ''
        lines = ['【Muse 会话列表】', f'0. 主聊天{main_mark}']
        shown = cached[:15]
        for item in shown:
            mark = ' 👈 当前' if active_sid == item['session_id'] else ''
            pin = '📌 ' if item.get('pinned') else ''
            lines.append(f'{item["index"]}. {pin}{item["title"]}{mark}')
        if len(cached) > len(shown):
            lines.append(f'… 共 {len(cached)} 个侧边会话（已显示最近 {len(shown)} 个）')
        lines.append('切换：/switch 1｜新建：/new 标题｜回主聊天：/main')
        return '\n'.join(lines)

    def _resolve_session_target(self, target: str) -> tuple[dict | None, str | None]:
        clean = target.strip().lstrip('#')
        if not clean:
            return (None, 'empty')
        cached = self.state.cached_session_list() if hasattr(self.state, 'cached_session_list') else []
        if not cached and hasattr(self.muse, 'list_sessions'):
            rows = self.muse.list_sessions(stop_event=self.stop_event)
            cached = self.state.cache_session_list(rows)
        if clean.isdecimal():
            idx = int(clean)
            matched = next((item for item in cached if item.get('index') == idx), None)
            if matched is None and hasattr(self.muse, 'list_sessions'):
                rows = self.muse.list_sessions(stop_event=self.stop_event)
                cached = self.state.cache_session_list(rows)
                matched = next((item for item in cached if item.get('index') == idx), None)
            return (matched, None if matched else 'not_found')

        # Refresh live list for keyword or session_id matching
        if hasattr(self.muse, 'list_sessions'):
            rows = self.muse.list_sessions(stop_event=self.stop_event)
            cached = self.state.cache_session_list(rows)
        for item in cached:
            if item['session_id'] == clean:
                return (item, None)
        low = clean.lower()
        if len(low) >= 4:
            id_matches = [item for item in cached if item['session_id'].lower().startswith(low)]
            if len(id_matches) == 1:
                return (id_matches[0], None)
            if len(id_matches) > 1:
                return (None, 'ambiguous')
        title_matches = [item for item in cached if low in item['title'].lower()]
        if len(title_matches) == 1:
            return (title_matches[0], None)
        if len(title_matches) > 1:
            return (None, 'ambiguous')
        return (None, 'not_found')

    def _handle_session_command(self, cmd: str, args: str, key: str, chat_id: str) -> None:
        if cmd == 'main':
            prev = self.state.active_session() if hasattr(self.state, 'active_session') else {'session_id': None}
            self.state.set_active_session(None, '主聊天')
            self._stop_typing()
            self._session_wake.set()
            reply = '已切回 Muse 主聊天。' if prev.get('session_id') else '当前已在 Muse 主聊天。'
            self.state.queue_text('session:' + key, chat_id, reply)
            return

        if not self._session_cmd_sem.acquire(blocking=False):
            self.state.queue_text('session-busy:' + key, chat_id, '上一条会话指令仍在处理中，请稍候。')
            return

        def _reply(text: str) -> None:
            chunks = split_weixin_text(text, self.config.outbound_chunk_chars)
            self.state.queue_text_chunks('session:' + key, chat_id, chunks, source='muse-session')

        def _run() -> None:
            try:
                if cmd == 'stop':
                    if not hasattr(self.muse, 'cancel_chat'):
                        _reply('当前版本不支持停止指令。')
                        return
                    sess = self.state.active_session() if hasattr(self.state, 'active_session') else {'session_id': None, 'title': '主聊天'}
                    sid = sess.get('session_id')
                    self._stop_typing()
                    res = self.muse.cancel_chat(session_id=sid, stop_event=self.stop_event)
                    label = f'会话「{sess["title"]}」' if sid else '主聊天'
                    if res.get('cancelled'):
                        LOG.info('weixin_chat_cancelled scoped=%s', bool(sid))
                        _reply(f'已停止 {label} 中正在生成的 Muse 回复。')
                    else:
                        _reply(f'{label} 当前没有正在生成的 Muse 回复。')
                    return

                if cmd == 'sessions':
                    if not hasattr(self.muse, 'list_sessions'):
                        _reply('当前版本不支持会话列表。')
                        return
                    rows = self.muse.list_sessions(stop_event=self.stop_event)
                    active_sid = self.state.active_session().get('session_id')
                    _reply(self._format_sessions_list(rows, active_sid))
                    return

                if cmd == 'new':
                    if not hasattr(self.muse, 'start_session'):
                        _reply('当前版本不支持新建会话。')
                        return
                    title = args.strip()[:120] if args.strip() else None
                    created = self.muse.start_session(title=title, stop_event=self.stop_event)
                    sid = created['session_id']
                    final_title = created.get('title') or '新会话'
                    self.state.set_active_session(sid, final_title, baseline_seq=0)
                    self._stop_typing()
                    self.wake_session_poll(fast=False)
                    LOG.info('weixin_session_created renamed=%s', bool(created.get('renamed')))
                    _reply(f'已新建并切换到会话「{final_title}」。\n现在发送的消息会进入该独立会话，发 /main 可随时切回主聊天。')
                    return

                if cmd == 'switch':
                    target = args.strip()
                    if not target:
                        _reply('用法：/switch <编号或关键词>（先发 /sessions 查看编号，或发 /main 切回主聊天）。')
                        return
                    if target.lstrip('#').lower() in ('0', 'main', '主聊天', '主会话'):
                        self.state.set_active_session(None, '主聊天')
                        self._stop_typing()
                        self._session_wake.set()
                        _reply('已切回 Muse 主聊天。')
                        return
                    matched, err = self._resolve_session_target(target)
                    if err == 'ambiguous':
                        _reply(f'匹配到多个包含「{target}」的会话，请先发 /sessions 后用编号切换（如 /switch 1）。')
                        return
                    if err or not matched:
                        _reply(f'未找到会话「{target}」，请先发 /sessions 查看当前会话列表。')
                        return
                    sid = matched['session_id']
                    title = matched['title']
                    baseline = 0
                    preview_line = ''
                    if hasattr(self.muse, 'history'):
                        recent = self.muse.history(after_seq=0, limit=10, session_id=sid)
                        baseline = max((int(r.get('seq') or 0) for r in recent), default=0)
                        last_msg = next((r for r in reversed(recent) if isinstance(r.get('text'), str) and r['text'].strip()), None)
                        if last_msg:
                            snippet = ' '.join(last_msg['text'].strip().split())
                            if len(snippet) > 80:
                                snippet = snippet[:79] + '…'
                            if self._filter_enabled() and self.content_filter.matches(snippet):
                                snippet = self.content_filter.notice
                            who = 'Muse' if last_msg.get('role') == 'assistant' else '你'
                            preview_line = f'\n最近一条（{who}）：{snippet}'
                    self.state.set_active_session(sid, title, baseline_seq=baseline)
                    self._stop_typing()
                    self.wake_session_poll(fast=False)
                    LOG.info('weixin_session_switched')
                    _reply(f'已切换到会话「{title}」。{preview_line}\n现在发送的消息会进入该会话，发 /main 可随时切回主聊天。')
                    return

                if cmd == 'rename':
                    new_title = args.strip()[:120]
                    if not new_title:
                        _reply('用法：/rename <新标题>（仅支持重命名当前所在的侧边会话）。')
                        return
                    sess = self.state.active_session()
                    sid = sess.get('session_id')
                    if not sid:
                        _reply('主聊天不支持重命名，请先用 /switch 或 /new 切换到侧边会话。')
                        return
                    if not hasattr(self.muse, 'rename_session'):
                        _reply('当前版本不支持重命名会话。')
                        return
                    self.muse.rename_session(sid, new_title, stop_event=self.stop_event)
                    self.state.set_active_session(sid, new_title)
                    _reply(f'当前会话已重命名为「{new_title}」。')
                    return
            except AuthExpired:
                self.authentication_failed()
                _reply('Muse 登录信息已失效，无法执行该操作，需要更新 Cookie。')
            except MuseError as error:
                if error.http_status == 404 and cmd in ('switch', 'rename'):
                    _reply('目标会话已不存在，请发 /sessions 刷新列表。')
                else:
                    LOG.warning('weixin_session_cmd_failed cmd=%s code=%s status=%s', cmd, error.code, error.http_status)
                    _reply(f'执行 /{cmd} 时遇到服务异常，请稍后重试。')
            except Exception as error:
                LOG.warning('weixin_session_cmd_failed cmd=%s type=%s', cmd, type(error).__name__)
                _reply(f'执行 /{cmd} 时遇到异常，请稍后重试。')
            finally:
                self._session_cmd_sem.release()

        threading.Thread(target=_run, name=f'muse-session-{cmd}', daemon=True).start()

    def on_incoming_start(self, row: dict) -> None:
        self._start_typing()
        self.wake_approvals_poll(fast=True)
        self.wake_session_poll(fast=True)

    def on_incoming_failed(self, row: dict) -> None:
        self._stop_typing()

    def _on_widget_state_updated(
        self,
        widget_id: str,
        selected_text: str | None,
        version: int | None,
    ) -> None:
        if hasattr(self.state, 'update_option_widget_state'):
            self.state.update_option_widget_state(widget_id, selected_text, version)

    def receive_muse(self, event: dict) -> None:
        is_scoped = bool(event.get("session_scoped"))
        if (event.get("is_thread") is True and not is_scoped) or event.get("role") != "assistant" or not event.get("completed"):
            return
        active_sid = self.state.active_session().get('session_id') if hasattr(self.state, 'active_session') else None
        if is_scoped:
            if not active_sid or event.get('session_id') != active_sid:
                return
            is_for_active = True
            from_main_while_in_side = False
        else:
            is_for_active = active_sid is None
            from_main_while_in_side = active_sid is not None

        if event.get('kind') == 'file' and isinstance(event.get('file'), dict):
            if is_for_active:
                self._stop_typing()
            with self.health_lock:
                self.health["last_muse_event_at"] = time.time()
            self.state.record_muse(event, [])
            return
        raw_text = event.get("text")
        text = raw_text if isinstance(raw_text, str) else ""
        widgets = event.get("widgets") if isinstance(event.get("widgets"), list) else []
        if not text and not widgets:
            return
        if is_for_active:
            self._stop_typing()
        with self.health_lock:
            self.health["last_muse_event_at"] = time.time()
        formatted = (
            format_for_weixin(text)
            if (text and getattr(self.config, "format_markdown", True))
            else text
        )
        suffix, primary_widget = format_option_widget_suffix(widgets, body_text=formatted)
        raw_check = f"{text}\n{suffix}" if (text and suffix) else (text or suffix)
        if self._filter_enabled() and self.content_filter.matches(raw_check):
            LOG.info("weixin_outbound_filtered")
            recorded = self.state.record_muse(event, [self.content_filter.notice])
            if recorded and is_for_active and hasattr(self.state, 'clear_active_option_widget'):
                self.state.clear_active_option_widget()
            return
        combined = f"{formatted}\n\n{suffix}" if (formatted and suffix) else (formatted or suffix)
        if not combined:
            return
        if from_main_while_in_side:
            combined = f'【主聊天】\n{combined}'
        chunks = split_weixin_text(combined, self.config.outbound_chunk_chars)
        recorded = self.state.record_muse(event, chunks)
        if recorded and is_for_active:
            if primary_widget is not None and hasattr(self.state, 'set_active_option_widget'):
                self.state.set_active_option_widget(primary_widget, message_id=event.get('message_id'))
                LOG.info('weixin_option_widget_registered options=%d', len(primary_widget.get('options') or ()))
            elif event.get('kind') != 'presentation' and hasattr(self.state, 'clear_active_option_widget'):
                self.state.clear_active_option_widget()

    def _format_status(self) -> str:
        counts = self.state.counts()
        in_pending = counts['inbox'].get('pending', 0) + counts['inbox'].get('preparing', 0)
        in_sent = counts['inbox'].get('sent', 0)
        out_pending = counts['outbox'].get('pending', 0) + counts['outbox'].get('preparing', 0)
        out_sent = counts['outbox'].get('sent', 0)
        unknown = counts['inbox'].get('unknown', 0) + counts['outbox'].get('unknown', 0)
        blocked = counts['outbox'].get('blocked', 0)
        with self.health_lock:
            muse_status = self.health.get('muse', 'unknown')
            weixin_status = self.health.get('weixin', 'polling')
            last_muse = self.health.get('last_muse_event_at')
            approvals_status = self.health.get('approvals', 'starting')
            approvals_pending = int(self.health.get('approvals_pending', 0))
        last_in = self.state.get('last_weixin_incoming_at')
        fstats = self.content_filter.stats()
        filter_label = f'已开启（{fstats["total"]} 条规则）' if self._filter_enabled() else '已暂停'
        notify_cfg = getattr(self.config, 'notify', None)
        notify_line = ''
        if (notify_cfg is not None and notify_cfg.enabled) or not self.state.notify_enabled() or self.state.muted_sources():
            n_state = '已开启' if self.state.notify_enabled() else '已暂停'
            muted = self.state.muted_sources()
            muted_extra = f'（已静音：{", ".join(muted)}）' if muted else ''
            notify_line = f'• 外部直推：{n_state}{muted_extra}\n'
        if not getattr(self.config, 'approvals_enabled', True):
            approval_label = '已关闭'
        elif approvals_status == 'unsupported':
            approval_label = '账号暂不支持'
        elif approvals_pending > 0:
            approval_label = f'待处理 {approvals_pending} 项（发 /approve 查看）'
        else:
            approval_label = '监听中（无待审批）'
        sess = self.state.active_session() if hasattr(self.state, 'active_session') else {'session_id': None, 'title': '主聊天'}
        session_label = f'{sess["title"]}（发 /main 切回主聊天）' if sess.get('session_id') else '主聊天'
        return (
            f'【Muse 微信桥状态】\n'
            f'• Muse 连接：{muse_status}\n'
            f'• 当前会话：{session_label}\n'
            f'• 微信通道：{weixin_status}\n'
            f'• 审批弹窗：{approval_label}\n'
            f'• 内容过滤：{filter_label}\n'
            f'{notify_line}'
            f'• 队列：待转交 {in_pending}｜待回传 {out_pending}｜待会话恢复 {blocked}｜待核对 {unknown}\n'
            f'• 累计：收到 {in_sent} 条｜回传 {out_sent} 条\n'
            f'• 活跃：上次发信 {_format_age(last_in)}｜上次回复 {_format_age(last_muse)}\n'
            f'• 附件上限：200 MiB（发送 /help 查看指令）'
        )

    def _handle_command(self, cmd: str, key: str, chat_id: str) -> None:
        if cmd != 'wake':
            return
        with self._wake_lock:
            if self._wake_in_flight:
                self.state.queue_text('wake:' + key, chat_id, 'Muse VM 唤醒请求正在进行中，请稍候。')
                return
            self._wake_in_flight = True

        def _do_wake():
            try:
                ok = bool(self.muse.wake(self.stop_event)) if hasattr(self.muse, 'wake') else False
                msg = '已向 Muse VM 发送唤醒请求，通常数秒内可响应。' if ok else '唤醒请求未返回成功状态，请稍后重试或发送 /status 查看状态。'
            except AuthExpired:
                self.authentication_failed()
                msg = 'Muse 登录信息已失效，无法唤醒 VM，需要更新 Cookie。'
            except Exception:
                LOG.warning('muse_manual_wake_failed')
                msg = '唤醒 Muse VM 时遇到网络异常，请稍后重试。'
            finally:
                with self._wake_lock:
                    self._wake_in_flight = False
            self.state.queue_text('wake:' + key, chat_id, msg)

        threading.Thread(target=_do_wake, name='muse-wake', daemon=True).start()

    def _format_command_error(self, cmd_name: str, code: str) -> str:
        if code == 'timeout':
            return f'指令 /{cmd_name} 请求超时，请稍后重试。'
        if code == 'source_not_found':
            return f'指令 /{cmd_name} 对应的数据源暂不可用。'
        if code == 'command_token_missing':
            return f'指令 /{cmd_name} 缺少访问凭据配置，请检查 secrets.json。'
        if code == 'response_too_large':
            return f'指令 /{cmd_name} 返回内容超过大小限制。'
        return f'指令 /{cmd_name} 执行失败（{code}），请稍后重试。'

    def _handle_external_command(self, cmd_name: str, args: str, key: str, chat_id: str) -> None:
        commands = getattr(self.config, 'commands', None) or {}
        cmd_cfg = commands.get(cmd_name)
        if cmd_cfg is None:
            return
        if not self._ext_cmd_sem.acquire(blocking=False):
            self.state.queue_text('ext-busy:' + key, chat_id, f'指令 /{cmd_name} 当前并发较忙，请稍后再试。')
            return

        def _run():
            try:
                stripped = args.strip()
                is_ask = cmd_cfg.allow_ask and (
                    stripped.lower() == 'ask' or stripped.lower().startswith('ask ')
                )
                if is_ask:
                    ask_body = stripped[3:].strip()
                    if not ask_body:
                        self.state.queue_text(
                            'ext-help:' + key,
                            chat_id,
                            f'用法：/{cmd_name} ask <问题> 或 /{cmd_name} ask <关键词> | <问题>',
                        )
                        return
                    query_arg = ''
                    question = ask_body
                    for sep in ('|', '｜'):
                        if sep in ask_body:
                            left, right = ask_body.split(sep, 1)
                            if left.strip() and right.strip():
                                query_arg, question = left.strip(), right.strip()
                            break
                    context_text = execute_external_command(cmd_cfg, query_arg, secrets=self.secrets)
                    header = f'[外部参考 /{cmd_name}]\n'
                    footer = f'\n\n[我的问题]\n{question}'
                    budget = max(200, self.config.max_message_chars - len(header) - len(footer) - 20)
                    if len(context_text) > budget:
                        context_text = context_text[:budget].rstrip() + '\n…（已截断）'
                    combined = header + context_text + footer
                    self.state.enqueue_incoming_text('ask:' + key, chat_id, combined)
                    return

                text = execute_external_command(cmd_cfg, stripped, secrets=self.secrets)
                if self._filter_enabled() and self.content_filter.matches(text):
                    LOG.info('weixin_command_filtered command=%s', cmd_name)
                    chunks = [self.content_filter.notice]
                else:
                    use_fmt = cmd_cfg.format_markdown and getattr(self.config, 'format_markdown', True)
                    formatted = format_for_weixin(text, strip_links=cmd_cfg.strip_links) if use_fmt else text
                    chunks = split_weixin_text(formatted, self.config.outbound_chunk_chars)
                self.state.queue_text_chunks('ext:' + key, chat_id, chunks, source=cmd_name)
            except CommandError as error:
                LOG.warning('weixin_command_failed command=%s code=%s', cmd_name, error.code)
                self.state.queue_text('ext-err:' + key, chat_id, self._format_command_error(cmd_name, error.code))
            except Exception:
                LOG.warning('weixin_command_failed command=%s code=unexpected', cmd_name)
                self.state.queue_text('ext-err:' + key, chat_id, f'指令 /{cmd_name} 执行异常，请稍后重试。')
            finally:
                self._ext_cmd_sem.release()

        threading.Thread(target=_run, name=f'ext-cmd-{cmd_name}', daemon=True).start()

    def _poll(self):
        try:
            self.feishu.api('msg/notifystart', {})
        except ChannelError:
            LOG.warning('weixin_start_notice_failed')
        failures = 0
        while not self.stop_event.is_set():
            if not self.baseline_ready.wait(1):
                continue
            with self.health_lock:
                self.health['weixin_poll_activity'] = time.time()
            try:
                result = self.feishu.get_updates(self.state.get('weixin_cursor', ''))
                commands = getattr(self.config, 'commands', None) or {}
                self.state.ingest(
                    result,
                    self.feishu.credentials['user_id'],
                    self.config.max_message_chars,
                    status_provider=self._format_status,
                    filter_provider=self._format_filter_status,
                    notify_provider=self._format_notify_status,
                    help_provider=self._format_help,
                    on_command=self._handle_command,
                    on_approval_command=self._handle_approval_command,
                    on_session_command=self._handle_session_command,
                    external_commands=commands.keys(),
                    on_external_command=self._handle_external_command,
                )
                with self.health_lock:
                    self.health['weixin'] = 'polling'
                failures = 0
            except ChannelError as error:
                failures += 1
                with self.health_lock:
                    self.health['weixin'] = 'login_required' if error.code == -14 else 'reconnecting'
                LOG.warning('weixin_poll_failed category=%s code=%s', error.category, error.code)
                # Official client pauses expired account sessions for one hour.
                self.stop_event.wait(3600 if error.code == -14 else min(60, 2 ** min(failures, 6)))

    def _outgoing(self):
        while not self.stop_event.is_set():
            row = self.state.claim_outgoing()
            if row is None:
                self.stop_event.wait(0.5)
                continue
            submitting = False
            context_version = self.state.get('weixin_context', {}).get('version', 0)
            try:
                with self.file_transfer_lock if row['kind'] == 'file' else nullcontext():
                    if row['kind'] == 'file':
                        payload = json.loads(row['payload'])
                        media = payload.get('weixin_media')
                        if media is None:
                            data = self.files.read('outbox:' + row['id'])
                            if data is None:
                                data = self.muse.read_file(payload['path'], payload.get('size'))
                                self.files.write('outbox:' + row['id'], data)
                            upload = self.feishu.upload_image if payload.get('media_kind') == 'image' else self.feishu.upload_file
                            media = upload(payload['filename'], data)
                            payload['weixin_media'] = media
                            self.state.file_payload('outbox', row['id'], payload)
                        # Drop the large buffer before waiting for chat delivery.
                        data = None
                    context_version = self.state.get('weixin_context', {}).get('version', 0)
                    if not self.state.get('weixin_context', {}).get('token'):
                        self.state.outgoing_blocked(row['id'], context_version)
                        continue
                    self.state.outgoing_submitting(row['id'])
                    submitting = True
                    client_id = 'muse-wx-' + uuid.uuid5(uuid.NAMESPACE_URL, row['id']).hex
                    if row['kind'] == 'file':
                        send = self.feishu.send_image if payload.get('media_kind') == 'image' else self.feishu.send_file
                        remote_id = send(row['chat_id'], media, client_id)
                    else:
                        remote_id = self.feishu.send_text(row['chat_id'], row['text'], client_id)
                    self.state.outgoing_sent(row['id'], remote_id)
                    with self.health_lock:
                        self.health['last_weixin_delivery_at'] = time.time()
                        self.health['weixin'] = 'last_delivery_accepted'
            except ChannelError as error:
                if submitting:
                    if error.category == 'api':
                        # Explicit rejection is safe to retry with the next
                        # owner interaction; network ambiguity is not.
                        self.state.outgoing_blocked(row['id'], context_version)
                        status_label = 'login_required' if error.code == -14 else 'delivery_rejected_waiting_for_user_message'
                        with self.health_lock:
                            self.health['weixin'] = status_label
                    else:
                        self.state.outgoing_unknown(row['id'])
                        with self.health_lock:
                            self.health['weixin'] = 'delivery_requires_check'
                else:
                    self.state.outgoing_failed(row['id'], error.retryable, error.category,
                        min(180, 5 * 2 ** min(row['attempts'], 5)))
                    if not error.retryable and row['kind'] == 'file':
                        self.file_failed('out:' + row['id'], error.category)
                LOG.warning('weixin_delivery_failed category=%s code=%s submitted=%s',
                    error.category, error.code, submitting)
            except FileError as error:
                self.state.outgoing_failed(row['id'], False, error.code)
                self.file_failed('out:' + row['id'], error.code)
            except AuthExpired:
                self.state.outgoing_failed(row['id'], True, 'authentication_required', 60)
                self.authentication_failed()
            except MuseError as error:
                self.state.outgoing_failed(row['id'], error.retryable, error.code, 15)
                if not error.retryable:
                    self.file_failed('out:' + row['id'], error.code)
            except Exception as error:
                if submitting:
                    self.state.outgoing_unknown(row['id'])
                else:
                    self.state.outgoing_failed(row['id'], True, 'preparation_interrupted', 30)
                LOG.warning('weixin_delivery_interrupted type=%s', type(error).__name__)

    def _health(self):
        next_cleanup = 0.0
        next_write = 0.0
        next_checkpoint = time.monotonic() + CHECKPOINT_INTERVAL
        last_fingerprint = None
        while not self.stop_event.is_set():
            with self.health_lock:
                snapshot = dict(self.health)
            snapshot.pop('last_feishu_delivery_at', None)
            last_in = self.state.get('last_weixin_incoming_at')
            last_poll = getattr(self.state, 'last_poll_at', None) or self.state.get('last_weixin_poll_at')
            queues = self.state.counts()
            owner_bound = bool(self.state.owner())
            ctx_updated = self.state.get('weixin_context', {}).get('updated')
            snapshot.update(
                last_incoming_at=last_in,
                updated_at=time.time(),
                owner_bound=owner_bound,
                queues=queues,
                max_file_bytes=MAX_FILE_BYTES,
                last_poll=last_poll,
                last_incoming=last_in,
                context_updated=ctx_updated,
            )
            fingerprint = (
                snapshot.get('muse'),
                snapshot.get('weixin'),
                snapshot.get('approvals'),
                snapshot.get('approvals_pending'),
                owner_bound,
                json.dumps(queues, sort_keys=True),
                last_in,
                snapshot.get('last_muse_event_at'),
                snapshot.get('last_weixin_delivery_at'),
            )
            now = time.monotonic()
            if fingerprint != last_fingerprint or now >= next_write:
                try:
                    write_private_json(self.config.data_dir / 'health.json', snapshot)
                    last_fingerprint = fingerprint
                    next_write = now + HEALTH_WRITE_INTERVAL
                except Exception:
                    LOG.warning('health_snapshot_write_failed')
            if now >= next_cleanup:
                try:
                    self.files.cleanup(self.state.retained_files())
                except OSError:
                    LOG.warning('attachment_cache_cleanup_failed')
                next_cleanup = now + 60.0
            if now >= next_checkpoint:
                try:
                    if hasattr(self.state, 'checkpoint'):
                        busy, log_pages, checkpointed = self.state.checkpoint()
                        LOG.info('sqlite_wal_checkpoint busy=%d log=%d checkpointed=%d', busy, log_pages, checkpointed)
                except Exception:
                    LOG.warning('sqlite_wal_checkpoint_failed')
                next_checkpoint = now + CHECKPOINT_INTERVAL
            self.stop_event.wait(5)

    def start(self):
        if self.muse is not None and hasattr(self.muse, 'on_approval_hint'):
            self.muse.on_approval_hint = self.wake_approvals_poll
        if self.muse is not None and hasattr(self.muse, 'on_widget_state_updated'):
            self.muse.on_widget_state_updated = self._on_widget_state_updated
        if self.muse is not None and hasattr(self.muse, 'on_session_hint'):
            self.muse.on_session_hint = self.wake_session_poll
        super().start()
        worker_specs = [('weixin-poll', self._poll), ('weixin-typing', self._typing_loop)]
        if hasattr(self.muse, 'history'):
            worker_specs.append(('muse-session-watch', self._session_watch_loop))
        if getattr(self.config, 'approvals_enabled', True) and hasattr(self.muse, 'list_approvals'):
            worker_specs.append(('muse-approvals', self._approvals_loop))
        else:
            with self.health_lock:
                self.health['approvals'] = 'disabled'
        for name, target in worker_specs:
            thread = threading.Thread(target=target, name=name, daemon=True)
            self.threads.append(thread)
            thread.start()
        notify_cfg = getattr(self.config, 'notify', None)
        if notify_cfg is not None and notify_cfg.enabled:
            self.notify_server = LocalNotifyServer(
                notify_cfg,
                token_provider=self._read_notify_token,
                submitter=self.submit_notification,
                health_provider=self._notify_health_snapshot,
                max_chars=self.config.max_message_chars,
                default_format_markdown=getattr(self.config, 'format_markdown', True),
                default_strip_links=notify_cfg.strip_links,
            )
            self.threads.append(self.notify_server.start_thread())
        LOG.info('weixin_bridge_started')

    def stop(self):
        self._typing_wake.set()
        self._approvals_wake.set()
        self._session_wake.set()
        if self.notify_server is not None:
            self.notify_server.shutdown()
            self.notify_server = None
        super().stop()
