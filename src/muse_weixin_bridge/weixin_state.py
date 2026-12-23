# SPDX-License-Identifier: Apache-2.0
"""Separate durable cursor, owner and queues; no sharing with Feishu state."""
import json
import re
import time
from .approvals import approval_replace_key, is_approval_expired, resolve_option
from .state import State
from .files import filename

_SOURCE_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
_CMD_NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{0,31}$")
_APPROVAL_HEADER_RE = re.compile(r"【Muse 待审批(?:（已更新）)?\s*#(\d+)(?:\s*·[^】]*)?】")
OPTION_WIDGET_TTL_SECONDS = 86400.0


def normalize_source_slug(value: str | None) -> str | None:
    if not isinstance(value, str):
        return None
    slug = value.strip().lower()
    if not slug or not _SOURCE_SLUG_RE.fullmatch(slug):
        return None
    return slug


class WeixinState(State):
    def __init__(self, directory, clock=time.time):
        super().__init__(directory, clock=clock)
        self.last_poll_at: float | None = None

    def initialize(self, credentials, baseline):
        with self.lock, self.db:
            expected = {'open_id': credentials['user_id'], 'chat_id': credentials['user_id']}
            if self.owner() and self.owner() != expected:
                raise ValueError('owner_change_requires_new_state')
            self._put('owner', expected)
            if self.get('baseline_seq') is None:
                self._put('baseline_seq', baseline)
                self._put('attachment_baseline_seq', baseline)
                self._put('presentation_baseline_seq', baseline)
                self._put('weixin_cursor', credentials.get('cursor', ''))
                self._put('weixin_context', {'token': credentials.get('context_token'),
                    'updated': credentials.get('context_updated', 0), 'version': 1})
                self._put('enabled_at', time.time())

    def _row_quote_summary(self, row) -> str:
        if not row:
            return ""
        text = row['text'] if row['text'] else ""
        if text:
            return text
        if row['kind'] == 'file':
            try:
                payload = json.loads(row['payload'] or '{}')
            except (ValueError, TypeError):
                return "[附件]"
            if payload.get('media_kind') == 'image':
                caption = (payload.get('caption') or '').strip()
                return f"[图片] {caption}" if caption else "[图片]"
            name = payload.get('filename')
            return f"[文件: {name}]" if name else "[文件]"
        return ""

    def _ref_prefix(self, ref) -> str:
        if not isinstance(ref, dict):
            return ""
        mi = ref.get("message_item")
        if isinstance(mi, list):
            mi = next((x for x in mi if isinstance(x, dict)), {}) or {}
        if not isinstance(mi, dict):
            mi = {}
        raw = (
            (mi.get("text_item") or {}).get("text")
            or (mi.get("voice_item") or {}).get("text")
            or ref.get("title")
            or ""
        )
        if not raw:
            ref_id = str(mi.get("msg_id") or ref.get("msg_id") or "")
            if ref_id:
                row = self.db.execute(
                    "SELECT text, kind, payload FROM outbox WHERE remote_id=? ORDER BY rowid DESC LIMIT 1",
                    (ref_id,)).fetchone()
                if not row:
                    row = self.db.execute(
                        "SELECT text, kind, payload FROM inbox WHERE id LIKE ? ORDER BY rowid DESC LIMIT 1",
                        ("wx:" + ref_id + ":%",)).fetchone()
                raw = self._row_quote_summary(row)
        raw = str(raw).strip()
        if not raw:
            return ""
        if len(raw) > 500:
            raw = raw[:500] + "…"
        return f"[引用：{raw}]\n"

    def _extract_ref(self, msg, items):
        if msg.get('ref_msg'):
            return msg.get('ref_msg')
        for item in items:
            if isinstance(item, dict) and item.get('ref_msg'):
                return item.get('ref_msg')
        return None

    def _quoted_approval_code(self, ref) -> str | None:
        if not isinstance(ref, dict):
            return None
        mi = ref.get("message_item")
        if isinstance(mi, list):
            mi = next((x for x in mi if isinstance(x, dict)), {}) or {}
        if not isinstance(mi, dict):
            mi = {}
        ref_id = str(mi.get("msg_id") or ref.get("msg_id") or "")
        if ref_id:
            row = self.db.execute(
                "SELECT text, source, replace_key FROM outbox WHERE remote_id=? ORDER BY rowid DESC LIMIT 1",
                (ref_id,),
            ).fetchone()
            if row and row['source'] == 'muse-approval':
                rkey = row['replace_key']
                if isinstance(rkey, str) and rkey.startswith('approval:'):
                    for code, arow in self.active_approvals():
                        if approval_replace_key(arow['id']) == rkey:
                            return code
                    return None
                if row['text']:
                    match = _APPROVAL_HEADER_RE.search(str(row['text']))
                    if match:
                        return match.group(1)
        raw = (
            (mi.get("text_item") or {}).get("text")
            or ref.get("title")
            or ""
        )
        match = _APPROVAL_HEADER_RE.search(str(raw))
        return match.group(1) if match else None

    def _ref_contains_option_marker(self, ref) -> bool:
        if not isinstance(ref, dict):
            return False
        mi = ref.get("message_item")
        if isinstance(mi, list):
            mi = next((x for x in mi if isinstance(x, dict)), {}) or {}
        if not isinstance(mi, dict):
            mi = {}
        raw = (mi.get("text_item") or {}).get("text") or ref.get("title") or ""
        if "【可选回复】" in str(raw):
            return True
        ref_id = str(mi.get("msg_id") or ref.get("msg_id") or "")
        if ref_id:
            row = self.db.execute(
                "SELECT text FROM outbox WHERE remote_id=? ORDER BY rowid DESC LIMIT 1",
                (ref_id,),
            ).fetchone()
            if row and row['text'] and "【可选回复】" in str(row['text']):
                return True
        return False

    def ingest(
        self,
        result,
        user_id,
        max_chars=20000,
        *,
        status_provider=None,
        filter_provider=None,
        notify_provider=None,
        help_provider=None,
        on_command=None,
        on_approval_command=None,
        on_session_command=None,
        external_commands=None,
        on_external_command=None,
    ):
        # Cursor and every accepted message commit together. Replayed pages
        # cannot re-submit a Muse task; context updates also persist atomically.
        now = self.clock()
        self.last_poll_at = now
        msgs = result.get('msgs') or []
        new_cursor = result.get('get_updates_buf')
        ext_cmd_set = {str(c).strip().lower() for c in (external_commands or ()) if isinstance(c, str) and c.strip()}
        with self.lock:
            if self.owner() != {'open_id': user_id, 'chat_id': user_id}:
                raise ValueError('owner_not_initialized')
            current_cursor = self.get('weixin_cursor', '')
            if not msgs and (not new_cursor or new_cursor == current_cursor):
                return
        pending_commands: list[tuple[str, str, str]] = []
        pending_approval_commands: list[tuple[str, str, str]] = []
        pending_session_commands: list[tuple[str, str, str, str]] = []
        pending_external_commands: list[tuple[str, str, str, str]] = []
        with self.lock, self.db:
            if self.owner() != {'open_id': user_id, 'chat_id': user_id}:
                raise ValueError('owner_not_initialized')
            for msg in msgs:
                if (msg.get('from_user_id') != user_id or msg.get('message_type') != 1
                        or msg.get('group_id') or msg.get('message_state') not in (None, 2)):
                    continue
                mid = str(msg.get('message_id') or '')
                if not mid or len(mid) > 128:
                    continue
                # Discard the pre-onboarding backlog, even if the cursor was old.
                created = msg.get('create_time_ms')
                if isinstance(created, (int, float)) and created / 1000 < self.get('enabled_at', 0):
                    continue
                seen_key = 'wx-received:' + mid
                if self.get(seen_key):
                    continue
                context = self.get('weixin_context', {})
                if msg.get('context_token'):
                    version = context.get('version', 0) + 1
                    self._put('weixin_context', {'token': msg['context_token'], 'updated': now, 'version': version})
                    self._expire_outbox_locked(now)
                    self._refresh_blocked_media()
                    self.db.execute("UPDATE outbox SET state='pending',next_attempt=0,error=NULL WHERE state='blocked'")
                items = (msg.get('item_list') or [])[:100]
                images = [item['image_item'] for item in items if item.get('type') == 2 and isinstance(item.get('image_item'), dict)]
                caption = ''.join((item.get('text_item') or {}).get('text', '') for item in items if item.get('type') == 1)
                if images:
                    ref = self._extract_ref(msg, items)
                    if ref:
                        caption = self._ref_prefix(ref) + caption
                    self._put('muse_option_widget', None)
                    self._insert_incoming('wx:' + mid + ':images', user_id, '', 'file', {'media_kind':'image',
                        'caption':caption,'images':[{'file_key':image,'filename':'image','size':None} for image in images]})
                for index, item in enumerate(items):
                    key = 'wx:' + mid + ':' + str(index)
                    item_type = item.get('type')
                    if item_type == 1:
                        if images:
                            continue
                        raw_text = (item.get('text_item') or {}).get('text')
                        if not isinstance(raw_text, str) or not raw_text.strip():
                            continue
                        cmd = raw_text.strip()
                        if cmd == '/status':
                            if callable(status_provider):
                                reply = status_provider()
                            else:
                                counts = self.counts()
                                unknown = counts['inbox'].get('unknown', 0) + counts['outbox'].get('unknown', 0)
                                blocked = counts['outbox'].get('blocked', 0)
                                reply = f'微信桥接运行中。单文件上限 200 MiB；待核对 {unknown} 条；待会话恢复 {blocked} 条。'
                            self._queue_text('status:' + key, user_id, reply)
                            continue
                        if cmd == '/help':
                            if callable(help_provider):
                                reply = help_provider()
                            else:
                                reply = (
                                    '【Muse 微信桥指令】\n'
                                    '• /status — 查看连接与队列状态\n'
                                    '• /notify — 查看或开关外部直推（/notify on|off [来源]）\n'
                                    '• /filter — 查看或开关出站过滤（/filter on|off|reload）\n'
                                    '• /wake — 立即唤醒 Muse VM\n'
                                    '• /help — 查看此帮助\n'
                                    '支持：文字、引用回复、语音（自动转文字）、图片（单批最多 10 张）、普通文件（≤ 200 MiB）。'
                                )
                            self._queue_text('help:' + key, user_id, reply)
                            continue
                        if cmd == '/notify' or cmd.startswith('/notify '):
                            reply = self._handle_notify_cmd_locked(cmd[7:].strip(), notify_provider)
                            self._queue_text('notify-cmd:' + key, user_id, reply)
                            continue
                        if cmd == '/filter' or cmd.startswith('/filter '):
                            arg = cmd[7:].strip().lower()
                            if arg in ('on', 'off'):
                                self._put('filter_enabled', arg == 'on')
                                if callable(filter_provider):
                                    reply = filter_provider('status')
                                else:
                                    reply = '出站内容过滤已开启。' if arg == 'on' else '出站内容过滤已暂停。'
                            elif arg in ('', 'status', 'reload'):
                                action = 'reload' if arg == 'reload' else 'status'
                                if callable(filter_provider):
                                    reply = filter_provider(action)
                                else:
                                    enabled = bool(self.get('filter_enabled', True))
                                    reply = f'出站内容过滤：{"已开启" if enabled else "已暂停"}。'
                            else:
                                reply = '用法：/filter 查看状态；/filter on 开启；/filter off 暂停；/filter reload 重载词库。'
                            self._queue_text('filter:' + key, user_id, reply)
                            continue
                        if cmd == '/wake':
                            if callable(on_command):
                                pending_commands.append(('wake', key, user_id))
                            else:
                                self._queue_text('wake:' + key, user_id, '正在尝试唤醒 Muse VM。')
                            continue
                        if cmd in ('/stop', '/cancel'):
                            if callable(on_session_command):
                                pending_session_commands.append(('stop', '', key, user_id))
                            else:
                                self._queue_text('stop:' + key, user_id, '当前未启用停止指令。')
                            continue
                        if cmd == '/main':
                            if callable(on_session_command):
                                pending_session_commands.append(('main', '', key, user_id))
                            else:
                                prev = self.active_session()
                                self._set_active_session_locked(None, '主聊天')
                                reply = '已切回 Muse 主聊天。' if prev.get('session_id') else '当前已在 Muse 主聊天。'
                                self._queue_text('session:' + key, user_id, reply)
                            continue
                        if (cmd in ('/session', '/sessions', '/chats', '/new', '/switch', '/chat', '/rename')
                                or any(cmd.startswith(prefix + ' ') for prefix in ('/session', '/sessions', '/chats', '/new', '/switch', '/chat', '/rename'))):
                            parts = cmd[1:].split(None, 1)
                            raw_scmd = parts[0].lower()
                            scmd_args = parts[1].strip() if len(parts) > 1 else ''
                            if raw_scmd in ('session', 'sessions', 'chats'):
                                scmd = 'switch' if scmd_args else 'sessions'
                            elif raw_scmd == 'chat':
                                scmd = 'switch' if scmd_args else 'sessions'
                            else:
                                scmd = raw_scmd
                            if callable(on_session_command):
                                pending_session_commands.append((scmd, scmd_args, key, user_id))
                            else:
                                self._queue_text('session:' + key, user_id, '当前未启用多会话功能。')
                            continue
                        if (cmd in ('/approve', '/approvals')
                                or cmd.startswith('/approve ')
                                or cmd.startswith('/approvals ')):
                            parts = cmd.split(None, 1)
                            cmd_args = parts[1].strip() if len(parts) > 1 else ''
                            if callable(on_approval_command):
                                pending_approval_commands.append((cmd_args, key, user_id))
                            else:
                                self._queue_text('approve:' + key, user_id, '当前未启用 Muse 审批功能。')
                            continue
                        if cmd == '/pick' or cmd.startswith('/pick '):
                            arg = cmd[5:].strip()
                            opt_widget = self._active_option_widget_locked(now)
                            if not opt_widget:
                                self._queue_text('pick:' + key, user_id, '当前没有等待选择的可选回复。')
                                continue
                            opts = opt_widget['options']
                            if not arg:
                                lines = ['【当前可选回复】']
                                for idx, label in enumerate(opts, 1):
                                    lines.append(f'{idx}. {label}')
                                range_hint = f'1~{len(opts)}' if len(opts) > 1 else '1'
                                lines.append(f'直接回数字 {range_hint} 或发 /pick <序号> 提交选择。')
                                self._queue_text('pick:' + key, user_id, '\n'.join(lines))
                                continue
                            if arg.isdecimal() and 1 <= int(arg) <= len(opts):
                                self._enqueue_option_pick_locked(key, user_id, opt_widget, int(arg) - 1)
                            else:
                                self._queue_text('pick:' + key, user_id, f'请输入有效选项序号（1~{len(opts)}），或发 /pick 查看选项。')
                            continue
                        if cmd.startswith('/') and ext_cmd_set:
                            parts = cmd[1:].split(None, 1)
                            cmd_name = parts[0].lower() if parts else ''
                            if cmd_name in ext_cmd_set and _CMD_NAME_RE.fullmatch(cmd_name):
                                cmd_args = parts[1].strip() if len(parts) > 1 else ''
                                if callable(on_external_command):
                                    pending_external_commands.append((cmd_name, cmd_args, key, user_id))
                                else:
                                    self._queue_text('ext:' + key, user_id, f'指令 /{cmd_name} 暂未就绪。')
                                continue
                        text = raw_text
                        ref = item.get('ref_msg') or msg.get('ref_msg')
                        handled_shortcut = False
                        if callable(on_approval_command):
                            quoted_code = self._quoted_approval_code(ref)
                            if quoted_code is not None:
                                _qcode, qrow, qerr = self.find_approval(quoted_code)
                                if not qerr and qrow is not None and resolve_option(qrow.get('options') or [], cmd) is not None:
                                    pending_approval_commands.append((f'#{quoted_code} {cmd}', key, user_id))
                                    handled_shortcut = True
                            elif not ref and cmd.isdecimal():
                                active = self.active_approvals()
                                if active:
                                    max_opts = max((len(arow.get('options') or ()) for _, arow in active), default=0)
                                    if 1 <= int(cmd) <= max_opts:
                                        pending_approval_commands.append((cmd, key, user_id))
                                        handled_shortcut = True
                        if handled_shortcut:
                            continue
                        if cmd.isdecimal() and (not ref or self._ref_contains_option_marker(ref)):
                            opt_widget = self._active_option_widget_locked(now)
                            if opt_widget is not None:
                                opts = opt_widget['options']
                                if 1 <= int(cmd) <= len(opts):
                                    self._enqueue_option_pick_locked(key, user_id, opt_widget, int(cmd) - 1)
                                    continue
                        if ref:
                            text = self._ref_prefix(ref) + text
                        if len(text) > max_chars:
                            self._queue_text('oversize:' + key, user_id, '这条文字太长，请分成几条发送。')
                        else:
                            self._put('muse_option_widget', None)
                            self._insert_incoming(key, user_id, text, 'text', {})
                    elif item_type == 3 and isinstance(item.get('voice_item'), dict):
                        voice_text = (item['voice_item'].get('text') or '').strip()
                        if voice_text:
                            ref = item.get('ref_msg') or msg.get('ref_msg')
                            prefix = self._ref_prefix(ref) if ref else ''
                            text = f'{prefix}[语音] {voice_text}'
                            if len(text) > max_chars:
                                self._queue_text('oversize:' + key, user_id, '这条语音转文字太长，请分段发送。')
                            else:
                                self._put('muse_option_widget', None)
                                self._insert_incoming(key, user_id, text, 'text', {})
                        else:
                            self._queue_text('unsupported:' + key, user_id,
                                '收到语音消息，但微信未返回语音转文字内容；请改发文字，或将音频作为文件附件发送。')
                    elif item_type == 4 and isinstance(item.get('file_item'), dict):
                        file = item['file_item']
                        try:
                            size = int(file['len']) if file.get('len') is not None else None
                        except (TypeError, ValueError):
                            size = -1
                        self._put('muse_option_widget', None)
                        self._insert_incoming(key, user_id, '', 'file', {
                            'filename': filename(file.get('file_name')), 'file_key': file, 'size': size})
                    elif item_type != 2 or not isinstance(item.get('image_item'), dict):
                        self._queue_text('unsupported:' + key, user_id,
                            '目前支持文字、语音（自动转文字）、图片和普通文件附件。视频请先以文件附件发送。')
                self._put(seen_key, True)
                self._put('last_weixin_incoming_at', now)
            if new_cursor and new_cursor != current_cursor:
                self._put('weixin_cursor', new_cursor)
        for cmd_name, key, chat_id in pending_commands:
            try:
                on_command(cmd_name, key, chat_id)
            except Exception:
                pass
        for cmd_args, key, chat_id in pending_approval_commands:
            try:
                on_approval_command(cmd_args, key, chat_id)
            except Exception:
                pass
        for scmd, scmd_args, key, chat_id in pending_session_commands:
            try:
                on_session_command(scmd, scmd_args, key, chat_id)
            except Exception:
                pass
        for cmd_name, cmd_args, key, chat_id in pending_external_commands:
            try:
                on_external_command(cmd_name, cmd_args, key, chat_id)
            except Exception:
                pass

    def notify_enabled(self) -> bool:
        return bool(self.get('notify_enabled', True))

    def muted_sources(self) -> list[str]:
        raw = self.get('notify_muted_sources', [])
        if not isinstance(raw, list):
            return []
        return sorted({s for s in (normalize_source_slug(x) for x in raw) if s})

    def is_source_muted(self, source: str) -> bool:
        slug = normalize_source_slug(source)
        return bool(slug and slug in self.muted_sources())

    def _handle_notify_cmd_locked(self, raw_arg: str, notify_provider) -> str:
        tokens = raw_arg.split()
        action = tokens[0].lower() if tokens else 'status'
        target = tokens[1] if len(tokens) > 1 else None
        if len(tokens) > 2:
            return '用法：/notify 查看状态；/notify on|off 开关全部直推；/notify on|off <来源> 开关单个来源。'
        if action in ('', 'status'):
            if callable(notify_provider):
                return notify_provider('status', None)
            enabled = self.notify_enabled()
            muted = self.muted_sources()
            extra = f'（已静音来源：{", ".join(muted)}）' if muted else ''
            return f'外部直推：{"已开启" if enabled else "已暂停"}{extra}。'
        if action in ('on', 'off', 'mute', 'unmute'):
            turn_on = action in ('on', 'unmute')
            if target is None:
                if action in ('mute', 'unmute'):
                    return '请指定来源名称，例如：/notify mute trendradar 或 /notify off 关闭全部。'
                self._put('notify_enabled', turn_on)
                if callable(notify_provider):
                    return notify_provider('on' if turn_on else 'off', None)
                return '外部直推已开启。' if turn_on else '外部直推已暂停（关闭期间的新推送将直接忽略，不积压）。'
            slug = normalize_source_slug(target)
            if not slug:
                return '来源名仅支持字母、数字、下划线和短横线（1-32 字符）。'
            muted = set(self.muted_sources())
            if turn_on:
                muted.discard(slug)
            else:
                muted.add(slug)
            self._put('notify_muted_sources', sorted(muted))
            if callable(notify_provider):
                return notify_provider('unmute' if turn_on else 'mute', slug)
            return f'来源 {slug} 直推已恢复。' if turn_on else f'来源 {slug} 直推已静音。'
        return '用法：/notify 查看状态；/notify on|off 开关全部直推；/notify on|off <来源> 开关单个来源。'

    def _expire_outbox_locked(self, now: float) -> int:
        cursor = self.db.execute(
            "UPDATE outbox SET state='expired',error='ttl_expired' "
            "WHERE state IN ('pending','blocked') AND expires_at IS NOT NULL AND expires_at<=?",
            (now,),
        )
        return cursor.rowcount

    def _expire_replace_key_locked(self, replace_key: str, reason: str = 'approval_resolved') -> int:
        cursor = self.db.execute(
            "UPDATE outbox SET state='expired',error=? "
            "WHERE replace_key=? AND state IN ('pending','blocked')",
            (reason, replace_key),
        )
        return cursor.rowcount

    def _approvals_store_locked(self) -> dict:
        raw = self.get('muse_approvals')
        if not isinstance(raw, dict):
            return {'next_code': 1, 'active': {}, 'notified': {}}
        next_code = raw.get('next_code')
        if not isinstance(next_code, int) or isinstance(next_code, bool) or next_code < 1:
            next_code = 1
        active = raw.get('active') if isinstance(raw.get('active'), dict) else {}
        notified = raw.get('notified') if isinstance(raw.get('notified'), dict) else {}
        return {'next_code': next_code, 'active': dict(active), 'notified': dict(notified)}

    def sync_approvals(self, rows: list[dict]) -> tuple[list[tuple[str, dict, bool]], list[str]]:
        """Reconcile fresh sentinel approvals with durable state.

        Returns (to_notify, resolved_ids), where each item in to_notify is
        (short_code, row, is_revision_update).
        """
        with self.lock, self.db:
            now = self.clock()
            now_ms = int(now * 1000)
            store = self._approvals_store_locked()
            prev_active = store['active']
            notified = store['notified']
            next_code = store['next_code']

            new_active: dict[str, dict] = {}
            used_codes: set[str] = {
                str(entry['code'])
                for entry in prev_active.values()
                if isinstance(entry, dict) and entry.get('code')
            }
            to_notify: list[tuple[str, dict, bool]] = []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                aid = row.get('id')
                if not isinstance(aid, str) or not aid or is_approval_expired(row, now_ms):
                    continue
                rev = row.get('revision')
                prior_active = prev_active.get(aid) if isinstance(prev_active.get(aid), dict) else None
                prior_note = notified.get(aid) if isinstance(notified.get(aid), dict) else None
                code = (prior_active or {}).get('code')
                if not isinstance(code, str) or not code:
                    while str(next_code) in used_codes:
                        next_code += 1
                    code = str(next_code)
                    next_code += 1
                used_codes.add(code)
                if prior_note is None:
                    to_notify.append((code, row, False))
                elif prior_note.get('revision') != rev:
                    to_notify.append((code, row, True))
                new_active[aid] = {'code': code, 'revision': rev, 'row': row}
                notified[aid] = {'code': code, 'revision': rev, 'seen_at': now}

            resolved_ids = [aid for aid in prev_active if aid not in new_active]
            for aid in resolved_ids:
                self._expire_replace_key_locked(approval_replace_key(aid), 'approval_resolved')

            # Reset short #code sequence back to 1 once no approvals are waiting.
            if not new_active:
                next_code = 1

            # Keep notified history bounded while preserving all currently active ids.
            cutoff = now - 7 * 86400
            stale = [
                (aid, float(entry.get('seen_at') or 0))
                for aid, entry in notified.items()
                if aid not in new_active and isinstance(entry, dict)
            ]
            for aid, seen_at in stale:
                if seen_at < cutoff:
                    notified.pop(aid, None)
            if len(notified) > 256:
                removable = sorted(
                    (
                        (float(entry.get('seen_at') or 0), aid)
                        for aid, entry in notified.items()
                        if aid not in new_active and isinstance(entry, dict)
                    ),
                )
                for _, aid in removable[: max(0, len(notified) - 256)]:
                    notified.pop(aid, None)

            self._put('muse_approvals', {'next_code': next_code, 'active': new_active, 'notified': notified})
            return to_notify, resolved_ids

    def active_approvals(self) -> list[tuple[str, dict]]:
        with self.lock:
            now_ms = int(self.clock() * 1000)
            store = self._approvals_store_locked()
            items: list[tuple[str, dict]] = []
            for entry in store['active'].values():
                if not isinstance(entry, dict):
                    continue
                code = entry.get('code')
                row = entry.get('row')
                if isinstance(code, str) and code and isinstance(row, dict) and not is_approval_expired(row, now_ms):
                    items.append((code, row))
            items.sort(key=lambda pair: (int(pair[0]) if pair[0].isdecimal() else 10**9, pair[0]))
            return items

    def find_approval(self, target: str | None) -> tuple[str | None, dict | None, str | None]:
        items = self.active_approvals()
        if target is None:
            if not items:
                return (None, None, 'empty')
            if len(items) == 1:
                return (items[0][0], items[0][1], None)
            return (None, None, 'ambiguous')
        clean = target.strip().lstrip('#')
        if not clean:
            return (None, None, 'not_found')
        for code, row in items:
            if code == clean:
                return (code, row, None)
        for code, row in items:
            if row.get('id') == clean:
                return (code, row, None)
        if len(clean) >= 4:
            low = clean.lower()
            matched = [(code, row) for code, row in items if str(row.get('id', '')).lower().startswith(low)]
            if len(matched) == 1:
                return (matched[0][0], matched[0][1], None)
            if len(matched) > 1:
                return (None, None, 'ambiguous')
        return (None, None, 'not_found')

    def mark_approval_resolved(self, approval_id: str) -> None:
        if not isinstance(approval_id, str) or not approval_id:
            return
        with self.lock, self.db:
            store = self._approvals_store_locked()
            if approval_id in store['active']:
                store['active'].pop(approval_id, None)
                if not store['active']:
                    store['next_code'] = 1
                self._put('muse_approvals', store)
            self._expire_replace_key_locked(approval_replace_key(approval_id), 'approval_resolved')

    def _active_option_widget_locked(self, now: float | None = None) -> dict | None:
        raw = self.get('muse_option_widget')
        if not isinstance(raw, dict):
            return None
        wid = raw.get('widget_id')
        opts = raw.get('options')
        if not isinstance(wid, str) or not wid or not isinstance(opts, list) or not opts:
            return None
        created_at = float(raw.get('created_at') or 0)
        current = self.clock() if now is None else now
        if created_at and current - created_at > OPTION_WIDGET_TTL_SECONDS:
            return None
        return raw

    def active_option_widget(self) -> dict | None:
        with self.lock:
            return self._active_option_widget_locked()

    def set_active_option_widget(self, widget: dict, *, message_id: str | None = None) -> None:
        if not isinstance(widget, dict):
            return
        wid = widget.get('widget_id')
        opts = widget.get('options')
        if not isinstance(wid, str) or not wid or not isinstance(opts, list) or not opts:
            return
        record = {
            'widget_id': wid,
            'message_id': message_id or widget.get('message_id'),
            'title': widget.get('title'),
            'options': [str(o) for o in opts if isinstance(o, str) and o],
            'version': int(widget.get('version') or 0),
            'created_at': self.clock(),
        }
        if not record['options']:
            return
        with self.lock, self.db:
            self._put('muse_option_widget', record)

    def clear_active_option_widget(self, widget_id: str | None = None) -> None:
        with self.lock, self.db:
            current = self.get('muse_option_widget')
            if not isinstance(current, dict):
                return
            if widget_id is None or current.get('widget_id') == widget_id:
                self._put('muse_option_widget', None)

    def update_option_widget_state(
        self,
        widget_id: str,
        selected_text: str | None,
        version: int | None,
    ) -> None:
        if not isinstance(widget_id, str) or not widget_id:
            return
        with self.lock, self.db:
            current = self.get('muse_option_widget')
            if not isinstance(current, dict) or current.get('widget_id') != widget_id:
                return
            if isinstance(selected_text, str) and selected_text.strip():
                self._put('muse_option_widget', None)
                return
            if isinstance(version, int) and not isinstance(version, bool) and version >= 0:
                current['version'] = version
                self._put('muse_option_widget', current)

    def _enqueue_option_pick_locked(self, key: str, user_id: str, widget: dict, option_index: int) -> str:
        label = widget['options'][option_index]
        self._insert_incoming(
            key,
            user_id,
            label,
            'option',
            {
                'widget_id': widget['widget_id'],
                'message_id': widget.get('message_id'),
                'option_index': option_index,
                'version': int(widget.get('version') or 0),
            },
        )
        self._put('muse_option_widget', None)
        return label

    def _active_session_locked(self) -> dict:
        raw = self.get('muse_session')
        if not isinstance(raw, dict):
            return {'session_id': None, 'title': '主聊天'}
        sid = raw.get('session_id')
        if not isinstance(sid, str) or not sid.strip():
            return {'session_id': None, 'title': '主聊天'}
        title = raw.get('title')
        clean_title = title.strip() if isinstance(title, str) and title.strip() else '未命名会话'
        return {'session_id': sid.strip(), 'title': clean_title}

    def active_session(self) -> dict:
        with self.lock:
            return self._active_session_locked()

    def _set_active_session_locked(
        self,
        session_id: str | None,
        title: str | None = None,
        *,
        baseline_seq: int | None = None,
    ) -> dict:
        if isinstance(session_id, str) and session_id.strip():
            sid = session_id.strip()
            clean_title = title.strip()[:120] if isinstance(title, str) and title.strip() else '未命名会话'
            record = {'session_id': sid, 'title': clean_title}
            if baseline_seq is not None and isinstance(baseline_seq, int) and baseline_seq >= 0:
                raw_baselines = self.get('muse_session_baselines')
                baselines = dict(raw_baselines) if isinstance(raw_baselines, dict) else {}
                prior = baselines.get(sid)
                baselines[sid] = max(prior, baseline_seq) if isinstance(prior, int) else baseline_seq
                if len(baselines) > 128:
                    for old_key in list(baselines.keys())[:-128]:
                        if old_key != sid:
                            baselines.pop(old_key, None)
                self._put('muse_session_baselines', baselines)
        else:
            record = {'session_id': None, 'title': '主聊天'}
        self._put('muse_session', record)
        self._put('muse_option_widget', None)
        return record

    def set_active_session(
        self,
        session_id: str | None,
        title: str | None = None,
        *,
        baseline_seq: int | None = None,
    ) -> dict:
        with self.lock, self.db:
            return self._set_active_session_locked(session_id, title, baseline_seq=baseline_seq)

    def session_baseline(self, session_id: str) -> int:
        with self.lock:
            baselines = self.get('muse_session_baselines')
            if isinstance(baselines, dict) and isinstance(baselines.get(session_id), int):
                return baselines[session_id]
            return 0

    def cache_session_list(self, rows: list[dict]) -> list[dict]:
        side_rows: list[dict] = []
        idx = 1
        for row in rows:
            if not isinstance(row, dict):
                continue
            sid = row.get('session_id')
            if not isinstance(sid, str) or not sid:
                continue
            side_rows.append({
                'index': idx,
                'session_id': sid,
                'title': str(row.get('title') or '未命名会话'),
                'pinned': bool(row.get('pinned')),
            })
            idx += 1
            if idx > 30:
                break
        with self.lock, self.db:
            self._put('muse_session_list', side_rows)
        return side_rows

    def cached_session_list(self) -> list[dict]:
        with self.lock:
            raw = self.get('muse_session_list')
            return [r for r in raw if isinstance(r, dict) and isinstance(r.get('session_id'), str)] if isinstance(raw, list) else []

    def enqueue_notification(
        self,
        key: str,
        chunks: list[str],
        *,
        source: str = 'external',
        replace_key: str | None = None,
        expires_at: float | None = None,
        dedup_key: str | None = None,
    ) -> dict:
        if not chunks:
            return {'status': 'empty', 'id': key, 'chunks': 0, 'replaced': 0, 'expires_at': expires_at}
        norm_source = normalize_source_slug(source) or 'external'
        base_id = 'notify:' + (dedup_key if dedup_key else key)
        with self.lock, self.db:
            owner = self.owner()
            if not owner:
                return {'status': 'owner_not_bound', 'id': key, 'chunks': 0, 'replaced': 0, 'expires_at': expires_at}
            if dedup_key:
                existing = self.db.execute("SELECT 1 FROM outbox WHERE id=?", (f"{base_id}:0",)).fetchone()
                if existing:
                    return {'status': 'duplicate', 'id': dedup_key, 'chunks': 0, 'replaced': 0, 'expires_at': expires_at}
            now = self.clock()
            self._expire_outbox_locked(now)
            replaced = 0
            if replace_key:
                replaced = self.db.execute(
                    "UPDATE outbox SET state='expired',error='superseded' "
                    "WHERE replace_key=? AND state IN ('pending','blocked')",
                    (replace_key,),
                ).rowcount
            inserted = 0
            for idx, text in enumerate(chunks):
                cur = self.db.execute(
                    "INSERT OR IGNORE INTO outbox(id,chat_id,text,created,source,replace_key,expires_at) "
                    "VALUES (?,?,?,?,?,?,?)",
                    (f"{base_id}:{idx}", owner['chat_id'], text, now, norm_source, replace_key, expires_at),
                )
                inserted += cur.rowcount
            return {
                'status': 'queued',
                'id': dedup_key or key,
                'chunks': inserted,
                'replaced': replaced,
                'expires_at': expires_at,
            }

    def enqueue_incoming_text(self, key: str, chat_id: str, text: str) -> None:
        with self.lock, self.db:
            self._insert_incoming(key, chat_id, text, 'text', {})

    def queue_text_chunks(self, prefix: str, chat: str, chunks: list[str], *, source: str | None = None) -> int:
        now = self.clock()
        norm_source = normalize_source_slug(source) if source else None
        inserted = 0
        with self.lock, self.db:
            for idx, text in enumerate(chunks):
                cur = self.db.execute(
                    "INSERT OR IGNORE INTO outbox(id,chat_id,text,created,source) VALUES (?,?,?,?,?)",
                    (f"{prefix}:{idx}", chat, text, now, norm_source),
                )
                inserted += cur.rowcount
        return inserted

    def _insert_incoming(self, key, user, text, kind, payload):
        import uuid
        data = dict(payload) if isinstance(payload, dict) else {}
        if 'session_id' not in data:
            sid = self._active_session_locked().get('session_id')
            if isinstance(sid, str) and sid:
                data['session_id'] = sid
        self.db.execute("INSERT OR IGNORE INTO inbox(id,chat_id,text,request_id,created,kind,payload) VALUES (?,?,?,?,?,?,?)",
            (key, user, text, str(uuid.uuid5(uuid.NAMESPACE_URL, 'muse-weixin:' + key)),
             self.clock(), kind, json.dumps(data, ensure_ascii=False)))

    def claim_outgoing(self):
        with self.lock, self.db:
            now = self.clock()
            self._expire_outbox_locked(now)
            row = self.db.execute("SELECT * FROM outbox WHERE state='pending' AND next_attempt<=? ORDER BY rowid LIMIT 1",
                (now,)).fetchone()
            if not row:
                return None
            self.db.execute("UPDATE outbox SET state='preparing',attempts=attempts+1 WHERE id=?", (row['id'],))
            return dict(row)

    def outgoing_submitting(self, key):
        with self.lock, self.db:
            self.db.execute("UPDATE outbox SET state='sending',first_attempt=COALESCE(first_attempt,?) WHERE id=?",
                (self.clock(), key))

    def outgoing_unknown(self, key):
        with self.lock, self.db:
            self.db.execute("UPDATE outbox SET state='unknown',error='delivery_unknown' WHERE id=?", (key,))

    def outgoing_blocked(self, key, context_version):
        with self.lock, self.db:
            newer = self.get('weixin_context', {}).get('version', 0) > context_version
            if newer:
                self._refresh_blocked_media(key)
            self.db.execute("UPDATE outbox SET state=?,error='weixin_rejected',next_attempt=0 WHERE id=?",
                ('pending' if newer else 'blocked', key))

    def _refresh_blocked_media(self, key=None):
        # A rejected file may have an expired CDN receipt as well as an old
        # context. Keep the original source/cache but acquire a fresh receipt.
        query = "SELECT id,payload FROM outbox WHERE kind='file' AND "
        query += "id=?" if key is not None else "state='blocked'"
        for row in self.db.execute(query, (key,) if key is not None else ()):
            payload = json.loads(row['payload'])
            payload.pop('weixin_media', None)
            self.db.execute("UPDATE outbox SET payload=? WHERE id=?", (json.dumps(payload, ensure_ascii=False), row['id']))

    def recover(self):
        with self.lock, self.db:
            count = sum(self.db.execute(f"SELECT count(*) FROM {table} WHERE state='sending'").fetchone()[0]
                for table in ('inbox', 'outbox'))
            for table in ('inbox', 'outbox'):
                self.db.execute(f"UPDATE {table} SET state='unknown',error='restart_during_send' WHERE state='sending'")
                self.db.execute(f"UPDATE {table} SET state='pending' WHERE state='preparing'")
            return count

    def retained_files(self):
        with self.lock:
            keys = super().retained_files()
            for row in self.db.execute("SELECT id FROM outbox WHERE kind='file' AND state='blocked'"):
                keys.add('outbox:' + row['id'])
            return keys
