import json
import threading
import time
from types import SimpleNamespace

import pytest
import requests

from muse_weixin_bridge.commands import CommandError, execute_external_command
from muse_weixin_bridge.config import CommandConfig, Config, ConfigurationError, NotifyConfig, Secrets, write_private_json
from muse_weixin_bridge.notify import LocalNotifyServer, NotifyPayloadError, extract_notification_payload
from muse_weixin_bridge.runtime import WeixinBridge
from muse_weixin_bridge.weixin_state import WeixinState


def wx_msg(mid=1, text='hello', **changes):
    return dict({
        'message_id': mid,
        'from_user_id': 'owner',
        'message_type': 1,
        'message_state': 2,
        'create_time_ms': 2000,
        'context_token': f'ctx-{mid}',
        'item_list': [{'type': 1, 'text_item': {'text': text}}],
    }, **changes)


def _make_state(tmp_path, clock=time.time):
    s = WeixinState(tmp_path / 'state', clock=clock)
    s.initialize({'user_id': 'owner'}, 100)
    s.put('enabled_at', 1)
    return s


def test_config_loads_notify_and_commands_with_guards(tmp_path):
    cfg_path = tmp_path / 'config.json'
    cfg_path.write_text(json.dumps({
        'channel': 'weixin',
        'secrets_file': 'secrets.json',
        'data_dir': 'state',
        'notify': {
            'enabled': True,
            'host': '127.0.0.1',
            'port': 8788,
            'default_ttl_seconds': 7200,
            'max_per_minute': 15,
        },
        'commands': {
            'news': {
                'kind': 'http',
                'url': 'http://127.0.0.1:8790/api/news',
                'method': 'GET',
                'query_param': 'q',
                'token_secret': 'news_token',
                'description': '查询最新热点简报',
                'allow_ask': True,
            },
            'brief': {
                'kind': 'file',
                'path': 'brief.md',
                'description': '读取本地简报',
            },
        },
    }), encoding='utf-8')
    cfg = Config.load(cfg_path)
    assert cfg.notify.enabled is True
    assert cfg.notify.port == 8788
    assert cfg.notify.default_ttl_seconds == 7200
    assert set(cfg.commands) == {'news', 'brief'}
    assert cfg.commands['news'].allow_ask is True
    assert cfg.commands['brief'].path == (tmp_path / 'brief.md').resolve()

    # Non-loopback notify host rejected
    bad_host = tmp_path / 'bad_host.json'
    bad_host.write_text(json.dumps({'notify': {'enabled': True, 'host': '0.0.0.0'}}), encoding='utf-8')
    with pytest.raises(ConfigurationError):
        Config.load(bad_host)

    # Reserved command name rejected
    bad_cmd = tmp_path / 'bad_cmd.json'
    bad_cmd.write_text(json.dumps({'commands': {'status': {'url': 'http://127.0.0.1:9000/s'}}}), encoding='utf-8')
    with pytest.raises(ConfigurationError):
        Config.load(bad_cmd)

    # Plaintext remote HTTP command URL rejected
    bad_url = tmp_path / 'bad_url.json'
    bad_url.write_text(json.dumps({'commands': {'news': {'url': 'http://example.com/news'}}}), encoding='utf-8')
    with pytest.raises(ConfigurationError):
        Config.load(bad_url)


def test_outbox_ttl_expiry_and_replace_key_prevent_stale_burst(tmp_path):
    now = [1000.0]
    state = _make_state(tmp_path, clock=lambda: now[0])
    try:
        # 1. Enqueue first daily digest with replace_key + TTL, then simulate WeChat rejection -> blocked
        r1 = state.enqueue_notification(
            'n1', ['old digest'], source='trendradar', replace_key='trendradar:daily', expires_at=1600.0
        )
        assert r1['status'] == 'queued' and r1['chunks'] == 1
        row1 = state.claim_outgoing()
        state.outgoing_blocked(row1['id'], 1)
        assert state.counts()['outbox'] == {'blocked': 1}

        # 2. A newer digest with the same replace_key supersedes the blocked old one
        r2 = state.enqueue_notification(
            'n2', ['new digest'], source='trendradar', replace_key='trendradar:daily', expires_at=1700.0
        )
        assert r2['status'] == 'queued' and r2['replaced'] == 1
        row2 = state.claim_outgoing()
        assert row2['text'] == 'new digest'
        state.outgoing_blocked(row2['id'], 1)

        # 3. Also queue a regular Muse reply (no expires_at) that gets blocked
        state.queue_text('muse:m1:0', 'owner', 'normal muse reply')
        muse_row = state.claim_outgoing()
        state.outgoing_blocked(muse_row['id'], 1)

        # 4. Advance clock past digest TTL (1700.0), then owner sends a fresh WeChat message
        now[0] = 2000.0
        state.ingest({'msgs': [wx_msg(10, text='hi muse')]}, 'owner')

        # Only the normal Muse reply should unblock and be claimed; expired digest must NOT burst out!
        claimed = state.claim_outgoing()
        assert claimed is not None and claimed['id'] == 'muse:m1:0'
        assert state.claim_outgoing() is None
        expired_rows = list(state.db.execute("SELECT id, error FROM outbox WHERE state='expired' ORDER BY id"))
        assert len(expired_rows) == 2
        assert {r['error'] for r in expired_rows} == {'superseded', 'ttl_expired'}
    finally:
        state.close()


def test_outbox_dedup_key_and_claim_expiry(tmp_path):
    now = [500.0]
    state = _make_state(tmp_path, clock=lambda: now[0])
    try:
        first = state.enqueue_notification('k1', ['hello'], dedup_key='tr-20261221-am', expires_at=560.0)
        dup = state.enqueue_notification('k2', ['hello again'], dedup_key='tr-20261221-am', expires_at=560.0)
        assert first['status'] == 'queued'
        assert dup['status'] == 'duplicate' and dup['chunks'] == 0

        # Expire while still pending -> claim_outgoing skips it cleanly
        now[0] = 600.0
        assert state.claim_outgoing() is None
        row = state.db.execute("SELECT state, error FROM outbox WHERE id='notify:tr-20261221-am:0'").fetchone()
        assert (row['state'], row['error']) == ('expired', 'ttl_expired')
    finally:
        state.close()


def test_extract_notification_payload_supports_generic_webhook_aliases():
    parsed = extract_notification_payload(
        {'title': '早间热点', 'content': '## AI\n- 新模型发布', 'replace': True, 'ttl_seconds': 3600},
        path_source='TrendRadar',
    )
    assert parsed['source'] == 'trendradar'
    assert parsed['replace_key'] == 'source:trendradar'
    assert parsed['ttl_seconds'] == 3600.0
    assert parsed['text'].startswith('【早间热点】\n')

    nested = extract_notification_payload({'markdown': {'content': '嵌套正文'}})
    assert nested['text'] == '嵌套正文'
    assert nested['source'] == 'external'

    with pytest.raises(NotifyPayloadError):
        extract_notification_payload({'title': '', 'text': '   '})


def test_local_notify_server_auth_mute_filter_rate_limit_and_quote_reply(tmp_path):
    secrets_path = tmp_path / 'secrets.json'
    write_private_json(secrets_path, {'muse_cookie': 'hatch_sess=fake', 'notify_token': 'test-notify-secret'})
    wl = tmp_path / 'filter_words.txt'
    wl.write_text('ForbiddenTopic\n', encoding='utf-8')
    state = _make_state(tmp_path)
    config = Config(
        path=tmp_path / 'config.json',
        app_id='',
        secrets_file=secrets_path,
        data_dir=tmp_path / 'state',
        outbound_chunk_chars=2000,
        filter_words_file=wl,
        notify=NotifyConfig(enabled=True, host='127.0.0.1', port=0, max_per_minute=20),
    )
    bridge = WeixinBridge(config, state, SimpleNamespace(), SimpleNamespace())
    server = LocalNotifyServer(
        config.notify,
        token_provider=bridge._read_notify_token,
        submitter=bridge.submit_notification,
        health_provider=bridge._notify_health_snapshot,
    )
    server.start_thread()
    host, port = server.address
    base = f'http://{host}:{port}'
    session = requests.Session()
    session.trust_env = False
    headers = {'Authorization': 'Bearer test-notify-secret'}
    try:
        # 1. Unauthorized rejected
        assert session.post(f'{base}/v1/notify', json={'text': 'hi'}, timeout=5).status_code == 401
        assert session.get(f'{base}/v1/health', timeout=5).status_code == 401

        # 2. Health endpoint succeeds with X-Bridge-Token and ?token= query param
        h = session.get(f'{base}/v1/health', headers={'X-Bridge-Token': 'test-notify-secret'}, timeout=5)
        assert h.status_code == 200 and h.json()['notify_enabled'] is True
        h_q = session.get(f'{base}/v1/health?token=test-notify-secret', timeout=5)
        assert h_q.status_code == 200 and h_q.json()['notify_enabled'] is True

        # 3. Normal push from TrendRadar via path source (with strip_links=True)
        r = session.post(
            f'{base}/v1/notify/trendradar',
            headers=headers,
            json={
                'title': '今日热点',
                'markdown': '**第一条**：[AI 进展](https://example.com/very-long-url)',
                'replace_key': 'tr-daily',
                'strip_links': True,
            },
            timeout=5,
        )
        assert r.status_code == 202
        body = r.json()
        assert body['status'] == 'queued' and body['source'] == 'trendradar' and body['filtered'] is False

        # Simulate delivery so remote_id is stored, then test quote-reply into Muse!
        out = state.claim_outgoing()
        assert '【今日热点】' in out['text'] and '**' not in out['text'] and 'https://' not in out['text'] and 'AI 进展' in out['text']
        state.outgoing_sent(out['id'], 'wx-remote-900')
        state.ingest({
            'msgs': [wx_msg(50, text='展开讲讲第一条', item_list=[{
                'type': 1,
                'text_item': {'text': '展开讲讲第一条'},
                'ref_msg': {'message_item': {'msg_id': 'wx-remote-900'}},
            }])]
        }, 'owner')
        inbox_row = state.claim_incoming()
        assert '[引用：' in inbox_row['text'] and 'AI 进展' in inbox_row['text'] and '展开讲讲第一条' in inbox_row['text']

        # 4. Outbound content filter applies to external notifications too
        r_flt = session.post(
            f'{base}/v1/notify/trendradar',
            headers=headers,
            json={'text': '包含 ForbiddenTopic 的新闻'},
            timeout=5,
        )
        assert r_flt.status_code == 202 and r_flt.json()['filtered'] is True
        flt_row = state.claim_outgoing()
        assert flt_row['text'] == '命中规则，无法显示'

        # 5. Mute single source via WeChat /notify off trendradar
        state.ingest(
            {'msgs': [wx_msg(51, text='/notify off trendradar')]},
            'owner',
            notify_provider=bridge._format_notify_status,
        )
        r_muted_src = session.post(f'{base}/v1/notify/trendradar', headers=headers, json={'text': 'ignored'}, timeout=5)
        assert r_muted_src.status_code == 200 and r_muted_src.json()['status'] == 'muted'
        # Other sources still pass!
        r_other = session.post(f'{base}/v1/notify/monitor', headers=headers, json={'text': '磁盘告警'}, timeout=5)
        assert r_other.status_code == 202 and r_other.json()['status'] == 'queued'

        # 6. Global mute via /notify off mutes all sources silently without queuing
        state.ingest(
            {'msgs': [wx_msg(52, text='/notify off')]},
            'owner',
            notify_provider=bridge._format_notify_status,
        )
        r_muted_all = session.post(f'{base}/v1/notify/monitor', headers=headers, json={'text': 'ignored 2'}, timeout=5)
        assert r_muted_all.status_code == 200 and r_muted_all.json()['reason'] == 'global_muted'

        # 7. Re-enable global + source via /notify on & /notify on trendradar
        state.ingest(
            {'msgs': [wx_msg(53, text='/notify on'), wx_msg(54, text='/notify on trendradar')]},
            'owner',
            notify_provider=bridge._format_notify_status,
        )
        r_resumed = session.post(f'{base}/v1/notify/trendradar', headers=headers, json={'text': '恢复推送'}, timeout=5)
        assert r_resumed.status_code == 202 and r_resumed.json()['status'] == 'queued'
    finally:
        session.close()
        server.shutdown()
        state.close()


def test_local_notify_server_rate_limit(tmp_path):
    secrets_path = tmp_path / 'secrets.json'
    write_private_json(secrets_path, {'notify_token': 'tok-123'})
    state = _make_state(tmp_path)
    cfg = NotifyConfig(enabled=True, host='127.0.0.1', port=0, max_per_minute=2)
    server = LocalNotifyServer(
        cfg,
        token_provider=lambda: 'tok-123',
        submitter=lambda p: {'status': 'queued', 'chunks': 1},
        health_provider=lambda: {},
    )
    server.start_thread()
    host, port = server.address
    session = requests.Session()
    session.trust_env = False
    try:
        for _ in range(2):
            assert session.post(f'http://{host}:{port}/v1/notify', headers={'X-Bridge-Token': 'tok-123'}, json={'text': 'a'}, timeout=5).status_code == 202
        assert session.post(f'http://{host}:{port}/v1/notify', headers={'X-Bridge-Token': 'tok-123'}, json={'text': 'b'}, timeout=5).status_code == 429
    finally:
        session.close()
        server.shutdown()
        state.close()


def test_generic_external_commands_file_http_and_ask_muse(tmp_path):
    # Prepare local news file for kind='file'
    news_file = tmp_path / 'latest_news.md'
    news_file.write_text('## AI 芯片\n英伟达发布新架构\n\n## 金融市场\n央行公布新数据\n', encoding='utf-8')

    # Prepare local mock HTTP server for kind='http'
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    received_reqs = []

    class NewsHandler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            return

        def do_GET(self):
            received_reqs.append((self.path, self.headers.get('Authorization')))
            payload = {
                'title': 'TrendRadar 热点',
                'items': [
                    {'title': '国产大模型开源', 'source': '知乎', 'url': 'https://example.com/1'},
                    {'title': '芯片产业链动态', 'source': '财联社'},
                ],
            }
            raw = json.dumps(payload, ensure_ascii=False).encode('utf-8')
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    http_srv = ThreadingHTTPServer(('127.0.0.1', 0), NewsHandler)
    http_thread = threading.Thread(target=http_srv.serve_forever, daemon=True)
    http_thread.start()
    http_port = http_srv.server_address[1]

    secrets_path = tmp_path / 'secrets.json'
    write_private_json(secrets_path, {'news_token': 'news-secret-1'})
    state = _make_state(tmp_path)
    config = Config(
        path=tmp_path / 'config.json',
        app_id='',
        secrets_file=secrets_path,
        data_dir=tmp_path / 'state',
        commands={
            'news': CommandConfig(
                name='news',
                kind='http',
                url=f'http://127.0.0.1:{http_port}/api/news',
                token_secret='news_token',
                description='查询热点新闻',
                allow_ask=True,
            ),
            'brief': CommandConfig(
                name='brief',
                kind='file',
                path=news_file,
                description='读取本地简报',
            ),
        },
    )
    bridge = WeixinBridge(config, state, SimpleNamespace(), SimpleNamespace())
    try:
        # 1. File command with keyword filter
        res = execute_external_command(config.commands['brief'], 'AI')
        assert '英伟达' in res and '央行' not in res

        # 2. /help dynamically includes configured external commands
        help_text = bridge._format_help()
        assert '/news' in help_text and '/brief' in help_text and '/notify' in help_text

        # 3. Ingest /news AI -> calls local HTTP endpoint and queues formatted reply in outbox
        state.ingest(
            {'msgs': [wx_msg(60, text='/news AI')]},
            'owner',
            external_commands=config.commands.keys(),
            on_external_command=bridge._handle_external_command,
        )
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            row = state.db.execute("SELECT text FROM outbox WHERE id='ext:wx:60:0:0'").fetchone()
            if row:
                break
            time.sleep(0.05)
        assert row is not None
        assert '【TrendRadar 热点】' in row['text'] and '国产大模型开源' in row['text']
        assert received_reqs[0] == ('/api/news?q=AI', 'Bearer news-secret-1')

        # 4. Ingest /news ask AI | 帮我点评一下 -> fetches news and forwards combined prompt to Muse inbox!
        state.ingest(
            {'msgs': [wx_msg(61, text='/news ask AI | 帮我点评一下')]},
            'owner',
            external_commands=config.commands.keys(),
            on_external_command=bridge._handle_external_command,
        )
        deadline = time.monotonic() + 5
        inbox_row = None
        while time.monotonic() < deadline:
            inbox_row = state.db.execute("SELECT text FROM inbox WHERE id='ask:wx:61:0'").fetchone()
            if inbox_row:
                break
            time.sleep(0.05)
        assert inbox_row is not None
        assert '[外部参考 /news]' in inbox_row['text']
        assert '国产大模型开源' in inbox_row['text']
        assert '[我的问题]\n帮我点评一下' in inbox_row['text']
    finally:
        http_srv.shutdown()
        http_srv.server_close()
        state.close()


def test_strip_links_across_formatting_notify_and_commands(tmp_path):
    from muse_weixin_bridge.formatting import format_for_weixin
    from muse_weixin_bridge.commands import extract_command_text

    md = '查看 [新闻标题](https://example.com/news?id=1) 详情'
    assert format_for_weixin(md) == '查看 新闻标题 (https://example.com/news?id=1) 详情'
    assert format_for_weixin(md, strip_links=True) == '查看 新闻标题 详情'

    # Payload-level strip_links & config default_strip_links override
    p_default = extract_notification_payload({'text': md}, default_strip_links=True)
    assert p_default['strip_links'] is True
    p_override = extract_notification_payload({'text': md, 'strip_links': False}, default_strip_links=True)
    assert p_override['strip_links'] is False
    with pytest.raises(NotifyPayloadError):
        extract_notification_payload({'text': md, 'strip_links': 'yes'})

    # Command JSON rendering with Chinese source parens, footer, and strip_links
    payload = json.dumps({
        'title': '热点速览',
        'items': [
            {'title': '开源模型更新', 'source': '知乎', 'url': 'https://example.com/1'},
        ],
        'footer': '回复 /news <关键词> 可按主题检索',
    }, ensure_ascii=False).encode('utf-8')
    with_url = extract_command_text(payload, 'application/json', strip_links=False)
    assert '1. 开源模型更新（知乎）' in with_url
    assert 'https://example.com/1' in with_url
    assert '回复 /news <关键词> 可按主题检索' in with_url

    no_url = extract_command_text(payload, 'application/json', strip_links=True)
    assert '1. 开源模型更新（知乎）' in no_url
    assert 'https://example.com/1' not in no_url
    assert '回复 /news <关键词> 可按主题检索' in no_url

    # End-to-end NotifyConfig(strip_links=True) via LocalNotifyServer
    secrets_path = tmp_path / 'secrets.json'
    write_private_json(secrets_path, {'notify_token': 'strip-tok'})
    state = _make_state(tmp_path)
    config = Config(
        path=tmp_path / 'config.json',
        app_id='',
        secrets_file=secrets_path,
        data_dir=tmp_path / 'state',
        notify=NotifyConfig(enabled=True, host='127.0.0.1', port=0, strip_links=True),
    )
    bridge = WeixinBridge(config, state, SimpleNamespace(), SimpleNamespace())
    server = LocalNotifyServer(
        config.notify,
        token_provider=bridge._read_notify_token,
        submitter=bridge.submit_notification,
        health_provider=bridge._notify_health_snapshot,
        default_strip_links=config.notify.strip_links,
    )
    server.start_thread()
    host, port = server.address
    session = requests.Session()
    session.trust_env = False
    try:
        resp = session.post(
            f'http://{host}:{port}/v1/notify/trendradar',
            headers={'Authorization': 'Bearer strip-tok'},
            json={'text': md},
            timeout=5,
        )
        assert resp.status_code == 202
        out = state.claim_outgoing()
        assert out['text'] == '查看 新闻标题 详情'
    finally:
        session.close()
        server.shutdown()
        state.close()
