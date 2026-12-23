# 微信：单渠道接入

使用腾讯 iLink/ClawBot 私聊连接。准备自己可登录的微信账号、自己的 Muse Cookie 和能够访问两端服务的 Linux 主机。

## 前台配置

```bash
python3 -m venv .venv
.venv/bin/python -m pip install '.[weixin]'
.venv/bin/muse-bridge init weixin --directory ./config
.venv/bin/muse-bridge configure weixin --config ./config/config.json
.venv/bin/muse-bridge login-weixin --config ./config/config.json
.venv/bin/muse-bridge check weixin --config ./config/config.json
.venv/bin/muse-bridge run weixin --config ./config/config.json
```

`configure` 输入 Muse Cookie；`login-weixin` 显示临时二维码，用接收消息的手机微信扫描并确认。`check` 验证 Muse 访问及本地微信凭据格式，不单独消费微信消息，也不保证微信账号当前在线。

服务启动后，在手机出现的 ClawBot 私聊发送一句独特文字，核对 Muse 原主聊天出现该文字，再核对微信回复。图片直接从相册发送，文件作为普通附件发送。`/status` 由桥接本地回复队列状态。

## Muse 审批弹窗转发与远程处理（`/approve`）

当 Muse 执行需要人工确认的敏感操作或外发请求（如访问新域名、工具权限审批）而弹出审批框时，微信桥会自动监听 Muse 的 `sentinel` 审批服务（`egress.approvals` / `approvals.snapshot`），并将待审批摘要与编号选项推送到微信（默认开启，可在 `config.json` 设置 `"approvals_enabled": false` 关闭）：

- 刚发送消息后的 3 分钟内或存在待审批项时，每 5 秒轮询一次；平时每 30 秒低频巡检。
- 在微信内直接处理审批，无需切回 Muse 网页或 App：
  - **直接回复数字**（最快捷）：当前仅 1 条待审批时，直接回复 `1` / `2` / `3` 即可提交；多条待审批时直接回数字会被桥接拦截提醒（不会误批也不会错发给 Muse），此时可**长按引用**对应审批通知并回复数字，或用 `/approve #1 1` 指定编号；无待审批时数字正常发给 Muse；
  - `/approve`：立即刷新并查看全部待审批列表；
  - `/approve #1`：查看 `#1` 审批详情；
  - `/approve 1` 或 `/approve #1 1`：显式提交第 1 个选项（也支持 `允许` / `始终` / `拒绝`、`allow` / `always` / `deny`）；
- 提交前会自动复核审批修订号（`expected_message_revision`）：若审批内容发生变化，桥接会拒绝提交旧决定并把最新内容回传供重新确认；若已在网页/App 端处理或已过期，未发出的提示会自动失效，不会误发。

## Muse 对话选项卡片与互动卡片（`/pick`）

当 Muse 在回复中附带快捷选项按钮（`widgets` 中的 `kind: "option"`）或非图片/文件的展示卡片（`delta.presentation`，如外链卡片、行动卡片、HTML 卡片的 `fallback_text` 等）时：

- 微信桥会自动清理正文里的 `[hatch_widget:...]` 占位符，将可选项整理成带序号的 `【可选回复】` 列表随回复发出；
- 在没有待处理安全审批的前提下，**直接回复数字**（如 `1` / `2` / `3`）、长按引用该消息回数字，或发 `/pick <序号>`，桥接会按 Muse `options_widget` 协议回传原始选项文本并尽力同步选中状态；
- 若不想选预设项，直接打字发普通消息即可继续对话（旧选项会自动清除）；在 Muse 网页/App 端已选过时，收到 `widget.state_updated` 也会自动清除本地待选状态。

## 停止生成与多会话切换（`/stop`、`/sessions`、`/new`、`/switch`、`/main`）

- **`/stop`**（别名 `/cancel`）：向当前所在会话发送 `chat.cancel`，立即中止 Muse 正在生成的回复并结束「正在输入中…」。
- **`/sessions`**（别名 `/session`、`/chats`）：拉取 Muse 未归档会话列表（主聊天排第 `0` 位，侧边会话按置顶与最近活跃排序编号 `1..N` 并标出当前所在会话）；带参数时（如 `/session 1`）直接等同于 `/switch 1`。
- **`/new [标题]`**：在 Muse 新建一个持久化侧边会话并立即切换进去（标题可选，自动同步命名）。
- **`/switch <编号|关键词>`**（别名 `/chat`）：切换到指定侧边会话（如 `/switch 1` 或 `/switch vps`），切换时自动记录该会话的基线 `seq`（不会倒灌历史旧消息）并展示最近一条预览；发 `/switch 0` 或 **`/main`** 随时切回主聊天。
- **`/rename <新标题>`**：重命名当前所在的侧边会话。
- 在侧边会话期间，你的文字、语音、图片、文件和选项回复都会自动投递到该会话；主聊天的主动提醒仍会照常到达，并自动加上 `【主聊天】` 前缀以示区分。若侧边会话在其他端被删除，桥接会自动切回主聊天并通知你。

## systemd

```bash
sudo bash deploy/install.sh --channel weixin --check
sudo bash deploy/install.sh --channel weixin
sudo -u muse-bridge /opt/muse-domestic-bridge/venv/bin/muse-bridge configure weixin --config /etc/muse-domestic-bridge/config.json
sudo -u muse-bridge /opt/muse-domestic-bridge/venv/bin/muse-bridge login-weixin --config /etc/muse-domestic-bridge/config.json
sudo -u muse-bridge /opt/muse-domestic-bridge/venv/bin/muse-bridge check weixin --config /etc/muse-domestic-bridge/config.json
sudo systemctl enable --now muse-bridge.service
```

只运行一个消费者。前台进程和 systemd 不能同时消费同一连接；服务进程有本地锁，但不同数据目录仍可能连接同一账号，应避免这种部署。

微信上下文和发送额度由腾讯控制；长期未交互后的主动提醒可能被拒绝。显式拒绝的任务保留为 `blocked`，收到本人新消息后可恢复；发送结果不明的 `unknown` 任务不会自动重放。不要靠删除 SQLite 重置问题。

## 通用本机直推口（`/v1/notify`）与开关

微信桥内置一个默认关闭的**本机回环直推口**（仅允许绑定 `127.0.0.1` / `::1` / `localhost`），可承接 TrendRadar 精选简报、服务器告警等外部低频通知：

- 在 `secrets.json` 添加随机 `notify_token`（文件权限保持 `0600`）。
- 在 `config.json` 启用 `notify`：

```json
"notify": {
  "enabled": true,
  "host": "127.0.0.1",
  "port": 8788,
  "token_secret": "notify_token",
  "default_ttl_seconds": 21600,
  "max_per_minute": 10,
  "strip_links": false
}
```

- 外部服务向 `POST http://127.0.0.1:8788/v1/notify` 或 `POST http://127.0.0.1:8788/v1/notify/<source>` 发送 JSON（请求头带 `Authorization: Bearer <TOKEN>` 或 `X-Bridge-Token: <TOKEN>`）：

```json
{
  "title": "今日热点简报",
  "text": "## AI\n- 重点新闻...",
  "source": "trendradar",
  "replace_key": "trendradar:daily",
  "ttl_seconds": 21600
}
```

- 兼容 `content` / `markdown` / `message` / `body` 等常见 Webhook 字段名；支持 `strip_links`（可在 `notify` 配置设为默认值或按单次请求覆盖，开启后将 `[标题](链接)` 精简为纯标题文本，更适合微信内新闻简报阅读）。所有直推强制走现有敏感词过滤与 Markdown 排版分片，仅入 `outbox` 不进 Muse 主聊天；若在微信中**长按引用**该推送回复，桥接会自动带原文转交 Muse。
- `replace_key` 会自动淘汰同一键尚未送达的旧通知，`ttl_seconds` 会自动丢弃超过有效期的 `pending`/`blocked` 通知，避免长时间未交互后弹出过期新闻刷屏。
- 微信内可随时控制直推开关：`/notify`（查状态）、`/notify off`（暂停全部）、`/notify on`（恢复全部）、`/notify off trendradar`（仅静音单个来源）、`/notify on trendradar`（恢复单个来源）。

## 通用外部查询指令（`commands`）

可在 `config.json` 的 `commands` 中注册任意自定义斜杠指令（如 `/news`），支持本机 HTTP（或 HTTPS）接口以及只读本地文件两种模式，无需修改桥接代码：

```json
"commands": {
  "news": {
    "kind": "http",
    "url": "http://127.0.0.1:8790/api/news",
    "method": "GET",
    "query_param": "q",
    "token_secret": "news_api_token",
    "timeout_seconds": 15,
    "description": "查询最新热点简报（/news 或 /news 关键词）",
    "allow_ask": true,
    "strip_links": false
  }
}
```

- 发 `/news` 或 `/news AI`：直接查询并返回结果到微信（不进 Muse），同样经过敏感词过滤和排版，且支持长按引用转交 Muse。
- 发 `/news ask <问题>` 或 `/news ask <关键词> | <问题>`（开启 `allow_ask` 时）：先拉取对应参考内容，再自动拼接为上下文转交 Muse 回答。
- 同一套只读新闻 HTTP 服务也可经 HTTPS 反代 + Bearer Token 供 Muse 按需查询，实现微信直推、微信按需查、Muse 按需查三端复用同一数据源。

参考：[腾讯上游协议说明](https://github.com/Tencent/openclaw-weixin/blob/main/docs/protocol.md)。
