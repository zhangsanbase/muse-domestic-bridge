# Changelog

## 0.1.0b7

新增微信端停止生成指令与 Muse 多会话切换支持：

- **停止正在生成的回复（`/stop` / `/cancel`）**：接入 Muse `chat.cancel`，微信端发送 `/stop` 即可立即中止当前所在会话（主聊天或侧边会话）中正在生成的 Muse 回复并结束「正在输入中…」状态。
- **多会话管理与切换（`/session`、`/sessions`、`/new`、`/switch`、`/main`、`/rename`）**：
  - 接入 `sessions.list`、`session.start`、`session.rename` 及带 `session_id` 的 `chat.stream` / `chat.history`，支持查看未归档会话列表、新建独立持久化侧边会话、按编号或标题关键词切换、重命名以及随时 `/main` 切回主聊天；支持 `/session` 单数别名及 `/session <编号>` 快捷切换。
  - 在侧边会话期间，文字、语音、图片、文件和选项回复自动投递至当前会话，后台结合 `sessions.updated` 实时唤醒与 2.5 秒自适应轮询同步回复；切换时自动记录会话基线 `seq` 不倒灌旧消息并显示最近一条预览。
  - 主聊天主动提醒/定时任务在侧边会话期间仍照常送达并自动标记 `【主聊天】` 前缀（不误关侧边会话输入态）；若侧边会话已在其他端删除（404），自动切回主聊天并通知。
- **离线单测与文档**：新增 `tests/weixin/test_sessions_and_stop.py`（微信与公共测试共 127 项通过），更新 `docs/weixin.md`、`/status` 与 `/help`。

## 0.1.0b6

新增微信端 Muse 审批弹窗同步与对话选项/互动卡片双向支持：

- **Muse 权限/外发审批弹窗同步与远程批复（`approvals.py`、`muse.py`、`weixin_state.py`、`runtime.py`）**：
  - 接入 Muse `sentinel` 服务的 `egress.approvals`、`egress.approval.decide` 与实时流 `approvals.snapshot` 唤醒；发消息后 3 分钟内或存在待审批时每 5 秒轮询，闲置时每 30 秒巡检，账号不支持时（404/501）优雅降级不影响主聊天。
  - 将待审批摘要精简为紧凑微信卡片（合并目标地址与剩余有效时间，短编号在队列清空后自动重置回 `#1`；发 `/approve #1` 可查看完整详情），并受出站敏感词过滤保护且不受 `/notify off` 静音影响。
  - 支持微信内直接批复：单条待审批时直接回数字 `1`/`2`/`3`；多条待审批时裸数字会被安全拦截并列出完整待审批列表，可通过长按引用回数字（按 `approval_id` 精确校验）或 `/approve [#编号] <序号|允许|始终|拒绝>` 提交；提交前校验 `expected_message_revision` 防止审批内容变更后误批，已在其他端处理或过期时自动淘汰未发出提示。
- **Muse 对话选项卡片与非媒体展示卡片（`widgets.py`、`muse.py`、`bridge.py`、`weixin_state.py`、`runtime.py`）**：
  - 自动清理正文中的 `[hatch_widget:...]` / `[[hatch_widget:...]]` 占位符，解析 `widgets` 中的 `kind: "option"` 快捷选项（含纯 widget 回复与 JSON 字符串编码字段）并渲染为带序号的 `【可选回复】` 列表。
  - 无待处理安全审批时，直接回复数字、长按引用该消息回数字或发 `/pick <序号>` 即可按 `options_widget` 协议回传原始选项文本并调用 `widgets.state.set` 跨端同步已选状态；支持监听 `widget.state_updated` 自动清除已在网页/App 端处理过的选项，自由打字回复也会自动清除旧待选状态。
  - 支持转发 `external_link`、`internal_link_action_card`、`space_build_completed`、`html`（`fallback_text`）、`voice_options` 等非图片/文件 `delta.presentation` 卡片，新增 `presentation_baseline_seq` 防止升级时倒灌历史卡片。
- **离线单测与文档**：新增 `tests/weixin/test_approvals.py` 与 `tests/weixin/test_widgets.py`（微信与公共测试共 123 项通过），更新 `docs/weixin.md` 与 `/help` 说明。

## 0.1.0b5

修复微信桥图片/附件 47~64 秒延迟与实时流 45 秒空闲重连风暴：

- **回复后快速轻量历史补查（`muse.py`）**：实时流收到助手文本回复后，在 1.5 秒后自动触发一次轻量 `chat.history(limit=20)` 补查（去抖合并，闲置时保持 90 秒低频）；同时放宽实时流 `delta.presentation` 缺省 `role` 判定（仍严格排除 `user` 与 `is_thread`），若实时帧缺少必需字段则记录无敏 `INFO` 日志并 0.5 秒快速补查，彻底消除图片/附件依赖 45 秒超时重连才能送达的问题。
- **WebSocket PING 心跳保活（`muse.py`）**：空闲实时流每 25 秒发送 WebSocket `PING` 帧，收到 `PING`/`PONG` 时刷新空闲超时截止时间（同时保留 45 秒死连接超时检测与固定 RPC 超时），消除每 45 秒误断线并进入 30 秒退避空窗期的问题。
- **微信 CDN 连接复用（`transport.py`）**：图片/文件上传与下载改用线程局部 `requests.Session` 连接池并在网络异常时自动重置，降低连续发图时的重复 TLS 握手开销。
- **离线单测**：新增回复后快速补查、实时 `delta.presentation` 缺省 `role` 兼容与 WebSocket PING 保活回归测试。

## 0.1.0b4

新增微信通用本机直推口、外部查询指令框架与链接精简排版：

- **通用本机直推口（`notify.py`）**：默认关闭，仅监听回环地址（`127.0.0.1` / `::1` / `localhost`），暴露 `POST /v1/notify`、`POST /v1/notify/<source>` 与 `GET /v1/health`；支持 `secrets.json` 独立 Bearer / `X-Bridge-Token` 鉴权与每分钟限流，兼容常见 Webhook 字段别名，强制经过敏感词过滤与排版分片，仅入 `outbox` 不污染 Muse 主聊天，并原生支持微信长按引用转交 Muse。
- **`outbox` 覆盖与 TTL 防刷屏**：向后兼容新增 `source`、`replace_key`、`expires_at` 字段；新通知可自动淘汰同 `replace_key` 的未送达旧条目，超期通知在发送前与会话恢复解封前自动过期，避免长时间未交互后弹出过期简报。
- **实时直推开关（`/notify`）**：支持 `/notify` 查看状态、`/notify on|off` 全局启停（关闭期间静默忽略不积压）、`/notify on|off <来源>` 按来源静音，状态持久化至 SQLite 并同步展示于 `/status` 与 `/help`。
- **通用外部查询指令框架（`commands.py`）**：可在 `config.json` 的 `commands` 中注册任意自定义斜杠指令（如 `/news`），支持回环 HTTP/HTTPS 接口与本地只读文件两种模式，支持 `items` 列表（中文括号来源 + 可选 `footer`）与 Markdown/纯文本渲染，并支持开启 `allow_ask` 后通过 `/<指令> ask <问题>` 自动拼接上下文转交 Muse。
- **可选链接精简（`strip_links`）**：`format_for_weixin`、`/v1/notify`（支持配置默认与单次覆盖）及外部指令均支持 `strip_links=true`，将 Markdown 链接 `[标题](URL)` 与列表条目中的原始 URL 精简为纯标题展示。
- **离线单测**：新增 `tests/weixin/test_notify_and_commands.py`，覆盖直推鉴权、限流、TTL/覆盖淘汰、静音开关、外部指令与 `strip_links` 全链路回归测试。

## 0.1.0b3

新增微信出站内容过滤与整条替换保护机制：

- **外置热加载词库过滤（`content_filter.py`）**：默认读取配置目录下的 `filter_words.txt`（可通过 `config.json` 中 `filter_words_file` 指定或设为空禁用），支持 `#` 注释、大小写不敏感关键词及 `re:` 正则（带语法容错），按文件修改时间自动热加载，增删词条无需重启服务。
- **分段前整条替换**：在 `WeixinBridge.receive_muse()` 排版与分段之前进行整体检测；命中规则时将整条回复替换为单条提示（默认 `命中规则，无法显示`，可通过 `filter_notice` 自定义），同时正常结束「正在输入中…」状态，日志仅记录无敏 `INFO weixin_outbound_filtered`。
- **新增 `/filter` 本地指令**：支持 `/filter` 查看状态与规则数量、`/filter on` 开启、`/filter off` 暂停（状态持久化至 SQLite）、`/filter reload` 立即重载词库，并同步更新 `/status` 与 `/help` 展示。
- **离线单测**：补充词库热加载、正则容错、长消息整条替换及 `/filter` 指令回归测试。

## 0.1.0b2

微信渠道全面性能、稳定性与交互体验优化：

### 性能与连接优化
- **Muse 鉴权缓存**：按 Cookie 哈希缓存 `vm_id`（15 分钟）与 `access_token`（5 分钟），Cookie 变更自动失效、401/403 自动刷新重试，大幅减少高频 HTTP 认证请求。
- **VM 自动唤醒与渐进退避**：在 `api/session` 返回 `VM unavailable` 或 WebSocket 返回 502/503/504 时使用缓存 `vm_id` 触发 `/api/hatch/vm/wake`，采用可随时取消的渐进退避 `(2s, 4s, 6s, 8s)`。
- **自适应历史轮询**：实时流 `chat.subscribe` 健康时兜底轮询降频为每 90 秒拉取最近 100 条（启动与断线重连后仍立即执行 500 条全量补漏），显著降低闲置 CPU 占用与上游请求量。
- **HTTPS 连接复用**：微信 iLink 协议层改用线程局部 `requests.Session` 保持长连接，网络异常自动重置连接池。
- **SQLite WAL 与磁盘 I/O 优化**：WAL 模式启用 `synchronous=NORMAL`、为队列状态与 `remote_id` 建索引、空轮询不再写入数据库、每 30 分钟自动执行 `PRAGMA wal_checkpoint(TRUNCATE)`；`health.json` 改为状态变化或每 30 秒写入。

### 稳定性修复
- 补全 `WeixinBridge` 对 `health` 字典的线程锁保护，修复并发读写竞态隐患。
- 为 `_health()` 的附件缓存清理补充 `OSError` 异常处理，避免瞬时文件异常触发服务退出。
- 区分微信 `-14`（会话过期需重新登录）与 `-2`（上下文过期等待用户新消息）状态，修复 `health.json` 中 `last_incoming_at` 恒为 `null` 的问题，并启用 `INFO` 级无敏运维日志。

### 微信交互体验升级
- **对方正在输入中…**：接入腾讯 iLink `getconfig` / `sendtyping`（`typing_ticket` 缓存 4 小时），提交消息到 Muse 期间自动显示输入状态，收到回复或失败自动结束。
- **Markdown 微信友好排版与智能分段**：新增 `formatting.py`（可通过配置项 `format_markdown` 开关），优化标题、加粗、列表、表格、链接与代码块展示，长消息按段落/句子自然拆分并带 `[1/N]` 分段标号。
- **语音转文字与完整引用回复**：支持微信语音消息自动提取 `voice_item.text` 转文字；引用回复补全图文混排与引用历史图片/文件消息的场景。
- **本地指令增强**：升级 `/status` 展示实时连接、队列与活跃时间，新增 `/help` 与 `/wake`（手动唤醒 Muse VM）指令。

### 测试
- 新增 `tests/weixin/test_weixin_optimizations.py`，覆盖上述全部优化项（微信与公共测试共 100 项全部通过）。

## 0.1.0b1

- 首个可审阅的单渠道自托管候选版：安装时选择微信、飞书或 QQ。
- 接入已有 Muse 主聊天，支持文字、静态图片和普通文件双向传输。
- 持久收发队列、绑定用户检查、历史补漏及不确定发送的保守恢复。
- 统一 CLI、分渠道可选依赖、配置初始化、隐藏输入凭据与微信二维码登录。
- 独立服务安装路径、部署文档、来源许可、离线测试及公开文件检查。

首次 GitHub Beta 发行；未发布 PyPI。安装时使用下载的源码路径或本发行的 wheel，并指定所选渠道的可选依赖。
