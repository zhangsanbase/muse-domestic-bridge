# Changelog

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
