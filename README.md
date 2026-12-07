# BSC 代币实时转账监控 Telegram 机器人（Rust）

高性能、低延迟、支持 24/7 生产稳定运行的 **BNB Smart Chain (BSC, Chain ID: 56)** ERC-20 代币转账实时监控 Telegram 机器人，原生支持 Railway Docker 一键部署。

默认监控目标合约：`0x8888cef3923385c7f90ade66d09f41fb16668888`（`Predict / PREDICT`, `decimals=18`），可通过环境变量或 Telegram 管理指令 `/add`、`/remove` 动态增删任意 BSC ERC-20 代币。

---

## 核心特性

1. **双通道低延迟监控（WebSocket 实时监听 + HTTP 补偿兜底）**
   - 优先通过 WebSocket `eth_subscribe("logs")` 实时捕获目标代币的 `Transfer(address,address,uint256)` 日志，并同时订阅 `newHeads` 预缓存区块头时间戳与做保活心跳，正常情况实现 **秒级提醒**。
   - HTTP RPC 多节点自动轮询与故障转移，定期检查最新区块与已处理区块游标，自动补查断线、重启或重新部署期间遗漏的所有区块。
   - 针对 BSC 公共节点常见的 `eth_getLogs` 区块范围限制（`-32005 limit exceeded`），支持 **节点日志冷却隔离 + 自适应二分缩块重试**。
2. **高精度金额与精确事件去重**
   - 所有链上数量、余额及阈值比较全部使用 `alloy_primitives::U256` 256 位无符号整数完成，USD 估值采用 `rust_decimal::Decimal` 定点十进制运算，**完全杜绝浮点数精度丢失**。
   - 内存有界 LRU（`moka`）+ 数据库唯一约束 `UNIQUE(tx_hash, log_index)` 双重去重；同一笔批量转账中的多条 Transfer 日志按 `log_index` 独立捕获，不漏不重。
3. **区块重组（Reorg）处理**
   - 追求最快提醒速度（0 确认立即通知），同时处理重组风险：
     - 实时响应 WebSocket 推送的 `removed: true` 日志。
     - HTTP 协调器保存最近已处理区块哈希滑动窗口，定期核验规范链（Canonical Chain）区块哈希。一旦检测到重组，自动将孤立区块的转账标记为 `reorged = true`、发送区块重组回滚提示，并重扫规范链新区块。
4. **保守准确的交易类型识别与非阻塞数据增强**
   - 准确识别：**铸造（Mint）**、**销毁（Burn，`0x0` / `0x...dEaD`）**、**DEX 买入（Buy）**、**DEX 卖出（Sell）**、**普通转账（Transfer）**、**未知（Unknown）**。
   - 仅当交易回执中明确验证了对应池子的 V2/V3 `Swap` 事件（且排除加减流动性 `Mint`/`Burn` 事件与多跳池间套利）时才标记为买入/卖出；**无法准确判断时一律显示“未知”，绝不错误分类**。
   - 价格（DexScreener 缓存）、转出/接收余额（单次 JSON-RPC Batch 查询）、回执解析均严格受 `ENRICHMENT_TIMEOUT_MS` 超时限制，任意附加数据获取失败或超时均自动降级，**绝不阻塞核心转账提醒**。
5. **持久化发件箱队列（Transactional Outbox）与 Telegram 限流保护**
   - 转账事件落库与待发送通知入队在同一个数据库事务中原子提交。
   - 独立异步投递器严格遵守发送间隔并原生解析 Telegram `429 Too Many Requests` 的 `Retry-After` 字段（全局暂停并重新排队，不消耗重试次数、不静默丢弃）。
   - 永久性错误或耗尽最大重试次数的消息转入 `dead_letter` 状态留存审计，防止无限重试导致阻塞或进程崩溃。
6. **完善的安全白名单与运维告警**
   - 所有管理指令强制校验 `TELEGRAM_ADMIN_IDS` 白名单。
   - 内置运维巡检看门狗，自动发送限频告警及恢复通知：启动成功、RPC 节点异常、WebSocket 长时间断开、区块同步落后、数据库异常（直连 Telegram 应急发送）、消息队列积压、服务恢复正常。
   - 提供 `/health` 与 `/ready` HTTP 健康检查接口，适配 Railway 容器探活。

---

## 架构概览

```text
                ┌───────────────────────────┐
                │   BSC WebSocket RPCs      │
                │ (logs + newHeads 实时订阅)  │
                └─────────────┬─────────────┘
                              │ ParsedTransferLog (bounded mpsc)
                              ▼
┌────────────────────┐  ┌──────────────────────────┐  ┌──────────────────────────┐
│  BSC HTTP RPC Pool │◄─┤   EventProcessor         ├─►│ EnrichmentService        │
│ (多节点故障转移 /   │  │ • 热缓存 + DB 去重        │  │ • JSON-RPC Batch 查余额  │
│  自适应 getLogs)   │  │ • U256 阈值 / 大额判定     │  │ • 回执校验 Swap 分类     │
└─────────┬──────────┘  │ • 事务原子写事件 + 入队    │  │ • DexScreener 价格缓存   │
          │             └─────────────┬────────────┘  └──────────────────────────┘
          ▼                           │
┌────────────────────┐                ▼
│  BlockReconciler   │  ┌──────────────────────────┐  ┌──────────────────────────┐
│ • 断线/重启漏单补查 │  │  PostgreSQL / SQLite DB  │  │ NotificationDispatcher   │
│ • 规范链重组校验   ├──►│ • transfer_events        ├─►│ • 优先级队列 + 租约恢复   │
└────────────────────┘  │ • notification_queue     │  │ • 429 Retry-After 限流   │
                        │ • monitored_tokens       │  │ • 指数退避 + 死信保留     │
                        │ • system_state / stats   │  └────────────┬─────────────┘
                        └─────────────▲────────────┘               │
                                      │                            ▼
                        ┌─────────────┴────────────┐  ┌──────────────────────────┐
                        │ Telegram CommandHandler  │  │     Telegram Bot API     │
                        │ • 管理员白名单校验        │  └──────────────────────────┘
                        │ • /add /remove 热更新 WS │
                        └──────────────────────────┘
```

---

## Telegram 机器人指令

所有管理指令均仅允许 `TELEGRAM_ADMIN_IDS` 中的 Telegram 用户 ID 执行：

| 指令 | 说明 |
| --- | --- |
| `/menu` | 打开可视化快捷操作菜单面板（同时启动时自动启用 Telegram 输入框左侧 `☰ 菜单` 按钮） |
| `/check` | 实时检测全链路健康状态（数据库、BSC RPC、WebSocket、TG API、Webhook 冲突与队列，不发测试通知） |
| `/test` | 全面自检并向通知群/频道发送一条带标识的模拟测试提醒 |
| `/start` | 查看机器人欢迎页、运行摘要、当前/目标 Chat ID 与快捷菜单 |
| `/chatid` | 查看当前会话 Chat ID 与已配置的通知目标 Chat ID（快速排查 `chat not found`） |
| `/status` | 查看运行状态、WS/HTTP RPC 节点、最新区块/同步延迟、数据库与队列深度 |
| `/pause` | 暂停转账提醒（持久化；后台继续同步区块与记录事件） |
| `/resume` | 恢复转账提醒（持久化） |
| `/stats` | 查看累计/今日统计、类型分布、队列计数、WS 重连与 HTTP 补查统计 |
| `/summary [1h\|24h] [代币]` | 查看近 1h/24h 买卖资金估算总额与 Top 5 活跃地址（支持按代币 Symbol 或合约地址单独汇总） |
| `/recent` | 查看最近 10 笔有效转账记录与 BscScan 链接 |
| `/token` | 查看当前监控代币的名称、Symbol、Decimals、参考价格、阈值与捕获笔数 |
| `/min 1000` / `/min 0` | 设置全局最低提醒数量（支持小数，持久化）或恢复全部金额提醒 |
| `/min <合约地址> <数量>` | 为指定代币设置独立的最低提醒数量 |
| `/whale 5000` / `/whale amount 100000` | 热修改大额转账 USD / 代币数量预警阈值（填 `0` 关闭，即时持久化生效） |
| `/types buy,sell` / `/types all` | 热切换推送的交易类型过滤（`buy,sell,transfer,mint,burn,unknown`） |
| `/report 09,21` / `/report off` | 设置北京时间（UTC+8）每天定时推送 24h 资金简报的整点 |
| `/labels` | 查看全部地址簿规则（标签备注 / ⭐ 重点盯盘 / 🚫 屏蔽地址） |
| `/label <地址> <备注名>` / `/unlabel` | 为钱包/合约打备注标签，实时显示在 TG 提醒与网页列表 |
| `/watch <地址> [备注名]` / `/unwatch` | 加入重点盯盘钱包：无视最低金额与类型过滤，触发 `⭐ 【重点钱包异动】` 并同步推送大额群 |
| `/ignore <地址> [备注名]` / `/unignore` | 屏蔽噪声地址的 TG 提醒（仍静默入库，对手方为重点盯盘钱包时优先提醒） |
| `/backfill [块数\|合约 块数] [notify]` | 按需回溯历史区块（默认静默入库不刷屏，单次上限 10,000 块） |
| `/add <合约地址>` | 添加监控代币（自动校验合约并读取 `name`/`symbol`/`decimals`，实时热更新 WS 订阅） |
| `/remove <合约地址>` | 停止监控指定代币（保留历史记录，实时热更新 WS 订阅） |
| `/list` | 查看所有监控代币（含启用/停用状态） |
| `/help` | 查看完整指令帮助 |

---

## 环境变量说明

完整模板见 [`.env.example`](.env.example)。**禁止在源代码中硬编码任何 Token、API Key 或数据库密码。**

### 必填变量

| 变量名 | 示例 | 说明 |
| --- | --- | --- |
| `TELEGRAM_BOT_TOKEN` | `123456:ABC...` | 从 `@BotFather` 获取的机器人 Token |
| `TELEGRAM_CHAT_ID` | `-1001234567890` | 接收提醒的群组/频道/个人 Chat ID |
| `TELEGRAM_ADMIN_IDS` | `123456789,987654321` | 管理员 Telegram User ID 白名单（逗号分隔，必填） |
| `BSC_WS_RPC_URLS` | `wss://bsc-rpc.publicnode.com` | BSC WebSocket RPC 节点列表（逗号分隔，自动轮换重连） |
| `BSC_HTTP_RPC_URLS` | `https://bsc-rpc.publicnode.com,https://bsc-dataseed.bnbchain.org` | BSC HTTP RPC 节点列表（逗号分隔，建议把支持 `eth_getLogs` 的商业节点或 PublicNode 放首位） |
| `DATABASE_URL` | `postgresql://...` 或 `sqlite:///data/bsc_monitor.db?mode=rwc` | 数据库连接串，自动识别 PostgreSQL 或 SQLite |
| `TOKEN_ADDRESS` | `0x8888cef3923385c7f90ade66d09f41fb16668888` | 初始监控代币合约地址（支持逗号分隔多个） |
| `MIN_TRANSFER_AMOUNT` | `0` | 初始最低提醒代币数量（`0` 表示全部非零转账） |
| `TZ` | `Asia/Shanghai` | 时区（消息时间统一按 UTC+8 北京时间格式化） |

### 常用可选调优变量

| 变量名 | 默认值 | 说明 |
| --- | --- | --- |
| `PORT` | `8080` | Web 控制台与健康检查 HTTP 端口（Railway 会自动注入） |
| `WEB_ADMIN_TOKEN` | 空（只读） | 网页控制台控制密码；设置后可在网页上暂停/恢复通知、改大额/最低阈值、切换类型过滤、管理地址簿、回溯历史区块、增删代币、重发/清空死信与发送测试提醒；不设置时网页仅允许查看 |
| `WHALE_CHAT_ID` | 空 | 可选大额/重点钱包专属推送群或频道 ID；配置后触发大额或重点盯盘异动时会自动双通道推送 |
| `DAILY_REPORT_HOURS` | 空（关闭） | 可选定时 24h 资金简报北京时间整点（如 `09,21`），也可通过 `/report` 或网页控制台随时修改 |
| `WHALE_THRESHOLD_USD` | `10000` | 大额转账 USD 预警阈值（`0` 表示关闭） |
| `WHALE_THRESHOLD_AMOUNT` | 空 | 大额转账代币数量阈值（在无价格行情时也能触发大额标识） |
| `IGNORE_ZERO_VALUE_TRANSFERS` | `true` | 忽略数量为 `0` 的空转 Transfer 日志 |
| `BACKFILL_CHUNK_SIZE` | `200` | HTTP `eth_getLogs` 单次查询区块跨度（遇到限流自动二分缩小） |
| `MAX_CATCHUP_BLOCKS` | `500000` | 长时间宕机重启后的最大单次补查区块窗口 |
| `RECONCILE_INTERVAL_SECS` | `5` | HTTP 漏单检查与重组核验周期（秒） |
| `REORG_LOOKBACK_BLOCKS` | `24` | 规范链重组校验回溯区块数 |
| `NOTIFY_ON_REORG` | `true` | 发生区块重组时是否发送回滚提示 |
| `ENRICHMENT_TIMEOUT_MS` | `900` | 余额/价格/回执等附加数据查询总超时（毫秒） |
| `PRICE_CACHE_TTL_SECS` | `45` | DexScreener 价格与 DEX 池地址缓存 TTL（秒） |
| `ALERT_COOLDOWN_SECS` | `300` | 运维异常告警限频冷却时间（秒） |
| `WS_DISCONNECT_ALERT_SECS` | `30` | WS 持续断开触发告警的阈值（秒） |
| `SYNC_LAG_ALERT_BLOCKS` | `120` | 区块同步落后触发告警的区块数阈值 |
| `QUEUE_BACKLOG_ALERT_THRESHOLD` | `20` | 待发通知队列积压告警阈值 |
| `TELEGRAM_MIN_INTERVAL_MS` | `350` | Telegram 连续发送最小间隔（毫秒） |
| `MAX_RETRY_ATTEMPTS` | `10` | 单条消息最大重试次数（超限转入 `dead_letter`） |
| `RETRY_ON_AMBIGUOUS_SEND` | `true` | 对发送结果不确定的网络超时是否执行至少一次重试 |

---

## 数据库初始化与迁移方案

本项目使用 `sqlx::migrate!` 将版本化 SQL 迁移脚本编译内嵌至二进制中，**每次启动时自动且幂等地执行迁移**，无需人工登录数据库手动建表：

- **PostgreSQL（推荐用于 Railway 生产环境）**：`migrations/postgres/0001_init.sql`、`migrations/postgres/0002_address_rules.sql`
- **SQLite（适合本地开发或搭配 Railway Persistent Volume）**：`migrations/sqlite/0001_init.sql`、`migrations/sqlite/0002_address_rules.sql`（自动启用 `WAL` 模式、`busy_timeout=5000ms` 和外键约束）

核心数据表：
- `system_state`：持久化已处理区块高度（`last_processed_block`）、暂停状态、全局最低阈值、大额阈值、推送交易类型过滤、定时简报整点、Telegram `update_offset`。
- `monitored_tokens`：持久化监控代币列表、名称、Symbol、Decimals、启用状态及单代币阈值。
- `address_rules`：持久化地址簿备注标签、重点盯盘钱包（Watchlist）与屏蔽地址（Ignore List）。
- `recent_blocks`：保存最近约 2,000 个规范链区块哈希用于重组检测（自动定期裁剪）。
- `transfer_events`：持久化所有已监控事件，`UNIQUE(tx_hash, log_index)` 保障去重。
- `notification_queue`：持久化待发送消息队列（含优先级、重试计数、租约到期时间、`telegram_message_id` 及死信状态）。
- `runtime_stats`：持久化运行统计计数器。

**首次启动策略**：若数据库中尚无 `last_processed_block`，机器人自动将游标初始化为当前 BSC 最新区块高度，**不回放历史交易**；后续重启、崩溃恢复或 Railway 重新部署时，自动从持久化游标继续向后补查遗漏区块。

---

## Railway 部署指南

### 方式一：Railway + PostgreSQL（推荐，重新部署 100% 保留数据）

1. 将本仓库推送到 GitHub，并在 [Railway](https://railway.app) 中点击 **New Project → Deploy from GitHub Repo**。
2. Railway 会自动识别仓库根目录的 [`railway.toml`](railway.toml) 与 [`Dockerfile`](Dockerfile) 构建镜像。
3. 在同一个 Railway Project 中点击 **+ New → Database → Add PostgreSQL**。
4. 在监控服务的 **Variables** 页面添加环境变量：
   - `DATABASE_URL` = `${{Postgres.DATABASE_URL}}`（直接引用 PostgreSQL 插件变量）
   - `TELEGRAM_BOT_TOKEN` = 你的机器人 Token
   - `TELEGRAM_CHAT_ID` = 接收通知的群组或个人 Chat ID
   - `TELEGRAM_ADMIN_IDS` = 你的 Telegram 数字 User ID（可通过 `@userinfobot` 获取）
   - `BSC_WS_RPC_URLS` = 你的 BSC WSS 节点列表（推荐付费节点如 QuickNode/NodeReal/Alchemy + `wss://bsc-rpc.publicnode.com` 作为备用）
   - `BSC_HTTP_RPC_URLS` = 你的 BSC HTTP 节点列表（如 `https://bsc-rpc.publicnode.com,...`）
   - `TOKEN_ADDRESS` = `0x8888cef3923385c7f90ade66d09f41fb16668888`
   - `MIN_TRANSFER_AMOUNT` = `0`
   - `TZ` = `Asia/Shanghai`
5. 部署完成后，Railway 会自动通过 `GET /health` 检测健康状态，机器人启动成功后会立刻向 `TELEGRAM_CHAT_ID` 发送一条启动成功通知。

### 方式二：Railway + SQLite Persistent Volume

若不希望启用 PostgreSQL：
1. 在 Railway 服务中挂载一个 **Volume**，挂载路径设为 `/data`。
2. 设置 `DATABASE_URL=sqlite:///data/bsc_monitor.db?mode=rwc`（注意是 **3 条斜杠** `sqlite:///`；容器启动入口 [`docker-entrypoint.sh`](docker-entrypoint.sh) 会自动修复挂载卷 `/data` 权限并降权至非 root `monitor` 用户运行，无需额外设置 `RAILWAY_RUN_UID`）。
3. 重新部署后 `/data/bsc_monitor.db` 持久保留，进程重启自动续传并补查停机期间的区块。

---

## Telegram 投递语义、去重策略与“恰好一次”边界说明

### 正常与限流场景的去重保障

1. **链上事件去重**：通过 `transfer_events` 的 `UNIQUE(tx_hash, log_index)` 与内存热缓存，确保 WebSocket 与 HTTP 补偿同时捕获同一笔转账时只写入一次。
2. **发件箱入队去重**：通知消息使用确定性 `dedupe_key`（如 `transfer:{tx_hash}:{log_index}`）并在 `transfer_events` 同一事务中写入 `notification_queue`。
3. **租约认领与崩溃恢复**：投递器发送前将队列行原子更新为 `status = 'sending'` 并写入 45 秒 `lease_until`（大于 15 秒 HTTP 超时）。若收到明确成功（HTTP 200）则标记 `sent` 并记录 `telegram_message_id`；若收到明确限流（HTTP 429）则按 `Retry-After` 暂停并退回 `pending`（不消耗重试次数）；若收到明确永久失败（如 400/403）则转入 `dead_letter`。

### 无法绝对保证“恰好一次（Exactly-Once）”的边界情况

Telegram Bot API 的 `sendMessage` 接口**不提供服务端幂等键（Idempotency Key）**。因此在以下极端分布式边界情况下，理论上无法在数学上 100% 保证绝对只发送一次：

1. **网络半开 / 响应丢失**：机器人已将 HTTPS `sendMessage` 请求完整送达 Telegram 服务器，Telegram 也成功向聊天投递了消息，但在 HTTP 200 响应传回本机前发生 TCP 重置、代理超时或网络中断。
2. **发包后瞬间进程强杀（`SIGKILL` / OOM / 宿主机断电）**：Telegram 已完成消息投递，但进程在将 `status = 'sent'` 写回数据库之前突然退出。

**本系统的工程权衡与可配置策略**：
- 默认配置 `RETRY_ON_AMBIGUOUS_SEND=true`（**至少一次 At-Least-Once**）：针对上述结果不确定的超时或过期租约（`ambiguous_count` 单独计数），系统会进行受控退避重试，**优先保证关键转账绝不漏报**，极少数极端网络异常下可能产生一条重复消息。
- 如果您的业务更倾向于宁可转入死信人工核查也不愿出现重复消息，可将环境变量设为 `RETRY_ON_AMBIGUOUS_SEND=false`（**最多一次 At-Most-Once**）：发生不确定发送中断后不再自动重发，而是标记为 `dead_letter` 并在数据库保留完整原文与错误日志。

---

## 本地运行与测试

```bash
# 1. 复制配置并填写本地环境变量
cp .env.example .env

# 2. 运行全部单元测试与端到端集成测试
cargo test

# 3. 静态检查与格式化检查
cargo clippy --all-targets -- -D warnings
cargo fmt --check

# 4. 启动服务
cargo run --release
```

健康检查与实时诊断接口示例：
```bash
curl http://127.0.0.1:8080/health
curl http://127.0.0.1:8080/ready
curl http://127.0.0.1:8080/check
```
