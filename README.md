# QQBot Adapter - QQ 官方机器人适配器

对接腾讯 QQ 官方机器人（小龙虾 Bot），使用 AppID + AppSecret 认证，通过 WebSocket OpCode Gateway 接收消息，通过 REST API 发送消息。

## 声明

腾讯 QQ 官方机器人禁止接入 AIGC 功能。该插件仅用于学习用途，作者不提倡用户进行 AIGC 接入，由此导致的后果由用户自行承担。

## 文档导航

| 文档 | 适用读者 | 内容 |
| --- | --- | --- |
| [使用教程](docs/tutorial.md) | 普通用户 | 已有 QQ 应用接入、私聊/群聊测试、Markdown 和正式环境切换 |
| [常用配置指南](docs/configuration.md) | 普通用户、部署者 | 最小配置、名单过滤、Markdown、流式、被动回复和调试日志 |
| [消息能力与协议](docs/messaging.md) | 用户、插件开发者 | 入站/出站转换、openid、消息类型、媒体和 C2C 流式协议 |
| [QQBot Service API](docs/service-api.md) | 插件开发者 | 跨插件调用、主动消息、已知用户、状态和实验性流式接口 |
| [故障排查](docs/troubleshooting.md) | 用户、运维人员 | 启动、Gateway、收发消息、流式、媒体和日志排查 |
| [架构说明](docs/architecture.md) | 维护者 | 模块边界、依赖方向、生命周期和扩展原则 |

## 核心特性

- QQ 官方 WebSocket OpCode Gateway：Hello、Identify、Heartbeat、Resume 和 Dispatch。
- Intents 鉴权失败时自动逐级降级，并使用指数退避和随机抖动重连。
- 普通文本与 QQ Markdown 可配置切换，文本、Markdown 和富媒体均携带 `msg_seq`。
- 群聊入站会传递平台确认的 `bot_was_mentioned` 信号，出站 `at` 段使用 QQ 官方标签渲染用户名称。
- 按官方场景规则优先使用被动回复：C2C 60 分钟内最多 4 次，群聊 5 分钟内最多 5 次；不可用时改用主动消息。
- 支持文本、图片、视频、语音和文件消息段；远程媒体经过 SSRF 防护。
- 提供跨插件 `QQBotService`：主动发送、已知用户查询、状态查询和实验性 C2C 流式能力。
- 将 `INTERACTION_CREATE` 标准化后发布为 `qqbot_adapter.interaction_create`，不生成普通消息、不自动 ACK。
- 将 `GROUP_JOIN_REQUEST` 标准化后发布为 `qqbot_adapter.group_join_request`，不生成普通消息、不自动审批。
- 将 `GROUP_MEMBER_ADD` / `GROUP_MEMBER_REMOVE` 标准化后发布为独立 EventBus 事件，不生成普通消息、不自动执行业务动作。
- 所有组件共享一个 `httpx.AsyncClient`，支持 keep-alive、HTTP/2 和网络错误重试。

## 1.7 新增功能

- 入站消息现保留 QQ 提供的 `msg_idx` 引用索引；主动发送同时返回平台消息 ID 与 `ref_idx`，便于后续正确引用和撤回。
- 可按需启用 `GROUP_MEMBER_EVENT`，将入群和退群变更发布为独立 EventBus 事件。
- 配置指南新增完整 Gateway Intents 位表、常用组合、QQ 平台授权和鉴权降级边界说明。

## 快速开始

### 1. 获取凭证

前往 [QQ 开放平台](https://q.qq.com/) 创建机器人应用，获取：

- **AppID**：应用 ID；
- **AppSecret**：应用密钥。

插件只使用配置中的 AppSecret 完成认证，不会额外创建明文凭证备份。sandbox 与 production 的 Token、REST、Gateway 和 WebSocket 均使用官方统一域名 `api.bot.qq.com`；`env` 仍用于选择平台运行环境，而不决定请求域名。旧版本若曾生成 `data/credentials/*.json`，请在确认不再需要后手动安全删除。

### 2. 创建配置

在 `config/plugins/qqbot_adapter/config.toml` 中写入：

```toml
[plugin]
enabled = true

[bot]
app_id = "你的 AppID"
app_secret = "你的 AppSecret"
bot_name = "我的机器人"

[connection]
env = "sandbox"     # sandbox / production
intents = 33554432  # GROUP_AND_C2C_EVENT
shard_count = 1     # 当前仅支持单分片

[features]
enable_group_message = true
enable_c2c_message = true
markdown_support = false
media_upload_mode = "chunked"   # chunked=分片上传(默认) / url=URL直传 / legacy=file_data直传
streaming = false
streaming_content_type = "markdown"

[http]
http2 = true
```

开发测试建议使用 `sandbox`；`production` 需要在 QQ 开放平台配置服务器 IP 白名单。

#### 按需配置 Intents

**只想接收私聊和群里 @ 机器人的消息，不用改 `intents`。** 默认值 `33554432` 用于订阅 C2C 和群聊事件；仅安装 `qqbot_expand` 也不需要修改。

若想接收群内未 @ 机器人的普通消息，需同时满足两层条件：先在 QQ 群侧打开“接收所有消息”（平台是否实际投递仍取决于对应权限和投递状态）；再在 Adapter 配置中设置 `require_mention = false`，关闭本地 @ 门控。平台开关不会替你关闭 Adapter 的本地门控，关闭本地门控也不会让平台开始投递未 @ 消息。

需要接收入群申请或按钮回调时，在**运行实例的 Neo-MoFox 根目录**打开 `config/plugins/qqbot_adapter/config.toml`（不是 Expand 的配置）。找到已有的 `[connection]`，用下表对应的**一行**替换原有的 `intents`，不要新建第二个 `[connection]`。

下表从默认订阅起步，保留正常群聊和私聊。如果已经配置了其他自定义订阅位，不要直接覆盖，请按[高级配置位表](docs/configuration.md#gateway-intents)合并所需订阅。

| 还想接收什么 | 复制这一行 |
| --- | --- |
| 入群申请 | `intents = 50331648` |
| 按钮回调 | `intents = 100663296` |
| 入群申请和按钮回调 | `intents = 117440512` |

- **入群申请**：只有机器人是目标群管理员时，QQ 才会投递 `GROUP_JOIN_REQUEST`。
- **按钮回调**：这里指 `action.type=1` 的回调按钮，不是 `action.type=2` 的指令按钮。

按需在 QQ 开放平台取得对应权限。保存后让 Adapter 重新连接（例如重启 Neo-MoFox），在日志中核对实际发送的 `Identify` 中的 `intents`。写入配置或看到 `READY` 都不代表 QQ 已实际投递所需事件；请按需验证入群申请或回调按钮是否触发相应事件。

### 3. 启动

插件随 Neo-MoFox 自动加载。出现以下关键日志表示 Gateway 已就绪：

```text
QQ Bot 适配器正在启动...
QQ Bot access_token 获取成功，有效期 7200 秒
获取网关地址成功: wss://...
Ready! Bot: 我的机器人 (id=xxx)
QQ Bot 适配器已就绪
```

若 30 秒内未收到 READY，或反复出现鉴权/重连日志，请参阅 [故障排查](docs/troubleshooting.md)。

## 关键行为

### 平台与会话

Adapter 使用 `platform="qq"`。QQ 官方不会返回真实 QQ 号，而是使用 `user_openid`、`member_openid` 和 `group_openid`；这些标识在不同 Bot 之间不保证相同。

若从旧的 `platform="qqbot"` 版本迁移，框架会生成新的会话 `stream_id`，不会自动迁移旧会话历史。需要与其他 QQ 账号或 QQ Adapter 共同接入 MoFox 时，请结合适配器亲和插件 `stream_adapter_affinity` 使用。

### Markdown 与流式

- 普通文本默认使用 `msg_type=0`；启用 `markdown_support` 后使用 `msg_type=2`。
- QQ 流式接口只支持 C2C，使用独立的 `streaming_content_type`，可选 `text` 或 `markdown`，不受普通 `markdown_support` 控制。
- `streaming=true` 只开放 Service 能力，不会自动将默认 AI 回复改为流式。
- 用户消息回复只传 `msg_id`，按钮等事件回复只传 `event_id`；两者互斥。均不传时会尝试受 QQ 主动消息权限与限额约束的主动流式。
- 所有 Controller 共享 `/stream_messages` 50 QPS 保护；单个会话仍按 `streaming_update_interval_ms` 合并更新。
- `QQBotService.start_streaming()` 返回内部 Controller，当前属于实验性接口，不承诺跨版本兼容。

详见 [消息能力与协议](docs/messaging.md#c2c-流式消息) 和 [Service API](docs/service-api.md#实验性流式接口)。

### 被动回复

C2C 消息在收到后 60 分钟内、同一 `msg_id` 最多 4 次使用被动回复；群聊消息在 5 分钟内最多 5 次。文本和每个媒体最终发送都会在请求前即时复核，媒体上传本身不占用次数。超时、超过次数或未命中配置概率时，改为不携带 `msg_id` 的主动消息；主动消息不受被动时效规则限制，但仍受 QQ 平台权限、用户开关和限额约束。

### 群聊 @

`GROUP_AT_MESSAGE_CREATE` 本身表示当前 Bot 被 @，即使 QQ 返回的 `mentions` 不包含 Bot 自身。Adapter 会将该结论写入 `Message.extra["bot_was_mentioned"]`，但不会覆盖用于账号绑定的 `ChatStream.bot_id`；是否据此回复由 Chatter 决定。

Core 发送结构化 `at` 消息段时，Adapter 在群聊文本或 Markdown 中将其转换为 QQ 官方 `<qqbot-at-user id="OPENID" />` 标签。目标 ID 必须是该成员在当前群内的 `member_openid`；C2C 不支持该标签并会忽略 `at` 段。

详见 [消息能力与协议](docs/messaging.md#群聊-bot-信号)。

### Interaction 事件

收到 `INTERACTION_CREATE` 后，Adapter 发布专用 EventBus 事件
`qqbot_adapter.interaction_create`，随后返回 `None`。它不会创建 `MessageEnvelope`，因此按钮点击
不会进入默认 Chatter；Adapter 也不会发送 `PUT /interactions/{id}`。

完整 callback 链路由 `qqbot_expand` 消费并负责唯一一次 ACK。回复 Interaction 必须使用顶层
`id` 对应的 `event_id`，不能将其当作普通消息 `msg_id`。未安装或未启用 Expand 时，callback
事件无人应答，因此不应发送 `action.type=1` 的 callback 按钮。

事件字段和部署要求见 [消息能力与协议](docs/messaging.md#interaction-事件出口)。

## 跨插件 Service

公共组件签名：

```text
qqbot_adapter:service:qqbot
```

其他插件应通过 `src.app.plugin_system.api.service_api.get_service()` 获取 Service，不应直接导入 `qqbot_adapter.src`。接口与最小示例见 [QQBot Service API](docs/service-api.md)。

## 架构概览

```text
qqbot_adapter/
├── manifest.json
├── config.py
├── plugin.py                  # 组件注册、依赖装配与生命周期
├── docs/                      # 用户、开发者和维护者文档
├── tests/                     # 核心协议与安全边界测试
├── tools/
│   └── package_release.py     # 排除测试源码的构建发布工具
├── services/
│   └── qqbot_service.py       # 稳定的跨插件 Service 边界
└── src/                       # Adapter 私有实现
    ├── gateway.py
    ├── token_manager.py
    ├── known_users.py
    ├── ssrf_guard.py
    ├── handlers/
    │   ├── inbound.py
    │   └── outbound.py
    └── messaging/
        ├── streaming.py
        └── chunked_upload.py
```

依赖保持单向：`plugin.py → services/ 与 src/`，`services/ → src/`，`src/handlers/ → src/messaging/ 与内部基础模块`。旧根目录 Python 模块路径不作为兼容 API。详细说明见 [架构文档](docs/architecture.md)。

## 协议摘要

| OpCode | 名称 | 用途 |
| --- | --- | --- |
| 10 | Hello | 获取心跳间隔 |
| 2 | Identify | 携带 Token、Intents 和分片信息鉴权 |
| 0 | Dispatch | READY、RESUMED 和消息事件分发 |
| 1 | Heartbeat | 发送最近的事件序列号 |
| 11 | Heartbeat ACK | 心跳确认 |
| 6 | Resume | 使用 session_id 和序列号恢复会话 |
| 7 | Reconnect | 服务端要求重新连接 |
| 9 | Invalid Session | 清除失效会话或降级 Intents |

当前只支持一个 Gateway 分片，`shard_count` 固定为 `1`。完整消息映射见 [消息能力与协议](docs/messaging.md)。

## 依赖

- Python >= 3.11
- `websockets>=12.0`
- `httpx>=0.24.0`
- `h2>=4.0.0`
- Neo-MoFox Core >= `1.2.0-rc`

## 更新内容

### 1.8.0

- 新增 `media_upload_mode` 配置（默认 `chunked`）：内联 Base64 媒体改走官方文档化的分片上传路径（落盘临时文件 → `upload_prepare` → 分片 PUT → `upload_part_finish` → 合并），不再依赖未文档化的 `file_data` 直传。
- `url` 模式：URL 媒体由 QQ 平台直接下载（需公网可访问），Base64 媒体仍走分片上传；`legacy` 模式：保留原 `file_data` 直传行为作为兼容回退，该字段不在官方文档中，随时可能失效。
- URL 媒体失败时的文本链接兜底在所有模式下保持不变。

### 1.7.2

- 对照 2026-09-08 官方文档更正 `GROUP_JOIN_REQUEST` 的 Intent 归属：该事件现归属于 `GROUP_MEMBER_EVENT (1 << 24)`，不再包含在默认 `GROUP_AND_C2C_EVENT (33554432)` 中；需接收加群申请的部署应将 intents 配置为 `50331648` 或更高组合值。
- 修复分片上传并发读取：优先读取 `upload_prepare` 响应中嵌套的 `upload_config.concurrency`，缺失时回退顶层字段，均无配置时使用默认值。
- 分片 index 基数改为运行时探测（按首个分片 `index` 值判断 0-based / 1-based），兼容官方文档与服务端实现差异，`upload_part_finish` 原样回传服务端下发的 index。

### 1.7.1

- 修复单聊语音上传：将 Core 内部的 `base64|...` 标记转换为 QQ `/files` API 所需的纯 Base64，避免 WAV 语音因请求数据格式错误返回 `40011000`。
- 修复发送状态反馈：媒体上传或最终发送失败时返回失败结果，避免 Core 将失败语音写入发送历史并记录为“消息发送成功”。
- 保持生产出站请求体调试日志默认关闭，避免完整音频 Base64 进入日志。

### 1.7.0

- 增加 `msg_idx` / `ref_idx` 全链路支持：入站消息写入 `Message.extra["qq_ref_idx"]`，外发响应分别返回撤回所用的平台消息 ID 与引用索引。
- 增加 `GROUP_MEMBER_EVENT (1 << 24)` 支持，`GROUP_MEMBER_ADD` 和 `GROUP_MEMBER_REMOVE` 分别发布为 `qqbot_adapter.group_member_add`、`qqbot_adapter.group_member_remove`；默认 intents 保持 `GROUP_AND_C2C_EVENT`。
- 补充 Gateway Intents 的完整 bit 对照、组合值和授权边界，并恢复消息协议文档的入站内容章节结构。

---

**作者**：qf
**版本**：1.8.1
**许可证**：本插件自有部分采用 [GNU AGPL 第 3 版](LICENSE)（仅第 3 版，SPDX：`AGPL-3.0-only`）；来自上游的部分保留 MIT 许可，见[第三方许可声明](THIRD_PARTY_NOTICES.md)。
