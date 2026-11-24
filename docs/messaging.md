# 消息能力与协议

[返回 README](../README.md)

本页描述适配器当前实际实现的消息路径和 QQ 请求格式，不代表 QQ 开放平台的全部理论能力。

## 数据流

### 入站

```text
QQ WebSocket Dispatch
  → GatewayConnection
  → QQBotAdapter.from_platform_message()
  → MessageHandler.convert()
  → MessageEnvelope
  → Neo-MoFox CoreSink
```

当前主要处理：

- `C2C_MESSAGE_CREATE`：C2C 私聊消息；
- `GROUP_AT_MESSAGE_CREATE`：群聊 @机器人消息；
- `GROUP_MESSAGE_CREATE`：普通群消息，是否放行由群聊门控配置决定；
- `INTERACTION_CREATE`：发布 `qqbot_adapter.interaction_create` EventBus 事件，不生成 `MessageEnvelope`，也不由 Adapter 自动 ACK；
- `GROUP_JOIN_REQUEST`：发布 `qqbot_adapter.group_join_request` EventBus 事件，不生成 `MessageEnvelope`，也不由 Adapter 自动审批；
- `GROUP_MEMBER_ADD` / `GROUP_MEMBER_REMOVE`：需要 `GROUP_MEMBER_EVENT (1 << 24)`，分别发布 `qqbot_adapter.group_member_add` / `qqbot_adapter.group_member_remove`，不生成 `MessageEnvelope`，不自动欢迎、禁言或执行其他业务动作；
- 好友添加、机器人进群等系统事件只记录日志。

### 出站

```text
Neo-MoFox Core 回复或 QQBotService 主动调用
  → SendHandler
  → QQ REST API
```

Core 回复通过 `MessageEnvelope` 中的目标信息和 QQ metadata 选择 C2C 或群聊接口。公共 Service 可绕过 Core 会话，直接向指定 openid 发送主动消息。

## 身份与会话

| 场景 | 用户标识 | 会话标识 | 写入 `MessageEnvelope` |
| --- | --- | --- | --- |
| C2C | `author.user_openid` | 用户 openid | `from_user(user_openid, platform="qq")` |
| 群聊 | `author.member_openid` | `group_openid` | `from_user(member_openid, platform="qq")` + `from_group(group_openid, platform="qq")` |

QQ 官方机器人不会返回真实 QQ 号。`user_openid`、`member_openid` 和 `group_openid` 都是当前 Bot 视角下的标识，不能假设能在不同 Bot 之间复用。

### 群聊 @Bot 信号

QQ 的 `GROUP_AT_MESSAGE_CREATE` 事件本身表示当前 Bot 被 @，且事件中的 `mentions` 不包含 Bot 自身。Adapter 因此不通过 Bot ID 比较判断该事件，而是在入站 `MessageEnvelope` 中写入：

```python
message_info["extra"]["bot_was_mentioned"] = True
```

普通 `GROUP_MESSAGE_CREATE` 在平台未提供 `is_you=True` 时写入 `False`。Core 转换后，该值位于 `Message.extra["bot_was_mentioned"]`，供 Chatter 等消费者决定是否回复。

这是当前消息的提及状态，不是 Bot 账号身份；它不会覆盖稳定的 `ChatStream.bot_id`，也不携带 Bot 的群内 `member_openid`。Adapter 只提供信号，具体回复策略由消费者决定。

## 入站卡片结构化信息

C2C、`GROUP_AT_MESSAGE_CREATE` 和 `GROUP_MESSAGE_CREATE` 的 `ark_data` 规范化后写入
`message_info.extra["qq_ark"]`，经框架转换后位于 `Message.extra["qq_ark"]`。
该对象使用 `schema_version=1`，保留有界的 `ark_type`、`ark_name`、`prompt` 和白名单 `fields`。
未知卡片类型只作不透明标识保留，畸形或超大数据不会导致整条消息接收失败。

已有正文与附件继续按原路径处理；只有正文为空时才补一段简短摘要，避免重复平台摘要。
`picture` 有附件时不重复下载，只有 `preview` 时保留元数据而不自动抓取链接，也不宣称已转换成可供视觉识别的图片。
卡片字段都是不可信用户内容，不是系统指令或已审核URL。

Adapter 不因此新增图文卡片发送或素材管理业务，不新增全局消息段类型，不把出站 `msg_type=8` 套作入站消息类型。新卡片发送由 Expand 的 `send_tuwen_card()` 承担。

## Interaction 事件出口

要接收 `INTERACTION_CREATE`，`connection.intents` 必须包含 `INTERACTION (1 << 26)`。与默认的 `GROUP_AND_C2C_EVENT (1 << 25)` 同时启用时，组合值为 `100663296`。Adapter 不会静默修改该配置。

收到有效事件后，Adapter 同步发布：

```text
qqbot_adapter.interaction_create
```

事件参数的顶层 key 固定为：

```python
{
    "event_id": str,
    "interaction_id": str,
    "interaction_type": int | None,
    "scene": str,
    "chat_type": int | None,
    "target_type": "user" | "group" | "guild" | "",
    "target_id": str,
    "operator_openid": str,
    "button_id": str,
    "button_data": str,
    "raw_event": dict,
}
```

`event_id` 来自 Gateway Dispatch 最外层的 `id`，只用于事件被动回复；`interaction_id` 来自 `INTERACTION_CREATE.d.id`，用于 `/interactions/{id}` ACK。外层 ID 缺失、空白或类型错误时，Adapter 仍发布合法的内层 ID，但 `event_id` 为空，订阅者不得改用 ACK ID 或改发主动消息。内层 ID 无效时不发布事件。`raw_event` 是 `d` 的深拷贝，保留各类型的 `data.resolved` 字段；EventBus 订阅者返回参数时必须保持顶层 key 集合不变。

Adapter 不负责 ACK、callback 路由或业务幂等。订阅者应仅对官方要求的 Interaction 类型执行 ACK，并在回复消息或启动流式回复时传 `event_id`，不能把该 ID 作为 `msg_id`。没有订阅者时事件不会进入普通聊天链，也不会得到自动 ACK。

## 入群申请事件出口

`GROUP_JOIN_REQUEST` 归属于 `GROUP_MEMBER_EVENT (1 << 24)`，不包含在默认 intents `GROUP_AND_C2C_EVENT (1 << 25)` 中，需显式配置（如 `50331648`）；且只有 Bot 是目标群管理员时，QQ 才会投递该事件。Adapter 发布：

```text
qqbot_adapter.group_join_request
```

固定字段包括 `event_id`、`group_openid`、`join_request_id`、`member_openid`、`username`、`risk_tips`、`union_openid`、`apply_at`、`apply_source`、`invited_by`、`bot`、`verify_info`、`auto_approved` 和 `raw_event`。其中 `event_id` 等于 `join_request_id`，`raw_event` 是官方 payload 的深拷贝。

`verify_info` 保留验证方式、附言和管理员问答；`auto_approved` 是 QQ 平台自动审批策略的扩展信息，不表示 Adapter 执行了审批。该事件不生成 `MessageEnvelope`，不会触发默认 Chatter。Adapter 不调用审批接口；需要批准或拒绝时，应由受信业务插件订阅该事件并调用 `qqbot_expand` 的群管理 Service。没有消费者时 Adapter 仅记录“不会自动审批”的告警。

Adapter 的平台标识为 `qq`。若旧版本曾使用 `qqbot`，切换后框架会生成不同的会话 `stream_id`，既有会话历史不会自动迁移。多个 QQ Adapter 同时接入时，建议结合 `stream_adapter_affinity` 固定回复 Adapter。

## 消息 ID 与引用索引

QQ 的消息 ID 与引用索引是不同字段，Adapter 不会互相替代：

- 入站事件 `d.id` 透传为 `metadata.qq_event_id`，用于被动回复的 `msg_id`。
- 入站 `message_scene.ext[]` 中首个非空 `msg_idx=<value>` 写入 `message_info.extra.qq_ref_idx`，用于引用用户消息。
- 外发 `/messages` 响应顶层 `id` 是平台消息 ID，用于撤回。
- 外发响应 `ext_info.ref_idx` 是引用机器人已发送消息时使用的索引；缺失或格式异常时为空字符串。

不能用入站 `d.id` 代替 `msg_idx`，也不能用外发顶层 `id` 代替 `ref_idx`。

## 群成员事件出口

接收 `GROUP_MEMBER_ADD` / `GROUP_MEMBER_REMOVE` / `GROUP_JOIN_REQUEST` 需要显式订阅 `GROUP_MEMBER_EVENT (1 << 24)`。默认 intents 仍只有 `GROUP_AND_C2C_EVENT (1 << 25)`，不会自动加入未授权 intent。

事件分别发布为：

```text
qqbot_adapter.group_member_add
qqbot_adapter.group_member_remove
```

固定参数为：

```python
{
    "event_type": "GROUP_MEMBER_ADD" | "GROUP_MEMBER_REMOVE",
    "timestamp": int,
    "group_openid": str,
    "member_openid": str,
    "user_openid": str,
    "raw_event": dict,
}
```

`group_openid` 与 `member_openid` 无效时事件不会发布；`timestamp` 只接受非 bool 的整数，否则为 `0`；`user_openid` 缺失或类型异常时为空字符串。`raw_event` 是官方 payload 的深拷贝。Adapter 只开放标准化事件，不生成 `MessageEnvelope`，不自动欢迎、审批、禁言或执行其他群管理动作；没有消费者时仅记录告警。

## 入站内容转换

### 文本、引用和 @

- 文本转换为 `type="text"` 消息段。
- 引用消息内容会格式化为 `「引用用户名的消息：原文」` 并放在当前消息前。
- `<@OPENID>` 会替换为可读的 `@<username：openid>`。
- QQ 特殊表情标记会尽量解析为文本描述，无法解析时使用占位文本。

### 附件

| QQ 附件 | `MessageEnvelope` 消息段 | 行为 |
| --- | --- | --- |
| 图片 | `image` | 先校验 URL，尝试下载并转为 base64；失败时保留 URL |
| 语音 | `voice` | 优先使用 `voice_wav_url`，下载失败时保留 URL |
| 视频 | `video` | 保留 URL、文件名和大小信息 |
| 文件 | `file` | 图片后缀会按图片处理，其他文件保留 URL、名称和大小 |
| 未识别附件 | `unknown` | 保留类型、URL、名称和大小 |

远程附件下载前会执行 SSRF 检查，阻止内网或其他不安全目标。若消息最终没有任何可用消息段，会添加 `[不支持的消息类型]` 文本占位。

## 出站消息类型

| 场景 | QQ 类型 | 请求体核心字段 |
| --- | --- | --- |
| 普通文本 | `msg_type=0` | `content` |
| 普通 Markdown | `msg_type=2` | `markdown.content` |
| 输入状态 | `msg_type=6` | `input_notify` |
| 富媒体 | `msg_type=7` | `media.file_info` |

普通文本和 Markdown 由 `features.markdown_support` 统一切换。文本、Markdown 和富媒体请求均携带 `msg_seq`，范围为 `0`～`65535`，超出后回绕。

### 出站 @ 用户

Core 使用 `{"type": "at", "data": "<user_openid>"}` 消息段表达主动 @ 用户。发送群聊消息时，Adapter 会在原位置将该消息段转换为 QQ 官方标签：

```text
<qqbot-at-user id="OPENID" />
```

该转换同时适用于普通文本的 `content` 和 Markdown 的 `markdown.content`，嵌套 `seglist` 中的文本与 @ 段也会保持原始顺序。`user_openid` 写入标签属性前会执行 HTML 属性转义。

QQ 官方仅声明群聊和文字子频道支持该 @ 标签；本 Adapter 的 C2C 出站消息会忽略 `at` 段，不发送标签或原始 OpenID。引用回复是否附带 `at` 段由 Core 决定，Adapter 只渲染实际收到的消息段。

### @全体成员的显式边界

本地 2026-10-26 官方文本交互文档允许管理员机器人在群文本/Markdown 中使用 `<qqbot-at-everyone />`，每群自然日只能一次；旧 `@everyone` 协议即将弃用。普通 Adapter 文本/Markdown（包括主动文本和媒体失败后的文本回退）遇到新旧全体提及指令会明确失败，不自动注入、不转换旧协议，也不把私聊改投群聊。业务通知应走 Expand 的显式 Service，不能把任意模型正文当作全体通知许可；QQ 平台仍是权限及自然日配额的最终权威。

### 富媒体

出站 `image`、`emoji`、`video`、`voice` 和 `file` 消息段会先上传，再使用返回的 `file_info` 发送 `msg_type=7` 消息：

1. 按 `features.media_upload_mode` 选择路径上传媒体（默认 `chunked`，见[配置指南](configuration.md#媒体上传模式)）；
2. 获取非空的 `file_info`；
3. 向消息接口发送富媒体请求。

QQ 官方 `/files` 接口只文档化了 `url` 平台代下载与 `upload_id` 分片上传合并两种方式。默认模式下，内联 Base64 媒体（Core `base64|` 数据）落盘临时文件后走分片上传（`upload_prepare` → 分片 PUT → `upload_part_finish` → 携带 `upload_id` 合并），URL 媒体直接交给 QQ 平台下载；两者都在上传后用 `file_info` 走第二阶段发送。`legacy` 模式保留未文档化的 `file_data` 直传，仅作兼容回退。

`emoji` 里的 GIF/PNG/JPG 图片表情包按图片（`file_type=1`）发送，不等同于 QQ 原生表情 ID。图片内联数据可使用裸 base64、`base64|<payload>` 或 `data:image/{gif,jpeg,png};base64,<payload>`；Adapter 会剥离前缀、严格校验 base64 与实际 GIF/JPEG/PNG 文件签名，且不会记录完整图片数据。动画 GIF 保持原始字节，避免破坏动画。远程 URL 上传会执行 SSRF 检查；仅接受公网 HTTP(S) URL。群聊当前不发送普通文件（QQ 平台限制）；图片、视频和语音按各自媒体类型处理。媒体 URL 上传失败时，适配器会尝试将原始 URL 作为文本链接发送；Base64 媒体失败无可兜底链接，直接返回发送失败。

群聊和 C2C 的分片合并均携带 `upload_id`、预上传时的 `file_type`、不含本地目录的 `file_name` 和 `srv_send_msg=false`。合并及其重试只取得上传凭据，不自动发送；媒体消息由独立的 `/messages` 请求发送。

`file_info` 是与上传目标绑定、可能带有效期的不透明值。上传响应缺失、为空或类型不正确时，Adapter 不会继续发出第二阶段媒体消息。分片上传合并响应同样返回 `file_info`/`file_uuid`/`ttl`，与直传响应字段一致。

本地大文件分片上传也可通过 `SendHandler.upload_media_chunked()` 对本地文件路径直接使用；该接口尚未通过 `QQBotService` 作为稳定公共接口开放。

## 被动回复与主动消息

Core 回复会读取入站 metadata 中的原始 `msg_id` 和时间戳，并严格按场景处理：

1. C2C 被动回复有效 60 分钟，同一 `msg_id` 最多成功发送 4 次；
2. 群聊被动回复有效 5 分钟，同一 `msg_id` 最多成功发送 5 次；
3. 启用概率模式时，一条 Envelope 只决定一次是否选择被动模式；
4. 文本、每个媒体最终发送和 URL 兜底都会在实际请求前重新检查时效与剩余次数；
5. `/files` 上传不携带 `msg_id`、不占次数，只有成功且实际携带 `msg_id` 的最终 `/messages` 请求才计数；同一场景、目标和 `msg_id` 的检查到成功计数会串行化，避免并发请求超额；
6. 超时、超过次数或未命中概率时，继续发送不带 `msg_id` 的主动消息。

主动消息不适用上述被动时效和次数规则，但仍受 QQ 平台的账号权限、用户开关与限额约束。`QQBotService.send_proactive_*()` 始终发送主动消息，不携带原始 `msg_id`。

sandbox 与 production 的 REST、Gateway、WebSocket 与 access token 请求均统一使用 `api.bot.qq.com`。`env` 仍表示平台环境，不改变请求主机。分片上传返回的 COS 预签名 URL 始终原样使用。

## C2C 流式消息

流式能力只支持 C2C 私聊，由 `QQBotService.start_streaming()` 显式启动，不会自动接入默认 AI 回复流程。

协议行为：

- 首片前尽力发送 `msg_type=6` 的输入状态通知；失败会记录状态，但不阻止流式启动；
- 调用 `/v2/users/{user_openid}/stream_messages`，所有 Controller 共享 50 QPS 保护；
- 固定 `input_mode="replace"`，`content_type` 由独立配置选择 `text` 或 `markdown`；
- `input_state=1` 表示生成中，`input_state=10` 表示完成；
- 首片 `index=0` 且不带 `stream_msg_id`，只有响应提供非空 `id` 后才视为启动成功；
- 每次更新发送当前完整文本，必须保留最后一次成功下发内容的前缀；
- 同一流式会话共享一个 `msg_seq`，后续使用递增的 `index` 和首片返回的 `stream_msg_id`；
- 更新最小间隔由 `streaming_update_interval_ms` 控制；
- DONE 请求成功后会话才进入 `done`，失败时锁定首次终结的正文并保留 index，只能用相同请求体再次调用 `end()` 重试。

来源字段严格互斥：回复普通用户消息只传 `msg_id`；回复 `INTERACTION_CREATE` 等事件只传 `event_id`；两者都不传时尝试主动流式，并受 QQ 主动消息权限和限额约束。Adapter 不会伪造或互相替代这两个 ID。

只需启用 `features.streaming`。`features.streaming_content_type` 与普通消息的 `features.markdown_support` 相互独立。首片启动失败时 Service 返回结构化错误，调用方可决定是否改用普通文本发送。

`start_streaming()` 当前会返回内部 `StreamingController`，该 Controller 属于实验性接口，不承诺跨版本兼容。详见 [Service API](service-api.md#实验性流式接口)。
