# 常用配置指南

[返回 README](../README.md)

配置文件位于 `config/plugins/qqbot_adapter/config.toml`。本页说明常用配置和组合行为；字段约束以 [`config.py`](../config.py) 为准。

## 最小配置

```toml
[plugin]
enabled = true

[bot]
app_id = "你的 AppID"
app_secret = "你的 AppSecret"
bot_name = "我的机器人"

[connection]
env = "sandbox"
intents = 33554432
shard_count = 1

[features]
enable_group_message = true
enable_c2c_message = true

[http]
http2 = true
```

- `app_id` 和 `app_secret` 必须使用 QQ 开放平台分配的有效凭证。
- `sandbox` 适合开发测试；`production` 需要在 QQ 开放平台配置服务器 IP 白名单。
- 只接收 C2C 私聊和群内 @ 机器人的消息时，保留默认 `intents = 33554432` 即可。要接收入群申请或按钮回调，见 [README 快速配置](../README.md#按需配置-intents)；已有自定义订阅时，按下方位表合并。
- 要接收群内未 @ 机器人的普通消息，需在 QQ 群侧开启“接收所有消息”，并在本配置中设置 `require_mention = false`。平台开关是未 @ 消息可投递到 Gateway 的必要条件，但不保证平台实际投递每条消息；`require_mention` 只控制 Adapter 对已投递群消息的本地过滤，单改其中一项不够。
- `features.media_upload_mode` 控制富媒体上传路径（见下方"媒体上传模式"）。
- 当前实现只创建一个 Gateway，`shard_count` 固定为 `1`，不支持多分片。
- `enabled = false` 时 Adapter 与公共 Service 均不会注册。

插件不会额外保存 AppSecret 明文副本。旧版本若曾生成 `data/credentials/*.json`，请确认不再需要后手动安全删除。

`GROUP_JOIN_REQUEST`（加群申请）归属于 `GROUP_MEMBER_EVENT (1 << 24)`，不包含在默认值 `33554432` 中。接收该事件需要将 intents 配置为包含 `1 << 24`，且 Bot 必须是目标群管理员。Adapter 只发布 `qqbot_adapter.group_join_request`，不会自动审批。

## Gateway Intents

`connection.intents` 是按位组合的整数掩码。需要同时订阅多个事件域时，使用按位或（`|`）合并对应 bit，并将计算后的十进制值写入 TOML。Adapter 会在 Identify 中原样发送该值，不会静默补充未配置的 intent。

| Bit | 名称 | 十进制值 | 当前用途 |
| --- | --- | ---: | --- |
| `1 << 0` | `GUILDS` | `1` | 频道基础事件；Gateway 可识别该位 |
| `1 << 1` | `GUILD_MEMBERS` | `2` | 频道成员事件；Gateway 可识别并参与降级探测 |
| `1 << 9` | `GUILD_MESSAGES` | `512` | 私域频道消息；Gateway 可识别并参与降级探测 |
| `1 << 12` | `DIRECT_MESSAGE` | `4096` | 频道私信；Gateway 可识别并参与降级探测 |
| `1 << 24` | `GROUP_MEMBER_EVENT` | `16777216` | `GROUP_MEMBER_ADD` / `GROUP_MEMBER_REMOVE` / `GROUP_JOIN_REQUEST` |
| `1 << 25` | `GROUP_AND_C2C_EVENT` | `33554432` | QQ 群聊、C2C 等事件；默认值 |
| `1 << 26` | `INTERACTION` | `67108864` | `INTERACTION_CREATE`，用于 callback 按钮等交互 |
| `1 << 27` | `MESSAGE_AUDIT` | `134217728` | 消息审核事件；Gateway 可识别该位 |
| `1 << 28` | `FORUMS_EVENT` | `268435456` | 论坛事件；Gateway 可识别该位 |
| `1 << 29` | `AUDIO_ACTION` | `536870912` | 音频操作事件；Gateway 可识别该位 |
| `1 << 30` | `PUBLIC_GUILD_MESSAGES` | `1073741824` | 公域频道消息；Gateway 可识别并参与降级探测 |

“Gateway 可识别”仅表示日志能够显示名称或鉴权失败时能够处理该 bit，不代表 Adapter 已将该事件转换为 `MessageEnvelope` 或稳定 EventBus 事件。当前明确开放的消息和事件范围见[消息能力与协议](messaging.md)。

常用组合：

| 需求 | 表达式 | 配置值 |
| --- | --- | ---: |
| 普通 C2C 与群内 @ 机器人消息（平台已投递） | `1 << 25` | `33554432` |
| 普通群聊/C2C + 群成员事件 | `(1 << 25) | (1 << 24)` | `50331648` |
| 普通群聊/C2C + Interaction | `(1 << 25) | (1 << 26)` | `100663296` |
| 普通群聊/C2C + 群成员事件 + Interaction | `(1 << 24) | (1 << 25) | (1 << 26)` | `117440512` |

例如，同时接收普通消息、群成员变更和 Interaction：

```toml
[connection]
intents = 117440512
```

配置前必须先在 QQ 开放平台为当前应用取得对应事件权限。若 Identify 鉴权失败，Adapter 会按既定顺序逐位移除部分 intent 并重连，以探测应用实际可用权限；该降级不等于自动取得权限，也不应替代正确配置。最终运行时 intents 可能少于配置值，应结合启动日志确认实际订阅结果。

## Interaction callback

若要发送 `action.type=1` 的 callback 按钮并接收 `INTERACTION_CREATE`：

```toml
[connection]
intents = 100663296 # GROUP_AND_C2C_EVENT | INTERACTION
```

Adapter 只发布 `qqbot_adapter.interaction_create`，不创建普通消息，也不 ACK。必须同时安装并启用
`qqbot_expand` 作为消费者；否则按钮事件不会应答。QQ 的按钮 `action.type=1` 与事件顶层
`INTERACTION_CREATE.type=11/12` 是两套不同枚举，不能混用。

## 消息范围

```toml
[features]
enable_group_message = true
enable_c2c_message = true
require_mention = true
ignore_other_mentions = false
```

| 配置 | 默认值 | 行为 |
| --- | --- | --- |
| `enable_group_message` | `true` | 是否接收群聊消息 |
| `enable_c2c_message` | `true` | 是否接收 C2C 私聊消息 |
| `require_mention` | `true` | 群聊中未 @机器人时忽略消息 |
| `ignore_other_mentions` | `false` | 消息只 @了其他用户而未 @机器人时是否忽略 |

`GROUP_AT_MESSAGE_CREATE` 会被视为已经 @机器人。若希望普通群消息和框架命令在未 @机器人时也能进入核心，请将 `require_mention` 设为 `false`。

## 黑白名单与封禁

```toml
[features]
group_list_type = "blacklist"
group_list = []
private_list_type = "blacklist"
private_list = []
ban_user_id = []
```

- `group_list` 填写 `group_openid`。
- `private_list` 和 `ban_user_id` 填写用户 openid。
- `blacklist`：列表中的目标被忽略。
- `whitelist`：只处理列表中的目标。
- 名单为空时不执行过滤，即使模式为 `whitelist` 也会放行。
- `ban_user_id` 是全局用户封禁，优先于群聊和私聊名单。

### 个人机器人

```toml
[features]
group_list_type = "whitelist"
group_list = ["自己的群 openid"]
private_list_type = "whitelist"
private_list = ["自己的用户 openid"]
```

### 公开服务

```toml
[features]
group_list_type = "blacklist"
group_list = []
private_list_type = "blacklist"
private_list = []
```

### 屏蔽特定用户

```toml
[features]
ban_user_id = ["需要屏蔽的用户 openid"]
```

## Markdown 与流式消息

```toml
[features]
markdown_support = true
streaming = true
streaming_content_type = "markdown" # text / markdown
streaming_update_interval_ms = 500
```

- `markdown_support = false`：普通文本使用 `msg_type=0`。
- `markdown_support = true`：普通文本使用 `msg_type=2` 和 `markdown.content`。
- `streaming` 只开放 C2C 流式能力，且不会自动接入 AI 回复；其他插件需通过 `QQBotService.start_streaming()` 显式触发。
- `streaming_content_type` 独立控制流式正文格式，可选 `text` 或 `markdown`，不受普通 `markdown_support` 影响。
- `streaming_update_interval_ms` 范围为 `300`～`3000` 毫秒，表示每段更新刷新的最小间隔，不是逐字间隔。
- 所有流式会话共享 `/stream_messages` 50 QPS 保护；该限制不作用于普通消息和 `input_notify`。
- `start_streaming()` 返回的 Controller 当前属于实验性接口，详见 [Service API](service-api.md#实验性流式接口)。

## 媒体上传模式

```toml
[features]
media_upload_mode = "chunked" # chunked / url / legacy
```

QQ 官方 `/v2/groups|users/{openid}/files` 接口只文档化了两种上传方式：`url` 平台代下载与 `upload_id` 分片上传合并。`file_data` 直传不在官方文档中，随时可能失效。

| 模式 | URL 媒体 | 内联 Base64 媒体（Core `base64|` 数据） |
| --- | --- | --- |
| `chunked`（默认） | 官方 `url` 直传 | 落盘临时文件 → 分片上传（官方推荐路径） |
| `url` | 官方 `url` 直传 | 落盘临时文件 → 分片上传（与 chunked 相同） |
| `legacy` | 官方 `url` 直传 | `file_data` 直传（未文档化，仅作兼容回退） |

- URL 上传要求媒体地址公网可访问（QQ 服务器自行下载）；插件在发送前仍执行 SSRF 检查，内网地址会被拦截。
- URL 媒体上传失败时，Adapter 会发送 `📎 {url}` 文本链接兜底；Base64 媒体失败没有可兜底的链接，直接返回发送失败。
- `chunked` / `url` 模式下，Base64 媒体先写入系统临时目录再分片上传，上传结束后立即删除临时文件；图片仍受 GIF/JPEG/PNG 格式与 20MB 校验，语音/视频/文件受分片上传内部大小限制（30MB/100MB/50MB）。
- `legacy` 仅建议在分片上传路径出现服务端异常时临时启用，长期应保持在 `chunked`。

## 被动回复概率

```toml
[features]
enable_passive_reply_probability = false
passive_reply_rate = 1.0
```

适配器按场景携带原始 `msg_id` 进行被动回复：C2C 有效 60 分钟、同一消息最多 4 次；群聊有效 5 分钟、最多 5 次。启用概率模式后，只有命中 `passive_reply_rate` 才选择被动模式，未命中时整条回复都走主动消息。

- `passive_reply_rate` 范围为 `0.0`～`1.0`。
- 关闭概率模式时，只要被动回复仍有效且未超过次数就会优先使用。
- 文本、每个媒体最终发送和上传失败后的 URL 兜底都会在真正发送前即时复核；媒体上传本身不占用次数。
- 只有成功且实际携带 `msg_id` 的最终消息请求才记录一次被动回复。
- 主动消息不携带 `msg_id`，不受上述被动时效和次数限制，但 QQ 平台仍可能因账号权限、用户开关或限额拒绝。

## 私聊用户名映射

C2C 事件未提供用户名时，可手动配置备用昵称：

```toml
[features]
user_alias_map = [
  "0D0C972A218610FF683F81FAEE647A2F:qf",
]
```

昵称解析顺序为：

1. 当前 C2C 事件提供的非空 `author.username`；
2. `user_alias_map` 手动映射；
3. 同一账号下、相同 OpenID 的群聊记录昵称；
4. 同一账号下、相同 OpenID 的 C2C 记录昵称；
5. `QQ用户_{openid 前 8 位}`。

每项只按第一个冒号分隔，因此昵称本身可以包含冒号。

## 调试日志

```toml
[features]
debug_log_raw_payload = false
debug_log_outbound_payload = false
```

- `debug_log_raw_payload`：为兼容保留旧配置名，只记录入站事件类型和字段数量，不记录完整 JSON。
- `debug_log_outbound_payload`：以 debug 级别记录普通、媒体和流式请求的结构摘要，不记录请求字段值。

其他诊断仍可能包含运行标识等信息，不应公开分享未经检查的日志文件。

## 常用 HTTP 配置

```toml
[http]
max_keepalive_connections = 20
max_connections = 50
connect_timeout = 10.0
request_timeout = 30.0
http2 = true
retry_max_attempts = 3
```

Adapter 内的 TokenManager、Gateway、入站下载、出站发送和流式控制器共享同一个 `httpx.AsyncClient`：

- `max_keepalive_connections` 和 `max_connections` 控制连接池规模。
- `connect_timeout` 控制建连超时，`request_timeout` 是默认请求超时。
- `http2 = true` 需要 `h2`，服务端不支持时由 HTTP 客户端降级。
- 普通 POST 只在建连失败、建连超时或连接池等待超时（请求尚未发出）时按 HTTP 重试配置退避。读写失败等结果不明的情况不重发；明确收到 HTTP 401 时最多刷新 Token 一次再重试，其它 4xx/5xx 不重试。

更多诊断方法见 [故障排查](troubleshooting.md)。
