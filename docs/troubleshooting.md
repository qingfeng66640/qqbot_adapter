# 故障排查

[返回 README](../README.md)

排查时先确认问题发生在哪一层：插件启动与认证、QQ WebSocket Gateway、QQ REST API，还是 Neo-MoFox 上游 Chatter/LLM。不同层的错误不能互相替代判断。

## 启动失败

### AppID 或 AppSecret 无效

典型日志：

```text
配置项 bot.app_id 无效：必须为非空 AppID
配置项 bot.app_secret 无效：必须为非空 AppSecret
```

检查：

1. `config/plugins/qqbot_adapter/config.toml` 中字段是否位于 `[bot]`；
2. 是否仍使用占位值、空字符串或错误应用的凭证；
3. AppID 和 AppSecret 是否属于同一个 QQ 开放平台应用。

插件不会额外保存 AppSecret 副本。不要通过公开日志或截图发送完整 AppSecret。

### Token 获取失败

关注 `QQ Bot access_token 获取成功` 之前的异常。常见方向：

- 凭证错误或应用状态异常；
- DNS、TLS、代理或防火墙问题；
- QQ API 暂时不可用；
- 系统时间明显错误。

HTTP client 使用 `trust_env=False`，不会自动读取系统环境变量中的 HTTP 代理。如果运行环境依赖代理，需要确保网络路径本身可达。

### 30 秒内未收到 READY

典型日志：

```text
等待 READY 超时（30.0 秒）
QQ Bot 适配器启动超时：未在 30 秒内收到 READY
```

依次检查：

1. 是否已获得 Token；
2. 是否出现 `WebSocket 连接已建立` 和 `收到 Hello`；
3. Identify 日志中的 `intents` 与 `shard=[0, 1]` 是否符合预期；
4. QQ 开放平台是否为应用开放对应事件权限；
5. 正式环境是否已配置服务器 IP 白名单。

Adapter 只有收到 READY 后才绑定给 `QQBotService`。启动超时期间，Service 即使已注册也会返回“适配器未初始化”或“SendHandler 未初始化”。

## Gateway 与重连

### Intents 鉴权失败

典型日志：

```text
鉴权失败！当前 intents=...
intents 降级: ... → ...
```

插件会按优先级逐位移除未授权 intents 并重新连接。这只能探测当前应用实际具备的权限，不会代替在 QQ 开放平台申请事件权限。

若最终出现“所有 intents 均不可用”，检查：

- 应用是否已上线或仍处于允许使用的沙箱状态；
- `connection.intents` 是否包含未申请的事件；
- 是否至少具有群聊/C2C 所需权限。

### 心跳、断线与 Resume

正常恢复可能出现：

```text
服务端要求重连 (op=7)
尝试 Resume（session_id=..., seq=...）
Resumed 成功！
```

断线后 Gateway 使用指数退避和随机抖动重连。`RESUMED` 事件可能不携带对象数据，当前实现仍会按恢复成功处理。

持续重连时检查关闭码、原因、网络稳定性和 QQ 服务状态。`max_reconnect_attempts=0` 表示无限重连；设置为正数后达到上限会停止。

### 分片配置

当前版本只实现一个 Gateway 实例，`shard_count` 固定为 `1`。不要通过手工绕过配置校验设置更大的分片数，否则其余分片不会有对应连接接收事件。

## 收不到消息

### 消息类型被关闭

检查：

```toml
[features]
enable_group_message = true
enable_c2c_message = true
```

### 群消息未 @机器人

默认 `require_mention=true`。普通 `GROUP_MESSAGE_CREATE` 未 @机器人时会被忽略。若需要处理所有群消息：

```toml
[features]
require_mention = false
```

如果 `ignore_other_mentions=true`，只 @了其他用户而未 @机器人时同样会被忽略。

如果 `GROUP_AT_MESSAGE_CREATE` 已进入 Core，但 Chatter 仍认为未 @Bot，检查转换后的 `Message.extra["bot_was_mentioned"]` 是否为 `True`。QQ 在该事件的 `mentions` 中不会包含 Bot 自身，因此不要用 `mentions` 中的群 `member_openid` 与稳定账号 `ChatStream.bot_id` 比较。Adapter 只负责传递该消息级信号，Chatter 还必须显式消费它。

### 黑白名单或封禁

检查 `group_list`、`private_list` 和 `ban_user_id` 使用的是 openid，而非真实 QQ 号。名单为空时不执行过滤；有内容的白名单只放行列表内目标。

启用 `debug_log_raw_payload` 可确认事件是否到达 Adapter，但日志包含完整用户消息，只应临时启用。

### 用户名显示为 `QQ用户_xxxxxxxx`

QQ 官方 C2C 事件通常没有 username。这不是收信故障。可通过 `features.user_alias_map` 手动设置，或让同一 openid 在群聊事件中被记录昵称。

## Interaction callback

### 按钮一直 loading

依次确认：

1. `connection.intents = 100663296`，并且 QQ 应用已获准订阅 INTERACTION；
2. Gateway 日志中出现 `已发布 INTERACTION_CREATE`；
3. 没有出现“没有事件消费者，不会自动 ACK”；
4. `qqbot_expand` 已加载且 callback 功能未关闭；
5. Expand 日志中没有未知路由、权限拒绝、callback 超时或 ACK 网络错误。

Adapter 只发布事件，绝不自动 ACK。未安装/未启用 Expand 时，不要发送 `action.type=1`
callback 按钮。`action.type=1` 表示按钮动作类型；只有事件顶层 `type=11/12` 才需要 ACK，
两者不是同一个枚举。

### 点击后误触发普通聊天

`INTERACTION_CREATE` 正常会返回 `None`，不会创建 `MessageEnvelope`。如果点击后出现一条真实
用户消息，检查按钮是否实际使用了 `action.type=2` 指令按钮；指令按钮本来就会走普通消息链。

### 回复失败或被判为主动消息

Interaction 回复必须把顶层 `id` 作为 `event_id`，不能作为 `msg_id`，两者也不能同时传。
C2C 流式回复同样只传 `event_id`。目标 openid 无法从事件确认时，消费者应只 ACK，不猜测发送目标。


### 主动消息受限

`QQBotService.send_proactive_*()` 和未携带 `msg_id` 的 Core 回复属于主动消息，受 QQ 平台权限、用户开关和限额约束，但不受被动回复时效限制。被动回复规则为 C2C 60 分钟/4 次、群聊 5 分钟/5 次；超时、超过次数或未命中概率时会进入主动发送路径。媒体上传完成后会重新检查资格，上传本身不占用被动回复次数。

确认：

- 目标是当前 Bot 可见的 `user_openid` 或 `group_openid`；
- 应用具备对应主动发送能力；
- 没有触发平台日限额或频率限制。

### 群聊 @ 显示为 OpenID

确认调用方发送的是结构化消息段：

```python
{"type": "at", "data": "目标成员的 member_openid"}
```

Adapter 只会转换结构化 `at` 段，不会猜测普通正文里的 `@OPENID`。群聊请求体应出现 `<qqbot-at-user id="OPENID" />`；若 debug 请求体仍是裸 `@OPENID`，说明上游把 @ 提前拼成了普通文本。不要使用 Gateway `READY.user.id` 代替目标成员在当前群内的 `member_openid`。

### HTTP 400

400 表示 QQ API 拒绝当前请求。先查看错误响应中的业务 code 和 message，再对照发送场景：

- 普通文本与 Markdown 的请求体不同；
- 群聊富媒体要求 `content` 字段，即使内容为空；
- 流式 `replace` 更新必须发送当前完整文本并保留已下发前缀；
- `msg_id`、openid、`stream_msg_id` 或 `index` 必须属于当前会话。

不要只根据 HTTP 状态码推断具体原因。

### HTTP 401

适配器会刷新 Token 并立即重试一次。若仍失败，检查 AppID/AppSecret、应用状态和 Token API 日志。

### HTTP 429

429 表示 QQ API 限频。当前实现不会对 429 自动重试，以免放大限流；应降低调用频率，并检查是否频繁降级为主动消息。

### HTTP 5xx

5xx 通常表示 QQ 服务端暂时异常。当前普通发送逻辑只对网络层 `httpx.RequestError` 重试，不对 HTTP 5xx 自动重试。确认同一时间其他请求是否正常，再结合 QQ 平台状态判断。

### 网络错误与超时

连接错误、读取错误和超时会按 `[http]` 中的重试参数执行指数退避。若持续失败，检查 DNS、TLS、防火墙和网络稳定性。

## Markdown 与流式失败

### 开启 streaming 但没有流式输出

至少设置：

```toml
[features]
streaming = true
streaming_content_type = "markdown" # 或 text
```

`streaming_content_type` 与普通消息的 `markdown_support` 独立。默认 Chatter 不会自动调用 `QQBotService.start_streaming()`；`streaming=true` 只是开放 Service 能力，需要其他插件显式启动、更新并结束流式会话。

### 流式启动失败后降级

`SendHandler.send_stream()` 在首片失败时返回 `success=False` 和结构化错误，Service 会继续透传。常见 `code` 包括 `missing_stream_msg_id`、`business_error`、`http_error` 和 `network_error`。调用方可据此决定是否改用普通文本发送；Adapter 不会自动把同一段内容补发一次。

若参数同时提供 `msg_id` 与 `event_id`，会在本地直接失败。用户消息回复只传 `msg_id`，按钮等事件回复只传 `event_id`；主动流式两者都不传。

### 流式中途停止

先区分：

- `controller.last_error` 出现 `prefix_violation`：`replace` 更新缩短或改写了已经成功下发的前缀；
- `controller.state == "finalizing"` 且 `end()` 返回 `False`：DONE 发送失败，应不传新正文再次调用 `end()`，以相同正文和 index 重试；
- 上游 LLM 出现 `RemoteProtocolError`、连接中断或模型请求失败，且没有新的完整文本传给 Controller：属于 Chatter/LLM 问题；
- Controller 未调用 `end()`：流式消息不会收到 DONE 终结分片。

`input_notify_error` 只表示输入状态通知失败，不会阻止首片。`streaming_update_interval_ms` 只控制刷新最小间隔，不控制 LLM 逐字生成速度；跨会话另有 `/stream_messages` 50 QPS 共享保护。

## 媒体与附件

### 入站附件下载失败

适配器会尝试下载图片和语音并转换为 base64。下载失败时保留原始 URL；URL 被 SSRF 防护判定为内网目标时不会下载。

### 出站媒体上传失败

远程媒体 URL 会先执行 SSRF 检查。普通富媒体上传失败时，若原始数据是公网 URL，适配器会尝试将 URL 作为文本链接发送。base64 上传失败无法使用该链接兜底。

群聊当前不发送普通文件；图片、视频和语音不受这条文件限制。

## 调试日志

```toml
[features]
debug_log_raw_payload = true
debug_log_outbound_payload = true
```

- 入站开关使用 info 日志记录完整事件 payload。
- 出站开关使用 debug 日志记录 URL 和完整请求体；日志级别未显示 debug 时不会看到这些内容。
- 长请求体可能被日志查看工具折叠或截断，不等于开关未生效。

日志可能含用户内容、openid、`msg_id`、事件 ID 和媒体 URL。排查结束后应关闭开关，并在分享日志前脱敏。

## Adapter 与上游故障的边界

QQBot Adapter 负责：

- Token、Gateway 与 QQ REST API；
- QQ 事件和 `MessageEnvelope` 的转换；
- 消息上传、发送、流式协议与相关降级。

它不负责：

- LLM 服务的可用性；
- Chatter 是否选择流式 Service；
- 模型生成速度和输出完整性；
- Neo-MoFox Core 中其他插件的路由与业务异常。

若 Gateway 正常、QQ API 请求成功，但回复内容没有产生或上游流提前终止，应继续检查 Chatter/LLM 日志，而不是只调整 QQ 发送配置。
