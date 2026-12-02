# 使用教程

[返回 README](../README.md)

本教程适用于已经在 QQ 开放平台创建机器人应用，并已取得 AppID 和 AppSecret 的用户。教程以 Neo-MoFox 中的基础私聊和群聊接入为主。

## 1. 确认插件目录

确认 Neo-MoFox 中存在以下目录：

```text
plugins/qqbot_adapter/
```

插件由 Neo-MoFox 自动发现，不需要手动导入 `plugin.py`。

## 2. 创建配置文件

创建：

```text
config/plugins/qqbot_adapter/config.toml
```

写入最小配置：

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
require_mention = true
markdown_support = false
streaming = false

[http]
http2 = true
```

注意：

- AppID 和 AppSecret 必须属于同一个 QQ 机器人应用。
- 开发测试使用 `env = "sandbox"`。
- 当前只支持单分片，`shard_count` 必须为 `1`。
- 只做普通群聊和私聊时不用改 `intents`，仅安装 `qqbot_expand` 也不用改。需要接收入群申请或按钮回调时，见 [README 快速配置](../README.md#按需配置-intents)。
- 不要公开配置文件或将 AppSecret 写入日志、截图和公开仓库。

## 3. 启动 Neo-MoFox

按 Neo-MoFox 的正常方式启动程序。日志中依次出现以下内容，表示接入成功：

```text
QQ Bot 适配器正在启动...
QQ Bot access_token 获取成功，有效期 7200 秒
获取网关地址成功: wss://...
WebSocket 连接已建立
Ready! Bot: 我的机器人 (id=xxx)
QQ Bot 适配器已就绪
```

若出现 `等待 READY 超时`、Token 获取失败或持续重连，请查看 [故障排查](troubleshooting.md)。

## 4. 测试 C2C 私聊

在 QQ 中向机器人发送一条私聊消息：

```text
你好
```

默认配置已开启 C2C：

```toml
[features]
enable_c2c_message = true
```

C2C 事件未提供用户名，且没有手动映射或历史昵称时，Neo-MoFox 可能显示：

```text
QQ用户_12345678
```

这不会影响消息处理。可为此类事件配置备用昵称：

```toml
[features]
user_alias_map = [
  "用户 openid:自定义昵称",
]
```

用户 openid 可从已知用户记录中获取；入站调试日志只记录事件结构摘要。

## 5. 测试群聊

将机器人加入允许测试的群聊，然后发送：

```text
@机器人 你好
```

默认配置要求群消息必须 @机器人：

```toml
[features]
enable_group_message = true
require_mention = true
```

如需接收群内未 @ 机器人的普通消息，需要同时开启平台投递和 Adapter 本地放行：先在 QQ 群侧打开“接收所有消息”，再在 Neo-MoFox 配置中关闭 `require_mention`：

```toml
[features]
require_mention = false
```

QQ 侧开关是平台投递未 @ 群消息的必要条件，但不保证实际投递每一条消息；`require_mention = false` 只关闭 Adapter 对已收到群消息的本地 @ 门控。只改这一项不会让 QQ 开始推送未 @ 消息；平台开关也不会绕过 Adapter 的名单、封禁等过滤。公开群聊中放开两层限制可能显著增加消息量和模型调用量，请按需配合名单限制。

## 6. 限制可使用的群和用户

### 只允许指定群聊

```toml
[features]
group_list_type = "whitelist"
group_list = [
  "允许使用的 group_openid",
]
```

### 只允许指定私聊用户

```toml
[features]
private_list_type = "whitelist"
private_list = [
  "允许使用的 user_openid",
]
```

### 封禁指定用户

```toml
[features]
ban_user_id = [
  "需要封禁的用户 openid",
]
```

名单使用 QQ 官方提供的 openid，不是真实 QQ 号。名单为空时不执行过滤，包括空白名单。

## 7. 启用 Markdown 回复

确认机器人账号具备 QQ Markdown 能力后，修改：

```toml
[features]
markdown_support = true
```

启用后，普通文本回复改为：

```text
msg_type=2 + markdown.content
```

关闭时使用：

```text
msg_type=0 + content
```

如果启用后 QQ API 返回请求错误，先关闭该选项恢复普通文本，再检查机器人应用是否具有 Markdown 权限。

## 8. 关于流式回复

以下配置只开放 C2C 流式能力：

```toml
[features]
streaming = true
streaming_content_type = "markdown" # 或 text
streaming_update_interval_ms = 500
```

注意：

- 流式消息只支持 C2C 私聊；
- 流式正文格式由 `streaming_content_type` 独立控制，不要求开启普通消息的 `markdown_support`；
- `streaming = true` 不会自动把默认 AI 回复改为流式；
- 流式发送需要其他插件显式调用实验性的 `QQBotService.start_streaming()`；
- 回复用户消息时使用 `msg_id`，回复按钮等事件时使用 `event_id`，两者不能同时传入；
- 所有流式会话共享 QQ `/stream_messages` 的 50 QPS 保护。

普通用户如果没有配套插件，应保持：

```toml
streaming = false
```

## 9. 切换到正式环境

完成沙箱测试后：

1. 在 QQ 开放平台确认应用状态和消息事件权限；
2. 配置运行 Neo-MoFox 的服务器出口 IP 白名单；
3. 将配置改为：

```toml
[connection]
env = "production"
intents = 33554432
shard_count = 1
```

4. 重启 Neo-MoFox；
5. 确认日志重新出现 `Ready!` 和“适配器已就绪”。

若正式环境能获取 Token 但无法建立 Gateway 或发送消息，优先检查 IP 白名单、Intents 权限和应用状态。

## 10. 多个 QQ Adapter 同时接入

本 Adapter 使用统一的平台标识 `qq`。如果 Neo-MoFox 同时接入其他 QQ 账号或 QQ Adapter，请结合 `stream_adapter_affinity`，避免回复被路由到错误的 Adapter。

QQ openid 是各 Bot 视角下的标识，不应在不同 Bot 之间直接复用名单或主动发送目标。

## 11. 常用诊断开关

```toml
[features]
debug_log_raw_payload = true
debug_log_outbound_payload = true
```

- `debug_log_raw_payload`：记录入站事件类型和字段数量。
- `debug_log_outbound_payload`：以 debug 级别记录发往 QQ API 的请求结构摘要。

分享日志前，请先检查其他诊断中的运行标识等信息并脱敏。

## 下一步

- 更多配置组合：[常用配置指南](configuration.md)
- 消息类型和流式协议：[消息能力与协议](messaging.md)
- 常见错误：[故障排查](troubleshooting.md)
- 跨插件主动发送：[QQBot Service API](service-api.md)
