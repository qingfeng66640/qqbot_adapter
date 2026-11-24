# QQBot Service API

[返回 README](../README.md)

`QQBotService` 是其他插件调用 QQBot Adapter 的公共边界。外部插件应通过 Service API 获取实例，不应直接导入 `qqbot_adapter.src` 下的类或函数。

## 获取 Service

组件签名：

```text
qqbot_adapter:service:qqbot
```

最小主动文本示例：

```python
from src.app.plugin_system.api.service_api import get_service

service = get_service("qqbot_adapter:service:qqbot")
if service is None:
    raise RuntimeError("QQBot Service 未注册，请检查插件是否启用并已加载")

result = await service.send_proactive_text(
    target_type="user",
    target_id="用户 openid",
    text="你好",
)
if not result["success"]:
    raise RuntimeError(result["error"])
```

`get_service()` 返回 `BaseService | None`。插件被禁用、尚未加载或组件未注册时会返回 `None`。所有 QQBot Service 方法均为异步方法。

## 接口一览

| 方法 | 用途 | 返回值 |
| --- | --- | --- |
| `list_known_users(user_type=None, limit=0)` | 列出已知用户 | `list[dict]` |
| `get_known_user(user_type, openid)` | 查询指定用户 | `dict | None` |
| `get_known_users_stats()` | 获取用户数量统计 | `dict[str, int]` |
| `remove_known_user(user_type, openid)` | 删除指定记录 | `bool` |
| `send_proactive_text(target_type, target_id, text)` | 主动发送文本或 Markdown | `dict` |
| `send_proactive_image(target_type, target_id, image_data)` | 主动发送图片 | `dict` |
| `start_streaming(user_openid, initial_text, event_id="", msg_id="")` | 启动实验性 C2C 流式会话 | `dict` |
| `get_status()` | 查询 Adapter 运行状态 | `dict` |
| `wait_until_ready(timeout=...)` | 有界等待 Adapter 启动就绪 | `bool` |

### 等待 Adapter 就绪

插件依赖只保证加载顺序，不保证 Adapter 的网关已就绪。依赖方可在**自己的后台任务**中调用 `await service.wait_until_ready(timeout=60.0)`，不要在阻塞框架插件加载的钩子里等待。

- `timeout` 是非负有限秒数，`0` 表示立即检查。超时、启动失败、停止或旧运行代次返回 `False`；调用方取消会继续传播。
- 返回 `True` 表示当前 Adapter 已收到网关 `READY`、发送处理器可用，且框架已登记该活跃实例。该结果不承诺后续连接一直可用，也不发起或重试 QQ 请求。

## 已知用户

适配器在收到 C2C 或群聊消息时，通过框架 `storage_api` 保存已知用户。当前 Adapter 的 `account_id` 固定为 `default`。

典型记录结构：

```python
{
    "account_id": "default",
    "type": "c2c",           # 或 "group"
    "openid": "...",
    "nickname": "...",
    "first_seen": 1720000000.0,
    "last_seen": 1720000100.0,
    # 群聊学习到的记录还包含：
    "group_openid": "...",
}
```

### `list_known_users()`

```python
await service.list_known_users(user_type=None, limit=0)
```

- `user_type`：`None`、`"c2c"` 或 `"group"`。
- `limit`：非负整数；`0` 表示不限制。
- 结果按 `last_seen` 降序排列。
- 非法 `user_type` 或 `limit` 会抛出 `ValueError`；`bool` 不作为合法整数接受。

### `get_known_user()`

```python
await service.get_known_user(user_type="c2c", openid="用户 openid")
```

- `user_type` 只接受 `"c2c"` 或 `"group"`。
- `openid` 不能为空白字符串。
- 未找到时返回 `None`。
- 非法参数抛出 `ValueError`。

### `get_known_users_stats()`

```python
await service.get_known_users_stats()
```

返回：

```python
{"total": 3, "c2c": 2, "group": 1}
```

### `remove_known_user()`

```python
await service.remove_known_user(user_type="c2c", openid="用户 openid")
```

- 删除成功返回 `True`，记录不存在返回 `False`。
- 参数规则与 `get_known_user()` 相同，非法参数抛出 `ValueError`。
- 删除只影响 Adapter 的已知用户记录，不会删除 Neo-MoFox 会话历史或 QQ 平台数据。

## 主动发送

主动发送不携带入站消息的 `msg_id`，受 QQ 平台的主动消息权限和限额约束。

### 统一结果契约

成功：

```python
{"success": True, "message_id": "QQ 返回的消息 ID"}
```

失败：

```python
{"success": False, "error": "粗粒度错误信息"}
```

发送方法不会把 QQ API 的完整内部错误直接暴露给调用方；详细错误写入日志。常见 `error` 包括参数错误、`SendHandler 未初始化`、Token、限频、超时、网络或发送失败。

### `send_proactive_text()`

```python
await service.send_proactive_text(
    target_type="group",
    target_id="群 openid",
    text="通知内容",
)
```

- `target_type`：`"user"` 或 `"group"`。
- `target_id` 和 `text` 必须是非空字符串。
- `features.markdown_support=true` 时使用 Markdown `msg_type=2`；否则使用普通文本 `msg_type=0`。
- 参数非法时返回 `success=False`，不抛 `ValueError`。

### `send_proactive_image()`

```python
await service.send_proactive_image(
    target_type="user",
    target_id="用户 openid",
    image_data="https://example.com/image.png",
)
```

- `image_data` 接受公网 HTTP(S) URL 或 base64 字符串。
- URL 会经过 SSRF 检查；不安全目标返回失败。
- 图片先上传，再以 `msg_type=7` 发送。
- 参数非法时返回 `success=False`。

## 实验性流式接口

> `start_streaming()` 返回的 Controller 来源于 `src/messaging/streaming.py`，属于 Adapter 私有实现。该对象暂不承诺跨版本兼容，调用方应固定兼容的插件版本，并准备在升级时调整调用代码。

### `start_streaming()`

回复普通用户消息时只传 `msg_id`：

```python
result = await service.start_streaming(
    user_openid="用户 openid",
    initial_text="正在生成……",
    msg_id="原始消息 ID",
)
```

回复按钮等事件时只传 `event_id`。两个字段不能同时提供；都不提供时会尝试受 QQ 主动消息权限与限额约束的主动流式。

返回结构：

```python
{
    "success": True,
    "controller": controller,
    "error": None,
}
```

失败时 `controller` 为 `None`。参数错误的 `error` 为字符串；QQ 流式首片失败时为结构化字典，包含 `operation`、`code`、`message`、`retryable` 和 `status_code`。

前置条件：

- 只支持 C2C 私聊；
- `features.streaming=true`；
- `user_openid` 和 `initial_text` 不能为空；
- `event_id` 与 `msg_id` 必须是互斥的字符串；
- `SendHandler` 已初始化且 QQ 流式首片返回有效 `id`。

流式格式由 `features.streaming_content_type` 独立选择 `text` 或 `markdown`，不要求开启普通消息的 `markdown_support`。成功后 Controller 当前提供：

- `await controller.update(full_text) -> bool`：提交最新完整文本；立即发送时返回实际结果，节流排队时返回 `True`；
- `await controller.end(final_text=None) -> bool`：发送 DONE；无参数时使用最新待发送或最后成功全文，失败后只能以首次终结时锁定的相同正文重试；
- `controller.state`：`new`、`streaming`、`finalizing` 或 `done`；
- `controller.is_done`：DONE 是否已经成功；
- `controller.last_error`：最近一次致命操作的结构化错误；
- `controller.sent_chunks`：已成功发送的分片数；
- `controller.input_notify_sent`、`input_notify_ref_idx`、`input_notify_error`：尽力发送的输入状态结果。

所有 Controller 共享 `/stream_messages` 50 QPS 保护。`input_notify` 不经过该限流器。不要直接从 `qqbot_adapter.src` 导入或自行构造 Controller。若不接受实验性接口，请使用 `send_proactive_text()` 等稳定 Service 方法。

## 状态查询

### `get_status()`

Adapter 可用时返回：

```python
{
    "connected": True,
    "bot_id": "READY 事件中的 Bot 用户 ID",
    "bot_name": "READY 事件中的用户名",
    "platform": "qq",
    "env": "sandbox",
}
```

Adapter 尚未绑定时返回：

```python
{"connected": False, "error": "适配器未初始化"}
```

`connected` 表示 Gateway 已连接且 READY/RESUMED 状态有效，不代表所有 QQ REST API 请求必然成功。
