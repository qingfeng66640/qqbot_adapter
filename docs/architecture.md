# 架构说明

[返回 README](../README.md)

本页面向维护者，说明 QQBot Adapter 的模块边界、依赖方向和运行时生命周期。跨插件调用方式见 [Service API](service-api.md)。

## 设计边界

插件采用自定义传输层的 `BaseAdapter` 继承模式：

- QQ WebSocket 使用 OpCode Gateway 协议，不能由 `mofox_wire.WebSocketAdapterOptions` 直接管理；
- QQ REST API 用于文本、媒体和流式消息发送；
- Adapter 自行管理 Token、Gateway、HTTP client 和协议处理器的生命周期。

目录边界固定为：

- `plugin.py`：MoFox 装配入口；
- `services/`：供其他插件调用的公共边界；
- `src/`：Adapter 私有实现。

外部插件必须通过组件签名 `qqbot_adapter:service:qqbot` 获取 Service，不应直接导入 `src/`。旧版本根目录 Python 模块路径也不作为兼容 API。

## 目录与职责

```text
qqbot_adapter/
├── manifest.json
├── config.py
├── plugin.py
├── services/
│   └── qqbot_service.py
├── tests/                     # 核心协议与安全边界单元测试
├── tools/
│   └── package_release.py     # 排除 tests/tools 的构建发布包装器
└── src/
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

| 组件 | 职责 |
| --- | --- |
| `QQBotAdapterPlugin` | 注册 Adapter/Service，根据 `plugin.enabled` 决定组件是否加载，保存已就绪 Adapter 的公共引用 |
| `QQBotAdapter` | 创建和清理共享资源，连接 Gateway，将入站事件送入 Core，将 Core 回复交给出站处理器 |
| `QQBotService` | 校验跨插件调用参数，暴露主动消息、已知用户、状态和实验性流式能力 |
| `TokenManager` | 获取、缓存和提前刷新 access_token |
| `GatewayConnection` | 获取 WSS 地址，完成 Hello/Identify/Resume、心跳、Dispatch、Intents 降级和重连 |
| `MessageHandler` | 将 QQ 消息 Dispatch 转换为 `MessageEnvelope`，执行名单门控、附件转换和昵称解析，并将 Interaction 发布到 EventBus |
| `SendHandler` | 将 `MessageEnvelope` 或 Service 请求转换为 QQ REST API，处理文本、Markdown、媒体、被动回复、网络重试和共享流式限流 |
| `StreamingController` | 管理一个 C2C 流式会话的状态机、来源 ID、replace 前缀、节流、序号、错误和可重试 DONE |
| `known_users` | 使用框架 `storage_api` 持久化与 Bot 交互过的用户 |
| `ssrf_guard` | 校验入站附件下载和出站远程媒体 URL |
| `chunked_upload` | 实现本地大文件哈希、分片上传与完成协议；当前不是公共 Service 契约 |

## 依赖方向

```text
plugin.py
  ├─→ services/
  └─→ src/

services/
  └─→ src/ 中的内部能力

src/handlers/
  ├─→ src/messaging/
  ├─→ src/known_users.py
  └─→ src/ssrf_guard.py
```

约束：

1. `src/` 不反向导入 `plugin.py` 或依赖装配入口的具体实现；
2. `services/` 通过 Plugin/Adapter 的公共属性访问运行时组件，不读取 Adapter 私有字段；
3. 外部插件只依赖 Service 签名和文档化的方法；
4. 新增公共能力时，先定义 Service 参数、返回值和失败语义，再由 `src/` 提供实现；
5. 仅供 Adapter 内部使用的协议对象不应从包根目录重新导出。

`QQBotService.start_streaming()` 当前返回私有 `StreamingController`，是已知的实验性边界例外。文档不将该类型视为稳定兼容承诺。

## 启动生命周期

`QQBotAdapter.on_adapter_loaded()` 的顺序：

1. 检查 Plugin 和配置是否存在；
2. 校验 AppID 和 AppSecret；
3. 根据 `[http]` 创建共享 `httpx.AsyncClient`；
4. 创建并启动 `TokenManager`，获取首个 Token；
5. 创建 `SendHandler` 与 `MessageHandler`；
6. 创建 `GatewayConnection`，注入共享 Token provider 和 HTTP client；
7. 注册 Dispatch 回调；
8. 通过框架 `task_manager` 启动 Gateway 顶层任务；
9. 最多等待 30 秒接收 READY；
10. READY 成功后调用 `plugin.bind_adapter(self)`，Service 才能取得该 Adapter。

Plugin 根实例维护运行代次、启动租约与共享停止操作；启动租约覆盖 `BaseAdapter.start()` 的路由注册和健康任务创建。Token 获取、组件构造或等待 READY 期间发生失败或取消时，加载操作先归还租约，再等待共享停止结果；READY 等待会被停止请求唤醒。重复加载同一运行实例会明确报错，关闭失败则保留失败结果和残留资源句柄，不能自动复活。

停止分为资源关闭与任务退栈两阶段。活跃 Dispatch 链内的停止调用只等待资源屏障，以解除 listener 自等待；外部停止调用等待 Gateway、listener 和健康任务退出后才返回。调用方取消不打断共享清理，完成后再传播取消。旧 Adapter 的迟到卸载及旧 Gateway 的终态回调按 owner、epoch 和 generation 隔离。生命周期锁不跨 READY、事件派发或异步 finalizer 等待。

Gateway 每轮重连前收束上一轮连接资源，正常瞬断保留 Resume/Identify、退避及重试边界。致命关闭、权限降级耗尽、重试耗尽和显式停止会锁存本代终态；健康检查和公开重连入口均尊重闩锁，完整停止再启动才开启新运行代次。框架 AdapterManager 的并发实例映射及状态写回竞态仍需框架层处理，不能据此宣称并发 Manager stop/start 安全。

Token 响应必须包含非空字符串 `access_token` 和正整数秒数 `expires_in`（兼容十进制字符串）；畸形响应不会覆盖旧缓存。短有效期响应使用有界等待，避免连续刷新热循环；停止会回收已结束的刷新任务句柄，且不关闭由 Adapter 管理的共享客户端。

共享 HTTP client 被 TokenManager、Gateway、入站附件、出站消息、流式控制器和分片上传复用，避免每个组件重复创建连接池。每个 `SendHandler` 还持有一个共享 `StreamMessagesRateLimiter`，其创建的所有 Controller 共用该实例，对 `/stream_messages` 实施 50 QPS 保护；普通消息和 `input_notify` 不经过该限流器。

## 入站数据流

```text
GatewayConnection._handle_dispatch()
  → QQBotAdapter.on_platform_message()
  → QQBotAdapter.from_platform_message()
  → MessageHandler.convert()
  → BaseAdapter 将 MessageEnvelope 发送给 CoreSink
```

Gateway 对 READY 和 RESUMED 自行更新连接状态，不把它们作为业务消息交给 Handler。其他 Dispatch 事件经回调包装成包含 `t`、`d`、`s` 的原始字典。

`MessageHandler` 将 QQ openid 写入 `MessageEnvelope` 的用户/群信息，并在 metadata 中保留原始事件 ID、事件类型、目标 openid 和时间戳，供出站被动回复使用。

对于群消息，Handler 还会将平台确认的 @Bot 结论写入 `message_info.extra.bot_was_mentioned`。Core 的现有转换器会把它透传为 `Message.extra["bot_was_mentioned"]`，无需改变稳定账号身份 `ChatStream.bot_id`。`GROUP_AT_MESSAGE_CREATE` 直接视为 @Bot；普通群事件仅在平台提供 `mentions[*].is_you=true` 时视为 @Bot。

对于 `GROUP_JOIN_REQUEST`，Handler 校验群、申请和成员 OpenID 后，发布 `qqbot_adapter.group_join_request`，并通过 `raw_event` 深拷贝保留验证问答、风险提示和平台自动审批信息。它不生成 `MessageEnvelope`，也不调用审批 API；审批由受信业务插件通过 `qqbot_expand` 的群管理 Service 执行。

### Interaction 事件桥接

```text
INTERACTION_CREATE
  → MessageHandler 标准化基础字段
  → EventBus: qqbot_adapter.interaction_create
  → 扩展插件处理、ACK 或使用 event_id 回复
```

Interaction 不生成 `MessageEnvelope`，因此不会触发默认 Chatter。事件参数使用固定顶层 key，并通过 `raw_event` 深拷贝保留官方异构 payload。Adapter 不依赖具体消费者，也不执行 fallback ACK；没有订阅者时仍发布事件并记录“不会自动 ACK”的明确日志，事件处理到此结束。ACK 继续由 `qqbot_expand` 负责唯一处理，本次出站时效与域名调整不改变该边界。

启用该链路要求 `connection.intents` 包含 `INTERACTION (1 << 26)`；同时接收群聊/C2C 消息时可配置组合值 `100663296`。

## 出站数据流

### Core 回复

```text
Core
  → QQBotAdapter._send_platform_message()
  → SendHandler.send()
  → 文本/Markdown发送 + 逐个富媒体发送
  → QQ REST API
```

`SendHandler` 根据 `MessageEnvelope` 的 `group_info` / `user_info` 和 QQ metadata 确定目标。文本先发送，之后逐个处理受支持的富媒体段。群聊正文渲染会按原顺序将结构化 `at` 段转换为 `<qqbot-at-user id="OPENID" />`；普通文本和 Markdown 共用该转换，C2C 则忽略 `at` 段。

被动回复资格不是 Envelope 级固定结果：C2C 按 60 分钟/4 次、群聊按 5 分钟/5 次处理，每个文本或媒体最终 `/messages` 请求都会在发送前即时检查。媒体 `/files` 上传不携带 `msg_id`，上传完成后会重新检查；只有成功且实际携带 `msg_id` 的最终消息请求才计数。主动消息不进入这套时效和次数判断。

### Service 主动调用

```text
其他插件
  → service_api.get_service("qqbot_adapter:service:qqbot")
  → QQBotService 参数校验
  → QQBotAdapter.send_handler 公共属性
  → SendHandler
  → QQ REST API
```

Service 不持有 SendHandler 的长期缓存，每次调用都从当前已绑定 Adapter 获取，避免 Adapter 卸载后继续使用旧资源。

## Gateway 会话与重连

`GatewayConnection` 内部维护：

- WebSocket 与运行状态；
- 心跳任务和监听任务；
- `session_id` 与最近的 Dispatch 序列号；
- READY Event 与 Bot 用户信息；
- 当前 Intents 和降级历史。

连接收到 Hello 后：

- 已有 `session_id` 和序列号时发送 Resume；
- 否则发送 Identify；
- 随后启动带首包随机抖动的心跳任务。

监听循环退出后，顶层 `start()` 按指数退避和随机抖动重连。OpCode 9 在已有会话时清除会话并重新 Identify；首次鉴权失败时逐位降低 Intents。

Adapter 的手动 `reconnect()` 使用 `_reconnect_lock` 串行化：停止旧 Gateway、取消并等待旧顶层任务、复用当前 TokenManager 和 HTTP client 创建新 Gateway，再等待 READY。

当前只维护一个 `GatewayConnection` 和一个顶层任务，因此配置固定为单分片。

## 卸载生命周期

`QQBotAdapter.on_adapter_unloaded()` 按以下顺序清理：

1. 停止 Gateway；
2. 取消并等待 Gateway 顶层任务；
3. 停止 TokenManager 的刷新任务；
4. 关闭共享 HTTP client；
5. 在 `finally` 中通过 `plugin.unbind_adapter(self)` 解除绑定；
6. 清空 Gateway、TaskInfo、TokenManager、Handler 和 HTTP client 引用。

`unbind_adapter()` 只在 Plugin 当前绑定的正是该实例时清除引用，避免旧 Adapter 的迟到卸载误伤新实例。

## 测试与打包边界

`tests/` 覆盖 Gateway、TokenManager、入站/出站消息、StreamingController、SSRF 和公共 Service。测试中的 QQ HTTP、WebSocket 和 DNS 均使用 mock，不读取真实凭证或访问外网。

MPDT 0.6.0 默认会递归打包 `tests/`，因此维护者构建或发布时应使用：

```bash
python tools/package_release.py build
python tools/package_release.py publish --owner <owner> --repo <repo>
```

包装器会在调用 MPDT 期间临时排除 `tests/`、`tools/` 与 `pytest.ini`，并在正常或异常退出后恢复 MPDT 的全局排除集合。直接运行裸 `mpdt plugin build` 或 `mpdt market package-update` 会把测试源码装入 `.mfp`，不应作为本插件的发布路径。

## 公共能力扩展原则

增加跨插件能力时：

1. 在 `services/qqbot_service.py` 定义稳定的输入和返回契约；
2. 在 Service 边界校验外部输入；
3. 通过 Adapter 公共属性或稳定内部接口调用 `src/`；
4. 不把 Token、HTTP client、Gateway WebSocket 等资源直接交给外部插件；
5. 同步更新 [Service API](service-api.md)；
6. 若能力涉及消息格式，同步更新 [消息能力与协议](messaging.md)；
7. 若新增用户可见配置，同步更新 [常用配置指南](configuration.md)。

内部实现可在 `src/` 中调整，但不能静默改变已文档化的 Service 参数、返回结构或失败语义。
