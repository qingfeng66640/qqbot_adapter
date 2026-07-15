# QQBot Adapter - QQ Bot 适配器

对接腾讯 QQ 官方机器人（小龙虾 Bot），使用 AppID + AppSecret 认证，通过 WebSocket OpCode 网关接收消息，通过 REST API 发送消息。

## 声明

腾讯 QQ 官方机器人禁止接入AIGC功能，该插件只是用于学习用途，作者不提倡用户进行AIGC的接入，否则导致的后果由用户承担

## 架构设计

本插件采用完全自定义传输层的 **BaseAdapter 继承模式**，不依赖 mofox_wire 的自动 WebSocket 管理，自行实现 QQ 官方 OpCode 网关协议。

### 核心组件

| 层级/文件 | 职责 |
| --- | --- |
| `plugin.py` | MoFox 装配入口：注册 Adapter/Service，管理共享 HTTP client 与组件生命周期 |
| `config.py` | 5-section 配置定义（plugin/bot/connection/features/http） |
| `services/qqbot_service.py` | 稳定的跨插件公共接口：主动消息、流式会话、已知用户与运行状态 |
| `src/gateway.py` | QQ WebSocket OpCode 网关传输，含握手、心跳、断线恢复与 intents 降级 |
| `src/token_manager.py` | access_token 获取、缓存与后台定时刷新 |
| `src/handlers/inbound.py` | QQ Dispatch 事件 → `MessageEnvelope`，处理附件、用户记录与交互 ACK |
| `src/handlers/outbound.py` | `MessageEnvelope`/Service 请求 → QQ REST API，处理回复、媒体、重试与限流 |
| `src/messaging/streaming.py` | C2C 流式消息会话状态机与更新节流 |
| `src/messaging/chunked_upload.py` | 大文件哈希、分片上传协议与进度模型 |
| `src/known_users.py` | 已知用户内部持久化与跨场景昵称解析 |
| `src/ssrf_guard.py` | 入站附件和出站远程媒体共用的 SSRF 防护 |

`services/` 是供其他插件通过 ServiceManager 调用的稳定组件边界；`src/` 是 Adapter 私有实现。跨插件调用必须通过组件签名 `qqbot_adapter:service:qqbot` 获取 Service，不应直接导入 `src/` 下的类或函数。

### 重构说明

本次重构只调整插件内部模块边界，不改变组件签名、配置文件结构或 QQ 协议行为：

- 根目录仅保留插件清单、配置和装配入口，避免生命周期代码与协议实现混杂。
- `services/` 承载跨插件可调用的公共能力；Service 名称仍为 `qqbot`。
- `src/handlers/` 按消息方向拆分入站转换与出站发送。
- `src/messaging/` 集中流式会话和大文件分片上传等消息协议实现。
- `src/gateway.py` 与 `src/token_manager.py` 分别负责网关连接和认证生命周期。
- 原根目录 Python 模块路径不再作为兼容 API；外部插件应通过 ServiceManager 调用，不能依赖适配器内部文件位置。

依赖方向保持单向：`plugin.py → services/ 与 src/`，`services/ → src/`，`src/handlers/ → src/messaging/ 与内部基础模块`。私有实现不会反向依赖插件装配入口。

## 项目结构

```text
qqbot_adapter/
├── __init__.py
├── manifest.json
├── config.py
├── plugin.py                  # MoFox 组件注册与依赖装配
├── services/
│   ├── __init__.py
│   └── qqbot_service.py       # 跨插件公共 Service
└── src/
    ├── __init__.py
    ├── gateway.py             # WebSocket 网关传输
    ├── token_manager.py       # Token 生命周期
    ├── known_users.py         # 内部用户存储
    ├── ssrf_guard.py          # 网络安全校验
    ├── handlers/
    │   ├── __init__.py
    │   ├── inbound.py         # QQ 事件入站转换
    │   └── outbound.py        # QQ REST 出站发送
    └── messaging/
        ├── __init__.py
        ├── streaming.py       # 流式消息协议
        └── chunked_upload.py  # 大文件分片上传
```

## 快速开始

### 1. 获取凭证

前往 [QQ 开放平台](https://q.qq.com/) 创建机器人应用，获取：

- **AppID**: 应用 ID
- **AppSecret**: 应用密钥

插件仅使用配置中的 AppSecret 完成认证，不会额外创建明文凭证备份。旧版本若曾生成 `data/credentials/*.json`，请在确认不再需要后手动安全删除。

### 2. 创建配置文件

在 `config/plugins/qqbot_adapter/` 下创建 `config.toml`：

```toml
[bot]
app_id = "你的AppID"
app_secret = "你的AppSecret"
bot_name = "我的机器人"

[connection]
env = "sandbox"           # sandbox(沙箱，无需IP白名单) / production(正式)
intents = 33554432        # 33554432 = GROUP_AND_C2C_EVENT（群聊@+单聊）
shard_count = 1          # 当前仅支持单分片，固定为 1

[features]
enable_group_message = true
enable_c2c_message = true
markdown_support = false                # 开启后普通文本以 QQ Markdown(type=2) 发送
streaming_update_interval_ms = 500       # 流式每段/每次更新间隔（毫秒），不是逐字间隔
enable_passive_reply_probability = false # 开启后按概率决定是否使用 msg_id 被动回复
passive_reply_rate = 1.0                 # 被动回复概率（0.0-1.0）

[http]
http2 = true              # 启用 HTTP/2（需 h2 包，框架自动安装）

[plugin]
enabled = true           # 关闭后 Adapter 与 Service 均不注册
```

### 3. 启动

插件随 Neo-MoFox 自动加载，日志中看到以下输出即表示成功：

```
QQ Bot 适配器正在启动...
QQ Bot access_token 获取成功，有效期 7200 秒
获取网关地址成功: wss://...
Ready! Bot: 我的机器人 (id=xxx)
QQ Bot 适配器已就绪
```

## 配置详解

### [bot] - Bot 身份配置

| 参数         | 类型   | 说明                         |
| ------------ | ------ | ---------------------------- |
| `app_id`     | string | QQ 开放平台 AppID            |
| `app_secret` | string | QQ 开放平台 AppSecret        |
| `bot_name`   | string | Bot 显示名称（默认 "QQBot"） |

### [connection] - 连接配置

| 参数                     | 类型   | 默认值      | 说明                                   |
| ------------------------ | ------ | ----------- | -------------------------------------- |
| `env`                    | string | `"sandbox"` | 环境：sandbox(沙箱) / production(正式) |
| `intents`                | int    | `33554432`  | 事件订阅位掩码                         |
| `shard_count`            | int    | `1`         | 当前仅支持单分片，固定为 1              |
| `reconnect_interval`     | float  | `5.0`       | 基础重连间隔（秒），实际使用指数退避   |
| `max_reconnect_attempts` | int    | `0`         | 最大重连次数（0=无限）                 |

> **Intents 说明**:
>
> - `33554432` = GROUP_AND_C2C_EVENT（群聊@消息 + 单聊消息）
> - 鉴权失败时插件会自动逐级降级 intents 探测实际权限

### [features] - 功能特性配置

#### 群聊/私聊黑白名单

```toml
[features]
# 群聊黑名单模式：屏蔽列表中的群聊
group_list_type = "blacklist"
group_list = ["群openid1", "群openid2"]

# 私聊白名单模式：只接收列表中用户的消息
private_list_type = "whitelist"
private_list = ["用户openid1"]

# 全局封禁：这些用户的所有消息都会被忽略
ban_user_id = ["违规用户openid"]
```

| 参数                      | 类型   | 默认值        | 说明                                        |
| ------------------------- | ------ | ------------- | ------------------------------------------- |
| `group_list_type`         | string | `"blacklist"` | 群聊过滤模式                                |
| `group_list`              | list   | `[]`          | 群聊 openid 列表                            |
| `private_list_type`       | string | `"blacklist"` | 私聊过滤模式                                |
| `private_list`            | list   | `[]`          | 用户 openid 列表                            |
| `ban_user_id`             | list   | `[]`          | 全局封禁用户 openid                         |
| `enable_group_message`    | bool   | `true`        | 启用群聊消息                                |
| `enable_c2c_message`      | bool   | `true`        | 启用单聊消息                                |
| `debug_log_raw_payload`   | bool   | `false`       | 调试：打印原始 payload                      |
| `require_mention`         | bool   | `true`        | 群聊是否需要 @机器人才响应                  |
| `ignore_other_mentions`   | bool   | `false`       | @了其他用户（非bot）时是否丢弃              |
| `streaming`               | bool   | `false`       | 启用流式消息（仅 C2C，需手动触发；流式只能使用 Markdown 格式） |
| `streaming_update_interval_ms` | int | `500`    | 流式每段/每次更新间隔（毫秒），不是逐字间隔    |
| `markdown_support`        | bool   | `false`       | 普通文本是否以 QQ Markdown(type=2) 发送；关闭时流式会降级普通发送 |
| `enable_passive_reply_probability` | bool | `false` | 是否按概率决定使用 `msg_id` 被动回复        |
| `passive_reply_rate`      | float  | `1.0`         | 被动回复概率（0.0-1.0）                    |
| `user_alias_map`          | list   | `[]`          | 手动用户名映射，格式 `openid:昵称`          |

#### 用户名映射

QQ 官方 C2C 事件不返回 `username`，私聊消息默认显示 `QQ用户_{openid前8位}`。可通过两种方式改善：

```toml
[features]
# 手动映射（优先级最高）
user_alias_map = ["0D0C972A218610FF683F81FAEE647A2F:qf"]
```

查找优先级：手动映射 > 群聊学习（自动存储群聊中收到的 username）> 前 8 位 openid 兜底。

#### 常见场景配置

**个人机器人**（只服务特定群和用户）：

```toml
group_list_type = "whitelist"
private_list_type = "whitelist"
group_list = ["自己的群openid"]
private_list = ["自己的openid"]
```

**群管机器人**（屏蔽捣乱用户）：

```toml
ban_user_id = ["捣乱用户openid1", "捣乱用户openid2"]
```

**公开服务**（无限制）：

```toml
group_list_type = "blacklist"
private_list_type = "blacklist"
# 名单留空即可
```

### [http] - HTTP 客户端配置

各组件（TokenManager / SendHandler / MessageHandler / GatewayConnection / StreamingController / chunked_upload）共享同一组连接池参数。

| 参数                       | 类型   | 默认值  | 说明                                                  |
| -------------------------- | ------ | ------- | ----------------------------------------------------- |
| `max_keepalive_connections`| int    | `20`    | 保持的空闲连接数上限                                  |
| `max_connections`          | int    | `50`    | 总连接数上限（含活跃与空闲）                          |
| `keepalive_expiry`         | float  | `30.0`  | 空闲连接保活时间（秒）                                |
| `connect_timeout`          | float  | `10.0`  | 连接建立超时（秒）                                    |
| `request_timeout`          | float  | `30.0`  | 默认请求超时（秒），部分长操作会单独覆盖              |
| `http2`                    | bool   | `true`  | 启用 HTTP/2（需 h2 包，框架 deps_installer 自动安装）  |

### 被动回复机制

收到消息 5 分钟内回复时，默认自动使用被动回复（带上 `msg_id`），绕过主动消息限频。超时后降级为主动消息发送。开启 `enable_passive_reply_probability` 后，会按 `passive_reply_rate` 决定是否使用被动回复，未命中概率时降级为主动消息。普通文本、Markdown 和富媒体发送都会附带 `msg_seq`。

### Markdown 与流式发送

普通非流式文本按 `markdown_support` 切换：关闭时使用 `msg_type=0 + content`，开启时使用 `msg_type=2 + markdown.content`。QQ 流式接口 `/stream_messages` 不使用 `msg_type=2`，而是固定使用 `content_type="markdown"`；因此启用流式时必须同时开启 `markdown_support`，否则适配器会跳过流式并降级为普通文本发送。`streaming_update_interval_ms` 控制每段/每次流式更新刷新的最小间隔，不是每个字的间隔。输入状态保持 `msg_type=6`，富媒体保持 `msg_type=7`。

## 协议支持

完整实现 QQ Bot OpCode 网关协议：

| OpCode | 名称            | 说明                                         |
| ------ | --------------- | -------------------------------------------- |
| 10     | Hello           | 握手，获取心跳间隔                           |
| 2      | Identify        | 认证，携带 token + intents                   |
| 0      | Dispatch        | 事件分发（READY / 消息事件等）               |
| 1      | Heartbeat       | 心跳发送                                     |
| 11     | Heartbeat ACK   | 心跳确认                                     |
| 6      | Resume          | 断线恢复（保留 session）                     |
| 7      | Reconnect       | 服务端要求重连                               |
| 9      | Invalid Session | 会话无效（触发 intents 降级或重新 Identify） |

## 特性

- **intents 自动降级**: 鉴权失败时按优先级逐位移除 intents，自动探测机器人实际权限
- **指数退避重连**: `min(30s, reconnect_interval × 2^min(attempt-1,5)) + random(0, reconnect_interval/2)` 防惊群
- **Token 自动刷新**: 过期前 60 秒自动获取新 token，利用新旧 token 共存窗口无间断运行
- **共享 HTTP 客户端**: 所有组件复用同一 `httpx.AsyncClient`，启用 keep-alive + HTTP/2
- **/gateway fallback**: 优先调用 /gateway 接口获取 WSS 地址，失败时降级到硬编码地址
- **被动回复优先**: 5 分钟窗口内使用被动回复，绕过主动消息限频；可配置概率模式
- **Markdown 消息开关**: 可将普通文本改为 QQ Markdown(type=2) 消息体发送
- **msg_seq**: 普通文本、Markdown 与富媒体发送均附带发送序号
- **黑白名单过滤**: 支持群聊/私聊黑白名单和全局封禁列表
- **私聊用户名映射**: 手动配置 + 群聊学习 + 前 8 位兜底
- **SSRF 防护**: 下载附件前校验 URL，阻止访问内网 IP

## 注意事项

1. **沙箱环境**: 开发测试时建议使用 `env = "sandbox"`，无需配置 IP 白名单
2. **正式环境**: 上线前需在 QQ 开放平台配置服务器 IP 白名单，并将 `env` 改为 `"production"`
3. **Intents 权限**: 需要在 QQ 开放平台中订阅对应的事件权限，否则 WebSocket 鉴权会失败
4. **platform 标识**: 本适配器使用 `"qq"` 作为平台标识；变更后会生成新的会话 `stream_id`，不会自动迁移既有 `"qqbot"` 会话历史
5. **多 QQ 账号接入**: 如果需要与其他 QQ 账号共同接入 MoFox，请结合适配器亲和插件 `stream_adapter_affinity` 一起使用
6. **用户 ID**: QQ 官方不返回真实 QQ 号，使用 `user_openid`/`member_openid`（每个 Bot 看到的 ID 不同）
7. **主动消息**: QQ 官方关闭了无限制主动回复，降级为 5 分钟窗口被动回复

## 依赖

- Python >= 3.11
- `websockets>=12.0` - WebSocket 客户端
- `httpx[http2]>=0.24.0` - HTTP 客户端（Token 获取 + REST API 调用，含 HTTP/2 支持）
- `h2>=4.0.0` - HTTP/2 协议实现（http2=true 时必需）

---

**作者**: qf  
**版本**: 1.5.1
**许可证**: GPL-3.0
