# 第三方许可声明

本插件自有部分采用 [AGPL-3.0-only](LICENSE)。来自 [Tencent Connect `openclaw-qqbot`](https://github.com/tencent-connect/openclaw-qqbot/tree/7ceb7f0913d15417c5a74d82442a672ef0382c64) 的上游实现部分继续适用 MIT，原版权和许可不变。以下列出可核对的来源；这不表示整个本地文件均来自上游。

| 本插件文件 | 上游对应文件 |
| --- | --- |
| `src/known_users.py` | `src/known-users.ts`、`src/proactive.ts` |
| `src/handlers/inbound.py` | `src/message-gating.ts`（`resolveGroupMessageGate`） |
| `src/ssrf_guard.py` | `src/utils/ssrf-guard.ts` |
| `src/messaging/streaming.py` | `src/streaming.ts`（最初引入时的参考来源） |

[上游 `LICENSE` 原文](https://github.com/tencent-connect/openclaw-qqbot/blob/7ceb7f0913d15417c5a74d82442a672ef0382c64/LICENSE)：

```text
MIT License

Copyright (c) 2026 sliverp
Copyright (c) 2026 Tencent Connect

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```
