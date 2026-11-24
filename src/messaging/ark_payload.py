"""将不可信的入站 ARKData 限定为有界元数据，不解析出站卡片或下载 URL。

限制是 Adapter 的保留预算，而非 QQ 协议字段上限：类型 64、名称 128、
提示 256、每个 fields 字符串 1024 字符；整体至多 8 KiB ASCII 转义 JSON。
仅保留根对象和 fields 两层对象、十二个文档字段的字符串值，不递归展开
对象或数组（包括未明确结构的 tags 数组），也不保存完整网关 payload。
所有保留内容及 URL 仍是不可信用户数据，不能视为指令或已审核资源。
"""
from __future__ import annotations

import json
from typing import Any


MAX_ARK_TYPE_LENGTH = 64
MAX_ARK_NAME_LENGTH = 128
MAX_ARK_PROMPT_LENGTH = 256
MAX_ARK_FIELD_LENGTH = 1024
MAX_ARK_JSON_BYTES = 8192
MAX_ARK_SUMMARY_LENGTH = 160

# ARKData.fields 文档明确列出的键；预算不足时优先保留前面的展示文本。
# 逐项读取白名单而非遍历输入，工作量不随未知字段数量或嵌套深度增长。
_ARK_FIELD_NAMES = (
    "title", "desc", "tag", "tags", "source", "nickname", "address",
    "jump_url", "preview", "source_logo", "tag_icon", "avatar",
)


def _bounded_text(value: object, limit: int) -> str:
    """只接受字符串，先截断再清理空白，避免扫描或转换无界输入。"""
    return value[:limit].strip() if isinstance(value, str) else ""


def normalize_ark_data(raw: object) -> dict[str, Any] | None:
    """提取 d.ark_data 的白名单字段，缺失或完全不可用时返回 None。

    不依赖 message_type 编号，不推断未知类型，不修改输入。非字符串字段
    被忽略；超长字符串截断，超出总预算的字段省略。固定的标识字段预算
    即使全部为需要 JSON 转义的字符，也始终小于总预算。
    """
    if not isinstance(raw, dict):
        return None

    fields: dict[str, str] = {}
    result: dict[str, Any] = {
        "schema_version": 1,
        "ark_type": _bounded_text(raw.get("ark_type"), MAX_ARK_TYPE_LENGTH),
        "ark_name": _bounded_text(raw.get("ark_name"), MAX_ARK_NAME_LENGTH),
        "prompt": _bounded_text(raw.get("prompt"), MAX_ARK_PROMPT_LENGTH),
        "fields": fields,
    }
    raw_fields = raw.get("fields")
    if isinstance(raw_fields, dict):
        for key in _ARK_FIELD_NAMES:
            value = _bounded_text(raw_fields.get(key), MAX_ARK_FIELD_LENGTH)
            if not value:
                continue
            fields[key] = value
            # ASCII 转义使字符数等于字节数，覆盖多字节字符、控制符和代理字符。
            # 只序列化有界结果，绝不序列化原始嵌套对象。
            if len(json.dumps(result, ensure_ascii=True)) > MAX_ARK_JSON_BYTES:
                del fields[key]

    if not (result["ark_type"] or result["ark_name"] or result["prompt"] or fields):
        return None
    return result


def summarize_ark_data(ark: dict[str, Any]) -> str:
    """为 normalize_ark_data 的非空结果生成单行短摘要，不展开 URL 或附件。"""
    label = ark["ark_name"] or ark["ark_type"] or "未知类型"
    detail = ark["prompt"] or ark["fields"].get("title") or ark["fields"].get("desc")
    summary = f"[卡片消息] {label}"
    if detail:
        summary += f"：{detail}"
    return " ".join(summary.split())[:MAX_ARK_SUMMARY_LENGTH]
