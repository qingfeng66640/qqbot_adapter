"""入站 ARK 白名单规范化、资源边界与摘要的离线回归测试。"""
from __future__ import annotations

import copy
import json
from typing import Any

import pytest

from ..src.messaging.ark_payload import normalize_ark_data, summarize_ark_data


DOCUMENTED_FIELDS = (
    "tag", "tags", "title", "desc", "jump_url", "preview", "source",
    "source_logo", "tag_icon", "nickname", "avatar", "address",
)


@pytest.mark.parametrize(
    ("ark_type", "ark_name", "fields"),
    [
        ("tuwen", "图文 H5", {"title": "分享", "jump_url": "https://example.test/h5"}),
        ("feed", "图文卡片", {"desc": "相册", "tag": "群相册"}),
        ("picture", "图片", {"preview": "https://example.test/image.png"}),
        ("miniapp", "小程序", {"title": "打卡", "source": "学习助手"}),
        ("map", "位置", {"address": "示例地址"}),
        ("contact_card", "好友名片", {"nickname": "Alice", "avatar": "avatar"}),
        ("video_share", "视频分享", {"tags": "视频", "tag_icon": "icon"}),
        ("music_together", "一起听歌", {"source_logo": "logo"}),
        ("Future_Card.v2", "未来类型", {"title": "未知类型仍保留白名单"}),
    ],
)
def test_documented_and_unknown_ark_types(
    ark_type: str, ark_name: str, fields: dict[str, str],
) -> None:
    """已知和未知标识均不重解释，所有已记录的字符串字段可达。"""
    raw = {
        "ark_type": ark_type,
        "ark_name": ark_name,
        "prompt": "卡片摘要",
        "fields": fields,
        "raw_event": {"auth_token": "must-not-leak"},
        "schema_version": 99,
    }
    original = copy.deepcopy(raw)
    result = normalize_ark_data(raw)

    assert result == {
        "schema_version": 1,
        "ark_type": ark_type,
        "ark_name": ark_name,
        "prompt": "卡片摘要",
        "fields": fields,
    }
    assert raw == original
    assert result is not raw
    assert result["fields"] is not fields


@pytest.mark.parametrize(
    "raw",
    [None, False, 3, "{}", [], ["picture"], {}, {"unknown": "ignored"}],
)
def test_invalid_or_empty_ark_has_no_metadata(raw: object) -> None:
    """错误根对象和无有效白名单数据的对象不产生伪造的卡片。"""
    assert normalize_ark_data(raw) is None


@pytest.mark.parametrize("fields", [None, False, 123, "title", ["title"]])
def test_invalid_fields_do_not_drop_valid_identifier(fields: object) -> None:
    """fields 畸形时仍保留有界的未知类型标识。"""
    assert normalize_ark_data({"ark_type": "future", "fields": fields}) == {
        "schema_version": 1,
        "ark_type": "future",
        "ark_name": "",
        "prompt": "",
        "fields": {},
    }


def test_optional_non_string_values_are_not_stringified() -> None:
    """布尔、数字、数组及对象不经 str 或 JSON 转换进入元数据。"""
    result = normalize_ark_data({
        "ark_type": 3,
        "ark_name": {"nested": "name"},
        "prompt": ["prompt"],
        "fields": {"title": "有效标题", "desc": False, "tags": ["tag"], "tag": 1},
    })
    assert result == {
        "schema_version": 1,
        "ark_type": "",
        "ark_name": "",
        "prompt": "",
        "fields": {"title": "有效标题"},
    }
    assert normalize_ark_data({
        "ark_type": [], "ark_name": None, "prompt": 1, "fields": {"title": {}},
    }) is None


@pytest.mark.parametrize(
    ("key", "limit"), [("ark_type", 64), ("ark_name", 128), ("prompt", 256)],
)
def test_top_level_string_limits(key: str, limit: int) -> None:
    """标识和展示字段在上限及上限加一处有确定的截断行为。"""
    for size in (limit, limit + 1):
        result = normalize_ark_data({key: "界" * size})
        assert result is not None
        assert result[key] == "界" * limit


@pytest.mark.parametrize("size", [1024, 1025])
def test_field_string_limit(size: int) -> None:
    """单字段最多保留 1024 字符，不能用大字段放大 extra。"""
    result = normalize_ark_data({"fields": {"title": "x" * size}})
    assert result is not None
    assert result["fields"] == {"title": "x" * 1024}


def test_empty_strings_are_omitted_and_trimmed() -> None:
    """字符串截取后清理边缘空白，空字段不占据白名单。"""
    result = normalize_ark_data({
        "ark_type": " picture ", "prompt": " \n ",
        "fields": {"title": " 标题 ", "desc": "\t"},
    })
    assert result is not None
    assert result["ark_type"] == "picture"
    assert result["prompt"] == ""
    assert result["fields"] == {"title": "标题"}
    assert normalize_ark_data({"ark_type": "\t", "fields": {"title": " "}}) is None


def test_unknown_keys_cannot_expand_field_count() -> None:
    """大批未知键不进入结果，只能保留文档明确的十二个字段。"""
    fields = {f"unknown-{index}": "secret" for index in range(5000)}
    fields.update({key: "value" for key in DOCUMENTED_FIELDS})
    result = normalize_ark_data({"ark_type": "feed", "fields": fields})
    assert result is not None
    assert result["fields"] == {key: "value" for key in DOCUMENTED_FIELDS}
    assert len(result) == 5
    assert len(result["fields"]) == 12


def test_deep_or_cyclic_values_are_not_traversed() -> None:
    """超过递归上限的嵌套和循环对象均被丢弃，而非递归复制或序列化。"""
    nested: object = "leaf"
    for _ in range(2000):
        nested = {"nested": nested}
    raw: dict[str, Any] = {
        "ark_type": "feed",
        "fields": {"title": nested, "desc": "保留", "tags": [["nested"]]},
    }
    raw["fields"]["preview"] = raw
    raw["unknown"] = raw
    result = normalize_ark_data(raw)
    assert result is not None
    assert result["fields"] == {"desc": "保留"}


@pytest.mark.parametrize("character", ["x", "中", "😀", "\x00", "\ud800"])
def test_total_serialized_size_is_bounded(character: str) -> None:
    """UTF-8、JSON 转义和孤立代理字符均不能越过 8 KiB 总预算。"""
    raw = {
        "ark_type": character * 5000,
        "ark_name": character * 5000,
        "prompt": character * 5000,
        "fields": {key: character * 10000 for key in DOCUMENTED_FIELDS},
    }
    result = normalize_ark_data(raw)
    assert result is not None
    assert len(json.dumps(result, ensure_ascii=True).encode("ascii")) <= 8192
    assert result["ark_type"] == character * 64
    assert result["ark_name"] == character * 128
    assert result["prompt"] == character * 256
    assert len(result["fields"]) < len(DOCUMENTED_FIELDS)
    assert len(raw["fields"]["title"]) == 10000


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (
            {"ark_type": "picture", "ark_name": "图片", "prompt": "摘要"},
            "[卡片消息] 图片：摘要",
        ),
        ({"ark_type": "future"}, "[卡片消息] future"),
        ({"fields": {"title": "标题"}}, "[卡片消息] 未知类型：标题"),
        ({"fields": {"desc": "描述"}}, "[卡片消息] 未知类型：描述"),
        ({"ark_name": "图文\n卡片", "prompt": "多行\n 摘要"}, "[卡片消息] 图文 卡片：多行 摘要"),
        (
            {"prompt": "优先提示", "fields": {"title": "标题", "desc": "描述"}},
            "[卡片消息] 未知类型：优先提示",
        ),
    ],
)
def test_summary_uses_short_display_fields(raw: dict[str, Any], expected: str) -> None:
    """摘要只显示卡片标签及一段短文本，不展开完整卡片或 URL。"""
    result = normalize_ark_data(raw)
    assert result is not None
    assert summarize_ark_data(result) == expected


def test_summary_is_bounded_and_does_not_promote_preview_to_image() -> None:
    """长文本摘要有独立上限，只有预览图时也只能描述为卡片。"""
    result = normalize_ark_data({
        "ark_name": "图片", "prompt": "很长的提示" * 1000,
        "fields": {"preview": "http://127.0.0.1/private"},
    })
    assert result is not None
    assert len(summarize_ark_data(result)) == 160
    assert "http" not in summarize_ark_data(result)
    preview_only = normalize_ark_data({
        "ark_type": "picture", "fields": {"preview": "http://127.0.0.1/private"},
    })
    assert preview_only is not None
    assert summarize_ark_data(preview_only) == "[卡片消息] picture"
    assert preview_only["fields"]["preview"] == "http://127.0.0.1/private"
