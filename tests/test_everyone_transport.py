"""Ordinary Adapter messages cannot implicitly trigger QQ group-wide mentions."""
from __future__ import annotations

from typing import Any

import httpx
import pytest

from ..src.handlers.outbound import SendHandler


@pytest.mark.parametrize("content", [
    "notice <qqbot-at-everyone />", "<qqbot-at-everyone/>",
    "@everyone hello", "@everyone你好", "通知@everyone请查收",
    "<@all>", "<QQBOT-AT-EVERYONE />",
])
@pytest.mark.parametrize("markdown", [False, True])
async def test_ordinary_outbound_rejects_everyone_before_message_http(
    content: str, markdown: bool, token_provider: Any,
) -> None:
    """Use the real body builder and HTTP boundary for both ordinary exits."""
    requests: list[httpx.Request] = []

    def reply(request: httpx.Request) -> httpx.Response:
        """Record any actual message transport attempt."""
        requests.append(request)
        return httpx.Response(200, json={"id": "synthetic-message"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
        handler = SendHandler(token_provider, client, markdown_support=markdown)
        assert await handler.send({
            "message_info": {"group_info": {"group_id": "group"}},
            "message_segment": [{"type": "text", "data": content[:3]},
                                {"type": "text", "data": content[3:]}],
        }) is False
        result = await handler.send_proactive_text("group", "group", content)
        assert result["success"] is False
    assert requests == []


def test_plain_text_and_single_user_mentions_stay_supported(token_provider: Any) -> None:
    """A protocol guard must not disable normal mentions or ordinary content."""
    handler = SendHandler(token_provider, None)
    content = 'hello <qqbot-at-user id="member" /> @somebody'
    assert handler._build_text_body(content)["content"] == content
