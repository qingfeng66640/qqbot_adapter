"""QQ Bot 适配器对外服务。

通过 Service 组件机制将 known_users / send_handler 等能力暴露给其他插件，
让外部插件可以主动发送 QQ 消息、查询已知用户等。

依赖：
- 插件层注入：QQBotAdapter 实例（通过 plugin.adapter 引用）
"""
from __future__ import annotations

from typing import Any

from src.app.plugin_system.base import BaseService
from src.kernel.logger import get_logger

logger = get_logger("qqbot_adapter.service")


class QQBotService(BaseService):
    """QQ Bot 适配器对外服务。

    提供主动消息发送、已知用户查询、流式发送等能力。
    其他插件可通过 service_manager 获取本服务后调用。
    """

    service_name = "qqbot"
    service_description = "QQ Bot 适配器对外服务：主动消息、已知用户查询、流式发送等"
    version = "1.0.0"

    def _get_adapter(self) -> Any:
        """获取 QQBotAdapter 实例。"""
        # plugin 是 BasePlugin 实例，QQBotAdapter 由 loader 注入到 plugin._adapter
        # 这里通过 plugin.adapter 属性访问
        return getattr(self.plugin, "_adapter", None) or getattr(self.plugin, "adapter", None)

    def _get_send_handler(self) -> Any:
        """获取 SendHandler 实例。"""
        adapter = self._get_adapter()
        if adapter is None:
            return None
        return getattr(adapter, "_send_handler", None)

    # ============ 已知用户查询 ============

    async def list_known_users(
        self,
        user_type: str | None = None,
        limit: int = 0,
    ) -> list[dict[str, Any]]:
        """列出已知用户。

        Args:
            user_type: 可选，按类型过滤 ("c2c" / "group")
            limit: 最大返回数，0 表示不限制

        Returns:
            用户记录列表
        """
        from .known_users import list_known_users

        return list_known_users(
            account_id="default",
            user_type=user_type,
            sort_by_last_seen=True,
            limit=limit,
        )

    async def get_known_user(
        self,
        user_type: str,
        openid: str,
    ) -> dict[str, Any] | None:
        """获取指定用户信息。

        Args:
            user_type: "c2c" 或 "group"
            openid: 用户 openid

        Returns:
            用户记录 dict 或 None
        """
        from .known_users import get_known_user

        return get_known_user("default", user_type, openid)

    async def get_known_users_stats(self) -> dict[str, int]:
        """获取已知用户统计。"""
        from .known_users import get_known_users_stats

        return get_known_users_stats("default")

    async def remove_known_user(
        self,
        user_type: str,
        openid: str,
    ) -> bool:
        """删除指定已知用户。"""
        from .known_users import remove_known_user

        return remove_known_user("default", user_type, openid)

    # ============ 主动消息发送 ============

    async def send_proactive_text(
        self,
        target_type: str,
        target_id: str,
        text: str,
    ) -> dict[str, Any]:
        """主动发送文本消息（不带 msg_id 被动回复）。

        Args:
            target_type: "user" (C2C) 或 "group"
            target_id: user_openid 或 group_openid
            text: 文本内容

        Returns:
            dict with success, message_id, error
        """
        send_handler = self._get_send_handler()
        if send_handler is None:
            return {"success": False, "error": "SendHandler 未初始化"}

        try:
            token = await send_handler._token_provider.ensure_token()
            headers = {
                "Authorization": f"QQBot {token}",
                "Content-Type": "application/json",
            }

            if target_type == "group":
                url = f"{send_handler._base_url}/v2/groups/{target_id}/messages"
            else:
                url = f"{send_handler._base_url}/v2/users/{target_id}/messages"

            body = {"content": text, "msg_type": 0}
            resp = await send_handler._post_api(url, headers, body)
            return {
                "success": True,
                "message_id": resp.get("id", ""),
            }
        except Exception as e:
            logger.error("主动消息发送失败", exc_info=True)
            return {"success": False, "error": str(e)}

    async def send_proactive_image(
        self,
        target_type: str,
        target_id: str,
        image_data: str,
    ) -> dict[str, Any]:
        """主动发送图片消息。

        Args:
            target_type: "user" 或 "group"
            target_id: 目标 openid
            image_data: base64 字符串或公网 URL

        Returns:
            dict with success, message_id, error
        """
        send_handler = self._get_send_handler()
        if send_handler is None:
            return {"success": False, "error": "SendHandler 未初始化"}

        try:
            token = await send_handler._token_provider.ensure_token()
            headers = {
                "Authorization": f"QQBot {token}",
                "Content-Type": "application/json",
            }

            # 上传媒体
            if target_type == "group":
                upload_url = f"{send_handler._base_url}/v2/groups/{target_id}/files"
            else:
                upload_url = f"{send_handler._base_url}/v2/users/{target_id}/files"

            is_base64 = not image_data.startswith("http")
            upload_body: dict[str, Any] = {
                "file_type": 1,  # 图片
                "srv_send_msg": False,
            }
            if is_base64:
                upload_body["file_data"] = image_data
            else:
                upload_body["url"] = image_data

            upload_resp = await send_handler._post_api(upload_url, headers, upload_body)
            file_info = upload_resp.get("file_info", "")
            if not file_info:
                return {"success": False, "error": "媒体上传失败"}

            # 发送 media 消息
            if target_type == "group":
                send_url = f"{send_handler._base_url}/v2/groups/{target_id}/messages"
                send_body: dict[str, Any] = {
                    "msg_type": 7,
                    "media": {"file_info": file_info},
                    "content": "",
                }
            else:
                send_url = f"{send_handler._base_url}/v2/users/{target_id}/messages"
                send_body = {
                    "msg_type": 7,
                    "media": {"file_info": file_info},
                }

            resp = await send_handler._post_api(send_url, headers, send_body)
            return {"success": True, "message_id": resp.get("id", "")}
        except Exception as e:
            logger.error("主动图片发送失败", exc_info=True)
            return {"success": False, "error": str(e)}

    # ============ 流式发送 ============

    async def start_streaming(
        self,
        user_openid: str,
        initial_text: str,
        event_id: str = "",
        msg_id: str = "",
    ) -> Any:
        """启动流式消息会话。

        Args:
            user_openid: 用户 openid（仅 C2C 有效）
            initial_text: 初始文本
            event_id: QQ 事件 ID（可选，用于追踪）
            msg_id: 原始消息 ID（可选，用于被动回复关联）

        Returns:
            StreamingController 实例，失败返回 None
        """
        send_handler = self._get_send_handler()
        if send_handler is None:
            return None

        if not event_id:
            event_id = msg_id or user_openid

        return await send_handler.send_stream(
            text=initial_text,
            user_openid=user_openid,
            event_id=event_id,
            msg_id=msg_id,
        )

    # ============ 健康状态 ============

    async def get_status(self) -> dict[str, Any]:
        """获取适配器运行状态。

        Returns:
            dict with connected, bot_id, bot_name, env
        """
        adapter = self._get_adapter()
        if adapter is None:
            return {"connected": False, "error": "适配器未初始化"}

        gateway = getattr(adapter, "_gateway", None)
        bot_user = gateway.bot_user if gateway else {}

        return {
            "connected": gateway.is_connected if gateway else False,
            "bot_id": bot_user.get("id", ""),
            "bot_name": bot_user.get("username", ""),
            "platform": getattr(adapter, "platform", "qqbot"),
        }