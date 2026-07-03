"""QQ Bot 适配器对外服务。

通过 Service 组件机制将 known_users / send_handler 等能力暴露给其他插件，
让外部插件可以主动发送 QQ 消息、查询已知用户等。

依赖：
- 插件层注入：QQBotAdapter 实例（通过 plugin.adapter 公共属性引用）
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

    所有适配器能力均通过 QQBotAdapter 的公共属性（send_handler / gateway）
    访问，不访问其私有成员。
    """

    service_name = "qqbot"
    service_description = "QQ Bot 适配器对外服务：主动消息、已知用户查询、流式发送等"
    version = "1.0.0"

    def _get_adapter(self) -> Any:
        """获取 QQBotAdapter 实例。

        Returns:
            QQBotAdapter 实例；若适配器尚未加载或已卸载，返回 None
        """
        # 优先走公共属性 adapter，回退到 _adapter 以兼容旧版
        return getattr(self.plugin, "adapter", None) or getattr(self.plugin, "_adapter", None)

    def _get_send_handler(self) -> Any:
        """获取 SendHandler 实例。"""
        adapter = self._get_adapter()
        if adapter is None:
            return None
        # 走公共属性 send_handler（QQBotAdapter 已暴露）
        return getattr(adapter, "send_handler", None) or getattr(adapter, "_send_handler", None)

    def _get_gateway(self) -> Any:
        """获取 GatewayConnection 实例。"""
        adapter = self._get_adapter()
        if adapter is None:
            return None
        return getattr(adapter, "gateway", None) or getattr(adapter, "_gateway", None)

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
        from .known_users import list_known_users_async

        return await list_known_users_async(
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
        from .known_users import get_known_user_async

        return await get_known_user_async("default", user_type, openid)

    async def get_known_users_stats(self) -> dict[str, int]:
        """获取已知用户统计。"""
        from .known_users import get_known_users_stats_async

        return await get_known_users_stats_async("default")

    async def remove_known_user(
        self,
        user_type: str,
        openid: str,
    ) -> bool:
        """删除指定已知用户。"""
        from .known_users import remove_known_user_async

        return await remove_known_user_async("default", user_type, openid)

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
        return await send_handler.send_proactive_text(target_type, target_id, text)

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
        return await send_handler.send_proactive_image(target_type, target_id, image_data)

    # ============ 流式发送 ============

    async def start_streaming(
        self,
        user_openid: str,
        initial_text: str,
        event_id: str = "",
        msg_id: str = "",
    ) -> dict[str, Any]:
        """启动流式消息会话。

        Args:
            user_openid: 用户 openid（仅 C2C 有效）
            initial_text: 初始文本
            event_id: QQ 事件 ID（可选，用于追踪）
            msg_id: 原始消息 ID（可选，用于被动回复关联）

        Returns:
            dict with success, controller, error。
            success=True 时 controller 为 StreamingController 实例，
            success=False 时 controller 为 None。
        """
        send_handler = self._get_send_handler()
        if send_handler is None:
            return {"success": False, "controller": None, "error": "SendHandler 未初始化"}

        if not event_id:
            event_id = msg_id or user_openid

        try:
            controller = await send_handler.send_stream(
                text=initial_text,
                user_openid=user_openid,
                event_id=event_id,
                msg_id=msg_id,
            )
            if controller is None:
                return {
                    "success": False,
                    "controller": None,
                    "error": "流式会话启动失败",
                }
            return {"success": True, "controller": controller, "error": None}
        except Exception:
            logger.error("start_streaming 失败", exc_info=True)
            return {
                "success": False,
                "controller": None,
                "error": "流式会话启动失败",
            }

    # ============ 健康状态 ============

    async def get_status(self) -> dict[str, Any]:
        """获取适配器运行状态。

        Returns:
            dict with connected, bot_id, bot_name, env
        """
        adapter = self._get_adapter()
        if adapter is None:
            return {"connected": False, "error": "适配器未初始化"}

        gateway = self._get_gateway()
        bot_user = gateway.bot_user if gateway else {}

        send_handler = self._get_send_handler()
        env = getattr(send_handler, "env", "") if send_handler else ""

        return {
            "connected": gateway.is_connected if gateway else False,
            "bot_id": bot_user.get("id", ""),
            "bot_name": bot_user.get("username", ""),
            "platform": getattr(adapter, "platform", "qqbot"),
            "env": env,
        }
