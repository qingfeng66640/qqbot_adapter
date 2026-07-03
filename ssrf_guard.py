"""SSRF 防护：检查 URL 是否指向内网/私有地址。

对照 openclaw-qqbot 的 utils/ssrf-guard.ts。
在下载外部 URL（图片/语音/文件）前进行检查，阻止 SSRF 攻击。
"""
from __future__ import annotations

import asyncio
import ipaddress
import socket
from urllib.parse import urlparse

from src.app.plugin_system.api.log_api import get_logger

logger = get_logger("qqbot_adapter.ssrf_guard")

# 内网/私有 IP 段
_PRIVATE_NETWORKS = [
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("169.254.0.0/16"),   # link-local
    ipaddress.ip_network("0.0.0.0/8"),        # current network
    ipaddress.ip_network("224.0.0.0/4"),      # multicast
    ipaddress.ip_network("100.64.0.0/10"),    # CGNAT（运营商级 NAT，云厂商常用作内部元数据服务）
    ipaddress.ip_network("::1/128"),          # IPv6 loopback
    ipaddress.ip_network("fe80::/10"),        # IPv6 link-local
    ipaddress.ip_network("fc00::/7"),         # IPv6 unique local
]


def _is_in_private_networks(addr: ipaddress._BaseAddress) -> bool:
    """检查 IP 是否在内网/私有段内。

    处理 IPv4-mapped IPv6 地址（如 ::ffff:10.0.0.1），
    避免 IPv4 私有地址通过 IPv6 形式绕过检查。
    """
    # IPv4-mapped IPv6：转换为 IPv4 再判断
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped

    for net in _PRIVATE_NETWORKS:
        if addr in net:
            return True
    return False


def _resolve_hostname(hostname: str) -> list[str]:
    """同步 DNS 解析，返回所有解析到的 IP 字符串。"""
    resolved = socket.getaddrinfo(hostname, None, socket.AF_UNSPEC)
    return [sockaddr[0] for _, _, _, _, sockaddr in resolved]


async def is_private_url(url: str) -> bool:
    """检查 URL 是否指向内网/私有地址。

    DNS 解析走 `asyncio.to_thread`，避免阻塞事件循环。

    Args:
        url: 要检查的 URL

    Returns:
        True 表示该 URL 指向内网地址，应阻止访问
    """
    try:
        parsed = urlparse(url)
        hostname = parsed.hostname
        if not hostname:
            return True  # 无效 URL，保守阻止

        # 先检查是否是内网 IP（字面量）
        try:
            addr = ipaddress.ip_address(hostname)
            if _is_in_private_networks(addr):
                logger.warning("SSRF 检查阻止：内网 IP %s, URL=%s", hostname, url[:100])
                return True
            return False
        except ValueError:
            # 不是 IP，是域名 — 需要 DNS 解析
            pass

        # DNS 解析（同步 socket.getaddrinfo 包装到线程池，避免阻塞事件循环）
        try:
            addr_strs = await asyncio.to_thread(_resolve_hostname, hostname)
            for addr_str in addr_strs:
                try:
                    addr = ipaddress.ip_address(addr_str)
                    if _is_in_private_networks(addr):
                        logger.warning(
                            "SSRF 检查阻止：域名 %s 解析到内网 IP %s, URL=%s",
                            hostname, addr_str, url[:100],
                        )
                        return True
                except ValueError:
                    pass
        except socket.gaierror:
            logger.warning("SSRF 检查：DNS 解析失败 %s，阻止访问", hostname)
            return True
        except Exception:
            logger.warning("SSRF 检查：未知 DNS 错误 %s，保守阻止", hostname)
            return True

        return False

    except Exception:
        logger.warning("SSRF 检查异常，保守阻止: %s", url[:100])
        return True
