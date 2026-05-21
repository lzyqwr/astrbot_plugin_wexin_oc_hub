from __future__ import annotations

import asyncio
import uuid
from pathlib import Path

from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.star import Context, Star, register
from astrbot.core.utils.astrbot_path import get_astrbot_temp_path

from .weixin_oc_hub_adapter import WeixinOCHubAdapter


@register(
    "astrbot_plugin_wexin_oc_hub",
    "lzy89",
    "Multi-account Weixin OpenClaw platform adapter for AstrBot.",
    "0.1.0",
)
class WeixinOCHubPlugin(Star):
    def __init__(self, context: Context):
        super().__init__(context)

    def _find_hub_adapter(self, event: AstrMessageEvent) -> WeixinOCHubAdapter | None:
        platform_id = ""
        try:
            platform_id = str(event.get_platform_id() or "").strip()
        except Exception:
            platform_id = ""

        if platform_id:
            platform = self.context.get_platform_inst(platform_id)
            if isinstance(platform, WeixinOCHubAdapter):
                return platform

        for platform in getattr(self.context.platform_manager, "platform_insts", []):
            try:
                if isinstance(platform, WeixinOCHubAdapter):
                    return platform
                if platform.meta().name == "weixin_oc_hub":
                    return platform
            except Exception:
                continue
        return None

    @staticmethod
    async def _cleanup_later(path: Path, delay_seconds: float) -> None:
        await asyncio.sleep(delay_seconds)
        try:
            path.unlink(missing_ok=True)
        except Exception:
            pass

    @staticmethod
    def _qr_command_temp_path() -> Path:
        return (
            Path(get_astrbot_temp_path())
            / "weixin_oc_hub"
            / "command_qr"
            / f"wx_login_{uuid.uuid4().hex}.png"
        )

    @filter.command("wx")
    async def send_current_login_qr(self, event: AstrMessageEvent):
        adapter = self._find_hub_adapter(event)
        if adapter is None:
            result = event.plain_result("未找到 weixin_oc_hub 平台实例。")
            result.stop_event()
            yield result
            return

        path = self._qr_command_temp_path()
        if not adapter.save_pending_qr_png(path):
            result = event.plain_result("当前没有可用的登录二维码，请稍后再试。")
            result.stop_event()
            yield result
            return

        asyncio.create_task(self._cleanup_later(path, 20))
        result = event.image_result(str(path))
        result.stop_event()
        yield result
