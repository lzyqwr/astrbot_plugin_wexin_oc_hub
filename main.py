from __future__ import annotations

import asyncio
import base64
import uuid
from contextlib import suppress
from pathlib import Path
from typing import Any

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
        with suppress(Exception):
            path.unlink(missing_ok=True)

    @staticmethod
    def _extract_onebot_message_id(response: Any) -> int | str | None:
        if isinstance(response, int | str) and response not in ("",):
            return response
        if not isinstance(response, dict):
            return None

        candidates = [
            response.get("message_id"),
            response.get("msg_id"),
        ]
        data = response.get("data")
        if isinstance(data, dict):
            candidates.extend([data.get("message_id"), data.get("msg_id")])

        for candidate in candidates:
            if candidate not in (None, ""):
                return candidate
        return None

    @staticmethod
    async def _recall_qq_message_later(
        bot: Any,
        message_id: int | str,
        path: Path,
        delay_seconds: float,
    ) -> None:
        await asyncio.sleep(delay_seconds)
        with suppress(Exception):
            await bot.call_action("delete_msg", message_id=int(message_id))
        with suppress(Exception):
            path.unlink(missing_ok=True)

    async def _send_qq_qr_with_recall(
        self,
        event: AstrMessageEvent,
        path: Path,
        delay_seconds: float,
    ) -> bool:
        bot = getattr(event, "bot", None)
        if bot is None:
            return False

        image_payload = [
            {
                "type": "image",
                "data": {
                    "file": f"base64://{base64.b64encode(path.read_bytes()).decode()}",
                },
            },
        ]

        group_id = str(event.get_group_id() or "").strip()
        sender_id = str(event.get_sender_id() or "").strip()
        response: Any = None
        try:
            if group_id.isdigit():
                response = await bot.send_group_msg(
                    group_id=int(group_id),
                    message=image_payload,
                )
            elif sender_id.isdigit():
                response = await bot.send_private_msg(
                    user_id=int(sender_id),
                    message=image_payload,
                )
            else:
                raw_event = getattr(event.message_obj, "raw_message", None)
                response = await bot.send(event=raw_event, message=image_payload)
        except Exception:
            return False

        message_id = self._extract_onebot_message_id(response)
        if message_id is None:
            asyncio.create_task(self._cleanup_later(path, delay_seconds))
        else:
            asyncio.create_task(
                self._recall_qq_message_later(
                    bot,
                    message_id,
                    path,
                    delay_seconds,
                )
            )
        return True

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

        if await self._send_qq_qr_with_recall(event, path, 20):
            result = event.make_result()
            result.stop_event()
            yield result
            return

        asyncio.create_task(self._cleanup_later(path, 20))
        result = event.image_result(str(path))
        result.stop_event()
        yield result
