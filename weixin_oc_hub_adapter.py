from __future__ import annotations

import asyncio
import io
import json
import secrets
import time
import uuid
from pathlib import Path
from typing import Any, cast

import qrcode as qrcode_lib
from aiohttp import web

from astrbot import logger
from astrbot.api.event import MessageChain
from astrbot.api.platform import Platform, PlatformMetadata, register_platform_adapter
from astrbot.core import astrbot_config
from astrbot.core.platform.astr_message_event import AstrMessageEvent, MessageSesion
from astrbot.core.platform.sources.weixin_oc.weixin_oc_adapter import (
    OpenClawLoginSession,
    WeixinOCAdapter,
)
from astrbot.core.utils.astrbot_path import get_astrbot_temp_path

from .models import (
    HubAccountConfig,
    build_hub_session_id,
    normalize_context_tokens,
    parse_hub_session_id,
)

DEFAULT_BASE_URL = "https://ilinkai.weixin.qq.com"
DEFAULT_CDN_BASE_URL = "https://novac2c.cdn.weixin.qq.com/c2c"


def _default_config() -> dict[str, Any]:
    return {
        "id": "weixin_oc_hub",
        "type": "weixin_oc_hub",
        "enable": False,
        "base_url": DEFAULT_BASE_URL,
        "bot_type": "3",
        "cdn_base_url": DEFAULT_CDN_BASE_URL,
        "qr_poll_interval": 1,
        "long_poll_timeout_ms": 35_000,
        "api_timeout_ms": 15_000,
        "typing_keepalive_interval": 5,
        "typing_ticket_ttl": 60,
        "recent_message_cache_size": 100,
        "recent_session_cache_ttl_s": 1_800,
        "max_recent_message_sessions": 500,
        "auto_register": True,
        "auto_qr_rotate": True,
        "max_accounts": 10,
        "account_key_prefix": "wx",
        "qr_server_enabled": False,
        "qr_server_host": "127.0.0.1",
        "qr_server_port": 6196,
        "qr_server_token": "",
        "accounts": "[]",
    }


def _config_metadata() -> dict[str, Any]:
    hub_only = {"type": "weixin_oc_hub"}
    return {
        "base_url": {
            "description": "OpenClaw API 地址",
            "hint": "默认值通常无需修改。",
            "type": "string",
            "condition": hub_only,
        },
        "bot_type": {
            "description": "OpenClaw Bot 类型",
            "hint": "默认个人微信类型为 3。",
            "type": "string",
            "condition": hub_only,
        },
        "cdn_base_url": {
            "description": "OpenClaw CDN 地址",
            "hint": "用于媒体上传和下载。",
            "type": "string",
            "condition": hub_only,
        },
        "auto_register": {
            "description": "自动创建等待扫码位",
            "hint": "启用后，未达到上限时会自动展示下一个二维码。",
            "type": "bool",
            "condition": hub_only,
        },
        "auto_qr_rotate": {
            "description": "扫码成功后自动切换二维码",
            "hint": "启用后，一个连接注册成功会自动创建下一个等待扫码位。",
            "type": "bool",
            "condition": hub_only,
        },
        "max_accounts": {
            "description": "最大注册连接数",
            "hint": "达到上限后不会继续创建 pending 二维码。",
            "type": "int",
            "condition": hub_only,
        },
        "account_key_prefix": {
            "description": "自动生成 key 前缀",
            "hint": "例如 wx 会生成 wx_001、wx_002。",
            "type": "string",
            "condition": hub_only,
        },
        "qr_server_enabled": {
            "description": "启用二维码页面",
            "hint": "默认关闭。启用后通过独立 HTTP 端口展示当前 pending 二维码。",
            "type": "bool",
            "condition": hub_only,
        },
        "qr_server_host": {
            "description": "二维码页面监听地址",
            "hint": "默认只监听 127.0.0.1；对外暴露前请设置 token 并确认网络安全。",
            "type": "string",
            "condition": hub_only,
        },
        "qr_server_port": {
            "description": "二维码页面端口",
            "hint": "默认 6196。",
            "type": "int",
            "condition": hub_only,
        },
        "qr_server_token": {
            "description": "二维码页面访问 Token",
            "hint": "填写后访问 /、/qrcode.png、/api/status 时需要通过 ?token=、Authorization: Bearer 或 X-Weixin-OC-Hub-Token 提供。",
            "type": "string",
            "condition": hub_only,
        },
        "accounts": {
            "description": "已注册连接状态(JSON)",
            "hint": "插件自动维护的 JSON 文本，普通用户通常不需要手动编辑。",
            "type": "text",
            "editor_mode": True,
            "editor_language": "json",
            "condition": hub_only,
        },
    }


def _dump_accounts_json(accounts: list[Any]) -> str:
    return json.dumps(accounts, ensure_ascii=False, indent=2)


@register_platform_adapter(
    "weixin_oc_hub",
    "个人微信 OpenClaw 多会话 Hub",
    default_config_tmpl=_default_config(),
    adapter_display_name="个人微信 OpenClaw Hub",
    logo_path="logo.png",
    support_streaming_message=False,
    config_metadata=_config_metadata(),
)
class WeixinOCHubAdapter(Platform):
    def __init__(
        self,
        platform_config: dict,
        platform_settings: dict,
        event_queue: asyncio.Queue,
    ) -> None:
        super().__init__(platform_config, event_queue)
        self.settings = platform_settings
        self.metadata = PlatformMetadata(
            name="weixin_oc_hub",
            description="个人微信 OpenClaw 多会话 Hub",
            id=cast(str, self.config.get("id", "weixin_oc_hub")),
            adapter_display_name="个人微信 OpenClaw Hub",
            support_streaming_message=False,
        )
        self._shutdown_event = asyncio.Event()
        self._state_lock = asyncio.Lock()
        self._pending_lock = asyncio.Lock()
        self._account_configs = self._load_registered_account_configs()
        self._accounts: dict[str, _WeixinOCHubAccountAdapter] = {}
        self._tasks: dict[str, asyncio.Task] = {}
        self._pending_account_key: str | None = None
        self._pending_child: _WeixinOCHubAccountAdapter | None = None
        self._qr_web_runner: web.AppRunner | None = None
        self._qr_web_site: web.TCPSite | None = None

        for account_config in self._account_configs:
            if not account_config.enabled:
                continue
            child = _WeixinOCHubAccountAdapter(
                parent=self,
                account_config=account_config,
                platform_settings=platform_settings,
                event_queue=event_queue,
                pending=False,
            )
            self._accounts[account_config.key] = child

    @property
    def _auto_register_enabled(self) -> bool:
        return bool(self.config.get("auto_register", True))

    @property
    def _auto_qr_rotate_enabled(self) -> bool:
        return bool(self.config.get("auto_qr_rotate", True))

    @property
    def _max_accounts(self) -> int:
        try:
            value = int(self.config.get("max_accounts", 10))
        except (TypeError, ValueError):
            value = 10
        return max(0, value)

    @property
    def _account_key_prefix(self) -> str:
        prefix = str(self.config.get("account_key_prefix") or "wx").strip()
        return prefix or "wx"

    @property
    def _qr_server_enabled(self) -> bool:
        return bool(self.config.get("qr_server_enabled", False))

    @property
    def _qr_server_host(self) -> str:
        return str(self.config.get("qr_server_host") or "127.0.0.1").strip()

    @property
    def _qr_server_port(self) -> int:
        try:
            value = int(self.config.get("qr_server_port", 6196))
        except (TypeError, ValueError):
            value = 6196
        return max(1, min(value, 65535))

    @property
    def _qr_server_token(self) -> str:
        return str(self.config.get("qr_server_token") or "").strip()

    def _get_raw_accounts(self) -> list[Any]:
        raw_accounts = self.config.get("accounts", [])
        if isinstance(raw_accounts, str):
            stripped = raw_accounts.strip()
            if not stripped:
                return []
            if "[object Object]" in stripped:
                logger.warning(
                    "weixin_oc_hub(%s): accounts was saved as %r by the UI; "
                    "ignore it and continue with an empty registered list.",
                    self.meta().id,
                    stripped,
                )
                return []
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError as exc:
                logger.warning(
                    "weixin_oc_hub(%s): accounts JSON parse failed: %s",
                    self.meta().id,
                    exc,
                )
                return []
            raw_accounts = parsed

        if not isinstance(raw_accounts, list):
            logger.warning(
                "weixin_oc_hub(%s): accounts must be a list, got %s",
                self.meta().id,
                type(raw_accounts).__name__,
            )
            return []
        return raw_accounts

    def _load_registered_account_configs(self) -> list[HubAccountConfig]:
        raw_accounts = self._get_raw_accounts()
        default_bot_type = str(self.config.get("bot_type") or "3")
        default_base_url = str(self.config.get("base_url") or DEFAULT_BASE_URL)
        accounts: list[HubAccountConfig] = []
        seen_keys: set[str] = set()
        seen_account_ids: set[str] = set()
        for index, raw_account in enumerate(raw_accounts):
            if not isinstance(raw_account, dict):
                raise ValueError(f"weixin_oc_hub account #{index + 1} must be a dict")
            account = HubAccountConfig.from_mapping(
                raw_account,
                index=index,
                default_bot_type=default_bot_type,
                default_base_url=default_base_url,
                default_key=self._generate_account_key(index + 1),
                default_display_name=self._generate_display_name(index + 1),
            )
            if account.key in seen_keys:
                raise ValueError(f"duplicate weixin_oc_hub account key: {account.key}")
            seen_keys.add(account.key)
            if account.account_id:
                if account.account_id in seen_account_ids:
                    logger.warning(
                        "weixin_oc_hub(%s): duplicate account_id %s for key %s "
                        "ignored during load",
                        self.meta().id,
                        account.account_id,
                        account.key,
                    )
                    continue
                seen_account_ids.add(account.account_id)
            accounts.append(account)

        # accounts is kept as JSON text so the generic WebUI editor will not
        # coerce a list of objects into "[object Object]".
        self.config["accounts"] = _dump_accounts_json(
            [account.to_mapping() for account in accounts]
        )
        return accounts

    def _build_child_platform_config(
        self,
        account: HubAccountConfig,
    ) -> dict[str, Any]:
        return {
            "id": self.meta().id,
            "type": "weixin_oc_hub",
            "enable": True,
            "weixin_oc_base_url": account.base_url or DEFAULT_BASE_URL,
            "weixin_oc_bot_type": account.bot_type,
            "weixin_oc_qr_poll_interval": self.config.get("qr_poll_interval", 1),
            "weixin_oc_long_poll_timeout_ms": self.config.get(
                "long_poll_timeout_ms",
                35_000,
            ),
            "weixin_oc_api_timeout_ms": self.config.get("api_timeout_ms", 15_000),
            "weixin_oc_cdn_base_url": self.config.get(
                "cdn_base_url",
                DEFAULT_CDN_BASE_URL,
            ),
            "weixin_oc_typing_keepalive_interval": self.config.get(
                "typing_keepalive_interval",
                5,
            ),
            "weixin_oc_typing_ticket_ttl": self.config.get("typing_ticket_ttl", 60),
            "weixin_oc_recent_message_cache_size": self.config.get(
                "recent_message_cache_size",
                100,
            ),
            "weixin_oc_recent_session_cache_ttl_s": self.config.get(
                "recent_session_cache_ttl_s",
                1_800,
            ),
            "weixin_oc_max_recent_message_sessions": self.config.get(
                "max_recent_message_sessions",
                500,
            ),
            "weixin_oc_token": account.token or "",
            "weixin_oc_account_id": account.account_id or "",
            "weixin_oc_login_user_id": account.login_user_id or "",
            "weixin_oc_sync_buf": account.sync_buf,
            "weixin_oc_context_tokens": dict(account.context_tokens),
        }

    def _generate_account_key(self, number: int) -> str:
        return f"{self._account_key_prefix}_{number:03d}"

    def _generate_display_name(self, number: int) -> str:
        return f"微信窗口 {number}"

    def _next_account_number(self) -> int:
        number = 1
        used = set(self._accounts)
        if self._pending_account_key:
            used.add(self._pending_account_key)
        while self._generate_account_key(number) in used:
            number += 1
        return number

    def _start_child_task(self, child: _WeixinOCHubAccountAdapter) -> None:
        existing = self._tasks.get(child.account_key)
        if existing is not None and not existing.done():
            return
        self._tasks[child.account_key] = asyncio.create_task(
            self._run_account(child),
            name=f"weixin_oc_hub_{self.meta().id}_{child.account_key}",
        )

    def _discard_new_registration_pending_locked(self, reason: str) -> None:
        child = self._pending_child
        if child is None or child.account_key in self._accounts:
            return

        child._shutdown_event.set()
        child.is_pending = False
        child._login_session = None
        task = self._tasks.pop(child.account_key, None)
        if task is not None and not task.done():
            task.cancel()
        logger.info(
            "weixin_oc_hub(%s): discarded pending registration %s: %s",
            self.meta().id,
            child.account_key,
            reason,
        )
        self._pending_child = None
        self._pending_account_key = None

    async def _finish_reconnect_if_ready(
        self,
        child: _WeixinOCHubAccountAdapter,
    ) -> bool:
        if child.is_pending:
            return False
        if child.account_key not in self._accounts:
            return False
        if self._pending_child is not child:
            return False
        if not child.token or not child.account_id:
            return False

        async with self._pending_lock:
            if self._pending_child is not child:
                return False
            child._hub_reconnect_pending = False
            child._last_inbound_error = ""
            child._login_session = None
            self._pending_child = None
            self._pending_account_key = None
            logger.info(
                "weixin_oc_hub(%s): reconnect login restored: %s(account=%s)",
                self.meta().id,
                child.account_key,
                child.account_id,
            )
            return True

    async def handle_child_session_timeout(
        self,
        child: _WeixinOCHubAccountAdapter,
        error_summary: str,
    ) -> None:
        if child.is_pending or child.account_key not in self._accounts:
            return

        first_timeout = bool(child.token)
        child.token = None
        child.config["weixin_oc_token"] = ""
        child._sync_client_state()
        child._login_session = None
        child._last_inbound_error = error_summary
        child._hub_reconnect_pending = True

        async with self._pending_lock:
            if self._pending_child is not None and self._pending_child is not child:
                self._discard_new_registration_pending_locked(
                    f"{child.account_key} needs reconnect"
                )
            if self._pending_child is None:
                self._pending_child = child
                self._pending_account_key = child.account_key
                if first_timeout:
                    logger.warning(
                        "weixin_oc_hub(%s/%s): connection timed out; "
                        "reuse this QR slot for reconnect",
                        self.meta().id,
                        child.account_key,
                    )

        await self.save_child_account_state(child)

    async def _start_qr_server(self) -> None:
        if not self._qr_server_enabled:
            return
        if self._qr_web_runner is not None:
            return

        app = web.Application()
        app.router.add_get("/", self._handle_qr_page)
        app.router.add_get("/qrcode.png", self._handle_qr_image)
        app.router.add_get("/api/status", self._handle_qr_status)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, self._qr_server_host, self._qr_server_port)
        await site.start()
        self._qr_web_runner = runner
        self._qr_web_site = site
        logger.info(
            "weixin_oc_hub(%s): QR server listening on http://%s:%s",
            self.meta().id,
            self._qr_server_host,
            self._qr_server_port,
        )

    async def _stop_qr_server(self) -> None:
        if self._qr_web_runner is None:
            return
        await self._qr_web_runner.cleanup()
        self._qr_web_runner = None
        self._qr_web_site = None

    def _pending_login_session(self) -> OpenClawLoginSession | None:
        child = self._pending_child
        if child is None:
            return None
        return child._login_session

    async def _handle_qr_status(self, _request: web.Request) -> web.Response:
        if not self._is_qr_request_authorized(_request):
            return self._unauthorized_qr_response()
        return web.json_response(self.get_stats().get("weixin_oc_hub", {}))

    async def _handle_qr_image(self, _request: web.Request) -> web.Response:
        if not self._is_qr_request_authorized(_request):
            return self._unauthorized_qr_response()

        content = self.build_pending_qr_png()
        if content is None:
            return web.Response(status=404, text="No pending QR code")

        return web.Response(
            body=content,
            content_type="image/png",
            headers={"Cache-Control": "no-store"},
        )

    def _is_qr_request_authorized(self, request: web.Request) -> bool:
        token = self._qr_server_token
        if not token:
            return True
        candidates = [
            str(request.query.get("token", "")).strip(),
            str(request.headers.get("X-Weixin-OC-Hub-Token", "")).strip(),
        ]
        authorization = str(request.headers.get("Authorization", "")).strip()
        scheme, _separator, value = authorization.partition(" ")
        if scheme.lower() == "bearer" and value:
            candidates.append(value.strip())
        return any(secrets.compare_digest(token, candidate) for candidate in candidates)

    @staticmethod
    def _unauthorized_qr_response() -> web.Response:
        return web.Response(
            status=401,
            text="Unauthorized",
            headers={"WWW-Authenticate": 'Bearer realm="weixin_oc_hub_qr"'},
        )

    def build_pending_qr_png(self) -> bytes | None:
        login_session = self._pending_login_session()
        if login_session is None or not login_session.qrcode_img_content:
            return None

        qr = qrcode_lib.QRCode(border=1)
        qr.add_data(login_session.qrcode_img_content)
        qr.make(fit=True)
        image = qr.make_image(fill_color="black", back_color="white")
        buffer = io.BytesIO()
        image.save(buffer, format="PNG")
        return buffer.getvalue()

    def save_pending_qr_png(self, path: Path) -> bool:
        content = self.build_pending_qr_png()
        if content is None:
            return False
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        return True

    async def _handle_qr_page(self, _request: web.Request) -> web.Response:
        if not self._is_qr_request_authorized(_request):
            return self._unauthorized_qr_response()

        html = """<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Weixin OpenClaw Hub</title>
  <style>
    body { margin: 0; font-family: system-ui, sans-serif; background: #f6f7f9; color: #1f2937; }
    main { max-width: 720px; margin: 40px auto; padding: 24px; }
    section { background: white; border: 1px solid #d8dde6; border-radius: 8px; padding: 24px; }
    h1 { margin: 0 0 16px; font-size: 24px; }
    .qr { width: 280px; height: 280px; border: 1px solid #d8dde6; border-radius: 8px; display: block; margin: 16px 0; }
    .muted { color: #667085; }
    code { background: #eef2f7; padding: 2px 6px; border-radius: 4px; }
    ul { padding-left: 20px; }
  </style>
</head>
<body>
  <main>
    <section>
      <h1>Weixin OpenClaw Hub</h1>
      <p id="summary" class="muted">正在读取状态...</p>
      <img id="qr" class="qr" alt="OpenClaw 登录二维码" />
      <p id="pending"></p>
      <h2>已连接</h2>
      <ul id="registered"></ul>
    </section>
  </main>
  <script>
    const token = new URLSearchParams(window.location.search).get('token') || '';
    function withToken(path) {
      if (!token) return path;
      const joiner = path.includes('?') ? '&' : '?';
      return `${path}${joiner}token=${encodeURIComponent(token)}`;
    }
    async function refresh() {
      const res = await fetch(withToken('/api/status'), { cache: 'no-store' });
      if (res.status === 401) {
        document.getElementById('summary').textContent = '未授权，请提供访问 token。';
        return;
      }
      const data = await res.json();
      const pending = data.pending_login;
      const registered = data.registered_accounts || [];
      document.getElementById('summary').textContent =
        `已连接 ${data.registered_count || 0}/${data.max_accounts || 0}`;
      const qr = document.getElementById('qr');
      const pendingText = document.getElementById('pending');
      if (pending && pending.qrcode_img_content) {
        qr.style.display = 'block';
        qr.src = withToken(`/qrcode.png?t=${Date.now()}`);
        const mode = pending.mode === 'reconnect' ? '等待重连' : '等待扫码';
        pendingText.innerHTML = `${mode}：<code>${pending.account_key}</code>，状态：<code>${pending.qr_status || 'wait'}</code>`;
      } else {
        qr.style.display = 'none';
        pendingText.textContent = '当前没有等待扫码的二维码。';
      }
      const ul = document.getElementById('registered');
      ul.innerHTML = '';
      for (const item of registered) {
        const li = document.createElement('li');
        li.textContent = `${item.display_name} (${item.account_key}) - ${item.connected ? '已连接' : '未连接'}`;
        ul.appendChild(li);
      }
    }
    refresh();
    setInterval(refresh, 3000);
  </script>
</body>
</html>"""
        return web.Response(text=html, content_type="text/html")

    async def _ensure_pending_login(self) -> None:
        if self._shutdown_event.is_set():
            return
        if not self._auto_register_enabled:
            return
        if len(self._accounts) >= self._max_accounts:
            return

        async with self._pending_lock:
            if self._pending_child is not None:
                return
            if len(self._accounts) >= self._max_accounts:
                return

            number = self._next_account_number()
            account = HubAccountConfig(
                key=self._generate_account_key(number),
                display_name=self._generate_display_name(number),
                enabled=True,
                bot_type=str(self.config.get("bot_type") or "3"),
                base_url=str(self.config.get("base_url") or DEFAULT_BASE_URL),
            )
            child = _WeixinOCHubAccountAdapter(
                parent=self,
                account_config=account,
                platform_settings=self.settings,
                event_queue=self._event_queue,
                pending=True,
            )
            self._pending_account_key = child.account_key
            self._pending_child = child
            self._start_child_task(child)
            logger.info(
                "weixin_oc_hub(%s): pending login slot ready: %s (not registered yet)",
                self.meta().id,
                child.account_key,
            )

    async def _promote_pending_if_ready(
        self,
        child: _WeixinOCHubAccountAdapter,
    ) -> bool:
        if not child.is_pending:
            return False
        if self._pending_child is not child:
            return False
        if not child.token or not child.account_id:
            return False

        child.is_pending = False
        self._accounts[child.account_key] = child
        self._pending_child = None
        self._pending_account_key = None
        logger.info(
            "weixin_oc_hub(%s): pending login promoted: %s(account=%s)",
            self.meta().id,
            child.account_key,
            child.account_id,
        )
        return True

    def _find_registered_account_by_account_id(
        self,
        account_id: str | None,
    ) -> _WeixinOCHubAccountAdapter | None:
        if not account_id:
            return None

        for registered_child in self._accounts.values():
            if registered_child.account_id == account_id:
                return registered_child
        return None

    def _find_registered_account_by_login_user_id(
        self,
        login_user_id: str | None,
    ) -> _WeixinOCHubAccountAdapter | None:
        if not login_user_id:
            return None

        for registered_child in self._accounts.values():
            if registered_child.login_user_id == login_user_id:
                return registered_child
        return None

    def _find_single_disconnected_registered_account(
        self,
    ) -> _WeixinOCHubAccountAdapter | None:
        if len(self._accounts) != 1:
            return None
        child = next(iter(self._accounts.values()))
        if child.token:
            return None
        if not child._last_inbound_error and not child._hub_reconnect_pending:
            return None
        return child

    async def _reuse_registered_account_for_pending_login(
        self,
        pending_child: _WeixinOCHubAccountAdapter,
        registered_child: _WeixinOCHubAccountAdapter,
    ) -> None:
        registered_child.token = pending_child.token
        registered_child.account_id = pending_child.account_id
        registered_child.login_user_id = pending_child.login_user_id
        registered_child.base_url = pending_child.base_url
        registered_child._login_session = None
        registered_child._last_inbound_error = ""
        registered_child._sync_client_state()

        pending_child._shutdown_event.set()
        pending_child.is_pending = False
        pending_child._login_session = None
        self._pending_child = None
        self._pending_account_key = None
        self._tasks.pop(pending_child.account_key, None)

        logger.info(
            "weixin_oc_hub(%s): duplicate account login reused existing key "
            "%s(account=%s), discarded pending key %s",
            self.meta().id,
            registered_child.account_key,
            registered_child.account_id,
            pending_child.account_key,
        )

        await self.save_child_account_state(registered_child)

    async def save_child_account_state(
        self,
        child: _WeixinOCHubAccountAdapter,
    ) -> None:
        if child.is_pending and child.token and child.account_id:
            registered_child = self._find_registered_account_by_account_id(
                child.account_id
            )
            if registered_child is None:
                registered_child = self._find_registered_account_by_login_user_id(
                    child.login_user_id
                )
            if registered_child is None:
                registered_child = self._find_single_disconnected_registered_account()
            if registered_child is not None:
                await self._reuse_registered_account_for_pending_login(
                    child,
                    registered_child,
                )
                if self._auto_qr_rotate_enabled:
                    await self._ensure_pending_login()
                return

        reconnected = await self._finish_reconnect_if_ready(child)
        promoted = await self._promote_pending_if_ready(child)
        if child.is_pending:
            child._sync_client_state()
            child._context_tokens_dirty = False
            return

        async with self._state_lock:
            raw_accounts = self._get_raw_accounts()
            existing_account: dict[str, Any] | None = None

            for raw_account in raw_accounts:
                if (
                    isinstance(raw_account, dict)
                    and raw_account.get("key") == child.account_key
                ):
                    existing_account = raw_account
                    break

            updated = self._build_account_state_mapping(child, existing_account)

            if existing_account is not None:
                existing_account.update(updated)
            else:
                raw_accounts.append(updated)

            serialized_accounts = _dump_accounts_json(raw_accounts)
            self.config["accounts"] = serialized_accounts

            for platform in astrbot_config.get("platform", []):
                if not isinstance(platform, dict):
                    continue
                if platform.get("id") != self.config.get("id"):
                    continue
                if platform.get("type") != self.config.get("type"):
                    continue
                platform["accounts"] = serialized_accounts
                break

            child.config["weixin_oc_token"] = updated["token"]
            child.config["weixin_oc_account_id"] = updated["account_id"]
            child.config["weixin_oc_login_user_id"] = updated["login_user_id"]
            child.config["weixin_oc_sync_buf"] = updated["sync_buf"]
            child.config["weixin_oc_base_url"] = updated["base_url"]
            child.config["weixin_oc_context_tokens"] = updated["context_tokens"]
            child.account_id = updated["account_id"] or None
            child.login_user_id = updated["login_user_id"] or None
            child.base_url = updated["base_url"]
            child._sync_buf = updated["sync_buf"]
            child._context_tokens = dict(updated["context_tokens"])
            child._sync_client_state()
            child._context_tokens_dirty = False
            astrbot_config.save_config()

        if (promoted or reconnected) and self._auto_qr_rotate_enabled:
            await self._ensure_pending_login()

    def _build_account_state_mapping(
        self,
        child: _WeixinOCHubAccountAdapter,
        existing_account: dict[str, Any] | None,
    ) -> dict[str, Any]:
        existing_account = existing_account or {}
        existing_context_tokens = normalize_context_tokens(
            existing_account.get("context_tokens", {})
        )
        current_context_tokens = normalize_context_tokens(child._context_tokens)
        context_tokens = {**existing_context_tokens, **current_context_tokens}

        token = child.token or ""
        if child._hub_reconnect_pending and not token:
            token = str(existing_account.get("token") or "")

        account_id = child.account_id or str(existing_account.get("account_id") or "")
        login_user_id = child.login_user_id or str(
            existing_account.get("login_user_id")
            or existing_account.get("user_id")
            or ""
        )
        sync_buf = child._sync_buf or str(existing_account.get("sync_buf") or "")
        base_url = child.base_url or str(existing_account.get("base_url") or "")

        return {
            "key": child.account_key,
            "display_name": child.account_display_name
            or str(existing_account.get("display_name") or child.account_key),
            "enabled": True,
            "bot_type": child.bot_type or str(existing_account.get("bot_type") or "3"),
            "token": token,
            "account_id": account_id,
            "login_user_id": login_user_id,
            "base_url": base_url,
            "sync_buf": sync_buf,
            "context_tokens": context_tokens,
        }

    def route_event(self, event: AstrMessageEvent) -> None:
        self.commit_event(event)

    async def _run_account(self, child: _WeixinOCHubAccountAdapter) -> None:
        while not self._shutdown_event.is_set() and not child._shutdown_event.is_set():
            try:
                await child.run()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception(
                    "weixin_oc_hub(%s/%s): child task crashed: %s",
                    self.meta().id,
                    child.account_key,
                    exc,
                )
            if not self._shutdown_event.is_set():
                await asyncio.sleep(5)

    async def run(self) -> None:
        await self._start_qr_server()
        for child in self._accounts.values():
            self._start_child_task(child)

        await self._ensure_pending_login()

        try:
            await self._shutdown_event.wait()
        except asyncio.CancelledError:
            raise
        finally:
            await self.terminate()

    async def terminate(self) -> None:
        self._shutdown_event.set()
        children = list(self._accounts.values())
        if self._pending_child is not None:
            children.append(self._pending_child)
        for child in children:
            try:
                await child.terminate()
            except Exception:
                logger.warning(
                    "weixin_oc_hub(%s): failed to terminate child %s",
                    self.meta().id,
                    child.account_key,
                    exc_info=True,
                )

        for task in self._tasks.values():
            if not task.done():
                task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks.values(), return_exceptions=True)
        self._tasks.clear()
        await self._stop_qr_server()

    async def send_by_session(
        self,
        session: MessageSesion,
        message_chain: MessageChain,
    ) -> None:
        try:
            account_key, _ = parse_hub_session_id(session.session_id)
        except ValueError as exc:
            logger.warning(
                "weixin_oc_hub(%s): invalid outbound session %r: %s",
                self.meta().id,
                session.session_id,
                exc,
            )
            return

        child = self._accounts.get(account_key)
        if child is None:
            logger.warning(
                "weixin_oc_hub(%s): no registered child for key %s",
                self.meta().id,
                account_key,
            )
            return
        await child.send_by_session(session, message_chain)

    def meta(self) -> PlatformMetadata:
        return self.metadata

    def get_client(self) -> dict[str, object]:
        return {
            account_key: child.get_client()
            for account_key, child in self._accounts.items()
        }

    def _child_last_error_summary(self, child: _WeixinOCHubAccountAdapter) -> str:
        if child._last_inbound_error:
            return child._last_inbound_error
        if child.last_error:
            return child.last_error.message
        login_session = child._login_session
        if login_session and login_session.error:
            return login_session.error
        return ""

    def _registered_account_stats(self) -> list[dict[str, Any]]:
        stats = []
        for account_key, child in self._accounts.items():
            task = self._tasks.get(account_key)
            stats.append(
                {
                    "account_key": account_key,
                    "display_name": child.account_display_name,
                    "connected": bool(child.token),
                    "account_id": child.account_id,
                    "login_user_id": child.login_user_id,
                    "base_url": child.base_url,
                    "task_running": bool(task and not task.done()),
                    "reconnect_pending": bool(child._hub_reconnect_pending),
                    "sync_buf_len": len(child._sync_buf),
                    "last_error_summary": self._child_last_error_summary(child),
                }
            )
        return stats

    def _pending_login_stats(self) -> dict[str, Any] | None:
        child = self._pending_child
        if child is None:
            return None
        login_session = child._login_session
        task = self._tasks.get(child.account_key)
        mode = "reconnect" if child.account_key in self._accounts else "register"
        return {
            "mode": mode,
            "account_key": child.account_key,
            "display_name": child.account_display_name,
            "task_running": bool(task and not task.done()),
            "login_user_id": child.login_user_id,
            "qr_session_key": login_session.session_key if login_session else None,
            "qr_status": login_session.status if login_session else None,
            "qrcode": login_session.qrcode if login_session else None,
            "qrcode_img_content": (
                login_session.qrcode_img_content if login_session else None
            ),
            "qr_error": login_session.error if login_session else None,
            "last_error_summary": self._child_last_error_summary(child),
        }

    def get_stats(self) -> dict:
        stat = super().get_stats()
        stat["weixin_oc_hub"] = {
            "registered_count": len(self._accounts),
            "max_accounts": self._max_accounts,
            "auto_register": self._auto_register_enabled,
            "auto_qr_rotate": self._auto_qr_rotate_enabled,
            "qr_server": {
                "enabled": self._qr_server_enabled,
                "host": self._qr_server_host,
                "port": self._qr_server_port,
                "url": f"http://{self._qr_server_host}:{self._qr_server_port}",
            },
            "registered_accounts": self._registered_account_stats(),
            "pending_login": self._pending_login_stats(),
        }
        return stat


class _WeixinOCHubAccountAdapter(WeixinOCAdapter):
    def __init__(
        self,
        *,
        parent: WeixinOCHubAdapter,
        account_config: HubAccountConfig,
        platform_settings: dict,
        event_queue: asyncio.Queue,
        pending: bool,
    ) -> None:
        self.parent = parent
        self.account_key = account_config.key
        self.account_display_name = account_config.display_name
        self.login_user_id = account_config.login_user_id
        self.is_pending = pending
        self._hub_reconnect_pending = False
        self._hub_last_getupdates_error = ""
        self._hub_last_getupdates_error_logged_at = 0.0
        super().__init__(
            parent._build_child_platform_config(account_config),
            platform_settings,
            event_queue,
        )
        self.metadata = parent.meta()
        self.login_user_id = (
            self.login_user_id
            or str(self.config.get("weixin_oc_login_user_id") or "").strip()
            or None
        )

    def meta(self) -> PlatformMetadata:
        return self.parent.meta()

    async def _save_account_state(self) -> None:
        if self._login_session and self._login_session.user_id:
            self.login_user_id = self._login_session.user_id
        await self.parent.save_child_account_state(self)

    @staticmethod
    def _is_session_timeout_payload(data: dict[str, Any]) -> bool:
        try:
            errcode = int(data.get("errcode") or 0)
        except (TypeError, ValueError):
            errcode = 0
        errmsg = str(data.get("errmsg") or "").lower()
        return errcode == -14 or "session timeout" in errmsg

    def _should_log_getupdates_error(self, error_summary: str) -> bool:
        now = time.time()
        if error_summary != self._hub_last_getupdates_error:
            self._hub_last_getupdates_error = error_summary
            self._hub_last_getupdates_error_logged_at = now
            return True
        if now - self._hub_last_getupdates_error_logged_at >= 60:
            self._hub_last_getupdates_error_logged_at = now
            return True
        return False

    async def _poll_inbound_updates(self) -> None:
        data = await self.client.request_json(
            "POST",
            "ilink/bot/getupdates",
            payload={
                "base_info": {
                    "channel_version": "astrbot",
                },
                "get_updates_buf": self._sync_buf,
            },
            token_required=True,
            timeout_ms=self.long_poll_timeout_ms,
        )
        if not self._is_successful_api_payload(data):
            self._last_inbound_error = self._format_api_error(data)
            if self._is_session_timeout_payload(data):
                await self.parent.handle_child_session_timeout(
                    self,
                    self._last_inbound_error,
                )
                return
            if self._should_log_getupdates_error(self._last_inbound_error):
                logger.warning(
                    "weixin_oc_hub(%s/%s): getupdates error: %s",
                    self.meta().id,
                    self.account_key,
                    self._last_inbound_error,
                )
            await asyncio.sleep(5)
            return

        self._hub_last_getupdates_error = ""
        should_save_state = self._context_tokens_dirty
        if data.get("get_updates_buf"):
            self._sync_buf = str(data.get("get_updates_buf"))
            should_save_state = True

        for msg in data.get("msgs", []) if isinstance(data.get("msgs"), list) else []:
            if self._shutdown_event.is_set():
                return
            if not isinstance(msg, dict):
                continue
            await self._handle_inbound_message(msg)
        if should_save_state:
            await self._save_account_state()

    async def _start_login_session(self) -> OpenClawLoginSession:
        data = await self.client.request_json(
            "GET",
            "ilink/bot/get_bot_qrcode",
            params={"bot_type": self.bot_type},
            token_required=False,
            timeout_ms=15_000,
        )
        qrcode = str(data.get("qrcode", "")).strip()
        qrcode_url = str(data.get("qrcode_img_content", "")).strip()
        if not qrcode or not qrcode_url:
            raise RuntimeError("qrcode response missing qrcode or qrcode_img_content")

        login_session = OpenClawLoginSession(
            session_key=str(uuid.uuid4()),
            qrcode=qrcode,
            qrcode_img_content=qrcode_url,
            started_at=time.time(),
        )
        self._login_session = login_session
        self._qr_expired_count = 0
        self._last_inbound_error = ""
        logger.debug(
            "weixin_oc_hub(%s/%s): pending QR refreshed. Open QR page: http://%s:%s",
            self.meta().id,
            self.account_key,
            self.parent._qr_server_host,
            self.parent._qr_server_port,
        )
        return login_session

    def _resolve_inbound_media_dir(self) -> Path:
        media_dir = Path(get_astrbot_temp_path()) / "weixin_oc_hub" / self.account_key
        media_dir.mkdir(parents=True, exist_ok=True)
        return media_dir

    def _parse_session_for_this_account(self, session_id: str) -> str | None:
        try:
            account_key, remote_user_id = parse_hub_session_id(session_id)
        except ValueError:
            return session_id
        if account_key != self.account_key:
            logger.warning(
                "weixin_oc_hub(%s): session account %s routed to account %s",
                self.meta().id,
                account_key,
                self.account_key,
            )
            return None
        return remote_user_id

    async def send_by_session(
        self,
        session: MessageSesion,
        message_chain: MessageChain,
    ) -> None:
        remote_user_id = self._parse_session_for_this_account(session.session_id)
        if not remote_user_id:
            return
        remote_session = MessageSesion(
            platform_name=self.meta().id,
            message_type=session.message_type,
            session_id=remote_user_id,
        )
        await super().send_by_session(remote_session, message_chain)

    async def start_typing(self, user_id: str, owner_id: str) -> None:
        remote_user_id = self._parse_session_for_this_account(user_id)
        if remote_user_id:
            await super().start_typing(remote_user_id, owner_id)

    async def stop_typing(self, user_id: str, owner_id: str) -> None:
        remote_user_id = self._parse_session_for_this_account(user_id)
        if remote_user_id:
            await super().stop_typing(remote_user_id, owner_id)

    def commit_event(self, event: AstrMessageEvent) -> None:
        remote_session_id = event.session_id
        hub_session_id = build_hub_session_id(self.account_key, remote_session_id)
        event.message_obj.session_id = hub_session_id
        event.message_obj.self_id = self.account_id or self.account_key
        if isinstance(event.message_obj.raw_message, dict):
            event.message_obj.raw_message["weixin_oc_hub_account_key"] = (
                self.account_key
            )
            event.message_obj.raw_message["weixin_oc_hub_account_name"] = (
                self.account_display_name
            )
        event.session_id = hub_session_id
        self.parent.route_event(event)
