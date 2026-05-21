# ruff: noqa: E402, I001

import asyncio
import json
import os
from pathlib import Path
import sys
from unittest.mock import AsyncMock

import pytest
from aiohttp.test_utils import make_mocked_request

ASTRBOT_ROOT = Path(__file__).resolve().parents[4]
os.environ.setdefault("ASTRBOT_ROOT", str(ASTRBOT_ROOT))
if str(ASTRBOT_ROOT) not in sys.path:
    sys.path.insert(0, str(ASTRBOT_ROOT))
PLUGIN_ROOT = Path(__file__).resolve().parents[2]
if str(PLUGIN_ROOT) not in sys.path:
    sys.path.insert(0, str(PLUGIN_ROOT))

from astrbot.api.event import MessageChain
from astrbot.api.message_components import Plain
from astrbot.core.platform.astr_message_event import MessageSesion
from astrbot.core.platform.message_type import MessageType
from astrbot.core.platform.sources.weixin_oc.weixin_oc_adapter import (
    OpenClawLoginSession,
)

from astrbot_plugin_wexin_oc_hub.weixin_oc_hub_adapter import WeixinOCHubAdapter


def test_default_accounts_is_empty():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": "[]",
        },
        {},
        asyncio.Queue(),
    )

    assert adapter.config["accounts"] == "[]"
    assert adapter._accounts == {}


def test_default_qr_server_config():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": "[]",
        },
        {},
        asyncio.Queue(),
    )

    assert not adapter._qr_server_enabled
    assert adapter._qr_server_host == "127.0.0.1"
    assert adapter._qr_server_port == 6196
    assert adapter._qr_server_token == ""


def test_qr_server_token_auth():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": "[]",
            "qr_server_token": "secret",
        },
        {},
        asyncio.Queue(),
    )

    assert adapter._is_qr_request_authorized(
        make_mocked_request("GET", "/?token=secret")
    )
    assert adapter._is_qr_request_authorized(
        make_mocked_request("GET", "/", headers={"Authorization": "Bearer secret"})
    )
    assert adapter._is_qr_request_authorized(
        make_mocked_request("GET", "/", headers={"X-Weixin-OC-Hub-Token": "secret"})
    )
    assert not adapter._is_qr_request_authorized(make_mocked_request("GET", "/"))


def test_qr_png_requires_pending_login_session():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": "[]",
        },
        {},
        asyncio.Queue(),
    )

    assert adapter.build_pending_qr_png() is None


@pytest.mark.asyncio
async def test_qr_png_can_be_saved_for_pending_login(tmp_path):
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": "[]",
            "max_accounts": 1,
        },
        {},
        asyncio.Queue(),
    )
    adapter._start_child_task = lambda child: None
    await adapter._ensure_pending_login()
    assert adapter._pending_child is not None
    adapter._pending_child._login_session = OpenClawLoginSession(
        session_key="session",
        qrcode="qr",
        qrcode_img_content="https://example.com/login",
        started_at=0,
    )

    path = tmp_path / "qr.png"

    assert adapter.save_pending_qr_png(path)
    assert path.read_bytes().startswith(b"\x89PNG")
    await adapter.terminate()


def test_accounts_object_object_string_is_ignored():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": "[object Object]",
        },
        {},
        asyncio.Queue(),
    )

    assert adapter.config["accounts"] == "[]"
    assert adapter._accounts == {}


def test_accounts_json_string_is_loaded_for_recovery():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": json.dumps(
                [
                    {
                        "key": "wx_001",
                        "display_name": "微信窗口 1",
                        "token": "token",
                        "account_id": "account",
                    }
                ]
            ),
        },
        {},
        asyncio.Queue(),
    )

    assert list(adapter._accounts) == ["wx_001"]
    assert json.loads(adapter.config["accounts"])[0]["account_id"] == "account"


def test_hub_rejects_duplicate_accounts():
    with pytest.raises(ValueError):
        WeixinOCHubAdapter(
            {
                "id": "hub",
                "type": "weixin_oc_hub",
                "accounts": [
                    {"key": "primary"},
                    {"key": "primary"},
                ],
            },
            {},
            asyncio.Queue(),
        )


@pytest.mark.asyncio
async def test_hub_routes_outbound_to_account():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": [
                {"key": "primary", "enabled": True},
                {"key": "secondary", "enabled": True},
            ],
        },
        {},
        asyncio.Queue(),
    )
    adapter._accounts["primary"].send_by_session = AsyncMock()
    adapter._accounts["secondary"].send_by_session = AsyncMock()

    session = MessageSesion(
        platform_name="hub",
        message_type=MessageType.FRIEND_MESSAGE,
        session_id="secondary%wx_user_1",
    )
    chain = MessageChain([Plain("hello")])
    await adapter.send_by_session(session, chain)

    adapter._accounts["primary"].send_by_session.assert_not_awaited()
    adapter._accounts["secondary"].send_by_session.assert_awaited_once_with(
        session,
        chain,
    )


@pytest.mark.asyncio
async def test_ensure_pending_login_creates_generated_slot():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": "[]",
            "max_accounts": 2,
            "account_key_prefix": "wx",
        },
        {},
        asyncio.Queue(),
    )
    adapter._start_child_task = lambda child: None

    await adapter._ensure_pending_login()

    assert adapter._pending_account_key == "wx_001"
    assert adapter._pending_child is not None
    assert adapter._pending_child.is_pending
    assert adapter.config["accounts"] == "[]"
    await adapter.terminate()


@pytest.mark.asyncio
async def test_pending_promotes_and_rotates_next_login():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": "[]",
            "max_accounts": 2,
            "account_key_prefix": "wx",
        },
        {},
        asyncio.Queue(),
    )
    adapter._start_child_task = lambda child: None
    await adapter._ensure_pending_login()
    pending = adapter._pending_child
    assert pending is not None
    pending.token = "token"
    pending.account_id = "account"

    await adapter.save_child_account_state(pending)

    assert "wx_001" in adapter._accounts
    assert not adapter._accounts["wx_001"].is_pending
    assert adapter._pending_child is not None
    assert adapter._pending_child.account_key == "wx_002"
    assert json.loads(adapter.config["accounts"])[0]["key"] == "wx_001"
    await adapter.terminate()


@pytest.mark.asyncio
async def test_does_not_create_pending_when_max_reached():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": [{"key": "wx_001", "enabled": True}],
            "max_accounts": 1,
        },
        {},
        asyncio.Queue(),
    )
    adapter._start_child_task = lambda child: None

    await adapter._ensure_pending_login()

    assert adapter._pending_child is None


@pytest.mark.asyncio
async def test_session_timeout_reuses_registered_slot_and_discards_new_pending():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": [
                {
                    "key": "wx_001",
                    "enabled": True,
                    "token": "old-token-1",
                    "account_id": "old-account-1",
                    "sync_buf": "old-sync-1",
                    "context_tokens": {"remote-user": "old-context-1"},
                },
                {
                    "key": "wx_002",
                    "enabled": True,
                    "token": "old-token-2",
                    "account_id": "old-account-2",
                },
            ],
            "max_accounts": 3,
        },
        {},
        asyncio.Queue(),
    )
    adapter._start_child_task = lambda child: None
    await adapter._ensure_pending_login()
    new_registration_pending = adapter._pending_child
    assert new_registration_pending is not None
    assert new_registration_pending.account_key == "wx_003"

    child = adapter._accounts["wx_001"]
    await adapter.handle_child_session_timeout(
        child,
        "ret=0, errcode=-14, errmsg=session timeout",
    )

    assert child.token is None
    assert child._hub_reconnect_pending
    assert adapter._pending_child is child
    assert adapter._pending_account_key == "wx_001"
    assert new_registration_pending._shutdown_event.is_set()
    saved_accounts = json.loads(adapter.config["accounts"])
    assert saved_accounts[0]["key"] == "wx_001"
    assert saved_accounts[0]["token"] == "old-token-1"
    assert saved_accounts[0]["account_id"] == "old-account-1"
    assert saved_accounts[0]["sync_buf"] == "old-sync-1"
    assert saved_accounts[0]["context_tokens"] == {"remote-user": "old-context-1"}
    assert [account["key"] for account in saved_accounts] == ["wx_001", "wx_002"]
    await adapter.terminate()


@pytest.mark.asyncio
async def test_reconnect_login_updates_original_key_without_new_registered_session():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": [
                {
                    "key": "wx_001",
                    "enabled": True,
                    "token": "old-token-1",
                    "account_id": "old-account-1",
                    "sync_buf": "old-sync-1",
                    "context_tokens": {"remote-user": "old-context-1"},
                },
                {
                    "key": "wx_002",
                    "enabled": True,
                    "token": "old-token-2",
                    "account_id": "old-account-2",
                },
            ],
            "max_accounts": 3,
        },
        {},
        asyncio.Queue(),
    )
    adapter._start_child_task = lambda child: None
    await adapter._ensure_pending_login()
    child = adapter._accounts["wx_001"]
    await adapter.handle_child_session_timeout(
        child,
        "ret=0, errcode=-14, errmsg=session timeout",
    )

    child.token = "new-token"
    child.account_id = "new-account"
    await adapter.save_child_account_state(child)

    saved_accounts = json.loads(adapter.config["accounts"])
    assert [account["key"] for account in saved_accounts] == ["wx_001", "wx_002"]
    assert saved_accounts[0]["token"] == "new-token"
    assert saved_accounts[0]["account_id"] == "new-account"
    assert saved_accounts[0]["sync_buf"] == "old-sync-1"
    assert saved_accounts[0]["context_tokens"] == {"remote-user": "old-context-1"}
    assert not child._hub_reconnect_pending
    assert adapter._pending_child is not child
    assert adapter._pending_child is not None
    assert adapter._pending_child.account_key == "wx_003"
    await adapter.terminate()


@pytest.mark.asyncio
async def test_pending_login_with_same_login_user_reuses_existing_session_key():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": [
                {
                    "key": "wx_001",
                    "enabled": True,
                    "token": "old-token",
                    "account_id": "old-account",
                    "login_user_id": "same-login-user",
                    "sync_buf": "old-sync",
                    "context_tokens": {"remote-user": "old-context"},
                }
            ],
            "max_accounts": 2,
        },
        {},
        asyncio.Queue(),
    )
    adapter._start_child_task = lambda child: None
    await adapter._ensure_pending_login()
    pending = adapter._pending_child
    assert pending is not None
    assert pending.account_key == "wx_002"

    pending.token = "new-token"
    pending.account_id = "new-account"
    pending.login_user_id = "same-login-user"
    await adapter.save_child_account_state(pending)

    saved_accounts = json.loads(adapter.config["accounts"])
    assert [account["key"] for account in saved_accounts] == ["wx_001"]
    assert saved_accounts[0]["token"] == "new-token"
    assert saved_accounts[0]["account_id"] == "new-account"
    assert saved_accounts[0]["login_user_id"] == "same-login-user"
    assert saved_accounts[0]["sync_buf"] == "old-sync"
    assert saved_accounts[0]["context_tokens"] == {"remote-user": "old-context"}
    assert adapter._accounts["wx_001"].token == "new-token"
    assert pending._shutdown_event.is_set()
    await adapter.terminate()


@pytest.mark.asyncio
async def test_single_disconnected_account_reuses_pending_login_without_login_user_id():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": [
                {
                    "key": "wx_001",
                    "enabled": True,
                    "token": "old-token",
                    "account_id": "old-account",
                    "sync_buf": "old-sync",
                    "context_tokens": {"remote-user": "old-context"},
                }
            ],
            "max_accounts": 2,
        },
        {},
        asyncio.Queue(),
    )
    adapter._start_child_task = lambda child: None
    await adapter._ensure_pending_login()
    pending = adapter._pending_child
    assert pending is not None

    child = adapter._accounts["wx_001"]
    child.token = None
    child._last_inbound_error = "ret=0, errcode=-14, errmsg=session timeout"

    pending.token = "new-token"
    pending.account_id = "new-account"
    await adapter.save_child_account_state(pending)

    saved_accounts = json.loads(adapter.config["accounts"])
    assert [account["key"] for account in saved_accounts] == ["wx_001"]
    assert saved_accounts[0]["token"] == "new-token"
    assert saved_accounts[0]["account_id"] == "new-account"
    assert saved_accounts[0]["sync_buf"] == "old-sync"
    assert saved_accounts[0]["context_tokens"] == {"remote-user": "old-context"}
    assert adapter._accounts["wx_001"].token == "new-token"
    assert pending._shutdown_event.is_set()
    await adapter.terminate()


@pytest.mark.asyncio
async def test_child_getupdates_session_timeout_delegates_reconnect_handling():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": [
                {
                    "key": "wx_001",
                    "enabled": True,
                    "token": "old-token",
                    "account_id": "old-account",
                }
            ],
        },
        {},
        asyncio.Queue(),
    )
    child = adapter._accounts["wx_001"]
    child.client.request_json = AsyncMock(
        return_value={"ret": 0, "errcode": -14, "errmsg": "session timeout"}
    )
    adapter.handle_child_session_timeout = AsyncMock()

    await child._poll_inbound_updates()

    adapter.handle_child_session_timeout.assert_awaited_once_with(
        child,
        "ret=0, errcode=-14, errmsg=session timeout",
    )
    await adapter.terminate()
