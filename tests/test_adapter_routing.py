import asyncio
import os
from pathlib import Path
import sys
from unittest.mock import AsyncMock

import pytest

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

from astrbot_plugin_wexin_oc_hub.weixin_oc_hub_adapter import WeixinOCHubAdapter


def test_default_accounts_is_empty():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": [],
        },
        {},
        asyncio.Queue(),
    )

    assert adapter.config["accounts"] == []
    assert adapter._accounts == {}


def test_default_qr_server_config():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": [],
        },
        {},
        asyncio.Queue(),
    )

    assert adapter._qr_server_enabled
    assert adapter._qr_server_host == "0.0.0.0"
    assert adapter._qr_server_port == 6196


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
            "accounts": [],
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
    await adapter.terminate()


@pytest.mark.asyncio
async def test_pending_promotes_and_rotates_next_login():
    adapter = WeixinOCHubAdapter(
        {
            "id": "hub",
            "type": "weixin_oc_hub",
            "accounts": [],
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
    assert adapter.config["accounts"][0]["key"] == "wx_001"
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
