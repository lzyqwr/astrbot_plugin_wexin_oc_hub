import pytest

from astrbot_plugin_wexin_oc_hub.models import (
    HubAccountConfig,
    build_hub_session_id,
    parse_hub_session_id,
    validate_account_key,
)


def test_rejects_invalid_account_keys():
    for key in ("bad:key", "bad!key", "bad%key", "bad key", ""):
        with pytest.raises(ValueError):
            validate_account_key(key)


def test_builds_and_parses_hub_session_id():
    session_id = build_hub_session_id("primary", "wx_user_1")

    assert session_id == "primary%wx_user_1"
    assert parse_hub_session_id(session_id) == ("primary", "wx_user_1")


def test_normalizes_account_config():
    account = HubAccountConfig.from_mapping(
        {
            "key": "primary",
            "display_name": "",
            "enabled": True,
            "token": " token ",
            "account_id": " account ",
            "context_tokens": {" user ": " ctx ", "": "ignored"},
        },
        index=0,
        default_bot_type="3",
        default_base_url="https://example.com/",
        default_key="wx_001",
        default_display_name="微信窗口 1",
    )

    assert account.key == "primary"
    assert account.display_name == "primary"
    assert account.token == "token"
    assert account.account_id == "account"
    assert account.base_url == "https://example.com"
    assert account.context_tokens == {"user": "ctx"}


def test_uses_generated_key_when_missing():
    account = HubAccountConfig.from_mapping(
        {},
        index=0,
        default_bot_type="3",
        default_base_url="https://example.com",
        default_key="wx_001",
        default_display_name="微信窗口 1",
    )

    assert account.key == "wx_001"
    assert account.display_name == "微信窗口 1"
