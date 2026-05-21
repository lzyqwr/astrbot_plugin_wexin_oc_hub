from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

SESSION_SEPARATOR = "%"
FORBIDDEN_ACCOUNT_KEY_CHARS = {":", "!", SESSION_SEPARATOR}


@dataclass
class HubAccountConfig:
    key: str
    display_name: str
    enabled: bool = True
    bot_type: str = "3"
    token: str | None = None
    account_id: str | None = None
    login_user_id: str | None = None
    base_url: str | None = None
    sync_buf: str = ""
    context_tokens: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_mapping(
        cls,
        raw: dict[str, Any],
        *,
        index: int,
        default_bot_type: str,
        default_base_url: str,
        default_key: str | None = None,
        default_display_name: str | None = None,
    ) -> HubAccountConfig:
        raw_key = normalize_optional_str(raw.get("key"))
        key = str(raw_key or default_key or f"account_{index + 1}").strip()
        validate_account_key(key)

        display_default = default_display_name if raw_key is None else key
        display_name = str(raw.get("display_name") or display_default or key).strip()
        display_name = display_name or key
        raw_tokens = raw.get("context_tokens", {})
        context_tokens = normalize_context_tokens(raw_tokens)

        return cls(
            key=key,
            display_name=display_name,
            enabled=bool(raw.get("enabled", True)),
            bot_type=str(raw.get("bot_type") or default_bot_type or "3"),
            token=normalize_optional_str(raw.get("token")),
            account_id=normalize_optional_str(raw.get("account_id")),
            login_user_id=normalize_optional_str(
                raw.get("login_user_id") or raw.get("user_id")
            ),
            base_url=(
                normalize_optional_str(raw.get("base_url"))
                or default_base_url.rstrip("/")
            ),
            sync_buf=str(raw.get("sync_buf") or ""),
            context_tokens=context_tokens,
        )

    def to_mapping(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "display_name": self.display_name,
            "enabled": self.enabled,
            "bot_type": self.bot_type,
            "token": self.token or "",
            "account_id": self.account_id or "",
            "login_user_id": self.login_user_id or "",
            "base_url": self.base_url or "",
            "sync_buf": self.sync_buf,
            "context_tokens": dict(self.context_tokens),
        }


def normalize_optional_str(value: Any) -> str | None:
    normalized = str(value or "").strip()
    return normalized or None


def normalize_context_tokens(raw_tokens: Any) -> dict[str, str]:
    if not isinstance(raw_tokens, dict):
        return {}

    normalized: dict[str, str] = {}
    for user_id, token in raw_tokens.items():
        normalized_user_id = str(user_id).strip()
        normalized_token = str(token).strip()
        if normalized_user_id and normalized_token:
            normalized[normalized_user_id] = normalized_token
    return normalized


def validate_account_key(key: str) -> None:
    if not key:
        raise ValueError("account key cannot be empty")
    if any(char in key for char in FORBIDDEN_ACCOUNT_KEY_CHARS):
        raise ValueError("account key cannot contain ':', '!' or '%'")
    if any(char.isspace() for char in key):
        raise ValueError("account key cannot contain whitespace")


def build_hub_session_id(account_key: str, remote_user_id: str) -> str:
    validate_account_key(account_key)
    remote_user_id = str(remote_user_id).strip()
    if not remote_user_id:
        raise ValueError("remote user id cannot be empty")
    return f"{account_key}{SESSION_SEPARATOR}{remote_user_id}"


def parse_hub_session_id(session_id: str) -> tuple[str, str]:
    account_key, separator, remote_user_id = str(session_id).partition(
        SESSION_SEPARATOR
    )
    if not separator:
        raise ValueError(
            "weixin_oc_hub session id must be '<account_key>%<remote_user_id>'"
        )
    validate_account_key(account_key)
    remote_user_id = remote_user_id.strip()
    if not remote_user_id:
        raise ValueError("remote user id cannot be empty")
    return account_key, remote_user_id
