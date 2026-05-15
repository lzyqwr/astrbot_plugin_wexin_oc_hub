from astrbot.api.star import Context, Star, register


@register(
    "astrbot_plugin_wexin_oc_hub",
    "lzy89",
    "Multi-account Weixin OpenClaw platform adapter for AstrBot.",
    "0.1.0",
)
class WeixinOCHubPlugin(Star):
    def __init__(self, context: Context):
        super().__init__(context)
        from . import weixin_oc_hub_adapter  # noqa: F401
