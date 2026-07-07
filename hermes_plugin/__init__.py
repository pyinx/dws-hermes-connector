"""Hermes plugin registration: exposes dingtalk_search / dingtalk_forward / dingtalk_combine_forward."""

from . import handlers


def register(ctx) -> None:
    ctx.register_tool(
        name="dingtalk_search",
        toolset="dws_dingtalk_extra",
        schema=handlers.SEARCH_SCHEMA,
        handler=handlers.handle_search,
        check_fn=handlers.check_available,
        description="Search DingTalk messages across conversations (dws CLI)",
    )
    ctx.register_tool(
        name="dingtalk_forward",
        toolset="dws_dingtalk_extra",
        schema=handlers.FORWARD_SCHEMA,
        handler=handlers.handle_forward,
        check_fn=handlers.check_available,
        description="Forward a single DingTalk message to another conversation",
    )
    ctx.register_tool(
        name="dingtalk_combine_forward",
        toolset="dws_dingtalk_extra",
        schema=handlers.COMBINE_FORWARD_SCHEMA,
        handler=handlers.handle_combine_forward,
        check_fn=handlers.check_available,
        description="Forward multiple DingTalk messages as a combined forward",
    )


def attach_adapter(adapter) -> None:
    handlers.set_adapter(adapter)
