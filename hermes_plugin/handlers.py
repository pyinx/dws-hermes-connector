"""Tool handlers for dingtalk_search, dingtalk_forward, dingtalk_combine_forward."""

import asyncio
import json
import os
from pathlib import Path
from typing import Any, Optional

DINGTALK_AVAILABLE = False
_ADAPTER = None


def set_adapter(adapter) -> None:
    global _ADAPTER, DINGTALK_AVAILABLE
    _ADAPTER = adapter
    DINGTALK_AVAILABLE = adapter is not None


def check_available() -> bool:
    return DINGTALK_AVAILABLE and _ADAPTER is not None and _ADAPTER._cli is not None


def _run_async(coro):
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None

    if loop and loop.is_running():
        import concurrent.futures
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            return pool.submit(asyncio.run, coro).result()
    return asyncio.run(coro)


def handle_search(args: dict) -> str:
    if not check_available():
        return json.dumps({"error": "DingTalk dws connector not available"}, ensure_ascii=False)

    query = args.get("query")
    filters: dict[str, Any] = {}
    for key in ("user", "users", "sender_ids", "at_me", "at_ids", "conversation_ids", "start", "end", "limit", "cursor"):
        if key in args and args[key] is not None:
            if key == "at_me":
                filters["at_me"] = bool(args[key])
            elif key in ("sender_ids",):
                filters["sender_ids"] = str(args[key])
            else:
                filters[key] = args[key]

    try:
        result = _run_async(_ADAPTER.search_messages(query, **filters))
        return json.dumps(result, ensure_ascii=False, default=str)
    except Exception as exc:
        return json.dumps({"error": str(exc)}, ensure_ascii=False)


def handle_forward(args: dict) -> str:
    if not check_available():
        return json.dumps({"error": "DingTalk dws connector not available"}, ensure_ascii=False)

    src = args.get("src_conversation_id") or args.get("src_conv")
    msg_id = args.get("msg_id") or args.get("message_id")
    dest = args.get("dest_conversation_id") or args.get("dest_conv")

    if not src or not msg_id or not dest:
        return json.dumps({"error": "src_conversation_id, msg_id, dest_conversation_id are all required"}, ensure_ascii=False)

    try:
        result = _run_async(_ADAPTER.forward_message(src, msg_id, dest))
        return json.dumps(result, ensure_ascii=False, default=str)
    except Exception as exc:
        return json.dumps({"error": str(exc)}, ensure_ascii=False)


def handle_combine_forward(args: dict) -> str:
    if not check_available():
        return json.dumps({"error": "DingTalk dws connector not available"}, ensure_ascii=False)

    src = args.get("src_conversation_id") or args.get("src_conv")
    msg_ids = args.get("msg_ids") or args.get("message_ids")
    dest = args.get("dest_conversation_id") or args.get("dest_conv")

    if not src or not dest:
        return json.dumps({"error": "src_conversation_id and dest_conversation_id are required"}, ensure_ascii=False)
    if isinstance(msg_ids, str):
        msg_ids = [m.strip() for m in msg_ids.split(",") if m.strip()]
    if not msg_ids or not isinstance(msg_ids, list):
        return json.dumps({"error": "msg_ids must be a non-empty list of message IDs"}, ensure_ascii=False)

    try:
        result = _run_async(_ADAPTER.combine_forward(src, msg_ids, dest))
        return json.dumps(result, ensure_ascii=False, default=str)
    except Exception as exc:
        return json.dumps({"error": str(exc)}, ensure_ascii=False)


SEARCH_SCHEMA = {
    "type": "function",
    "function": {
        "name": "dingtalk_search",
        "description": "Search DingTalk messages across conversations by keyword, sender, time range, etc. Powered by dws CLI.",
        "parameters": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Search keyword (optional)"},
                "user": {"type": "string", "description": "Sender userId (comma-separated for multiple)"},
                "users": {"type": "string", "description": "Sender userId list, comma-separated"},
                "sender_ids": {"type": "string", "description": "Sender openDingTalkId list, comma-separated"},
                "at_me": {"type": "boolean", "description": "Only search messages that @me"},
                "at_ids": {"type": "string", "description": "@-mentioned user openDingTalkId list, comma-separated"},
                "conversation_ids": {"type": "string", "description": "Conversation openConversationId list, comma-separated"},
                "start": {"type": "string", "description": "Start time, ISO-8601 (e.g. 2026-04-01T00:00:00+08:00)"},
                "end": {"type": "string", "description": "End time, ISO-8601"},
                "limit": {"type": "integer", "description": "Max results to return (default 20)"},
                "cursor": {"type": "string", "description": "Pagination cursor (default '0')"},
            },
            "required": [],
        },
    },
}

FORWARD_SCHEMA = {
    "type": "function",
    "function": {
        "name": "dingtalk_forward",
        "description": "Forward a single DingTalk message from one conversation to another (group→group, group→DM, DM→group, DM→DM all supported).",
        "parameters": {
            "type": "object",
            "properties": {
                "src_conversation_id": {"type": "string", "description": "Source conversation openConversationId"},
                "msg_id": {"type": "string", "description": "Message openMessageId to forward"},
                "dest_conversation_id": {"type": "string", "description": "Destination conversation openConversationId"},
            },
            "required": ["src_conversation_id", "msg_id", "dest_conversation_id"],
        },
    },
}

COMBINE_FORWARD_SCHEMA = {
    "type": "function",
    "function": {
        "name": "dingtalk_combine_forward",
        "description": "Forward multiple DingTalk messages as a combined (merged) forward from one conversation to another.",
        "parameters": {
            "type": "object",
            "properties": {
                "src_conversation_id": {"type": "string", "description": "Source conversation openConversationId"},
                "msg_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "List of message openMessageIds to forward",
                },
                "dest_conversation_id": {"type": "string", "description": "Destination conversation openConversationId"},
            },
            "required": ["src_conversation_id", "msg_ids", "dest_conversation_id"],
        },
    },
}
