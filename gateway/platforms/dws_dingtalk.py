"""
DingTalk platform adapter using dws CLI (user-identity, no robot).

Uses the DingTalk Workspace CLI (dws) to send and receive messages under the
current user's identity. Each Hermes Profile gets an isolated dws configuration
via subprocess-scoped environment variables (DWS_CONFIG_DIR / DWS_KEYCHAIN_DIR /
DWS_DISABLE_KEYCHAIN=1). The Python process's global environment is never
modified.

Requires:
    dws CLI installed and authenticated per Profile:
        DWS_CONFIG_DIR=<profile_dws_dir> dws auth login

Configuration in config.yaml:
    platforms:
      dingtalk:
        enabled: true
        extra:
          dws_bin: "dws"
          data_dir: "~/.hermes/dws_data"
          poll_interval: 3.0
          poll_lookback_seconds: 300
          max_messages_per_poll: 100
          require_mention: false
          mention_patterns: []
          allowed_users: []
          search_default_limit: 20
"""

import asyncio
import json
import logging
import os
import shutil
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional

from gateway.config import Platform, PlatformConfig
from gateway.platforms.helpers import MessageDeduplicator
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
    cache_audio_from_bytes,
    cache_document_from_bytes,
    cache_image_from_bytes,
)

logger = logging.getLogger(__name__)

DWS_TIMEOUT_SECONDS = 30
STATE_FILENAME = "dws_connector_state.json"


@dataclass
class _PollState:
    last_poll_time: str = ""
    self_user_id: str = ""
    processed_msg_ids: list[str] = field(default_factory=list)
    _path: Optional[Path] = field(default=None, repr=False)

    def bind(self, path: Path) -> None:
        self._path = path

    def load(self) -> None:
        if self._path is None or not self._path.exists():
            return
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
            self.last_poll_time = data.get("last_poll_time", "")
            self.self_user_id = data.get("self_user_id", "")
            self.processed_msg_ids = list(data.get("processed_msg_ids", []))
        except (json.JSONDecodeError, OSError) as exc:
            logger.warning("[%s] Failed to load poll state from %s: %s", __name__, self._path, exc)

    def save(self) -> None:
        if self._path is None:
            return
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            data = {
                "last_poll_time": self.last_poll_time,
                "self_user_id": self.self_user_id,
                "processed_msg_ids": self.processed_msg_ids[-2000:],
            }
            self._path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
        except OSError as exc:
            logger.warning("[%s] Failed to save poll state to %s: %s", __name__, self._path, exc)


class _DwsCli:
    """Async wrapper around the dws CLI with Profile-scoped environment."""

    def __init__(self, dws_bin: str, profile_name: str, data_dir: Path):
        self._dws_bin = dws_bin
        self._profile_name = profile_name
        self._dws_config_dir = data_dir / profile_name / ".dws"
        self._dws_keychain_dir = data_dir / profile_name / ".keychain"
        self._env = {
            **os.environ,
            "DWS_CONFIG_DIR": str(self._dws_config_dir),
            "DWS_KEYCHAIN_DIR": str(self._dws_keychain_dir),
            "DWS_DISABLE_KEYCHAIN": "1",
        }

    @property
    def config_dir(self) -> Path:
        return self._dws_config_dir

    @property
    def keychain_dir(self) -> Path:
        return self._dws_keychain_dir

    def ensure_dirs(self) -> None:
        self._dws_config_dir.mkdir(parents=True, exist_ok=True)
        self._dws_keychain_dir.mkdir(parents=True, exist_ok=True)

    async def run(self, *args: str, timeout: float = DWS_TIMEOUT_SECONDS) -> dict:
        cmd = [self._dws_bin, *args, "--format", "json"]
        logger.debug("[dws:%s] %s", self._profile_name, " ".join(cmd))
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            env=self._env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.communicate()
            raise RuntimeError(f"dws {args[0] if args else '?'} timed out after {timeout}s")

        stdout_text = stdout.decode("utf-8", errors="replace").strip()
        if proc.returncode != 0:
            stderr_text = stderr.decode("utf-8", errors="replace").strip()
            raise RuntimeError(
                f"dws {' '.join(args)} failed (rc={proc.returncode}): {stderr_text or stdout_text}"
            )
        if not stdout_text:
            return {}
        try:
            return json.loads(stdout_text)
        except json.JSONDecodeError:
            return {"_raw": stdout_text}

    async def auth_status(self) -> dict:
        return await self.run("auth", "status")

    async def get_self(self) -> dict:
        return await self.run("contact", "user", "get-self")

    async def list_unread_conversations(self, count: int = 50) -> dict:
        return await self.run("chat", "message", "list-unread-conversations", "--count", str(count))

    async def list_group_messages(self, group_id: str, since: str, limit: int = 100) -> dict:
        return await self.run(
            "chat", "message", "list",
            "--group", group_id, "--time", since, "--limit", str(limit),
        )

    async def list_direct_messages(self, user_id: str, since: str, limit: int = 100) -> dict:
        return await self.run(
            "chat", "message", "list-direct",
            "--user", user_id, "--time", since, "--limit", str(limit),
        )

    async def download_media(
        self,
        resource_id: str,
        message_id: str,
        conversation_id: str,
        output_path: str,
    ) -> dict:
        return await self.run(
            "chat", "message", "download-media",
            "--type", "mediaId",
            "--resource-id", resource_id,
            "--message-id", message_id,
            "--open-conversation-id", conversation_id,
            "--output", output_path,
            timeout=60,
        )

    async def send_message(
        self,
        text: str,
        *,
        group: Optional[str] = None,
        user: Optional[str] = None,
        title: Optional[str] = None,
        at_all: bool = False,
        at_open_ids: Optional[str] = None,
        uuid: Optional[str] = None,
    ) -> dict:
        args = ["chat", "message", "send"]
        if group:
            args.extend(["--group", group])
        elif user:
            args.extend(["--user", user])
        else:
            raise ValueError("send_message requires either group or user")
        args.extend(["--text", text])
        if title:
            args.extend(["--title", title])
        if at_all:
            args.append("--at-all")
        if at_open_ids:
            args.extend(["--at-open-dingtalk-ids", at_open_ids])
        if uuid:
            args.extend(["--uuid", uuid])
        return await self.run(*args)

    async def send_reply(
        self,
        conversation_id: str,
        ref_msg_id: str,
        ref_sender: str,
        text: str,
    ) -> dict:
        return await self.run(
            "chat", "message", "reply",
            "--conversation-id", conversation_id,
            "--ref-msg-id", ref_msg_id,
            "--ref-sender", ref_sender,
            "--text", text,
        )

    async def forward_message(
        self,
        src_conversation_id: str,
        msg_id: str,
        dest_conversation_id: str,
    ) -> dict:
        return await self.run(
            "chat", "message", "forward",
            "--src-conversation-id", src_conversation_id,
            "--msg-id", msg_id,
            "--dest-conversation-id", dest_conversation_id,
        )

    async def combine_forward(
        self,
        src_conversation_id: str,
        msg_ids: list[str],
        dest_conversation_id: str,
    ) -> dict:
        return await self.run(
            "chat", "message", "combine-forward",
            "--src-conversation-id", src_conversation_id,
            "--msg-ids", ",".join(msg_ids),
            "--dest-conversation-id", dest_conversation_id,
        )

    async def search(
        self,
        query: Optional[str] = None,
        *,
        user: Optional[str] = None,
        users: Optional[str] = None,
        sender_ids: Optional[str] = None,
        at_me: bool = False,
        at_ids: Optional[str] = None,
        conversation_ids: Optional[str] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        limit: int = 20,
        cursor: str = "0",
    ) -> dict:
        args = ["chat", "message", "search-advanced"]
        if query:
            args.extend(["--query", query])
        if user:
            args.extend(["--user", user])
        if users:
            args.extend(["--users", users])
        if sender_ids:
            args.extend(["--sender-ids", sender_ids])
        if at_me:
            args.append("--at-me")
        if at_ids:
            args.extend(["--at-ids", at_ids])
        if conversation_ids:
            args.extend(["--conversation-ids", conversation_ids])
        if start:
            args.extend(["--start", start])
        if end:
            args.extend(["--end", end])
        args.extend(["--limit", str(limit), "--cursor", cursor])
        return await self.run(*args)


class DwsDingtalkAdapter(BasePlatformAdapter):
    """DingTalk adapter backed by the dws CLI (user-identity polling)."""

    def __init__(self, config: PlatformConfig, platform: Platform):
        super().__init__(config, platform)
        self.name = "dws-dingtalk"

        extra = config.extra
        self._dws_bin: str = extra.get("dws_bin", "dws")
        self._profile_name: str = extra.get("profile_name", "default")
        self._data_dir: Path = Path(os.path.expanduser(extra.get("data_dir", "~/.hermes/dws_data")))
        self._poll_interval: float = float(extra.get("poll_interval", 3.0))
        self._poll_lookback: int = int(extra.get("poll_lookback_seconds", 300))
        self._max_per_poll: int = int(extra.get("max_messages_per_poll", 100))
        self._require_mention: bool = bool(extra.get("require_mention", False))
        self._mention_patterns: list[str] = list(extra.get("mention_patterns", []))
        self._allowed_users: set[str] = set(extra.get("allowed_users", []))
        self._search_default_limit: int = int(extra.get("search_default_limit", 20))

        self._cli: Optional[_DwsCli] = None
        self._state = _PollState()
        self._dedup = MessageDeduplicator(max_size=2000, ttl_seconds=600)
        self._poll_task: Optional[asyncio.Task] = None
        self._media_cache_dir: Path = self._data_dir / self._profile_name / "media_cache"

    # -- lifecycle -----------------------------------------------------------

    async def connect(self) -> bool:
        if not shutil.which(self._dws_bin):
            self._set_fatal_error("DWS_NOT_FOUND", f"dws binary not found: {self._dws_bin}", retryable=False)
            return False

        self._cli = _DwsCli(self._dws_bin, self._profile_name, self._data_dir)
        self._cli.ensure_dirs()
        self._media_cache_dir.mkdir(parents=True, exist_ok=True)

        state_path = self._data_dir / self._profile_name / STATE_FILENAME
        self._state.bind(state_path)
        self._state.load()

        try:
            status = await self._cli.auth_status()
        except RuntimeError as exc:
            logger.error("[%s] dws auth status failed: %s", self.name, exc)
            self._set_fatal_error("DWS_AUTH_CHECK_FAILED", str(exc), retryable=True)
            return False

        if not self._state.self_user_id:
            try:
                self_info = await self._cli.get_self()
                self._state.self_user_id = (
                    self_info.get("userId")
                    or self_info.get("staffId")
                    or self_info.get("id")
                    or ""
                )
                self._state.save()
            except RuntimeError as exc:
                logger.error("[%s] dws get-self failed: %s", self.name, exc)

        if not self._state.last_poll_time:
            from datetime import timedelta
            start_time = datetime.now(timezone.utc) - timedelta(seconds=self._poll_lookback)
            self._state.last_poll_time = start_time.strftime("%Y-%m-%d %H:%M:%S")
            self._state.save()

        self._mark_connected()
        self._poll_task = asyncio.create_task(self._poll_loop())
        return True

    async def disconnect(self) -> None:
        if self._poll_task is not None:
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass
            self._poll_task = None
        self._state.save()
        self._mark_disconnected()

    # -- polling loop --------------------------------------------------------

    async def _poll_loop(self) -> None:
        while self._running:
            try:
                await self._poll_once()
            except Exception as exc:
                logger.error("[%s] Poll error: %s", self.name, exc, exc_info=True)
            await asyncio.sleep(self._poll_interval)

    async def _poll_once(self) -> None:
        conversations = await self._cli.list_unread_conversations(count=self._max_per_poll)
        conv_list = conversations.get("data") or conversations.get("conversations") or []
        if not isinstance(conv_list, list):
            conv_list = []

        for conv in conv_list:
            conv_id = conv.get("openConversationId") or conv.get("conversationId") or ""
            conv_type = conv.get("conversationType") or conv.get("type") or ""
            if not conv_id:
                continue

            try:
                if conv_type == "1" or conv_type == "direct":
                    await self._poll_direct(conv)
                else:
                    await self._poll_group(conv)
            except Exception as exc:
                logger.error("[%s] Failed to poll conversation %s: %s", self.name, conv_id, exc)

        from datetime import datetime as _dt
        self._state.last_poll_time = _dt.now().strftime("%Y-%m-%d %H:%M:%S")
        self._state.save()

    async def _poll_group(self, conv: dict) -> None:
        group_id = conv.get("openConversationId") or conv.get("conversationId") or ""
        if not group_id:
            return
        messages = await self._cli.list_group_messages(group_id, self._state.last_poll_time, self._max_per_poll)
        msg_list = messages.get("data") or messages.get("messages") or []
        if not isinstance(msg_list, list):
            return
        for msg in msg_list:
            await self._process_message(msg, group_id=group_id, conv_type="group", conv_info=conv)

    async def _poll_direct(self, conv: dict) -> None:
        user_id = conv.get("userId") or conv.get("otherUserId") or ""
        if not user_id:
            return
        messages = await self._cli.list_direct_messages(user_id, self._state.last_poll_time, self._max_per_poll)
        msg_list = messages.get("data") or messages.get("messages") or []
        if not isinstance(msg_list, list):
            return
        for msg in msg_list:
            await self._process_message(msg, group_id=None, conv_type="direct", conv_info=conv)

    async def _process_message(self, msg: dict, *, group_id: Optional[str], conv_type: str, conv_info: dict) -> None:
        msg_id = msg.get("openMessageId") or msg.get("messageId") or ""
        if not msg_id:
            return
        if self._dedup.is_duplicate(msg_id):
            return
        if msg_id in self._state.processed_msg_ids:
            return

        sender_id = msg.get("senderId") or msg.get("senderStaffId") or ""
        if self._state.self_user_id and sender_id == self._state.self_user_id:
            self._state.processed_msg_ids.append(msg_id)
            return

        if self._allowed_users and sender_id not in self._allowed_users:
            self._state.processed_msg_ids.append(msg_id)
            return

        sender_name = msg.get("senderNick") or msg.get("senderName") or sender_id
        msg_type_str = (msg.get("msgType") or msg.get("msgtype") or "text").lower()
        content = msg.get("content") or msg.get("text") or ""
        conversation_id = msg.get("openConversationId") or group_id or ""

        if conv_type == "group":
            chat_name = conv_info.get("title") or conv_info.get("name") or conversation_id
        else:
            chat_name = sender_name

        text, media_urls, media_types, resolved_type = await self._extract_content(msg, content, msg_type_str, conversation_id, msg_id)

        if self._require_mention and conv_type == "group":
            if not self._is_mentioned(text, msg):
                self._state.processed_msg_ids.append(msg_id)
                return

        source = self.build_source(
            chat_id=conversation_id,
            chat_name=chat_name,
            chat_type="group" if conv_type == "group" else "dm",
            user_id=sender_id,
            user_name=sender_name,
        )

        event = MessageEvent(
            text=text,
            message_type=resolved_type,
            source=source,
            raw_message=msg,
            message_id=msg_id,
            media_urls=media_urls,
            media_types=media_types,
            timestamp=self._parse_timestamp(msg),
        )
        self._state.processed_msg_ids.append(msg_id)
        await self.handle_message(event)

    async def _extract_content(
        self,
        msg: dict,
        content: Any,
        msg_type_str: str,
        conversation_id: str,
        msg_id: str,
    ) -> tuple[str, list[str], list[str], MessageType]:
        media_urls: list[str] = []
        media_types: list[str] = []

        if isinstance(content, dict):
            text = content.get("content") or content.get("text") or ""
            raw_msg_type = (content.get("msgType") or content.get("msgtype") or msg_type_str).lower()
        else:
            text = str(content) if content else ""
            raw_msg_type = msg_type_str

        if raw_msg_type in ("picture", "image", "photo"):
            media_id = self._extract_media_id(content if isinstance(content, dict) else {}, msg)
            if media_id:
                local_path = await self._download_media_async(media_id, msg_id, conversation_id)
                if local_path:
                    media_urls.append(local_path)
                    media_types.append("image")
                    return text or "[image]", media_urls, media_types, MessageType.PHOTO
            return text or "[image]", media_urls, media_types, MessageType.PHOTO

        if raw_msg_type in ("audio", "voice"):
            media_id = self._extract_media_id(content if isinstance(content, dict) else {}, msg)
            if media_id:
                local_path = await self._download_media_async(media_id, msg_id, conversation_id)
                if local_path:
                    media_urls.append(local_path)
                    media_types.append("audio")
            return text or "[audio]", media_urls, media_types, MessageType.AUDIO

        if raw_msg_type in ("file", "video"):
            media_id = self._extract_media_id(content if isinstance(content, dict) else {}, msg)
            if media_id:
                local_path = await self._download_media_async(media_id, msg_id, conversation_id)
                if local_path:
                    media_urls.append(local_path)
                    media_types.append(raw_msg_type)
            resolved = MessageType.VIDEO if raw_msg_type == "video" else MessageType.DOCUMENT
            return text or f"[{raw_msg_type}]", media_urls, media_types, resolved

        return text or "", media_urls, media_types, MessageType.TEXT

    def _extract_media_id(self, content: dict, msg: dict) -> Optional[str]:
        for src in (content, msg):
            if not isinstance(src, dict):
                continue
            for key in ("mediaId", "media_id", "mediaid"):
                val = src.get(key)
                if val:
                    return str(val)
            download_url = src.get("downloadUrl") or src.get("download_url") or ""
            if download_url and "mediaId=" in download_url:
                import re
                match = re.search(r"mediaId=([^&]+)", download_url)
                if match:
                    return match.group(1)
        return None

    async def _download_media_async(self, media_id: str, msg_id: str, conversation_id: str) -> Optional[str]:
        try:
            await self._cli.download_media(media_id, msg_id, conversation_id, str(self._media_cache_dir))
            import glob
            pattern = str(self._media_cache_dir / f"*{media_id[-8:]}*")
            matches = glob.glob(pattern)
            return matches[0] if matches else None
        except Exception as exc:
            logger.warning("[%s] Media download failed: %s", self.name, exc)
            return None

    def _is_mentioned(self, text: str, msg: dict) -> bool:
        if not self._state.self_user_id:
            return True
        at_users = msg.get("atUsers") or msg.get("at_users") or []
        if isinstance(at_users, list):
            for entry in at_users:
                uid = entry.get("dingtalkId") or entry.get("userId") or entry.get("staffId") or ""
                if str(uid) == self._state.self_user_id:
                    return True
        for pattern in self._mention_patterns:
            if pattern and pattern.lower() in text.lower():
                return True
        return False

    def _parse_timestamp(self, msg: dict) -> datetime:
        create_time = msg.get("createTime") or msg.get("create_time") or msg.get("sendTime") or msg.get("send_time") or 0
        if isinstance(create_time, (int, float)) and create_time > 0:
            if create_time > 1e12:
                create_time = create_time / 1000
            return datetime.fromtimestamp(create_time, tz=timezone.utc)
        if isinstance(create_time, str) and create_time:
            try:
                return datetime.fromisoformat(create_time)
            except ValueError:
                pass
        return datetime.now(timezone.utc)

    # -- sending -------------------------------------------------------------

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        meta = metadata or {}
        is_group = meta.get("is_group") or meta.get("chat_type") == "group"
        user_id = meta.get("user_id")

        try:
            if reply_to:
                ref_sender = meta.get("ref_sender") or self._state.self_user_id
                result = await self._cli.send_reply(chat_id, reply_to, ref_sender, content)
            elif is_group:
                result = await self._cli.send_message(
                    content,
                    group=chat_id,
                    at_all=meta.get("at_all", False),
                    at_open_ids=meta.get("at_open_ids"),
                    uuid=meta.get("uuid"),
                )
            else:
                result = await self._cli.send_message(
                    content,
                    user=user_id or chat_id,
                    uuid=meta.get("uuid"),
                )
            msg_id = result.get("messageId") or result.get("openMessageId") or result.get("msgId")
            return SendResult(success=True, message_id=msg_id, raw_response=result)
        except Exception as exc:
            logger.error("[%s] send failed: %s", self.name, exc)
            return SendResult(success=False, error=str(exc))

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        pass

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        return {"name": chat_id, "type": "group"}

    # -- search / forward / combine-forward (used by hermes_plugin) ----------

    async def search_messages(
        self,
        query: Optional[str] = None,
        **filters: Any,
    ) -> dict:
        limit = int(filters.pop("limit", self._search_default_limit))
        return await self._cli.search(query, limit=limit, **filters)

    async def forward_message(
        self,
        src_conversation_id: str,
        msg_id: str,
        dest_conversation_id: str,
    ) -> dict:
        return await self._cli.forward_message(src_conversation_id, msg_id, dest_conversation_id)

    async def combine_forward(
        self,
        src_conversation_id: str,
        msg_ids: list[str],
        dest_conversation_id: str,
    ) -> dict:
        return await self._cli.combine_forward(src_conversation_id, msg_ids, dest_conversation_id)
