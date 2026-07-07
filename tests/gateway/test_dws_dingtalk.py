"""Unit tests for dws-hermes-connector."""

import asyncio
import json
import os
import sys
import tempfile
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

_project_root = str(Path(__file__).resolve().parents[2])
if _project_root not in sys.path:
    sys.path.insert(0, _project_root)


# Stub the hermes gateway modules so we don't need a real hermes install (or Python 3.10+).
class _FakePlatform(Enum):
    DINGTALK = "dingtalk"
    LOCAL = "local"


class _FakePlatformConfig:
    def __init__(self, enabled: bool = False, extra: Optional[Dict[str, Any]] = None):
        self.enabled = enabled
        self.extra = extra or {}


class _FakeMessageType(Enum):
    TEXT = "text"
    PHOTO = "photo"
    VIDEO = "video"
    AUDIO = "audio"
    VOICE = "voice"
    DOCUMENT = "document"
    STICKER = "sticker"
    COMMAND = "command"
    LOCATION = "location"


class _FakeSendResult:
    def __init__(self, success: bool = False, message_id: Optional[str] = None, error: Optional[str] = None, **kwargs):
        self.success = success
        self.message_id = message_id
        self.error = error


class _FakeSessionSource:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


class _FakeMessageEvent:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


class _FakeMessageDeduplicator:
    def __init__(self, max_size=2000, ttl_seconds=300):
        self._seen: Dict[str, float] = {}
        self._max_size = max_size
        self._ttl = ttl_seconds

    def is_duplicate(self, msg_id: str) -> bool:
        import time
        if not msg_id:
            return False
        now = time.time()
        if msg_id in self._seen:
            if now - self._seen[msg_id] < self._ttl:
                return True
            del self._seen[msg_id]
        self._seen[msg_id] = now
        return False


class _FakeBasePlatformAdapter:
    def __init__(self, config, platform):
        self.config = config
        self.platform = platform
        self._message_handler = None
        self._running = False
        self._fatal_error_message = None
        self._fatal_error_code = None
        self.name = ""

    def _mark_connected(self):
        self._running = True

    def _mark_disconnected(self):
        self._running = False

    def _set_fatal_error(self, code, message, retryable=True):
        self._running = False
        self._fatal_error_code = code
        self._fatal_error_message = message

    def build_source(self, **kwargs):
        return _FakeSessionSource(platform=self.platform, **kwargs)

    async def handle_message(self, event):
        if self._message_handler:
            await self._message_handler(event)


def _fake_cache(*args, **kwargs):
    return "/fake/cache/path"


_gateway_config_mod = MagicMock()
_gateway_config_mod.Platform = _FakePlatform
_gateway_config_mod.PlatformConfig = _FakePlatformConfig

_gateway_base_mod = MagicMock()
_gateway_base_mod.BasePlatformAdapter = _FakeBasePlatformAdapter
_gateway_base_mod.MessageEvent = _FakeMessageEvent
_gateway_base_mod.MessageType = _FakeMessageType
_gateway_base_mod.SendResult = _FakeSendResult
_gateway_base_mod.cache_audio_from_bytes = _fake_cache
_gateway_base_mod.cache_document_from_bytes = _fake_cache
_gateway_base_mod.cache_image_from_bytes = _fake_cache

_gateway_helpers_mod = MagicMock()
_gateway_helpers_mod.MessageDeduplicator = _FakeMessageDeduplicator

# Register stubs before any import of gateway.platforms.dws_dingtalk
sys.modules["gateway"] = MagicMock()
sys.modules["gateway.config"] = _gateway_config_mod
sys.modules["gateway.platforms"] = MagicMock()
sys.modules["gateway.platforms.base"] = _gateway_base_mod
sys.modules["gateway.platforms.helpers"] = _gateway_helpers_mod

import importlib.util
_spec = importlib.util.spec_from_file_location(
    "dws_dingtalk",
    _project_root + "/gateway/platforms/dws_dingtalk.py",
)
_dws_dingtalk = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_dws_dingtalk)
_DwsCli = _dws_dingtalk._DwsCli
_PollState = _dws_dingtalk._PollState
DwsDingtalkAdapter = _dws_dingtalk.DwsDingtalkAdapter

Platform = _FakePlatform
PlatformConfig = _FakePlatformConfig


# ---------------------------------------------------------------------------
# _PollState tests
# ---------------------------------------------------------------------------


class TestPollState:
    def test_default_values(self, tmp_path: Path):
        state = _PollState()
        assert state.last_poll_time == ""
        assert state.self_user_id == ""
        assert state.processed_msg_ids == []

    def test_load_missing_file(self, tmp_path: Path):
        state = _PollState()
        state.bind(tmp_path / "nonexistent.json")
        state.load()
        assert state.last_poll_time == ""

    def test_save_and_load(self, tmp_path: Path):
        state_path = tmp_path / "state.json"
        s1 = _PollState(
            last_poll_time="2026-07-07 10:00:00",
            self_user_id="user-123",
            processed_msg_ids=["m1", "m2"],
        )
        s1.bind(state_path)
        s1.save()

        s2 = _PollState()
        s2.bind(state_path)
        s2.load()
        assert s2.last_poll_time == "2026-07-07 10:00:00"
        assert s2.self_user_id == "user-123"
        assert s2.processed_msg_ids == ["m1", "m2"]

    def test_save_creates_parent_dir(self, tmp_path: Path):
        state_path = tmp_path / "nested" / "deep" / "state.json"
        s = _PollState(last_poll_time="now", self_user_id="u")
        s.bind(state_path)
        s.save()
        assert state_path.exists()

    def test_load_corrupt_file(self, tmp_path: Path):
        state_path = tmp_path / "state.json"
        state_path.write_text("{invalid json", encoding="utf-8")
        s = _PollState()
        s.bind(state_path)
        s.load()  # Should not raise, just warn
        assert s.last_poll_time == ""

    def test_save_trims_processed_ids(self, tmp_path: Path):
        state_path = tmp_path / "state.json"
        ids = [f"m{i}" for i in range(3000)]
        s = _PollState(processed_msg_ids=ids)
        s.bind(state_path)
        s.save()

        data = json.loads(state_path.read_text(encoding="utf-8"))
        assert len(data["processed_msg_ids"]) == 2000


# ---------------------------------------------------------------------------
# _DwsCli tests
# ---------------------------------------------------------------------------


class TestDwsCli:
    def test_init_sets_profile_isolated_env(self, tmp_path: Path):
        cli = _DwsCli("dws", "alice", tmp_path)
        assert cli._env["DWS_CONFIG_DIR"] == str(tmp_path / "alice" / ".dws")
        assert cli._env["DWS_KEYCHAIN_DIR"] == str(tmp_path / "alice" / ".keychain")
        assert cli._env["DWS_DISABLE_KEYCHAIN"] == "1"
        assert cli._profile_name == "alice"

    def test_ensure_dirs(self, tmp_path: Path):
        cli = _DwsCli("dws", "bob", tmp_path)
        cli.ensure_dirs()
        assert (tmp_path / "bob" / ".dws").is_dir()
        assert (tmp_path / "bob" / ".keychain").is_dir()

    def test_different_profiles_different_dirs(self, tmp_path: Path):
        cli_a = _DwsCli("dws", "alice", tmp_path)
        cli_b = _DwsCli("dws", "bob", tmp_path)
        assert cli_a.config_dir != cli_b.config_dir
        assert cli_a.keychain_dir != cli_b.keychain_dir

    @pytest.mark.asyncio
    async def test_run_success(self, tmp_path: Path):
        cli = _DwsCli("echo", "test", tmp_path)
        mock_proc = MagicMock()
        mock_proc.returncode = 0
        mock_proc.communicate = AsyncMock(return_value=(b'{"ok": true}', b""))

        with patch("asyncio.create_subprocess_exec", return_value=mock_proc) as mock_exec:
            result = await cli.run("auth", "status")

        assert result == {"ok": True}
        mock_exec.assert_called_once()
        call_args = mock_exec.call_args
        assert "--format" in call_args.args
        assert "json" in call_args.args
        assert call_args.kwargs["env"]["DWS_CONFIG_DIR"] == str(tmp_path / "test" / ".dws")

    @pytest.mark.asyncio
    async def test_run_failure(self, tmp_path: Path):
        cli = _DwsCli("dws", "test", tmp_path)
        mock_proc = MagicMock()
        mock_proc.returncode = 1
        mock_proc.communicate = AsyncMock(return_value=(b"", b"auth failed"))

        with patch("asyncio.create_subprocess_exec", return_value=mock_proc):
            with pytest.raises(RuntimeError, match="auth failed"):
                await cli.run("auth", "status")

    @pytest.mark.asyncio
    async def test_run_timeout(self, tmp_path: Path):
        cli = _DwsCli("dws", "test", tmp_path)
        mock_proc = MagicMock()
        mock_proc.kill = MagicMock()
        # First call (inside wait_for) raises TimeoutError; second call (after kill) returns normally.
        mock_proc.communicate = AsyncMock(side_effect=[asyncio.TimeoutError, (b"", b"")])

        with patch("asyncio.create_subprocess_exec", return_value=mock_proc):
            with pytest.raises(RuntimeError, match="timed out"):
                await cli.run("auth", "status", timeout=0.001)

    @pytest.mark.asyncio
    async def test_run_empty_stdout(self, tmp_path: Path):
        cli = _DwsCli("dws", "test", tmp_path)
        mock_proc = MagicMock()
        mock_proc.returncode = 0
        mock_proc.communicate = AsyncMock(return_value=(b"", b""))

        with patch("asyncio.create_subprocess_exec", return_value=mock_proc):
            result = await cli.run("auth", "status")
        assert result == {}

    @pytest.mark.asyncio
    async def test_send_message_group(self, tmp_path: Path):
        cli = _DwsCli("dws", "test", tmp_path)
        mock_proc = MagicMock()
        mock_proc.returncode = 0
        mock_proc.communicate = AsyncMock(return_value=(b'{"messageId": "msg-1"}', b""))

        with patch("asyncio.create_subprocess_exec", return_value=mock_proc) as mock_exec:
            result = await cli.send_message("hello", group="conv-123")

        assert result == {"messageId": "msg-1"}
        cmd = mock_exec.call_args.args
        assert "chat" in cmd and "message" in cmd and "send" in cmd
        assert "--group" in cmd and "conv-123" in cmd
        assert "--text" in cmd and "hello" in cmd

    @pytest.mark.asyncio
    async def test_send_message_requires_target(self, tmp_path: Path):
        cli = _DwsCli("dws", "test", tmp_path)
        with pytest.raises(ValueError, match="requires either group or user"):
            await cli.send_message("hello")

    @pytest.mark.asyncio
    async def test_search_command(self, tmp_path: Path):
        cli = _DwsCli("dws", "test", tmp_path)
        mock_proc = MagicMock()
        mock_proc.returncode = 0
        mock_proc.communicate = AsyncMock(return_value=(b'{"data": []}', b""))

        with patch("asyncio.create_subprocess_exec", return_value=mock_proc) as mock_exec:
            await cli.search("周报", start="2026-01-01T00:00:00+08:00", at_me=True, limit=10)

        cmd = mock_exec.call_args.args
        assert "search-advanced" in cmd
        assert "--query" in cmd and "周报" in cmd
        assert "--at-me" in cmd
        assert "--limit" in cmd and "10" in cmd


# ---------------------------------------------------------------------------
# DwsDingtalkAdapter tests
# ---------------------------------------------------------------------------


def _make_adapter(tmp_path: Path, **overrides) -> DwsDingtalkAdapter:
    config = PlatformConfig(
        enabled=True,
        extra={
            "dws_bin": "dws",
            "data_dir": str(tmp_path),
            "profile_name": "test-profile",
            "poll_interval": 1.0,
            "poll_lookback_seconds": 60,
            "max_messages_per_poll": 10,
            **overrides,
        },
    )
    return DwsDingtalkAdapter(config, Platform.DINGTALK)


class TestDwsDingtalkAdapter:
    def test_init_defaults(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path)
        assert adapter._dws_bin == "dws"
        assert adapter._profile_name == "test-profile"
        assert adapter._poll_interval == 1.0
        assert adapter._search_default_limit == 20
        assert adapter._allowed_users == set()

    def test_init_custom(self, tmp_path: Path):
        adapter = _make_adapter(
            tmp_path,
            allowed_users=["u1", "u2"],
            require_mention=True,
            search_default_limit=50,
        )
        assert adapter._allowed_users == {"u1", "u2"}
        assert adapter._require_mention is True
        assert adapter._search_default_limit == 50

    def test_extract_content_text(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path)
        adapter._state.self_user_id = "self"
        text, urls, types, mtype = asyncio.get_event_loop().run_until_complete(
            adapter._extract_content(
                {"msgType": "text"}, "hello world", "text", "conv-1", "msg-1"
            )
        )
        assert text == "hello world"
        assert urls == []
        assert mtype.value == "text"

    @pytest.mark.asyncio
    async def test_extract_content_image(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path)
        adapter._state.self_user_id = "self"
        adapter._download_media_async = AsyncMock(return_value=None)
        text, urls, types, mtype = await adapter._extract_content(
            {"msgType": "picture", "mediaId": "@lQLPxxx"},
            {"msgType": "picture", "mediaId": "@lQLPxxx"},
            "picture", "conv-1", "msg-1"
        )
        assert mtype.value == "photo"

    def test_parse_timestamp_epoch_seconds(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path)
        msg = {"createTime": 1720000000}
        ts = adapter._parse_timestamp(msg)
        assert ts.year == 2024

    def test_parse_timestamp_epoch_millis(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path)
        msg = {"createTime": 1720000000000}
        ts = adapter._parse_timestamp(msg)
        assert ts.year == 2024

    def test_parse_timestamp_iso(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path)
        msg = {"createTime": "2026-07-07T10:00:00+08:00"}
        ts = adapter._parse_timestamp(msg)
        assert ts.year == 2026

    def test_is_mentioned_via_at_users(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path)
        adapter._state.self_user_id = "self-uid"
        msg = {"atUsers": [{"dingtalkId": "self-uid"}]}
        assert adapter._is_mentioned("hello", msg) is True

    def test_is_mentioned_via_pattern(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path, mention_patterns=["@hermes"])
        adapter._state.self_user_id = "self-uid"
        msg = {}
        assert adapter._is_mentioned("hello @hermes please help", msg) is True

    def test_is_not_mentioned(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path, require_mention=True)
        adapter._state.self_user_id = "self-uid"
        msg = {"atUsers": [{"dingtalkId": "other-uid"}]}
        assert adapter._is_mentioned("hello world", msg) is False

    @pytest.mark.asyncio
    async def test_send_group(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path)
        mock_cli = AsyncMock(spec=_DwsCli)
        mock_cli.send_message = AsyncMock(return_value={"messageId": "sent-1"})
        adapter._cli = mock_cli

        result = await adapter.send("conv-123", "hello", metadata={"is_group": True})
        assert result.success is True
        assert result.message_id == "sent-1"
        mock_cli.send_message.assert_called_once_with("hello", group="conv-123", at_all=False, at_open_ids=None, uuid=None)

    @pytest.mark.asyncio
    async def test_send_dm(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path)
        mock_cli = AsyncMock(spec=_DwsCli)
        mock_cli.send_message = AsyncMock(return_value={"messageId": "sent-2"})
        adapter._cli = mock_cli

        result = await adapter.send("user-456", "hi there")
        assert result.success is True
        mock_cli.send_message.assert_called_once_with("hi there", user="user-456", uuid=None)

    @pytest.mark.asyncio
    async def test_send_reply(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path)
        mock_cli = AsyncMock(spec=_DwsCli)
        mock_cli.send_reply = AsyncMock(return_value={"messageId": "reply-1"})
        adapter._cli = mock_cli
        adapter._state.self_user_id = "self-uid"

        result = await adapter.send(
            "conv-1", "my reply",
            reply_to="orig-msg-id",
            metadata={"ref_sender": "sender-openid"},
        )
        assert result.success is True
        mock_cli.send_reply.assert_called_once_with("conv-1", "orig-msg-id", "sender-openid", "my reply")

    @pytest.mark.asyncio
    async def test_send_failure(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path)
        mock_cli = AsyncMock(spec=_DwsCli)
        mock_cli.send_message = AsyncMock(side_effect=RuntimeError("dws failed"))
        adapter._cli = mock_cli

        result = await adapter.send("conv-1", "hello", metadata={"is_group": True})
        assert result.success is False
        assert "dws failed" in result.error

    @pytest.mark.asyncio
    async def test_search_messages(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path)
        mock_cli = AsyncMock(spec=_DwsCli)
        mock_cli.search = AsyncMock(return_value={"data": [{"text": "result"}]})
        adapter._cli = mock_cli

        result = await adapter.search_messages("周报", start="2026-01-01T00:00:00+08:00", at_me=True)
        mock_cli.search.assert_called_once()
        assert "data" in result

    @pytest.mark.asyncio
    async def test_forward_message(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path)
        mock_cli = AsyncMock(spec=_DwsCli)
        mock_cli.forward_message = AsyncMock(return_value={"ok": True})
        adapter._cli = mock_cli

        result = await adapter.forward_message("src-conv", "msg-1", "dest-conv")
        mock_cli.forward_message.assert_called_once_with("src-conv", "msg-1", "dest-conv")

    @pytest.mark.asyncio
    async def test_combine_forward(self, tmp_path: Path):
        adapter = _make_adapter(tmp_path)
        mock_cli = AsyncMock(spec=_DwsCli)
        mock_cli.combine_forward = AsyncMock(return_value={"ok": True})
        adapter._cli = mock_cli

        result = await adapter.combine_forward("src-conv", ["m1", "m2"], "dest-conv")
        mock_cli.combine_forward.assert_called_once_with("src-conv", ["m1", "m2"], "dest-conv")


# ---------------------------------------------------------------------------
# Hermes plugin tests
# ---------------------------------------------------------------------------


class TestHermesPlugin:
    def test_register_does_not_raise(self, tmp_path: Path):
        from hermes_plugin import register
        mock_ctx = MagicMock()
        mock_ctx.register_tool = MagicMock()
        register(mock_ctx)
        assert mock_ctx.register_tool.call_count == 3
        names = [call.kwargs["name"] for call in mock_ctx.register_tool.call_args_list]
        assert "dingtalk_search" in names
        assert "dingtalk_forward" in names
        assert "dingtalk_combine_forward" in names

    def test_handlers_return_error_when_unavailable(self):
        from hermes_plugin import handlers
        handlers.set_adapter(None)
        result = json.loads(handlers.handle_search({"query": "test"}))
        assert "error" in result
        result = json.loads(handlers.handle_forward({"src_conversation_id": "a", "msg_id": "b", "dest_conversation_id": "c"}))
        assert "error" in result

    def test_handle_forward_missing_args(self):
        from hermes_plugin import handlers
        mock_adapter = MagicMock()
        mock_adapter._cli = MagicMock()
        handlers.set_adapter(mock_adapter)
        result = json.loads(handlers.handle_forward({"src_conversation_id": "a"}))
        assert "required" in result["error"]

    def test_handle_combine_forward_missing_args(self):
        from hermes_plugin import handlers
        mock_adapter = MagicMock()
        mock_adapter._cli = MagicMock()
        handlers.set_adapter(mock_adapter)
        result = json.loads(handlers.handle_combine_forward({"src_conversation_id": "a"}))
        assert "required" in result["error"]

    def test_handle_combine_forward_string_msg_ids(self):
        from hermes_plugin import handlers
        mock_adapter = MagicMock()
        mock_adapter._cli = MagicMock()
        mock_adapter.combine_forward = AsyncMock(return_value={"ok": True})
        handlers.set_adapter(mock_adapter)
        result = json.loads(handlers.handle_combine_forward({
            "src_conversation_id": "src",
            "msg_ids": "m1,m2,m3",
            "dest_conversation_id": "dest",
        }))
        assert result.get("ok") is True or "error" not in result
