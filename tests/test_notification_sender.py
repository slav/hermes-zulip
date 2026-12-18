"""Inbound sender filtering must not depend on topic resolution or display names."""

import asyncio
import importlib.util
import sys
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from gateway.config import PlatformConfig


def _load_adapter():
    name = "zulip_plugin_notification_sender"
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location(name, root / "__init__.py")
    assert spec is not None and spec.loader is not None
    plugin = importlib.util.module_from_spec(spec)
    sys.modules[name] = plugin
    spec.loader.exec_module(plugin)
    return plugin.adapter.ZulipAdapter


ZulipAdapter = _load_adapter()


async def _receive(adapter, message_id, email, sender_id, stream_id=8):
    message = {
        "id": message_id,
        "type": "stream",
        "stream_id": stream_id,
        "subject": "✔ example",
        "sender_email": email,
        "sender_id": sender_id,
        "sender_full_name": "Notification Bot",
        "content": "@_**Hermes|11** has marked this topic as resolved.",
    }
    adapter._on_zulip_event(
        {"type": "message", "op": "add", "message": message, "flags": []}
    )
    for future in list(adapter._event_futures):
        await asyncio.wrap_future(future)


@pytest.mark.parametrize(
    "extra",
    [{}, {"topic_resolution": False}, {"topic_resolution": True}],
    ids=["absent", "off", "on"],
)
def test_ignore_zulip_notices_and_self_but_apply_mention_policy_to_lookalikes(extra):
    adapter = ZulipAdapter(PlatformConfig(enabled=True, extra=extra))
    adapter._bot_email = "hermes@example.test"
    adapter._bot_user_id = 11
    adapter._require_mention = True
    adapter._free_response_streams = {"8"}
    adapter._context_depth = 0
    adapter._catchup_enabled = False
    adapter._dispatch_inbound = AsyncMock(wraps=adapter._dispatch_inbound)
    adapter.handle_message = AsyncMock()

    async def send_events():
        adapter._loop = asyncio.get_running_loop()
        await _receive(adapter, 1, "notification-bot@zulip.com", 6)
        # Match self by email and by ID independently.
        await _receive(adapter, 2, adapter._bot_email, 12)
        await _receive(adapter, 3, "alias@example.test", adapter._bot_user_id)
        await _receive(adapter, 4, "alice@example.test", 77)
        await _receive(adapter, 5, "alice@example.test", 77, stream_id=9)

    asyncio.run(send_events())

    dispatched = adapter._dispatch_inbound.call_args_list
    assert [call.args[0]["id"] for call in dispatched] == [4, 5]
    delivered = adapter.handle_message.await_args_list
    assert [call.args[0].message_id for call in delivered] == ["4"]
