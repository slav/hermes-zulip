"""Command delivery across the gateway pre-send and Zulip approval hook."""

import asyncio
import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from gateway.platforms import base_exec_approval


def _load_adapter():
    name = "zulip_plugin_approval_delivery"
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location(
        name, root / "__init__.py", submodule_search_locations=[str(root)]
    )
    package = importlib.util.module_from_spec(spec)
    sys.modules[name] = package
    spec.loader.exec_module(package)
    return sys.modules[f"{name}.adapter"]


plugin = _load_adapter()
LONG_COMMAND = "\n".join(f"# check item {i}" for i in range(1500))


@pytest.fixture
def transport():
    messages = []

    def send(chat_id, content, reply_to=None, widget_content=None):
        message_id = str(len(messages) + 1)
        messages.append(
            SimpleNamespace(
                id=message_id,
                chat=chat_id,
                content=content,
                reply_to=reply_to,
                widget=widget_content,
            )
        )
        return plugin.SendResult(success=True, message_id=message_id)

    adapter = plugin.ZulipAdapter(plugin.PlatformConfig())
    adapter._client = object()
    adapter._do_send_message = send
    return adapter, messages


@pytest.mark.parametrize("command", ["pwd", LONG_COMMAND], ids=["short", "multi-part"])
@pytest.mark.parametrize("pre_send", [True, False], ids=["gateway", "adapter"])
def test_command_appears_once_before_permitted_choices(transport, command, pre_send):
    adapter, messages = transport
    # Exercise both gateway paths independently of the Zulip chunk size.
    adapter._EA_CMD_BUDGET = 1 if pre_send else len(command)
    metadata = {"thread_id": "ops"}
    result = asyncio.run(
        adapter.send_exec_approval(
            "42", command, "session", "Check inventory", metadata, allow_permanent=False
        )
    )

    assert result.success
    assert metadata == {"thread_id": "ops"}
    assert all(message.chat == "42:ops" for message in messages)
    *body, card = messages
    assert all(message.widget is None for message in body)
    lines = [line for message in body for line in message.content.splitlines()]
    assert [
        line for line in lines if line.startswith(("pwd", "# check"))
    ] == command.splitlines()
    reason = body[-1] if pre_send else body[0]
    assert "Reason: Check inventory" in reason.content
    if pre_send:
        assert body[-1].reply_to == body[-2].id
    else:
        assert all(message.reply_to is None for message in body)
    assert card.reply_to == body[-1].id
    choices = json.loads(card.widget)["extra_data"]["choices"]
    assert [choice["reply"] for choice in choices] == [
        "/approve",
        "/approve session",
        "/deny",
    ]


@pytest.mark.parametrize("second_command", ["pwd", "pwd "], ids=["exact", "near-match"])
def test_overlapping_identical_requests_use_only_their_own_exact_send(
    transport, monkeypatch, second_command
):
    adapter, messages = transport
    adapter._EA_CMD_BUDGET = 1
    metadata = {"thread_id": "ops"}
    send_full = base_exec_approval.send_full_command

    async def pre_send(adapter, chat_id, command, send_metadata):
        if messages:
            return await send_full(adapter, chat_id, second_command, send_metadata)
        sent = await send_full(adapter, chat_id, command, send_metadata)
        assert sent and messages
        # Finish a second request in another task before the first hook runs.
        second = await asyncio.create_task(
            adapter.send_exec_approval("42", "pwd", "session", "Second", metadata)
        )
        assert second.success
        return sent

    monkeypatch.setattr(base_exec_approval, "send_full_command", pre_send)
    first = asyncio.run(
        adapter.send_exec_approval("42", "pwd", "session", "First", metadata)
    )
    assert first.success
    original, other, second_reason, second_card, first_reason, first_card = messages
    assert first_reason.reply_to == original.id
    assert "First" in first_reason.content and "pwd" not in first_reason.content
    assert first_card.reply_to == first_reason.id
    assert "Second" in second_reason.content
    if second_command == "pwd":
        assert second_reason.reply_to == other.id
        assert "pwd" not in second_reason.content
    else:
        assert second_reason.reply_to is None
        assert "```\npwd\n```" in second_reason.content
    assert second_card.reply_to == second_reason.id


@pytest.mark.parametrize(
    "acknowledged", [False, True], ids=["failed", "sent-without-id"]
)
def test_only_complete_pre_send_suppresses_adapter_copy(
    transport, monkeypatch, acknowledged
):
    adapter, messages = transport
    send = adapter._do_send_message
    send_full = base_exec_approval.send_full_command

    def send_chunk(chat_id, content, reply_to=None):
        result = send(chat_id, content, reply_to)
        if "# check item 1499" in content:
            return plugin.SendResult(success=acknowledged)
        return result

    async def attempt_pre_send(*args):
        # Model a gateway that still permits approval. Deny-only is covered separately.
        with monkeypatch.context() as patch:
            patch.setattr(adapter, "_do_send_message", send_chunk)
            assert await send_full(*args) == acknowledged
        messages.clear()
        return True

    monkeypatch.setattr(base_exec_approval, "send_full_command", attempt_pre_send)
    result = asyncio.run(
        adapter.send_exec_approval("42:ops", LONG_COMMAND, "session", "Check inventory")
    )
    assert result.success
    *body, card = messages
    assert card.widget
    lines = [line for message in body for line in message.content.splitlines()]
    expected = [] if acknowledged else LONG_COMMAND.splitlines()
    assert [line for line in lines if line.startswith("# check")] == expected
