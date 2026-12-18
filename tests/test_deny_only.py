"""Zulip approvals through the gateway, with only the network client replaced."""

import asyncio
import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


def _load_adapter():
    name = "zulip_plugin_deny_only"
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location(
        name, root / "__init__.py", submodule_search_locations=[str(root)]
    )
    package = importlib.util.module_from_spec(spec)
    sys.modules[name] = package
    spec.loader.exec_module(package)
    return sys.modules[f"{name}.adapter"]


plugin = _load_adapter()
LONG_COMMAND = "# inventory\n" + "# item\n" * 3500 + "# end of inventory"
REASON = "Check inventory"


def _send_approval(
    command, *, failures=(), smart_denied=False, stage=None, failed_attempt=None
):
    chat_id = "general:ops" if stage == "lookup" else "42:ops"
    messages = []
    attempts = 0

    def build_send_client():
        nonlocal attempts
        attempts += 1
        if stage == "client" and attempts == failed_attempt:
            raise RuntimeError("private SDK detail")
        return adapter._client

    def get_stream_id(stream_name):
        if attempts == failed_attempt:
            raise RuntimeError("private SDK detail")
        return {"result": "success", "stream_id": 42}

    def send_message(request):
        messages.append(request)
        if len(messages) in failures:
            return {"result": "error", "msg": f"send {len(messages)} failed"}
        return {"result": "success", "id": len(messages)}

    adapter = plugin.ZulipAdapter(plugin.PlatformConfig())
    adapter._client = SimpleNamespace(
        send_message=send_message, get_stream_id=get_stream_id
    )
    adapter._build_send_client = build_send_client
    result = asyncio.run(
        adapter.send_exec_approval(
            chat_id, command, "test-deny-only", REASON, smart_denied=smart_denied
        )
    )
    return adapter, result, messages


@pytest.mark.parametrize("failed_chunk", [1, 2, 3], ids=["first", "middle", "last"])
@pytest.mark.parametrize("smart_denied", [False, True])
def test_failed_chunk_shows_gateway_notice_without_retry(failed_chunk, smart_denied):
    adapter, result, messages = _send_approval(
        LONG_COMMAND, failures=[failed_chunk], smart_denied=smart_denied
    )

    assert result.success
    assert f"({failed_chunk}/3)" in messages[failed_chunk - 1]["content"]
    assert len(messages) == failed_chunk + 2
    _assert_deny_only(adapter, messages[failed_chunk:], smart_denied)


def _assert_deny_only(adapter, messages, smart_denied):
    notice, card = messages
    assert notice["content"] == adapter._format_exec_approval(
        LONG_COMMAND, REASON, smart_denied, full_command_shown=False
    )
    assert "widget_content" not in notice
    widget = json.loads(card["widget_content"])["extra_data"]
    (choice,) = widget["choices"]
    assert choice["short_name"] == "Deny"
    assert choice["reply"] == "/deny"
    assert card["content"] == "Use the buttons below, or reply with `/deny`."
    assert widget["heading"] == "Only Deny is available"


@pytest.mark.parametrize("failed_chunk", [1, 2, 3], ids=["first", "middle", "last"])
@pytest.mark.parametrize("stage", ["client", "lookup"])
def test_chunk_setup_exception_shows_only_deny(failed_chunk, stage, caplog):
    adapter, result, messages = _send_approval(
        LONG_COMMAND, stage=stage, failed_attempt=failed_chunk
    )

    assert result.success
    assert "private SDK detail" not in caplog.text
    for index, chunk in enumerate(messages[: failed_chunk - 1], start=1):
        assert f"({index}/3)" in chunk["content"]
    _assert_deny_only(adapter, messages[failed_chunk - 1 :], False)


@pytest.mark.parametrize(
    "command, failures, failed_attempt",
    [("pwd", [], 1), (LONG_COMMAND, [1], 2)],
    ids=["command", "notice"],
)
@pytest.mark.parametrize("stage", ["client", "lookup"])
def test_body_setup_exception_fails_without_choices(
    command, failures, failed_attempt, stage, caplog
):
    _, result, messages = _send_approval(
        command, failures=failures, stage=stage, failed_attempt=failed_attempt
    )

    assert not result.success
    assert result.error and "private SDK detail" not in result.error
    assert "private SDK detail" not in caplog.text
    assert len(messages) == len(failures)
    assert all("widget_content" not in message for message in messages)


@pytest.mark.parametrize(
    "command, failures",
    [("pwd", [1]), (LONG_COMMAND, [1, 2])],
    ids=["command", "notice"],
)
def test_failed_prompt_body_stops_before_buttons(command, failures):
    adapter, result, messages = _send_approval(command, failures=failures)

    assert not result.success
    assert result.error == f"send {failures[-1]} failed"
    assert len(messages) == len(failures)
    assert all("widget_content" not in message for message in messages)
    if command == LONG_COMMAND:
        assert messages[-1]["content"] == adapter._format_exec_approval(command, REASON)
    else:
        assert command in messages[-1]["content"]


@pytest.mark.parametrize(
    "smart_denied, replies, help_text",
    [
        (
            False,
            ["/approve", "/approve session", "/approve always", "/deny"],
            "`/approve`, `/approve session`, `/approve always`, or `/deny`",
        ),
        (True, ["/approve", "/deny"], "`/approve` or `/deny`"),
    ],
    ids=["ordinary", "owner-override"],
)
def test_complete_command_keeps_permitted_choices(smart_denied, replies, help_text):
    _, result, messages = _send_approval("pwd", smart_denied=smart_denied)

    assert result.success
    body, card = messages
    assert "pwd" in body["content"]
    override_note = "owner override applies to this one operation only"
    assert (override_note in body["content"]) == smart_denied
    widget = json.loads(card["widget_content"])["extra_data"]
    assert widget["heading"] == "Approve: pwd"
    assert [choice["reply"] for choice in widget["choices"]] == replies
    assert card["content"] == f"Use the buttons below, or reply with {help_text}."
