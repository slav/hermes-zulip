"""Literal approval commands at the Zulip SDK boundary."""

import asyncio
import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


def _load_adapter():
    name = "zulip_plugin_literal_approval"
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location(
        name, root / "__init__.py", submodule_search_locations=[str(root)]
    )
    assert spec is not None and spec.loader is not None
    package = importlib.util.module_from_spec(spec)
    sys.modules[name] = package
    spec.loader.exec_module(package)
    return sys.modules[f"{name}.adapter"]


plugin = _load_adapter()
COMMAND = "  cat <<'EOF'\n```\n**literal**\n$x$\n\t````\n\nEOF\n  "


@pytest.fixture
def transport():
    messages = []

    def send_message(request):
        messages.append(request)
        return {"result": "success", "id": len(messages)}

    adapter = plugin.ZulipAdapter(plugin.PlatformConfig(extra={"convert_math": True}))
    adapter._client = SimpleNamespace(send_message=send_message)
    adapter._build_send_client = lambda: adapter._client
    return adapter, messages


def test_literal_approval_does_not_change_ordinary_math(transport):
    adapter, messages = transport
    metadata = {"thread_id": "ops"}
    result = asyncio.run(
        adapter.send_exec_approval("42", COMMAND, "session", "Inspect", metadata)
    )
    assert result.success
    assert asyncio.run(adapter.send("42", "$x$", metadata=metadata)).success

    body, card, prose = messages
    assert body["content"].endswith(f"\n`````\n{COMMAND}\n`````")
    assert "Reason: Inspect" in body["content"]
    assert "widget_content" in card
    assert prose["content"] == "$$x$$"


@pytest.mark.parametrize("override", [False, True], ids=["ordinary", "owner-override"])
def test_long_reason_gives_way_to_literal_script_and_scope(transport, override):
    adapter, messages = transport
    reason = "Inspect\n`````\n" + "x" * plugin.MAX_MESSAGE_LENGTH
    result = asyncio.run(
        adapter.send_exec_approval(
            "42:ops", COMMAND, "session", reason, smart_denied=override
        )
    )
    assert result.success
    body, card = messages
    content = body["content"]
    assert len(content) <= plugin.MAX_MESSAGE_LENGTH
    assert content.count(f"\n`````\n{COMMAND}\n`````") == 1
    assert content.splitlines().count("`````") == 2
    assert "Reason: Inspect" in content and "…" in content
    assert ("owner override applies to this one operation only" in content) == override
    choices = json.loads(card["widget_content"])["extra_data"]["choices"]
    expected = (
        ["/approve", "/deny"]
        if override
        else ["/approve", "/approve session", "/approve always", "/deny"]
    )
    assert [choice["reply"] for choice in choices] == expected


def _command_parts(body):
    parts = []
    for message in body:
        content = message["content"]
        assert len(content) <= plugin.MAX_MESSAGE_LENGTH
        if content.startswith("```"):
            fence, _, rest = content.partition("\n")
            part, close, counter = rest.rpartition("\n" + fence)
            assert close and fence not in part
            assert not counter or counter.startswith("\n(")
            parts.append(part)
    return parts


@pytest.mark.parametrize("long_reason", [False, True], ids=["short", "long"])
def test_gateway_chunks_preserve_every_command_character(transport, long_reason):
    adapter, messages = transport
    command = "\t  echo '**item** `` $x$'  \n\n" * 800
    reason = "Inspect" + ("x" * plugin.MAX_MESSAGE_LENGTH if long_reason else "")
    result = asyncio.run(
        adapter.send_exec_approval("42:ops", command, "session", reason)
    )
    assert result.success

    *body, card = messages
    assert "widget_content" in card
    parts = _command_parts(body)
    assert len(parts) > 1
    assert "".join(parts) == command
    assert "Reason: Inspect" in body[len(parts)]["content"]
    assert not any("**item**" in m["content"] for m in body[len(parts) :])


@pytest.mark.parametrize("multiple", [False, True], ids=["just-fits", "multi-part"])
def test_adapter_preserves_script_when_heading_and_reason_do_not_fit(
    transport, multiple
):
    adapter, messages = transport
    command = COMMAND.ljust(plugin.MAX_MESSAGE_LENGTH - len("`````\n\n`````"))
    if multiple:
        command += COMMAND * 220
    # Require the adapter path even for a script beyond the default preview size.
    adapter._EA_CMD_BUDGET = len(command) + 10
    result = asyncio.run(
        adapter.send_exec_approval(
            "42:ops", command, "session", "Inspect", smart_denied=True
        )
    )
    assert result.success
    *body, card = messages
    assert "widget_content" in card
    parts = _command_parts(body)
    assert (len(parts) > 1) == multiple
    assert "".join(parts) == command
    assert "Reason: Inspect" in body[0]["content"]
    assert "owner override applies to this one operation only" in body[0]["content"]
