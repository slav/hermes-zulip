"""Approval layout in the final Zulip requests, before any network I/O."""

import asyncio
import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


def _load_adapter():
    name = "zulip_plugin_approval_reason"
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


def _sent_reason(reason, override):
    messages = []

    def send_message(request):
        messages.append(request)
        return {"result": "success", "id": len(messages)}

    adapter = plugin.ZulipAdapter(plugin.PlatformConfig(extra={"convert_math": True}))
    adapter._client = SimpleNamespace(send_message=send_message)
    adapter._build_send_client = lambda: adapter._client
    command = "  cat <<'EOF'\n```\n**item** $x$\n````\nEOF\n\t"

    result = asyncio.run(
        adapter.send_exec_approval(
            "42:ops", command, "session", reason, smart_denied=override
        )
    )

    assert result.success
    body, card = messages
    content = body["content"]
    script = f"`````\n{command}\n`````"
    assert content.count(script) == 1
    assert len(content) <= plugin.MAX_MESSAGE_LENGTH
    assert "widget_content" in card
    before, after = content.split("\n\n" + script)
    scope = "\n\n**Smart DENY:** owner override applies to this one operation only."
    assert after == (scope if override else "")
    return before.split("\n\n", 1)[1]


@pytest.mark.parametrize("override", [False, True], ids=["ordinary", "owner-override"])
@pytest.mark.parametrize("long_reason", [False, True], ids=["short", "clipped"])
def test_reason_precedes_literal_command(override, long_reason):
    reason = "Inspect the inventory."
    if long_reason:
        reason += "\n`````\n" + "x" * plugin.MAX_MESSAGE_LENGTH
    shown = _sent_reason(reason, override)
    if long_reason:
        assert shown.startswith("Reason: Inspect the inventory.\n\\`````\nxxx")
        assert shown.endswith("…")
    else:
        assert shown == "Reason: Inspect the inventory."


@pytest.mark.parametrize("override", [False, True], ids=["ordinary", "owner-override"])
@pytest.mark.parametrize("fence", ["```", "`````", "```python", "~~~", "~~~~quote"])
def test_reason_fence_cannot_open_a_block_before_the_command(override, fence):
    shown = _sent_reason(f"Inspect the export\n{fence}\nexample", override)
    assert shown == f"Reason: Inspect the export\n\\{fence}\nexample"


@pytest.mark.parametrize("marker", ["-", "*", "+", "•"])
@pytest.mark.parametrize("long_reason", [False, True], ids=["short", "clipped"])
def test_reason_preserves_list_from_first_bullet(marker, long_reason):
    reason = f"{marker} Inspect\n    - Compare totals\n{marker} Review\n\nCheck export."
    tail = "\n" + "x" * plugin.MAX_MESSAGE_LENGTH if long_reason else ""
    shown = _sent_reason(reason + tail, override=True)
    expected = f"Reason:\n\n{reason}"
    if long_reason:
        assert shown.startswith(expected + "\nxxx")
        assert shown.endswith("…")
    else:
        assert shown == expected
