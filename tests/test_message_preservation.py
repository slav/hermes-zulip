"""Verify the stream text handed to the gateway, independently of the wake-up gate."""

import asyncio
import importlib.util
import sys
import threading
from copy import deepcopy
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

from gateway.config import PlatformConfig


_PKG = "zulip_plugin_message_preservation"
_ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location(
    _PKG, _ROOT / "__init__.py", submodule_search_locations=[str(_ROOT)]
)
assert _spec and _spec.loader
_plugin = importlib.util.module_from_spec(_spec)
sys.modules[_PKG] = _plugin
_spec.loader.exec_module(_plugin)

PERSONAL = '<span class="user-mention" data-user-id="42">@Hermes Bot</span>'
WILDCARD = '<span class="user-mention" data-user-id="*">@all</span>'
EMAIL = "@bot@example.test"


@pytest.fixture(params=["required", "free", "disabled"])
def stream(request, monkeypatch):
    monkeypatch.delenv("ZULIP_BOT_EMAIL", raising=False)
    adapter = _plugin.adapter.ZulipAdapter(
        PlatformConfig(enabled=True, token="test-key", extra={"bot_email": EMAIL[1:]})
    )
    adapter._bot_user_id = 42
    adapter._stream_name_cache = {8: "dev"}
    adapter._context_depth = 0
    adapter._require_mention = request.param != "disabled"
    adapter._free_response_streams = {"dev"} if request.param == "free" else set()
    adapter.handle_message = AsyncMock()
    render = Mock()
    monkeypatch.setattr(_plugin.mentions, "_render_snapshot", render)
    return adapter, render, request.param == "required"


def deliver(stream, raw, html, flags=("mentioned",)):
    adapter, render, _ = stream
    render.return_value = {"result": "success", "rendered": html}
    message = {
        "type": "stream",
        "id": 101,
        "stream_id": 8,
        "subject": "test",
        "sender_email": "alice@example.test",
        "content": raw,
    }
    event = {"message": message, "flags": list(flags)}
    original = deepcopy(event)
    asyncio.run(adapter._dispatch_inbound(message, event))
    if not adapter.handle_message.await_count:
        return None
    adapter.handle_message.assert_awaited_once()
    received = adapter.handle_message.await_args.args[0]
    assert received.raw_message == original == event
    return received


@pytest.mark.parametrize(
    "raw,html",
    [
        (" @**Hermes Bot**  ping\n", f"<p>{PERSONAL}  ping</p>"),
        (f"{EMAIL}  {EMAIL} !help", f"<p>{EMAIL}  {EMAIL} !help</p>"),
        (
            "@**Hermes Bot** @**Hermes Bot** /help",
            f"<p>{PERSONAL} {PERSONAL} /help</p>",
        ),
        ("@**all**  /help  ", f"<p>{WILDCARD}  /help</p>"),
        (f"`{EMAIL}  x` @**Hermes Bot**", f"<p><code>{EMAIL}  x</code> {PERSONAL}</p>"),
        ("/help  @**Hermes Bot**  ", f"<p>/help  {PERSONAL}</p>"),
        (f"!help  {EMAIL}  ", f"<p>!help  {EMAIL}</p>"),
    ],
)
def test_preserve_text_without_a_single_command_address(stream, raw, html):
    _, render, required = stream
    received = deliver(stream, raw, html, flags=["mentioned", "wildcard_mentioned"])
    assert received.text == raw
    assert received.message_type.value == (
        "command" if raw.startswith(("/", "!")) else "text"
    )
    if not required and not raw.startswith("@**all**"):
        render.assert_not_called()


@pytest.mark.parametrize(
    "address,rendered", [("@**Hermes Bot**", PERSONAL), (EMAIL, EMAIL)]
)
@pytest.mark.parametrize(
    "suffix",
    [
        " /tmp/build.log is missing; why?",
        "! Can you check this?",
        " /",
        " !",
        " /help?",
        " ![log](build.log)",
        " /plugin: check this",
        " /plugin:skill/path",
        " !---",
    ],
)
def test_non_command_suffix_keeps_address(stream, address, rendered, suffix):
    adapter, render, required = stream
    raw = address + suffix
    received = deliver(stream, raw, f"<p>{rendered}{suffix}</p>")
    assert received.text == raw
    assert received.message_type.value == "text"
    assert received.get_command() is None
    if required:
        render.assert_called_once_with(adapter, raw)
    else:
        render.assert_not_called()


def test_historical_context_is_not_a_cleanup_target(stream):
    adapter, render, required = stream
    history = "    @**Hermes Bot** /reset  \n\n  keep  this  "
    adapter._context_depth = 2
    adapter._build_send_client = Mock()
    adapter._build_send_client.return_value.get_messages.return_value = {
        "result": "success",
        "messages": [
            {"sender_full_name": "Bob", "content": history},
            {"sender_full_name": "Carol", "content": "   "},
        ],
    }
    raw = "@**Hermes Bot**  explain this\n"
    received = deliver(stream, raw, f"<p>{PERSONAL}  explain this</p>")
    assert (
        received.text == f"Recent messages in this topic:\nBob: {history}\n---\n\n{raw}"
    )
    if required:
        render.assert_called_once_with(adapter, raw)


@pytest.mark.parametrize(
    "address,command",
    [
        ("@**Hermes Bot**", "/help"),
        ("@**Hermes Bot**", "/example"),
        ("@**Hermes Bot**", "/my-plugin:check_log\t/tmp/build.log  "),
        ("@**Hermes Bot**", "/总结  now"),
        ("@**Hermes Bot**", "!check_log-v2  /tmp/build.log"),
        ("@**hermes bot**", "!help  now  "),
        ("@**Hermes Bot|42**", "/help\n    keep  indent  \n"),
        ("@**|42**", "!help  @**Hermes Bot**  "),
    ],
)
def test_expose_command_only_after_verified_personal_prefix(stream, address, command):
    adapter, render, _ = stream
    raw = f" {address}  \n{command}"
    suffix = command.replace("@**Hermes Bot**", PERSONAL)
    received = deliver(stream, raw, f"<p>{PERSONAL}<br>{suffix}</p>")
    render.assert_called_once_with(adapter, raw)
    assert received.text == command
    assert received.message_type.value == "command"


RESET_HTML = f"<p>{PERSONAL} /reset</p>"


@pytest.mark.parametrize(
    "prefix,rendered",
    [
        ("    @**Hermes Bot**", "<pre><code>@**Hermes Bot** /reset</code></pre>"),
        ("@**Hermes Bot**", RESET_HTML.replace('"42"', '"7"')),
        ("@**Hermes Bot**", RESET_HTML.replace("user-mention", "user-mention silent")),
        ("@**Hermes Bot**", '<p><span class="user-group-mention"></span> /reset</p>'),
        ("@**Hermes Bot**", '<p><img src="example.png"> /reset</p>'),
        ("@**hermes bot|42**", "<p>@<strong>hermes bot|42</strong> /reset</p>"),
        ("@**hermes bot|42**", RESET_HTML),
        ("@**Hermes Bot|42**", RESET_HTML.replace("Hermes Bot", "Renamed Bot")),
        ("@**Hermes Bot|42**", RESET_HTML.replace("Bot", "Bot<strong> Jr.</strong>")),
        ("@**Hermes Bot|7**", RESET_HTML),
    ],
)
def test_later_personal_mention_cannot_verify_prefix(stream, prefix, rendered):
    adapter, render, _ = stream
    raw = f"{prefix} /reset\n\n@**Hermes Bot** ping"
    received = deliver(stream, raw, f"{rendered}<p>{PERSONAL} ping</p>")
    render.assert_called_once_with(adapter, raw)
    assert received.text == raw
    assert received.message_type.value == "text"


@pytest.mark.parametrize(
    "address,rendered", [("@**Hermes Bot**", PERSONAL), (EMAIL, EMAIL)]
)
@pytest.mark.parametrize("command", ["/example", "!example"])
@pytest.mark.parametrize("later_prose", [False, True])
def test_indented_command_after_address_stays_text(
    stream, address, rendered, command, later_prose
):
    adapter, render, _ = stream
    raw = f"{address}\n\n\t{command}"
    html = (
        f'<p>{rendered}</p>\n<div class="codehilite"><pre><span></span>'
        f"<code>{command}\n</code></pre></div>"
    )
    if later_prose:
        raw += f"\n\n{command}"
        html += f"\n\n<p>{command}</p>"
    received = deliver(stream, raw, html)
    render.assert_called_once_with(adapter, raw)
    assert received.text == raw
    assert received.message_type.value == "text"


@pytest.mark.parametrize(
    "address,rendered", [("@**Hermes Bot**", PERSONAL), (EMAIL, EMAIL)]
)
def test_plain_command_after_line_break_keeps_code_argument(stream, address, rendered):
    adapter, render, _ = stream
    command = "!example  `/help`  "
    raw = f"{address}\n{command}"
    html = f"<p>{rendered}<br>\n!example  <code>/help</code></p>"
    received = deliver(stream, raw, html)
    render.assert_called_once_with(adapter, raw)
    assert received.text == command
    assert received.message_type.value == "command"


def test_flag_veto_still_applies_to_prefix_when_legacy_address_wakes_bot(stream):
    adapter, render, _ = stream
    raw = f"@**Hermes Bot|42** /reset {EMAIL}"
    received = deliver(stream, raw, f"<p>{PERSONAL} /reset {EMAIL}</p>", flags=[])
    render.assert_called_once_with(adapter, raw)
    assert received.text == raw


@pytest.mark.parametrize("command", ["/help", "!help  @bot@example.test  "])
def test_legacy_email_exposes_a_command_without_recipient_flags(stream, command):
    adapter, render, _ = stream
    raw = f"{EMAIL.upper()}  {command}"
    received = deliver(stream, raw, f"<p>{raw}</p>", flags=[])
    render.assert_called_once_with(adapter, raw)
    assert received.text == command
    assert received.message_type.value == "command"


@pytest.mark.parametrize(
    "rendered",
    [
        f"<pre><code>{EMAIL} /reset</code></pre>",
        f"<blockquote>{EMAIL} /reset</blockquote>",
        f"<p>Example: {EMAIL} /reset</p>",
        f"<p>{PERSONAL} /reset</p>",
    ],
)
def test_later_legacy_address_cannot_verify_prefix(stream, rendered):
    adapter, render, _ = stream
    raw = f"    {EMAIL} /reset\n\n{EMAIL} ping"
    received = deliver(stream, raw, f"{rendered}<p>{EMAIL} ping</p>", flags=[])
    render.assert_called_once_with(adapter, raw)
    assert received.text == raw
    assert received.message_type.value == "text"


@pytest.mark.parametrize("depth", [0, 2])
def test_render_failure_only_drops_commands_when_a_mention_is_required(
    stream, depth, monkeypatch, caplog
):
    adapter, render, required = stream
    adapter._context_depth = depth
    render.side_effect = TimeoutError("private details from render")
    loop_thread = threading.get_ident()
    context_threads = []

    def unavailable_client(**kwargs):
        context_threads.append(threading.get_ident())
        raise ConnectionError("private details from client setup")

    monkeypatch.setattr("zulip.Client", unavailable_client)
    raw = " @**Hermes Bot** /help  "
    received = deliver(stream, raw, "")
    render.assert_called_once_with(adapter, raw)
    if depth and not required:
        assert len(context_threads) == 1 and loop_thread not in context_threads
        assert "context fetch failed" in caplog.text
    else:
        assert not context_threads
    if required:
        assert received is None
        assert "resend" in caplog.text
    else:
        assert received.text == raw
        assert received.message_type.value == "text"
        assert "unchanged" in caplog.text
    assert "private details" not in caplog.text and raw not in caplog.text
