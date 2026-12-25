"""Verify the Zulip model picker with no client I/O or model writes."""

import asyncio
import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from gateway.approval_actor import opener_authority
from gateway.config import PlatformConfig
from gateway.platforms.base import SendResult


_ROOT = Path(__file__).resolve().parents[1]
_PACKAGE = "zulip_plugin_model_picker_authorization"
_spec = importlib.util.spec_from_file_location(
    _PACKAGE, _ROOT / "__init__.py", submodule_search_locations=[str(_ROOT)]
)
assert _spec and _spec.loader
_plugin = importlib.util.module_from_spec(_spec)
sys.modules[_PACKAGE] = _plugin
_spec.loader.exec_module(_plugin)

BOT = "bot@example.test"
OWNER = "owner@example.test"
GROUP_ADMIN = "group-admin@example.test"
DM_ADMIN = "dm-admin@example.test"
MEMBER = "member@example.test"
PROVIDERS = [{"slug": "test", "models": ["example/model"]}]
STREAM = "8:model"
GROUP_PARTICIPANTS = sorted([OWNER, GROUP_ADMIN, DM_ADMIN, MEMBER])
GROUP = f"group_dm:{','.join(GROUP_PARTICIPANTS)}"
DM = f"dm:{OWNER}"


@pytest.fixture
def adapter():
    adapter = _plugin.adapter.ZulipAdapter(
        PlatformConfig(
            enabled=True,
            token="test-key",
            extra={
                "bot_email": BOT,
                "require_mention": True,
                "free_response_streams": "projects,daily",
                "group_allow_admin_from": [GROUP_ADMIN],
                "allow_admin_from": [DM_ADMIN],
            },
        )
    )
    adapter._client = object()
    adapter._stream_name_cache = {8: "dev", 9: "projects", 10: "daily"}
    adapter._send_zform_choices = AsyncMock(return_value=SendResult(success=True))
    adapter.send = AsyncMock(return_value=SendResult(success=True))
    adapter.handle_message = AsyncMock()
    adapter.set_authorization_check(lambda *_: True)
    return adapter


async def open_picker(adapter, chat_id, callback):
    return await adapter.send_model_picker(chat_id, PROVIDERS, "current", "test", "session", callback)


@pytest.mark.asyncio
@pytest.mark.parametrize("authority", [None, {}, {"requester_id": " "}])
async def test_missing_opener_uses_text_fallback_without_sending_a_form(adapter, authority):
    # A failed send result tells the gateway to return its normal text listing.
    callback = AsyncMock()
    callback.prompt_authority = authority

    result = await open_picker(adapter, "8:model", callback)

    assert not result.success
    adapter._send_zform_choices.assert_not_awaited()
    assert not adapter._model_picker_state


@pytest.mark.asyncio
async def test_missing_gateway_helper_uses_text_fallback(adapter, monkeypatch):
    monkeypatch.setattr(_plugin.adapter, "picker_refusal", None)

    assert not (await open_picker(adapter, STREAM, new_selection("stream"))).success
    adapter._send_zform_choices.assert_not_awaited()


def new_selection(chat_type):
    callback = AsyncMock(return_value="Model selected.")
    event = SimpleNamespace(source=SimpleNamespace(user_id=OWNER, chat_type=chat_type))
    callback.prompt_authority = opener_authority(event)
    return callback


def form_reply(adapter, choice=0):
    return adapter._send_zform_choices.await_args.kwargs["choices"][choice]["reply"]


async def deliver(adapter, chat_type, sender, content, stream_id=8):
    message = {"sender_email": sender, "content": content, "id": 101}
    if chat_type == "stream":
        message.update(type="stream", stream_id=stream_id, subject="model")
    else:
        recipients = GROUP_PARTICIPANTS if chat_type == "group" else [sender]
        message.update(type="private", display_recipient=[{"email": e} for e in [BOT, *recipients]])
    await adapter._dispatch_inbound(message, {"message": message, "flags": []})
    await asyncio.sleep(0)  # Let the ordinary gateway handoff run, if scheduled.


@pytest.mark.skipif(
    _plugin.adapter.authorization_ready is None,
    reason="Host gateway does not provide authorization_ready",
)
@pytest.mark.asyncio
async def test_picker_prepares_sender_policy_before_checking_it(adapter):
    steps = []

    async def prepare():
        steps.append("prepare")

    def authorize(*args):
        steps.append("authorize")
        return True

    authorize.prepare = prepare
    adapter.set_authorization_check(authorize)
    assert (await open_picker(adapter, STREAM, new_selection("stream"))).success

    await deliver(adapter, "stream", OWNER, form_reply(adapter))

    assert steps == ["prepare", "authorize"]


@pytest.mark.skipif(
    _plugin.adapter.authorization_ready is None,
    reason="Host gateway does not provide authorization_ready",
)
@pytest.mark.asyncio
async def test_picker_stops_if_state_is_replaced_during_policy_preparation(adapter):
    callback = new_selection("stream")
    assert (await open_picker(adapter, STREAM, callback)).success
    reply = form_reply(adapter)
    adapter._send_zform_choices.reset_mock()
    # Even a replacement with equal contents is a different picker state.
    replacement = adapter._model_picker_state[STREAM].copy()

    async def prepare():
        adapter._model_picker_state[STREAM] = replacement

    authorize = Mock(return_value=False)
    authorize.prepare = prepare
    adapter.set_authorization_check(authorize)

    await deliver(adapter, "stream", OWNER, reply)

    assert adapter._model_picker_state[STREAM] is replacement
    authorize.assert_not_called()
    adapter._send_zform_choices.assert_not_awaited()
    adapter.send.assert_not_awaited()
    adapter.handle_message.assert_not_awaited()
    callback.assert_not_awaited()


@pytest.mark.asyncio
async def test_picker_passes_configured_bot_classification_to_sender_check(adapter):
    adapter.config.extra["bot_users"] = [OWNER]
    checks = []

    def authorize(user, scope, chat, *, is_bot=False):
        checks.append((user, scope, chat, is_bot))
        return True

    adapter.set_authorization_check(authorize)
    assert (await open_picker(adapter, STREAM, new_selection("stream"))).success

    await deliver(adapter, "stream", OWNER, form_reply(adapter))

    assert checks == [(OWNER, "stream", STREAM, True)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("chat_type", "chat_id", "actor"),
    [("stream", STREAM, OWNER), ("stream", STREAM, GROUP_ADMIN),
     ("group", GROUP, GROUP_ADMIN), ("dm", DM, OWNER)],
)
async def test_admitted_opener_or_scoped_admin_can_select(adapter, chat_type, chat_id, actor):
    adapter.set_authorization_check(lambda user, scope, chat: (user, scope, chat) == (actor, chat_type, chat_id))
    callback = new_selection(chat_type)
    assert (await open_picker(adapter, chat_id, callback)).success

    await deliver(adapter, chat_type, actor, form_reply(adapter))
    await deliver(adapter, chat_type, actor, form_reply(adapter))

    callback.assert_awaited_once_with(chat_id, "example/model", "test")
    assert chat_id not in adapter._model_picker_state
    adapter.handle_message.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("chat_type", "chat_id", "actor", "admitted", "stage"),
    [("stream", STREAM, MEMBER, True, "provider"), ("group", GROUP, DM_ADMIN, True, "model"),
     ("group", GROUP, GROUP_ADMIN, False, "model"), ("stream", STREAM, MEMBER, True, "expired"),
     ("dm", DM, OWNER, None, "provider"), ("dm", DM, OWNER, "unknown", "provider"),
     ("dm", DM, MEMBER, True, "provider")],
)
async def test_refused_reply_is_silent_and_does_not_touch_picker(
    adapter, chat_type, chat_id, actor, admitted, stage
):
    callback = new_selection(chat_type)
    assert (await open_picker(adapter, chat_id, callback)).success
    if stage == "model":
        await deliver(adapter, chat_type, OWNER, form_reply(adapter))
    state = adapter._model_picker_state[chat_id]
    if stage == "expired":
        state["expires_at"] = 0
    before = state.copy()
    replies = [entry["reply"] for entry in adapter._send_zform_choices.await_args.kwargs["choices"]]
    adapter._send_zform_choices.reset_mock()
    adapter.set_authorization_check(None if admitted is None else lambda *_: admitted)

    for reply in replies:
        await deliver(adapter, chat_type, actor, reply)

    assert adapter._model_picker_state[chat_id] is state
    assert state == before
    adapter._send_zform_choices.assert_not_awaited()
    adapter.send.assert_not_awaited()
    adapter.handle_message.assert_not_awaited()
    callback.assert_not_awaited()


@pytest.mark.asyncio
async def test_owner_receives_one_expiry_notice_for_existing_picker(adapter):
    callback = new_selection("stream")
    assert (await open_picker(adapter, STREAM, callback)).success
    reply = form_reply(adapter)
    adapter._model_picker_state[STREAM]["expires_at"] = 0

    await deliver(adapter, "stream", OWNER, reply)
    await deliver(adapter, "stream", OWNER, reply)

    adapter.send.assert_awaited_once()
    assert "expired" in adapter.send.await_args.args[1]
    assert STREAM not in adapter._model_picker_state
    adapter.handle_message.assert_not_awaited()
    callback.assert_not_awaited()


@pytest.mark.asyncio
async def test_failed_first_send_leaves_replacement_picker_intact(adapter):
    started = asyncio.Event()
    finish = asyncio.Event()

    async def send_form(**kwargs):
        if not started.is_set():
            started.set()
            await finish.wait()
            return SendResult(success=False)
        return SendResult(success=True)

    adapter._send_zform_choices.side_effect = send_form
    first = asyncio.create_task(open_picker(adapter, STREAM, new_selection("stream")))
    try:
        await asyncio.wait_for(started.wait(), timeout=1)
        replacement = new_selection("stream")
        assert (await open_picker(adapter, STREAM, replacement)).success
    finally:
        finish.set()
        first_result = await first

    assert not first_result.success
    assert adapter._model_picker_state[STREAM]["on_model_selected"] is replacement


@pytest.mark.asyncio
async def test_stale_choice_notice_leaves_replacement_picker_intact(adapter):
    callback = new_selection("stream")
    assert (await open_picker(adapter, STREAM, callback)).success
    reply = form_reply(adapter)
    adapter._model_picker_state[STREAM]["providers"] = []  # The rendered choice is now stale.
    replacement = new_selection("stream")

    async def send_notice(*args, **kwargs):
        assert (await open_picker(adapter, STREAM, replacement)).success
        return SendResult(success=True)

    adapter.send.side_effect = send_notice
    await deliver(adapter, "stream", OWNER, reply)

    adapter.send.assert_awaited_once()
    assert "no longer valid" in adapter.send.await_args.args[1]
    assert adapter._model_picker_state[STREAM]["on_model_selected"] is replacement
    callback.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(("stream_id", "delivered"), [(8, False), (9, True), (10, True)])
async def test_text_model_command_still_obeys_stream_mention_policy(adapter, stream_id, delivered):
    await deliver(adapter, "stream", OWNER, "/model", stream_id)

    assert adapter.handle_message.await_count == int(delivered)
    if delivered:
        assert adapter.handle_message.await_args.args[0].text == "/model"
