"""Offline native intake, host hooks and delivery through this checkout only."""

import asyncio
import json
import re
import sys
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
import pytest_asyncio
import zulip
from gateway.config import PlatformConfig
from gateway.platform_registry import platform_registry
from gateway.platforms.base import ProcessingOutcome
from gateway.run import GatewayRunner
from gateway.session import SessionContext, SessionSource
from gateway.session_context import bound_session_env
from hermes_cli.plugins import PluginManager, PluginManifest

ROOT = Path(__file__).resolve().parents[1]
MESSAGE = {
    "type": "stream",
    "id": 123,
    "stream_id": 8,
    "display_recipient": "dev",
    "subject": "release: test",
    "content": "Yes, resolve this topic.",
    "sender_id": 77,
    "sender_email": "user@example.invalid",
}


def load_plugin(tmp_path, monkeypatch, request):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    manager = PluginManager(scope_key=str(tmp_path))
    request.addfinalizer(manager.unload)
    manifest = PluginManifest(
        name="zulip-resolution", kind="platform", source="bundled", path=str(ROOT)
    )
    manager._load_plugin(manifest)
    assert manager._plugins[manifest.name].enabled
    entry, _ = platform_registry.snapshot_registration("zulip", scope=manager.scope_key)
    assert entry is not None
    return manager, manifest, entry


@pytest.fixture
def plugin(monkeypatch, tmp_path, request):
    flag = getattr(request, "param", True)
    extra = {} if flag is None else {"topic_resolution": flag}
    config = {"platforms": {"zulip": {"enabled": True, "extra": extra}}}
    (tmp_path / "config.yaml").write_text(json.dumps(config))
    manager, manifest, entry = load_plugin(tmp_path, monkeypatch, request)
    monkeypatch.setattr("hermes_cli.plugins._delivery_manager", lambda: manager)
    monkeypatch.setattr("hermes_cli.plugins.get_plugin_manager", lambda: manager)
    adapter = entry.adapter_factory(
        PlatformConfig(
            enabled=True,
            typing_indicator=False,
            extra={
                **extra,
                "bot_email": "receiver@example.invalid",
                "require_mention": False,
            },
        )
    )
    assert (
        Path(sys.modules[type(adapter).__module__].__file__ or "").resolve()
        == ROOT / "adapter.py"
    )
    # Isolated hook tests use the host's real session state and generation checks.
    # The gateway fixture replaces both the runner and the store for actual ingress.
    runner = GatewayRunner.__new__(GatewayRunner)
    runner.session_store = object()
    adapter.set_session_store(runner.session_store)
    monkeypatch.setattr("gateway.run._gateway_runner_ref", lambda: runner)
    adapter._client = Mock()
    client = Mock()
    client.get_raw_message.return_value = {
        "result": "success",
        "message": MESSAGE.copy(),
    }
    client.get_user_by_id.return_value = {
        "result": "success",
        "user": {"user_id": 77, "is_bot": False},
    }
    client.call_endpoint.return_value = {
        "result": "success",
        "topics": [{"name": MESSAGE["subject"]}],
    }
    client.send_message.return_value = {"result": "success", "id": 126}
    client.update_message.return_value = {"result": "success"}
    monkeypatch.setattr(zulip, "Client", Mock(return_value=client))
    return SimpleNamespace(
        manager=manager, manifest=manifest, adapter=adapter, client=client, entry=entry
    )


async def inbound(adapter, **changes):
    message = {**MESSAGE, **changes}
    with patch.object(adapter, "handle_message", new_callable=AsyncMock) as receive:
        await adapter._dispatch_inbound(
            message, {"type": "message", "message": message}
        )
        await asyncio.sleep(0)
        receive.assert_awaited_once()
        assert receive.await_args is not None
        return receive.await_args.args[0]


def bind_turn(event):
    from gateway.run import _gateway_runner_ref

    runner = _gateway_runner_ref()
    runner._session_state("route").turn.event = event
    event._hermes_run_generation = runner._begin_session_run_generation("route")
    bind_source(event)


def bind_source(event):
    restored = SessionSource.from_dict(event.source.to_dict())
    context = SessionContext(
        restored,
        [],
        {},
        session_id="test",
        session_key="route",
        actor_user_id=restored.user_id,
        turn_event=event,
    )
    GatewayRunner.__new__(GatewayRunner)._set_session_env(context)
    return restored


@pytest.mark.asyncio
async def test_restored_source_publishes_native_message_id(plugin):
    event = await inbound(plugin.adapter)
    assert bind_source(event).message_id == event.message_id == "123"
    assert bound_session_env("HERMES_SESSION_MESSAGE_ID") == "123"


_GATEWAY_OPT_IN = {"platforms": {"zulip": {"extra": {"topic_resolution": True}}}}
_GATEWAY_OPT_OUT = {"platforms": {"zulip": {"extra": {"topic_resolution": False}}}}


@pytest.mark.parametrize(
    "config,enabled",
    [
        pytest.param({"platforms": {"zulip": None}}, False, id="blank-zulip"),
        pytest.param({"platforms": {"zulip": {"enabled": True}}}, False, id="default"),
        pytest.param(_GATEWAY_OPT_IN, True, id="opt-in"),
        pytest.param(_GATEWAY_OPT_OUT, False, id="opt-out"),
        pytest.param(
            {"platforms": {"zulip": {"extra": {"topic_resolution": "false"}}}},
            False,
            id="string-opt-out",
        ),
        pytest.param({"gateway": _GATEWAY_OPT_IN}, True, id="gateway-only"),
        pytest.param(
            {"gateway": _GATEWAY_OPT_IN, **_GATEWAY_OPT_OUT},
            False,
            id="top-level-opt-out",
        ),
        pytest.param(
            {"platforms": {"zulip": {"topic_resolution": True}}}, True, id="direct"
        ),
        pytest.param(
            {
                "platforms": {
                    "zulip": {
                        "topic_resolution": True,
                        "extra": {"topic_resolution": False},
                    }
                }
            },
            False,
            id="explicit-extra-wins",
        ),
        pytest.param({"zulip": {"topic_resolution": True}}, True, id="root"),
        pytest.param(
            {"gateway": {"zulip": {"topic_resolution": True}}}, True, id="shorthand"
        ),
    ],
)
def test_registration_uses_gateway_platform_sections(
    config, enabled, monkeypatch, tmp_path, request
):
    (tmp_path / "config.yaml").write_text(json.dumps(config))
    _assert_registration(tmp_path, monkeypatch, request, enabled)


@pytest.mark.parametrize("enabled", [False, True])
def test_registration_does_not_load_saved_home(enabled, tmp_path, monkeypatch, request):
    from gateway.config import HomeChannel

    block = {
        "enabled": True,
        "extra": {"topic_resolution": enabled},
        "home_channel": {"platform": "zulip", "chat_id": "8:control", "name": "Home"},
    }
    path = tmp_path / "config.yaml"
    saved = json.dumps({"platforms": {"zulip": block}})
    path.write_text(saved)
    # Bundled hosts can already construct Platform("zulip"), masking the startup bug.
    with patch.object(
        HomeChannel, "from_dict", wraps=HomeChannel.from_dict
    ) as load_home:
        _assert_registration(tmp_path, monkeypatch, request, enabled)
        load_home.assert_not_called()
    assert path.read_text() == saved


def test_registration_respects_managed_opt_out(tmp_path, monkeypatch, request):
    (tmp_path / "config.yaml").write_text(json.dumps(_GATEWAY_OPT_IN))
    managed = tmp_path / "managed"
    managed.mkdir()
    monkeypatch.setenv("HERMES_MANAGED_DIR", str(managed))
    (managed / "config.yaml").write_text(json.dumps({"gateway": _GATEWAY_OPT_OUT}))
    _assert_registration(tmp_path, monkeypatch, request, enabled=False)


def test_registration_uses_legacy_gateway_fallback(tmp_path, monkeypatch, request):
    (tmp_path / "gateway.json").write_text(json.dumps(_GATEWAY_OPT_IN))
    (tmp_path / "config.yaml").write_text("platforms: {zulip: {extra: null}}")
    _assert_registration(tmp_path, monkeypatch, request, enabled=True)


def _assert_registration(tmp_path, monkeypatch, request, enabled):
    manager, _, entry = load_plugin(tmp_path, monkeypatch, request)
    assert manager.has_hook("pre_llm_call") is enabled
    assert manager.has_hook("transform_llm_output") is enabled
    assert ("NO_REPLY" in entry.platform_hint) is enabled
    assert not manager.holds_stream()


def test_registration_explains_consent_to_resolve_topic(plugin):
    hint = re.sub(r"\W+", " ", plugin.entry.platform_hint.lower())
    assert re.search(r"\bexplicit\b.*consent.*\bresolve\b.*no_reply", hint)
    assert re.search(r"\bsilence\b.*not.*reply.*\bnot\b.*consent", hint)
    assert re.search(r"\bvisibl.*silen.*would.*(?:topic.*resolve|resolve.*topic)", hint)


def test_manifest_declares_both_hooks():
    from hermes_yaml import safe_load

    manifest = safe_load((ROOT / "plugin.yaml").read_text())
    assert {"pre_llm_call", "transform_llm_output"} <= set(manifest["provides_hooks"])


async def prologue(event, turn="main", **attrs):
    from agent.turn_context import _collect_pre_llm_call_context

    agent = SimpleNamespace(
        session_id=bound_session_env("HERMES_SESSION_ID"),
        model="offline",
        platform="zulip",
        **attrs,
    )
    await asyncio.to_thread(
        _collect_pre_llm_call_context,
        agent,
        effective_task_id="task",
        turn_id=turn,
        original_user_message=event.text,
        messages=[],
        conversation_history=[],
    )


async def final(text="NO_REPLY", turn="main", platform="zulip", session="test"):
    from agent.turn_finalizer import apply_llm_output_transform

    agent = SimpleNamespace(session_id=session, model="offline", platform=platform)
    result, _, _ = await asyncio.to_thread(
        apply_llm_output_transform, agent, text, turn_id=turn
    )
    return result


async def shape(event, text, allow):
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._room_allow_silence = lambda source: allow
    response, silent, _ = await runner._hmwa_shape_agent_response(
        agent_result={"final_response": text, "completed": True, "messages": []},
        source=event.source,
        history=[],
        session_entry=SimpleNamespace(session_id="test"),
        session_key=None,
        _quick_key="route",
        run_generation=0,
        _run_start_session_id="test",
        _platform_name="zulip",
        _msg_start_time=0,
        persist_user_display_kind=None,
        reply_expected=event.reply_expected,
    )
    return response, silent


@pytest.mark.asyncio
@pytest.mark.parametrize("allow", [False, True])
async def test_approved_marker_changes_transcript_not_zulip_unreads(plugin, allow):
    adapter, client = plugin.adapter, plugin.client
    event = await inbound(adapter)
    delivered = []

    async def handle(event):
        bind_turn(event)
        await prologue(event)
        text = await final()
        response, silent = await shape(event, text, allow)
        delivered.append((text, response, silent))
        return response

    adapter.set_message_handler(handle)
    await adapter._process_message_background(event, "route")
    assert delivered == [("Topic Resolved", "Topic Resolved", False)]
    assert zulip.Client.call_args.kwargs["email"] == "receiver@example.invalid"
    client.get_user_by_id.assert_called_once_with(77)
    client.update_message.assert_called_once_with(
        {
            "message_id": 123,
            "topic": "✔ release: test",
            "propagate_mode": "change_all",
            "send_notification_to_old_thread": "false",
            "send_notification_to_new_thread": "false",
        }
    )
    client.send_message.assert_not_called()
    adapter._client.update_message.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("plugin", [True, None], indirect=True)
@pytest.mark.parametrize("allow", [False, True])
async def test_silence_request_follows_hint_or_normal_policy(plugin, allow):
    # Script the instructed model response, not a claim that every model follows it.
    adapter = plugin.adapter
    event = await inbound(adapter, content="Please don't reply.")
    await begin(adapter, event)
    enabled = adapter.config.extra.get("topic_resolution", False)
    warning = "Staying silent would resolve this topic. I’ve left it open."
    text = await final(warning if enabled else "NO_REPLY")
    response, silent = await shape(event, text, allow)
    if enabled:
        assert (response, silent) == (warning, False)
    elif allow:
        assert silent
    else:
        assert not silent and "silence marker" in response
    if not silent:
        await adapter.send(event.source.chat_id, response)
        assert plugin.client.send_message.call_args.args[0]["content"] == response
    else:
        plugin.client.send_message.assert_not_called()
    plugin.client.get_user_by_id.assert_not_called()
    plugin.client.update_message.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reason",
    [
        "dm",
        "bot",
        "internal",
        "not_addressed",
        "disabled",
        "wrong_receiver",
        "missing_native",
        "missing_source",
        "wrong_source",
        "wrong_topic",
        "wrong_sender",
        "wrong_profile",
        "mismatched_event",
        "unverified",
        "missing_stream",
    ],
)
async def test_ineligible_native_input_never_reaches_lookup(plugin, reason):
    adapter = plugin.adapter
    changes = {
        "dm": {"type": "private", "display_recipient": []},
        "missing_native": {"id": None},
        "missing_stream": {"stream_id": None},
    }
    event = await inbound(adapter, **changes.get(reason, {}))
    source = event.source
    if reason == "bot":
        source.is_bot = True
    elif reason == "internal":
        event.internal = True
    elif reason == "not_addressed":
        event.reply_expected = False
    elif reason == "disabled":
        adapter.config.extra["topic_resolution"] = False
    elif reason == "wrong_receiver":
        adapter = plugin.entry.adapter_factory(adapter.config)
    elif reason == "missing_source":
        source.message_id = None
    elif reason == "wrong_source":
        source.message_id = "124"
    elif reason == "wrong_topic":
        source.chat_id = "8:other"
    elif reason == "wrong_sender":
        source.user_id = "someone@example.invalid"
    elif reason == "wrong_profile":
        source.profile = "other"
    elif reason == "mismatched_event":
        event.message_id = source.message_id = "124"
    elif reason == "unverified":
        event.raw_message = None
    await adapter.on_processing_start(event)
    bind_turn(event)
    await prologue(event)
    assert await final() == "NO_REPLY"
    plugin.client.get_raw_message.assert_not_called()
    plugin.client.update_message.assert_not_called()
    plugin.client.send_message.assert_not_called()


async def begin(adapter, event):
    await adapter.on_processing_start(event)
    bind_turn(event)
    await prologue(event)


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["prologue", "output", "lookup"])
@pytest.mark.parametrize(
    "changed", ["message_id", "missing", "profile", "user_id", "chat_id", "source"]
)
async def test_changed_identity_cannot_authorize_a_write(plugin, changed, stage):
    from dataclasses import replace

    adapter, client = plugin.adapter, plugin.client
    event = await inbound(adapter)
    await adapter.on_processing_start(event)
    bind_turn(event)

    def change_binding(*args):
        if changed == "source":
            event.source.message_id = "124"
        else:
            fields = {"message_id": None} if changed == "missing" else {changed: "124"}
            bind_source(replace(event, source=replace(event.source, **fields)))
        return client.get_raw_message.return_value

    if stage == "prologue":
        change_binding()
    await prologue(event)
    if stage == "prologue":
        event.source.message_id = "123"
        bind_source(event)
    elif stage == "output":
        change_binding()
    else:
        client.get_raw_message.side_effect = change_binding
    assert await final() == "NO_REPLY"
    assert client.get_raw_message.call_count == (stage == "lookup")
    client.update_message.assert_not_called()
    client.send_message.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", ["runner", "store", "generation"])
async def test_matching_native_session_needs_gateway_ownership(
    plugin, monkeypatch, missing
):
    from gateway.run import _gateway_runner_ref

    adapter, client = plugin.adapter, plugin.client
    event = await inbound(adapter)
    if missing == "runner":
        monkeypatch.setattr("gateway.run._gateway_runner_ref", lambda: None)
        adapter.set_session_store(None)
        bind_source(event)
    else:
        bind_turn(event)
        if missing == "store":
            _gateway_runner_ref().session_store = None
            adapter.set_session_store(None)
        else:
            del event._hermes_run_generation
    await adapter.on_processing_start(event)
    assert bound_session_env("HERMES_SESSION_MESSAGE_ID") == event.message_id == "123"
    assert bound_session_env("HERMES_SESSION_ID") == "test"
    await prologue(event)
    assert await final() == "NO_REPLY"
    client.get_raw_message.assert_not_called()
    client.update_message.assert_not_called()
    client.send_message.assert_not_called()
    assert (await adapter.send(event.source.chat_id, "ordinary reply")).success
    client.send_message.assert_called_once()
    assert client.send_message.call_args.args[0]["content"] == "ordinary reply"


@pytest.mark.asyncio
async def test_queued_approval_needs_its_own_verified_main_turn(plugin):
    adapter = plugin.adapter
    first = await inbound(adapter, content="Are we done?")
    approval = await inbound(adapter, id=125)
    await begin(adapter, first)
    bind_source(approval)
    await prologue(approval, "queued")
    assert await final(turn="queued") == "NO_REPLY"
    assert await final(turn="main") == "NO_REPLY"
    plugin.client.get_raw_message.assert_not_called()
    await adapter.on_processing_complete(first, ProcessingOutcome.SUCCESS)
    await adapter.on_processing_start(approval)
    bind_turn(approval)
    await prologue(approval, "own")
    plugin.client.get_raw_message.return_value["message"]["id"] = 125
    assert await final(turn="own") == "Topic Resolved"
    assert plugin.client.update_message.call_args.args[0]["message_id"] == 125


@pytest.mark.asyncio
async def test_only_first_main_turn_may_act_once(plugin):
    adapter = plugin.adapter
    event = await inbound(adapter)
    await adapter.on_processing_start(event)
    bind_turn(event)
    assert await final() == "NO_REPLY"
    await prologue(event, "child", _parent_session_id="parent")
    assert await final(turn="child") == "NO_REPLY"
    await prologue(event)
    assert await final(turn="background") == "NO_REPLY"
    assert await final(session="other") == "NO_REPLY"
    assert await final(platform="cli") == "NO_REPLY"
    for text in (
        "no_reply",
        " NO_REPLY",
        "NO_REPLY\n",
        "`NO_REPLY`",
        "NO_REPLY.",
        "Topic Resolved",
    ):
        assert await final(text) == text
    plugin.client.get_raw_message.assert_not_called()
    assert await final() == "Topic Resolved"
    assert await final() == "NO_REPLY"
    await prologue(event, "later")
    assert await final(turn="later") == "NO_REPLY"
    plugin.client.update_message.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("when", ["finish", "rebind", "disconnect", "lookup"])
async def test_copied_context_loses_authority(plugin, when):
    adapter, client = plugin.adapter, plugin.client
    event = await inbound(adapter)
    await begin(adapter, event)
    entered, release = threading.Event(), threading.Event()

    def pending_lookup(*args):
        entered.set()
        assert release.wait(5)
        return client.get_raw_message.return_value

    if when == "lookup":
        client.get_raw_message.side_effect = pending_lookup
    task = asyncio.create_task(final())
    if when == "lookup":
        assert await asyncio.to_thread(entered.wait, 5)
    if when == "rebind":
        await adapter.on_processing_start(event)
    elif when == "disconnect":
        await adapter.disconnect()
    else:
        await adapter.on_processing_complete(event, ProcessingOutcome.CANCELLED)
    release.set()
    assert await task == "NO_REPLY"
    client.update_message.assert_not_called()
    client.send_message.assert_not_called()


@pytest_asyncio.fixture
async def gateway(plugin, tmp_path, request, monkeypatch):
    from gateway.config import GatewayConfig, HomeChannel
    from gateway.session_authority import initialize_session_authority

    adapter = plugin.adapter
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ZULIP_ALLOWED_USERS", MESSAGE["sender_email"])
    monkeypatch.setattr("agent.title_generator.maybe_auto_title", lambda *a, **k: None)
    monkeypatch.setattr(
        "agent.title_generator.start_title_upgrade", lambda *a, **k: None
    )
    adapter.config.home_channel = HomeChannel(
        platform=adapter.platform, chat_id="8:home", name="Home"
    )
    # GatewayRunner publishes itself globally; restore the prior reference at teardown.
    monkeypatch.setattr("gateway.run._gateway_runner_ref", lambda: None)
    runner = GatewayRunner(
        GatewayConfig(
            sessions_dir=tmp_path / "sessions",
            platforms={adapter.platform: adapter.config},
        )
    )
    request.addfinalizer(runner.close_all_session_db_handles)
    request.addfinalizer(runner.session_store.close_all_db_handles)
    runner.adapters = {adapter.platform: adapter}
    authority = await initialize_session_authority(
        runner, profile_id="default", instance_id="zulip-test"
    )
    runner._wire_adapter_handlers(adapter)
    return runner, authority


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        "interrupt",
        "restamp",
        "replace_runner",
        "redirect",
        "redirect_lookup_error",
        "ledger_message_id",
        "reply_anchor_override",
        "inbound_message_id",
        "event_message_id",
    ],
)
async def test_gateway_revokes_rename_before_processing_complete(
    plugin, gateway, monkeypatch, change
):
    from gateway.turn_context import TurnContext

    runner, _ = gateway
    adapter, client = plugin.adapter, plugin.client
    event = await inbound(adapter)
    client.get_raw_message.return_value["message"]["subject"] = "moved"
    client.call_endpoint.return_value["topics"] = [{"name": "moved"}]
    if change == "redirect_lookup_error":
        client.call_endpoint.return_value["result"] = "error"
    entered, release = threading.Event(), threading.Event()
    results = []

    def pending_topics(**kwargs):
        entered.set()
        assert release.wait(5)
        return client.call_endpoint.return_value

    async def scripted_turn(*, session_id, session_key, **kwargs):
        turn = runner._peek_session_state(session_key).turn
        turn.agent = SimpleNamespace(redirect=lambda text: True)
        turn.ctx = TurnContext(
            session_key=session_key,
            event_message_id=kwargs["event_message_id"],
            inbound_message_id=kwargs["inbound_message_id"],
        )
        await prologue(event)
        results.append(await final(session=session_id))
        return {"interrupted": True, "messages": [], "final_response": ""}

    client.call_endpoint.side_effect = pending_topics
    monkeypatch.setattr(runner, "_run_agent", scripted_turn)
    try:
        async with asyncio.timeout(10):
            await adapter.handle_message(event)
            assert await asyncio.to_thread(entered.wait, 5)
            assert id(event) in adapter._resolution_turns
            key = runner._session_key_for_source(event.source)
            turn = runner._peek_session_state(key).turn
            running = turn.running_event()
            if change.startswith("redirect"):
                generation = running._hermes_run_generation
                other = await inbound(adapter, id=125)
                assert runner._redirect_active_turn(turn.agent, other.text, key, other)
                assert running.message_id == "123"
                assert running._hermes_run_generation == generation
                assert running.ledger_message_id == "125"
                assert running.reply_anchor_override == "125"
                assert turn.ctx.inbound_message_id == turn.ctx.event_message_id == "125"
            elif change in ("ledger_message_id", "reply_anchor_override"):
                setattr(running, change, "125")
            elif change in ("inbound_message_id", "event_message_id"):
                setattr(turn.ctx, change, "125")
            elif change == "replace_runner":
                monkeypatch.setattr("gateway.run._gateway_runner_ref", lambda: object())
            else:
                generation = runner._interrupt_running_turn(
                    key, interrupt_reason="/stop", invalidation_reason="stop"
                )
                if change == "restamp":
                    running._hermes_run_generation = generation
            release.set()
            while adapter._background_tasks:
                await asyncio.sleep(0.01)
    finally:
        release.set()
        await adapter.cancel_background_tasks()
    client.update_message.assert_not_called()
    # The gateway itself may send an interruption notice to the stream.
    assert all(
        c.args[0]["type"] == "stream" for c in client.send_message.call_args_list
    )
    assert results == ["NO_REPLY"]


@pytest.mark.asyncio
async def test_gateway_queues_real_approval_and_keeps_confirmation_in_history(
    plugin, gateway, request, monkeypatch
):
    from run_agent import AIAgent

    runner, authority = gateway
    adapter, client = plugin.adapter, plugin.client
    client.get_raw_message.side_effect = lambda message_id: {
        "result": "success",
        "message": {**MESSAGE, "id": message_id},
    }
    running, release = asyncio.Event(), asyncio.Event()
    results = []
    offer = "Results delivered. Resolve this topic?"

    async def scripted_turn(*, message, session_id, history, **kwargs):
        # Real admission, busy FIFO, agent and persistence. No provider or tool calls.
        anchor = bound_session_env("HERMES_SESSION_MESSAGE_ID")
        if anchor == "123":
            running.set()
            await asyncio.wait_for(release.wait(), 10)
        with (
            patch("agent.process_bootstrap.OpenAI"),
            patch("agent.model_metadata.fetch_model_metadata", return_value={}),
        ):
            agent = AIAgent(
                api_key="offline",
                base_url="http://127.0.0.1:9/v1",
                model="test/model",
                quiet_mode=True,
                skip_context_files=True,
                skip_memory=True,
                enabled_toolsets=["file"],
                persistence=authority.persistence,
                session_id=session_id,
                platform="zulip",
            )
        request.addfinalizer(agent.close)
        agent._cached_system_prompt = plugin.entry.platform_hint
        agent._use_prompt_caching = agent.compression_enabled = (
            agent.save_trajectories
        ) = False
        agent.client = Mock()
        answer = SimpleNamespace(
            content=offer if anchor == "123" else "NO_REPLY", tool_calls=None
        )
        agent.client.chat.completions.create.return_value = SimpleNamespace(
            id="offline",
            model="test/model",
            usage=None,
            choices=[SimpleNamespace(index=0, finish_reason="stop", message=answer)],
        )
        result = await asyncio.to_thread(
            agent.run_conversation, message, conversation_history=history
        )
        results.append((anchor, result["messages"][-1]["content"]))
        return result

    monkeypatch.setattr(runner, "_run_agent", scripted_turn)
    try:
        await adapter.handle_message(await inbound(adapter, content="Is it ready?"))
        await asyncio.wait_for(running.wait(), 10)
        await adapter.handle_message(await inbound(adapter, id=125))
        release.set()
        async with asyncio.timeout(15):
            while adapter._background_tasks or len(results) < 2:
                await asyncio.sleep(0.02)
    finally:
        release.set()
        await adapter.cancel_background_tasks()
    assert results == [("123", offer), ("125", "Topic Resolved")]
    client.get_user_by_id.assert_called_once_with(77)
    client.update_message.assert_called_once()
    assert client.update_message.call_args.args[0]["message_id"] == 125
    assert [c.args[0]["content"] for c in client.send_message.call_args_list] == [offer]


@pytest.mark.asyncio
async def test_delivery_guard_respects_turn_and_topic(plugin):
    from contextvars import Context

    adapter, client = plugin.adapter, plugin.client
    event = await inbound(adapter)
    chat = event.source.chat_id
    await begin(adapter, event)
    assert await final() == "Topic Resolved"
    from gateway.runtime_footer import format_runtime_footer

    runner = GatewayRunner.__new__(GatewayRunner)
    with patch(
        "gateway.run._load_gateway_config",
        return_value={"display": {"show_reasoning": True}},
    ):
        decorated = runner._hmwa_prepend_reasoning(
            {"last_reasoning": "approved"},
            "Topic Resolved",
            event.source,
            False,
        )
    assert "approved" in decorated
    footer = format_runtime_footer(model="offline", context_tokens=1, context_length=10)
    assert footer
    assert (await adapter.send(chat, decorated, reply_to="123")).success
    assert (await adapter.send(chat, footer)).success
    assert (await adapter.edit_message(chat, "999", footer, finalize=True)).success
    assert (
        await asyncio.create_task(adapter.send(chat, "observer"), context=Context())
    ).success
    client.update_message.assert_called_once()
    client.send_message.assert_not_called()

    async def overlapping_reply():
        other = await inbound(adapter, id=125)
        await begin(adapter, other)
        await adapter.send(chat, "overlap")
        await adapter.on_processing_complete(other, ProcessingOutcome.SUCCESS)

    await asyncio.create_task(overlapping_reply())
    await adapter.send("8:unrelated", "other topic")
    await adapter.send("dm:user@example.invalid", "direct")
    await adapter.send(chat, "withheld")
    await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)
    await adapter.send(chat, "later")
    assert [c.args[0]["content"] for c in client.send_message.call_args_list] == [
        "overlap",
        "other topic",
        "direct",
        "later",
    ]


@pytest.mark.asyncio
async def test_later_main_turn_in_same_context_can_reply(plugin):
    event = await inbound(plugin.adapter)
    await begin(plugin.adapter, event)
    assert await final() == "Topic Resolved"
    await prologue(event, "later")
    assert await final(turn="later") == "NO_REPLY"
    await plugin.adapter.send(event.source.chat_id, "later answer")
    plugin.client.send_message.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stage,outcome,status",
    [
        ("lookup", ConnectionError("PRIVATE"), "failed"),
        ("lookup", {"result": "error", "msg": "PRIVATE"}, "failed"),
        ("sender", ConnectionError("PRIVATE"), "failed"),
        ("sender", {"result": "error", "msg": "PRIVATE"}, "failed"),
        ("sender", {"result": "success", "user": {"user_id": 77}}, "failed"),
        (
            "sender",
            {"result": "success", "user": {"user_id": 77, "is_bot": 0}},
            "failed",
        ),
        (
            "sender",
            {"result": "success", "user": {"user_id": 88, "is_bot": False}},
            "failed",
        ),
        ("patch", {"result": "error", "msg": "PRIVATE"}, "failed"),
        ("patch", {"result": "http-error", "msg": "PRIVATE"}, "unknown"),
        ("patch", TimeoutError("PRIVATE"), "unknown"),
    ],
)
async def test_failure_is_visible_and_dmed_once_without_leaks(
    plugin, caplog, stage, outcome, status
):
    adapter, client = plugin.adapter, plugin.client
    event = await inbound(adapter)
    await begin(adapter, event)
    operation = {
        "lookup": client.get_raw_message,
        "sender": client.get_user_by_id,
        "patch": client.update_message,
    }[stage]
    operation.side_effect = [outcome]
    text = await final()
    assert f"Topic resolution {status}" in text and "no automatic retry" in text
    assert "PRIVATE" not in text + caplog.text
    assert await final() == "NO_REPLY"
    assert client.update_message.call_count == (stage == "patch")
    assert zulip.Client.call_args.kwargs.get("retry_on_errors", True) is False
    client.session.close.assert_called_once()
    client.send_message.assert_called_once_with(
        {
            "type": "private",
            "to": [MESSAGE["sender_email"]],
            "content": text,
        }
    )
    assert (await adapter.send(event.source.chat_id, text)).success
    assert client.send_message.call_args.args[0]["type"] == "stream"


def isolate_home_config(adapter, monkeypatch):
    # Plugin discovery during the home-topic check can exhaust the short hook budget
    # before the SDK reaches the operation under test.
    config = SimpleNamespace(platforms={adapter.platform: adapter.config})
    monkeypatch.setattr("gateway.config.load_gateway_config", lambda: config)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stage,status",
    [
        ("init", "failed"),
        ("lookup", "failed"),
        ("recheck", "failed"),
        ("patch", "unknown"),
        ("dm", "failed"),
    ],
)
async def test_hook_returns_status_before_host_abandons_slow_sdk(
    plugin, monkeypatch, stage, status, caplog
):
    from hermes_cli.plugins import _resolve_hook_callback_timeout

    adapter, client = plugin.adapter, plugin.client
    event = await inbound(adapter)
    await begin(adapter, event)
    # Exercise the host's actual timeout worker, not a direct transform() call.
    monkeypatch.setattr(
        "hermes_cli.plugins.load_config_readonly",
        lambda: {"plugins": {"hook_callback_timeout": 0.5}},
    )
    assert _resolve_hook_callback_timeout() == 0.5
    isolate_home_config(adapter, monkeypatch)
    entered, release = threading.Event(), threading.Event()
    workers = []
    fallback = Mock()
    fallback.send_message.return_value = {"result": "success"}

    def stall(*args, **kwargs):
        if stage == "recheck" and client.get_raw_message.call_count == 1:
            return client.get_raw_message.return_value
        entered.set()
        assert release.wait(5)
        return operation.return_value

    def build(**kwargs):
        workers.append(threading.current_thread())
        if len(workers) > 1:
            return fallback
        return stall() if stage == "init" else client

    zulip.Client.side_effect = build
    operation = {
        "init": zulip.Client,
        "lookup": client.call_endpoint,
        "recheck": client.get_raw_message,
        "patch": client.update_message,
        "dm": client.send_message,
    }[stage]
    if stage != "init":
        operation.side_effect = stall
    if stage == "dm":
        client.update_message.return_value = {"result": "error"}
    task = asyncio.create_task(final())
    try:
        assert await asyncio.to_thread(entered.wait, 3)
        text = await asyncio.wait_for(task, 2)
    finally:
        release.set()
        for worker in workers:
            await asyncio.to_thread(worker.join, 3)
            assert not worker.is_alive()
    assert client.update_message.call_count == (stage in {"patch", "dm"})
    assert f"Topic resolution {status}" in text
    assert "timed out after" not in caplog.text
    assert not adapter._resolution_turns[id(event)].resolved
    assert await final() == "NO_REPLY"
    dms = client.send_message.call_args_list + fallback.send_message.call_args_list
    assert [c.args[0] for c in dms] == [
        {"type": "private", "to": [MESSAGE["sender_email"]], "content": text}
    ]
    fallback.update_message.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["lookup", "patch"])
async def test_abandoned_hook_cannot_start_patch_or_publish_success(
    plugin, monkeypatch, stage
):
    adapter, client = plugin.adapter, plugin.client
    event = await inbound(adapter)
    await begin(adapter, event)
    isolate_home_config(adapter, monkeypatch)
    # Config can change between dispatch and callback. Force actual abandonment
    # by giving dispatch a shorter budget than the hook sees at entry.
    workers = []
    entered, release = threading.Event(), threading.Event()
    operation = client.call_endpoint if stage == "lookup" else client.update_message

    def timeout():
        workers.append(threading.current_thread())
        return 0.3 if len(workers) == 1 else 3.0

    def stall(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        return operation.return_value

    operation.side_effect = stall
    monkeypatch.setattr("hermes_cli.plugins._resolve_hook_callback_timeout", timeout)
    task = asyncio.create_task(final())
    try:
        assert await asyncio.to_thread(entered.wait, 3)
        assert await asyncio.wait_for(task, 2) == "NO_REPLY"
        assert plugin.manager._hook_abandoned
    finally:
        release.set()
        # The dispatcher itself runs in the asyncio pool. Join only its callback.
        await asyncio.to_thread(workers[1].join, 4)
        assert not workers[1].is_alive()
    assert client.update_message.call_count == (stage == "patch")
    assert not adapter._resolution_turns[id(event)].resolved
    client.send_message.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["client", "dm_exception", "dm_rejected"])
async def test_failed_dm_does_not_hide_status(plugin, failure, caplog):
    event = await inbound(plugin.adapter)
    await begin(plugin.adapter, event)
    client = plugin.client
    if failure == "client":
        zulip.Client.side_effect = RuntimeError("PRIVATE")
    else:
        client.update_message.return_value = {"result": "error"}
        client.send_message.side_effect = [
            RuntimeError("PRIVATE")
            if failure == "dm_exception"
            else {"result": "error"}
        ]
    response = await final()
    assert "Topic resolution failed" in response
    assert "DM not delivered" in caplog.text
    assert "PRIVATE" not in response + caplog.text
    assert client.send_message.call_count == (failure != "client")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {"id": 124},
        {"id": 123.0},
        {"stream_id": 9},
        {"type": "private"},
        {"sender_id": 88},
        {"sender_email": "other@example.invalid"},
        {"subject": "(no topic)"},
        {"subject": "✔ release: test"},
        {"subject": None},
        {"display_recipient": None},
    ],
)
async def test_unsafe_native_lookup_cannot_rename_or_redirect_dm(plugin, change):
    await begin(plugin.adapter, await inbound(plugin.adapter))
    client = plugin.client
    client.get_raw_message.return_value["message"].update(change)
    assert "resolution failed" in await final()
    client.update_message.assert_not_called()
    assert client.send_message.call_args.args[0]["to"] == [MESSAGE["sender_email"]]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "guard",
    [
        "home_id",
        "home_name",
        "home_env",
        "collision",
        "list_failed",
        "missing_topic",
        "malformed_list",
    ],
)
async def test_refuses_unverified_or_protected_current_topic(
    plugin, monkeypatch, guard
):
    from gateway.config import HomeChannel

    adapter, client = plugin.adapter, plugin.client
    await begin(adapter, await inbound(adapter))
    lookup = client.get_raw_message.return_value
    lookup["message"]["subject"] = "current"
    listing = client.call_endpoint.return_value
    listing["topics"] = [{"name": "current"}]
    if guard == "home_env":
        monkeypatch.setenv("ZULIP_HOME_CHANNEL", "dev:current")
    elif guard.startswith("home_"):
        home = "8:current" if guard == "home_id" else "Dev:CURRENT"
        adapter.config.home_channel = HomeChannel(
            platform=adapter.platform, chat_id=home, name="Home"
        )
    elif guard == "collision":
        listing["topics"].append({"name": "✔ CURRENT"})
    elif guard == "list_failed":
        listing["result"] = "error"
    elif guard == "malformed_list":
        listing["topics"].append({"name": None})
    elif guard == "missing_topic":
        listing["topics"] = []
    assert "resolution failed" in await final()
    client.update_message.assert_not_called()
    client.send_message.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("during", ["get_user_by_id", "call_endpoint"])
async def test_approval_moved_to_home_during_lookup_cannot_rename(plugin, during):
    from gateway.config import HomeChannel

    adapter, client = plugin.adapter, plugin.client
    await begin(adapter, await inbound(adapter))
    adapter.config.home_channel = HomeChannel(
        platform=adapter.platform, chat_id="8:home", name="Home"
    )
    anchor = MESSAGE.copy()
    client.get_raw_message.side_effect = lambda message_id: {
        "result": "success",
        "message": anchor.copy(),
    }
    # Other messages keep the original topic in the listing.
    client.call_endpoint.return_value["topics"] = [
        {"name": MESSAGE["subject"], "max_id": 456},
        {"name": "home"},
    ]
    lookup = getattr(client, during)

    def move_approval(*args, **kwargs):
        anchor["subject"] = "home"
        return lookup.return_value

    lookup.side_effect = move_approval
    text = await final()
    client.update_message.assert_not_called()
    assert "Topic resolution failed" in text
    client.send_message.assert_called_once_with(
        {"type": "private", "to": [MESSAGE["sender_email"]], "content": text}
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "result,change",
    [
        ("error", {}),
        ("success", {"id": 124}),
        ("success", {"stream_id": 9}),
        ("success", {"display_recipient": "other"}),
        ("success", {"sender_id": 88}),
        ("success", {"sender_email": "other@example.invalid"}),
        ("success", {"subject": MESSAGE["subject"].upper()}),
    ],
)
async def test_queued_approval_requires_same_verified_anchor_before_edit(
    plugin, tmp_path, result, change
):
    adapter, client = plugin.adapter, plugin.client
    event = await inbound(adapter)
    # Queue replay has no numeric sender ID until the first lookup.
    event.source._authorization_profile_home = tmp_path
    event.raw_message = None
    await begin(adapter, event)
    client.get_raw_message.side_effect = [
        client.get_raw_message.return_value,
        {"result": result, "message": {**MESSAGE, **change}},
    ]
    text = await final()
    client.update_message.assert_not_called()
    assert "Topic resolution failed" in text
    client.get_user_by_id.assert_called_once_with(77)
    client.send_message.assert_called_once_with(
        {"type": "private", "to": [MESSAGE["sender_email"]], "content": text}
    )


@pytest.mark.asyncio
async def test_current_topic_uses_native_anchor_not_newest_message(plugin):
    adapter, client = plugin.adapter, plugin.client
    await begin(adapter, await inbound(adapter))
    client.get_raw_message.return_value["message"]["subject"] = "new name"
    client.call_endpoint.return_value["topics"] = [{"name": "new name", "max_id": 456}]
    assert await final() == "Topic Resolved"
    client.get_raw_message.assert_called_with(123)
    assert client.call_endpoint.call_args.kwargs["url"] == "users/me/8/topics"
    request = client.update_message.call_args.args[0]
    assert request["message_id"] == 123 and request["topic"] == "✔ new name"


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["topics", "recheck"])
async def test_rechecks_ownership_after_lookup(plugin, stage):
    event = await inbound(plugin.adapter)
    await begin(plugin.adapter, event)
    client = plugin.client
    lookup = client.call_endpoint if stage == "topics" else client.get_raw_message

    def lose_identity(*args, **kwargs):
        if stage == "topics" or lookup.call_count == 2:
            event.internal = True
        return lookup.return_value

    lookup.side_effect = lose_identity
    assert await final() == "NO_REPLY"
    plugin.client.update_message.assert_not_called()
    plugin.client.send_message.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("when", ["before", "after_prologue", "during_lookup"])
async def test_reloaded_hooks_and_retained_adapter(plugin, when):
    adapter, client = plugin.adapter, plugin.client
    module = sys.modules[type(adapter).__module__]

    def reload_plugin(*args):
        plugin.manager.unload()
        plugin.manager._load_plugin(plugin.manifest)
        return client.get_raw_message.return_value

    if when == "before":
        reload_plugin()
    event = await inbound(adapter)
    await begin(adapter, event)
    if when == "after_prologue":
        reload_plugin()
    elif when == "during_lookup":
        client.get_raw_message.side_effect = reload_plugin
    text = await final()
    assert sys.modules[type(adapter).__module__] is not module
    assert plugin.manager.has_hook("transform_llm_output")
    if when == "before":
        assert text == "Topic Resolved"
        await adapter.send(event.source.chat_id, text)
        client.update_message.assert_called_once()
        client.send_message.assert_not_called()
    else:
        assert text == "NO_REPLY"
        assert "silence marker" in (await shape(event, text, False))[0]
        client.update_message.assert_not_called()
    await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)
    await adapter.send(event.source.chat_id, "after")
    client.send_message.assert_called_once()


@pytest.mark.asyncio
async def test_other_profile_hooks_cannot_borrow_context(
    plugin, tmp_path, monkeypatch, request
):
    event = await inbound(plugin.adapter)
    await begin(plugin.adapter, event)
    home = tmp_path / "other"
    home.mkdir()
    (home / "config.yaml").write_text((tmp_path / "config.yaml").read_text())
    other = PluginManager(scope_key=str(home))
    request.addfinalizer(other.unload)
    other._load_plugin(plugin.manifest)
    assert other.has_hook("transform_llm_output")
    with monkeypatch.context() as m:
        m.setattr("hermes_cli.plugins._delivery_manager", lambda: other)
        m.setattr("hermes_cli.plugins.get_plugin_manager", lambda: other)
        await prologue(event)
        assert await final() == "NO_REPLY"
    plugin.client.get_raw_message.assert_not_called()
    assert await final() == "Topic Resolved"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "plugin,marker",
    [(True, True), (True, False), (False, True), (False, False)],
    indirect=["plugin"],
)
async def test_streaming_holds_only_possible_markers(plugin, marker):
    from gateway.stream_consumer import GatewayStreamConsumer, StreamConsumerConfig

    adapter, client = plugin.adapter, plugin.client
    event = await inbound(adapter)
    await begin(adapter, event)
    consumer = GatewayStreamConsumer(
        adapter,
        event.source.chat_id,
        config=StreamConsumerConfig(edit_interval=0.001, buffer_threshold=1, cursor=""),
    )
    task = asyncio.create_task(consumer.run())
    try:
        text = ""
        async with asyncio.timeout(5):
            for chunk in (
                ["NO", "_RE", "PLY"] if marker else ["The ", "tests ", "passed."]
            ):
                consumer.on_delta(chunk)
                text += chunk
                while consumer._stream_ledger != text:
                    await asyncio.sleep(0.01)
            if marker:
                client.send_message.assert_not_called()
                client.update_message.assert_not_called()
            else:
                while not client.send_message.called:
                    await asyncio.sleep(0.01)
        transformed = await final(text)
        consumer.finish(transformed)
        await asyncio.wait_for(task, 5)
        if marker:
            if plugin.adapter.config.extra["topic_resolution"]:
                assert transformed == "Topic Resolved"
                client.update_message.assert_called_once()
            else:
                assert transformed == "NO_REPLY"
                client.update_message.assert_not_called()
            client.send_message.assert_not_called()
        else:
            assert transformed == text
            client.get_raw_message.assert_not_called()
        if not marker or not plugin.adapter.config.extra["topic_resolution"]:
            client.get_user_by_id.assert_not_called()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)


@pytest.mark.asyncio
async def test_followup_cannot_leave_old_main_authorized(plugin):
    event = await inbound(plugin.adapter)
    await begin(plugin.adapter, event)
    await prologue(event, "followup")
    assert await final(turn="followup") == "NO_REPLY"
    assert await final(turn="main") == "NO_REPLY"
    plugin.client.get_raw_message.assert_not_called()


@pytest.mark.asyncio
async def test_nested_completion_revokes_original_context(plugin):
    from contextvars import copy_context

    adapter = plugin.adapter
    first, other = await inbound(adapter), await inbound(adapter, id=125)
    await begin(adapter, first)
    copied = copy_context()
    await begin(adapter, other)
    await adapter.on_processing_complete(first, ProcessingOutcome.CANCELLED)
    assert await asyncio.create_task(final(), context=copied) == "NO_REPLY"
    plugin.client.update_message.assert_not_called()


@pytest.mark.asyncio
async def test_interim_marker_is_not_posted_and_cannot_resolve(plugin):
    adapter, client = plugin.adapter, plugin.client
    event = await inbound(adapter)
    await begin(adapter, event)
    chat = event.source.chat_id
    assert (await adapter.send(chat, "NO_REPLY")).success
    assert (await adapter.edit_message(chat, "126", "NO_REPLY")).success
    client.send_message.assert_not_called()
    client.update_message.assert_not_called()
    client.get_raw_message.assert_not_called()

    assert (await adapter.send(chat, "Topic Resolved")).success
    client.send_message.assert_called_once()
    assert client.send_message.call_args.args[0]["content"] == "Topic Resolved"
    client.update_message.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "plugin,chat", [(False, "8:release: test"), (True, "8:other")], indirect=["plugin"]
)
async def test_interim_filter_leaves_other_deliveries_alone(plugin, chat):
    await begin(plugin.adapter, await inbound(plugin.adapter))
    assert (await plugin.adapter.send(chat, "NO_REPLY")).success
    plugin.client.send_message.assert_called_once()
    assert plugin.client.send_message.call_args.args[0]["content"] == "NO_REPLY"
    plugin.client.update_message.assert_not_called()


@pytest.mark.asyncio
async def test_bot_identified_during_lookup_gets_no_edit_or_dm(plugin):
    client = plugin.client
    await begin(plugin.adapter, await inbound(plugin.adapter))
    client.get_user_by_id.return_value["user"]["is_bot"] = True
    assert await final() == "NO_REPLY"
    client.get_raw_message.assert_called_once_with(123)
    client.get_user_by_id.assert_called_once_with(77)
    client.call_endpoint.assert_not_called()
    client.update_message.assert_not_called()
    client.send_message.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("queued", [False, True])
async def test_configured_bot_cannot_resolve(plugin, tmp_path, queued):
    plugin.adapter.config.extra["bot_users"] = [MESSAGE["sender_email"]]
    event = await inbound(plugin.adapter)
    assert event.source.is_bot
    if queued:
        event.source._authorization_profile_home = tmp_path
        event.raw_message = None
    await begin(plugin.adapter, event)
    assert bound_session_env("HERMES_SESSION_MESSAGE_ID") == "123"
    assert await final() == "NO_REPLY"
    plugin.client.get_raw_message.assert_not_called()
    plugin.client.get_user_by_id.assert_not_called()
    plugin.client.update_message.assert_not_called()
    plugin.client.send_message.assert_not_called()


@pytest.mark.asyncio
async def test_concurrent_failed_turn_keeps_status_and_private_dm(plugin):
    adapter, client = plugin.adapter, plugin.client
    first = await inbound(adapter)
    await begin(adapter, first)
    assert await final() == "Topic Resolved"

    async def fail_in_same_topic():
        other = await inbound(adapter, id=125)
        await begin(adapter, other)
        client.get_raw_message.return_value["message"]["id"] = 125
        client.update_message.return_value = {"result": "error"}
        text = await final()
        await adapter.on_processing_complete(other, ProcessingOutcome.SUCCESS)
        return text

    text = await asyncio.create_task(fail_in_same_topic())
    assert "resolution failed" in text
    client.send_message.assert_called_once_with(
        {
            "type": "private",
            "to": [MESSAGE["sender_email"]],
            "content": text,
        }
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("turn", [None, "  "])
async def test_missing_turn_id_cannot_authorize_resolution(plugin, turn):
    event = await inbound(plugin.adapter)
    await plugin.adapter.on_processing_start(event)
    bind_turn(event)
    await prologue(event, turn)
    assert await final(turn=turn) == "NO_REPLY"
    plugin.client.get_raw_message.assert_not_called()


@pytest.mark.asyncio
async def test_disconnected_adapter_cannot_begin_a_new_resolution(plugin):
    adapter = plugin.adapter
    event = await inbound(adapter)
    await adapter.disconnect()
    await begin(adapter, event)
    assert await final() == "NO_REPLY"
    plugin.client.get_raw_message.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_id", [123, "0123"])
async def test_event_and_source_must_use_the_exact_native_id_string(plugin, bad_id):
    event = await inbound(plugin.adapter)
    event.message_id = event.source.message_id = bad_id
    await begin(plugin.adapter, event)
    assert await final() == "NO_REPLY"
    plugin.client.get_raw_message.assert_not_called()


@pytest.mark.asyncio
async def test_different_bound_user_cannot_borrow_sender_identity(plugin):
    from gateway.session_context import set_session_vars

    event = await inbound(plugin.adapter)
    await begin(plugin.adapter, event)
    set_session_vars(
        platform="zulip",
        chat_id=event.source.chat_id,
        chat_type="stream",
        session_id="test",
        message_id="123",
        actor_id=event.source.user_id,
        user_id="other@example.invalid",
    )
    assert await final() == "NO_REPLY"
    plugin.client.get_raw_message.assert_not_called()
