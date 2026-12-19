"""Outbound topic session recovery with real gateway storage and offline delivery."""

import asyncio
import importlib.util
import json
import sys
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import persistence_assembly
from agent.runtime_scope import bind_profile_scope
from agent.secret_scope import reset_multiplex_context, set_multiplex_context
from gateway.config import GatewayConfig, Platform, load_gateway_config
from gateway.session import SessionSource, SessionStore, build_session_key
from gateway.session_context import set_session_vars
from hermes_cli.profiles import get_profile_dir
from persistence.conversation.messages import NewMessage
from persistence_assembly import open_persistence, profile_scope

OWNER = "user@example.test"


def _load_plugin():
    # Load this checkout under its own package name, not the bundled plugin.
    name = "zulip_plugin_topic_storage"
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location(name, root / "__init__.py")
    assert spec is not None and spec.loader is not None
    plugin = importlib.util.module_from_spec(spec)
    sys.modules[name] = plugin
    spec.loader.exec_module(plugin)
    importlib.import_module(f"{name}.search_tool")
    importlib.import_module(f"{name}.topic_tool")
    return plugin


plugin = _load_plugin()


@pytest.fixture
def delivery(tmp_path, monkeypatch):
    # Resolve the registered platform before switching to a home without the plugin.
    Platform("zulip")
    # HERMES_HOME alone can still resolve named profiles under the real HOME.
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    assert profile_scope().profile_dir == tmp_path
    assert get_profile_dir("team") == tmp_path / "profiles" / "team"
    config = GatewayConfig(sessions_dir=tmp_path / "sessions", multiplex_profiles=False)
    posts = []
    handles = []

    async def post(config, chat_id, message):
        posts.append((chat_id, message))
        return {"success": True, "message_id": 4000 + len(posts)}

    def track_open(scope, **kwargs):
        handle = open_persistence(scope, **kwargs)
        handles.append(handle)
        return handle

    client = SimpleNamespace(
        get_stream_id=lambda stream: {"result": "success", "stream_id": 42}
    )
    monkeypatch.setattr(
        plugin.topic_tool, "_load_zulip_tool_config", lambda: ("", "", "", config, None)
    )
    monkeypatch.setattr(plugin.search_tool, "_zulip_client", lambda *args: client)
    monkeypatch.setattr(plugin.adapter, "_standalone_send_zulip", post)
    monkeypatch.setattr(persistence_assembly, "open_persistence", track_open)
    return config, posts, handles


async def _send(message, profile, session_key=""):
    set_session_vars(
        platform="zulip", user_id=OWNER, profile=profile or "", session_key=session_key
    )
    return json.loads(
        await plugin.topic_tool.zulip_send_topic_message("dev", "status", message)
    )


def test_bound_gateway_namespace_survives_secondary_config_reload(
    delivery, tmp_path, monkeypatch
):
    home = get_profile_dir("team")
    home.mkdir(parents=True)
    (home / "profile.yaml").touch()
    monkeypatch.delenv("GATEWAY_MULTIPLEX_PROFILES", raising=False)
    mux = set_multiplex_context(True)
    try:
        with bind_profile_scope(home, hydrate_secrets=False):
            config = load_gateway_config()
            assert config.multiplex_profiles is None
            monkeypatch.setattr(
                plugin.topic_tool,
                "_load_zulip_tool_config",
                lambda: ("", "", "", config, None),
            )
            result = asyncio.run(
                _send("Update", "team", f"agent:team:zulip:stream:42:other:{OWNER}")
            )
    finally:
        reset_multiplex_context(mux)

    assert result["session_seeded"] is True, result
    assert not (tmp_path / "state.db").exists()
    with open_persistence(profile_scope(home=home)) as store:
        row = store.sessions.get(result["session_id"])
        assert row.session_key == f"agent:team:zulip:stream:42:status:{OWNER}"


@pytest.fixture
def multiplexed_gateway(delivery, tmp_path, monkeypatch, per_user, yaml_per_user, in_process):
    secondary, posts, _ = delivery
    secondary.group_sessions_per_user = not per_user
    team = get_profile_dir("team")
    team.mkdir(parents=True)
    (team / "profile.yaml").touch()

    (tmp_path / "config.yaml").write_text(
        f"multiplex_profiles: true\ngroup_sessions_per_user: {yaml_per_user}\n"
    )
    primary = load_gateway_config(strict=True)
    assert primary.multiplex_profiles and primary.group_sessions_per_user is per_user
    gateway = SessionStore(primary.sessions_dir, primary)
    if in_process:
        # A named launcher can host a runner whose config differs from its own.
        launcher = get_profile_dir("launcher")
        launcher.mkdir()
        (launcher / "config.yaml").write_text(
            f"group_sessions_per_user: {not per_user}\n"
        )
        monkeypatch.setenv("HERMES_HOME", str(launcher))
        runner = SimpleNamespace(config=primary)
        monkeypatch.setitem(
            sys.modules,
            "gateway.run",
            SimpleNamespace(_gateway_runner_ref=lambda: runner),
        )

    mux = set_multiplex_context(True)
    try:
        with (
            bind_profile_scope(team, hydrate_secrets=False),
            open_persistence(profile_scope(home=team)) as store,
        ):
            yield gateway, store, posts
    finally:
        gateway.close_all_db_handles()
        reset_multiplex_context(mux)


@pytest.mark.parametrize("in_process", [False, True], ids=["files", "runner"])
@pytest.mark.parametrize(
    ("per_user", "yaml_per_user"),
    [(True, "true"), (False, "false"), (True, '"on"'), (False, '"off"')],
    ids=["per-user", "shared", "quoted-on", "quoted-off"],
)
@pytest.mark.parametrize("existing", [True, False], ids=["existing", "new"])
def test_secondary_topic_uses_gateway_isolation(multiplexed_gateway, existing):
    gateway, store, posts = multiplexed_gateway
    target = SessionSource(
        platform=Platform("zulip"),
        chat_id="42:status",
        chat_type="stream",
        chat_name="dev",
        chat_topic="status",
        user_id=OWNER,
        profile="team",
    )
    origin = replace(target, chat_id="42:other", chat_topic="other")
    if existing:
        original = gateway.get_or_create_session(target).session_id
        store.messages.append(original, NewMessage(role="user", content="Original"))
        store.messages.append(original, NewMessage(role="assistant", content="Noted"))
        store.sessions.end(original, "agent_close")

    result = asyncio.run(_send("Update", "team", gateway._generate_session_key(origin)))
    assert posts == [("42:status", "Update")]
    assert result["session_seeded"] is True, result
    seeded = result["session_id"]
    row = store.sessions.get(seeded)
    assert row.session_key == gateway._generate_session_key(target)
    assert row.ended_at is None
    if existing:
        assert seeded == original
    reply = gateway.get_or_create_session(target)
    assert reply.session_id == seeded
    expected = ["Original", "Noted"] if existing else []
    expected.append("[Hermes to Zulip]\nUpdate")
    replay = gateway.load_transcript(reply.session_id)
    assert [m["content"] for m in replay] == expected


def test_peer_tuple_in_another_namespace_keeps_its_history(delivery):
    peer = dict(source="zulip", user_id=OWNER, chat_id="42:status", chat_type="stream")
    target_key = f"agent:main:zulip:stream:42:status:{OWNER}"
    with open_persistence(profile_scope()) as store:
        store.routing.record_session_peer(
            "other", **peer, session_key=f"agent:other:zulip:stream:42:status:{OWNER}"
        )
        store.messages.append("other", NewMessage(role="user", content="Original"))
        store.sessions.end("other", "agent_close")
        history = store.messages.read_transcript("other")
        fallback = store.routing.latest_session_for_peer(**peer, session_key=target_key)
        assert fallback.session.session_id == "other"

    result = asyncio.run(_send("Update", None))
    assert result["session_seeded"] is True, result
    with open_persistence(profile_scope()) as store:
        assert store.messages.read_transcript("other") == history
        assert store.sessions.get("other").ended_at is not None
        row = store.sessions.get(result["session_id"])
        assert row.session_key == target_key
        (message,) = store.messages.read_transcript(result["session_id"])
        assert message.content == "[Hermes to Zulip]\nUpdate"


@pytest.mark.parametrize("profile", [None, "team"])
def test_next_reply_recovers_both_outbound_messages(delivery, tmp_path, profile):
    config, posts, handles = delivery
    home = tmp_path
    if profile:
        config.multiplex_profiles = True
        home = get_profile_dir(profile)
        home.mkdir(parents=True)
        (home / "profile.yaml").touch()

    first = asyncio.run(_send("First", profile))
    assert first["session_seeded"] is True, first
    session_id = first["session_id"]
    # A recoverable close between sends distinguishes reopening from just appending.
    with open_persistence(profile_scope(home=home)) as store:
        store.sessions.end(session_id, "agent_close")
    second = asyncio.run(_send("Second", profile))
    assert second["session_seeded"] is True, second
    assert second["session_id"] == session_id
    assert posts == [("42:status", "First"), ("42:status", "Second")]
    assert len(handles) == 2
    for handle in handles:
        with pytest.raises(RuntimeError, match="handle used after close"):
            handle.ready()
    if profile:
        assert not (tmp_path / "state.db").exists()

    reply = SessionSource(
        platform=Platform("zulip"),
        chat_id="42:status",
        chat_name="dev",
        chat_type="stream",
        user_id=OWNER,
        chat_topic="status",
        profile=profile,
    )
    with open_persistence(profile_scope(home=home)) as store:
        row = store.sessions.get(session_id)
        assert row is not None and row.origin is not None
        assert row.ended_at is None
        assert row.session_key == build_session_key(reply, profile=profile)
        assert row.origin["chat_id"] == reply.chat_id
        transcript = store.messages.read_transcript(session_id)
    assert [(m.role, m.content, m.platform_message_id) for m in transcript] == [
        ("user", "[Hermes to Zulip]\nFirst", "4001"),
        ("user", "[Hermes to Zulip]\nSecond", "4002"),
    ]

    gateway = SessionStore(config.sessions_dir, config)
    try:
        assert gateway.get_or_create_session(reply).session_id == session_id
    finally:
        gateway.close_all_db_handles()


@pytest.mark.parametrize(
    "profile, multiplex",
    [(None, True), ("missing", True), ("missing", None)],
    ids=["append-error", "missing-profile", "missing-profile-unresolved"],
)
def test_seed_failure_preserves_one_delivery_without_leaking_details(
    delivery, tmp_path, monkeypatch, caplog, profile, multiplex
):
    config, posts, handles = delivery
    config.multiplex_profiles = multiplex
    fail_append = Mock(side_effect=RuntimeError("private-storage-detail"))
    if not profile:
        with open_persistence(profile_scope()) as store:
            monkeypatch.setattr(type(store.messages), "append", fail_append)

    result = asyncio.run(_send("Already sent", profile))
    assert posts == [("42:status", "Already sent")]
    assert result["success"] is True
    assert result["message_id"] == "4001"
    assert result["session_seeded"] is False
    assert "session_id" not in result
    if profile:
        assert not handles
        assert not (tmp_path / "state.db").exists()
        assert not get_profile_dir(profile).exists()
    else:
        fail_append.assert_called_once()
        assert len(handles) == 1
        with pytest.raises(RuntimeError, match="handle used after close"):
            handles[0].ready()
    assert "private-storage-detail" not in json.dumps(result) + caplog.text
    assert "do not resend" in result["session_error"].lower()
