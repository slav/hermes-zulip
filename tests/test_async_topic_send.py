"""Exercise topic sends through the standalone adapter without network or storage."""

import asyncio
import importlib.util
import json
import sys
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import zulip
from agent.secret_scope import get_secret, reset_secret_scope, set_secret_scope
from gateway import config


def _load_topic_tool():
    name = "zulip_plugin_async_topic_send"
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location(name, root / "__init__.py")
    plugin = importlib.util.module_from_spec(spec)
    sys.modules[name] = plugin
    spec.loader.exec_module(plugin)
    return importlib.import_module(f"{name}.topic_tool")


topic_tool = _load_topic_tool()
adapter = importlib.import_module(f"{topic_tool.__package__}.adapter")


@pytest.fixture
def outbound(monkeypatch):
    platform = config.PlatformConfig(enabled=True)
    gateway = SimpleNamespace(platforms={config.Platform("zulip"): platform})
    monkeypatch.setattr(config, "load_gateway_config", lambda: gateway)
    monkeypatch.setattr(
        topic_tool,
        "_current_zulip_session_user",
        lambda: ("user@example.org", "User", "work"),
    )
    seed = Mock(return_value="session")
    monkeypatch.setattr(topic_tool, "_seed_topic_session", seed)
    lookup = Mock()
    lookup.get_stream_id.return_value = {"result": "success", "stream_id": 42}
    delivery = Mock()
    delivery.send_message.return_value = {"result": "success", "id": 123}
    clients = Mock(side_effect=[lookup, delivery])
    monkeypatch.setattr(zulip, "Client", clients)
    token = set_secret_scope(
        {
            "ZULIP_SITE_URL": "https://work.example.org",
            "ZULIP_BOT_EMAIL": "bot@example.org",
            "ZULIP_API_KEY": "work-key",
        }
    )
    try:
        yield SimpleNamespace(
            lookup=lookup, delivery=delivery, clients=clients, seed=seed
        )
    finally:
        reset_secret_scope(token)


async def _send_with_delay(monkeypatch, target, name):
    loop = asyncio.get_running_loop()
    loop_thread = threading.current_thread()
    started = asyncio.Event()
    release = threading.Event()
    operation = getattr(target, name)

    def delayed(*args, **kwargs):
        loop.call_soon_threadsafe(started.set)
        # Bound the wait so blocking the loop fails the test instead of hanging it.
        assert release.wait(timeout=2), f"{name} blocked the event loop"
        assert threading.current_thread() is not loop_thread
        assert get_secret("ZULIP_API_KEY") == "work-key"
        return operation(*args, **kwargs)

    monkeypatch.setattr(target, name, delayed)
    send = asyncio.create_task(
        topic_tool.zulip_send_topic_message("dev", "status", "hello")
    )
    await asyncio.wait_for(started.wait(), timeout=5)
    release.set()
    return json.loads(await send)


@pytest.mark.parametrize("found", [True, False])
def test_stream_lookup_yields_before_delivery(monkeypatch, outbound, found):
    if not found:
        outbound.lookup.get_stream_id.return_value = {
            "result": "error",
            "msg": "unknown stream",
        }
    result = asyncio.run(
        _send_with_delay(monkeypatch, outbound.lookup, "get_stream_id")
    )
    if not found:
        assert result == {"error": "unknown stream"}
        outbound.clients.assert_called_once()
        outbound.delivery.send_message.assert_not_called()
        outbound.seed.assert_not_called()
        return

    assert result.get("success"), result
    outbound.delivery.send_message.assert_called_once_with(
        {"type": "stream", "to": "42", "topic": "status", "content": "hello"}
    )
    assert [call.kwargs["api_key"] for call in outbound.clients.call_args_list] == [
        "work-key",
        "work-key",
    ]


@pytest.mark.parametrize("write_fails", [False, True])
def test_session_write_yields_after_one_delivery(monkeypatch, outbound, write_fails):
    if write_fails:
        outbound.seed.side_effect = OSError("store unavailable")
    result = asyncio.run(
        _send_with_delay(monkeypatch, topic_tool, "_seed_topic_session")
    )

    assert outbound.clients.call_count == 2
    outbound.delivery.send_message.assert_called_once()
    assert result["success"] is True
    assert result["message_id"] == "123"
    if write_fails:
        assert result["session_seeded"] is False
        assert result["session_error"].strip()
    else:
        assert result["session_seeded"] is True, result
        assert result["session_id"] == "session"
    outbound.seed.assert_called_once()
    assert outbound.seed.call_args.kwargs["profile"] == "work"
    assert outbound.seed.call_args.kwargs["user_email"] == "user@example.org"
    assert outbound.seed.call_args.kwargs["message_id"] == "123"


@pytest.mark.parametrize(
    "target, stage",
    [
        (config, "load_gateway_config"),
        (zulip, "Client"),
        (adapter, "check_zulip_requirements"),
        (adapter, "ZulipAdapter"),
    ],
)
def test_topic_setup_yields_before_sending(monkeypatch, outbound, target, stage):
    loop_thread = threading.current_thread()

    def deliver(request):
        assert threading.current_thread() is not loop_thread
        return {"result": "success", "id": 123}

    outbound.delivery.send_message.side_effect = deliver
    result = asyncio.run(_send_with_delay(monkeypatch, target, stage))
    assert result.get("session_seeded"), result
    outbound.delivery.send_message.assert_called_once()
