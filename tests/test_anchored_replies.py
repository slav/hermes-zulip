"""Offline routing of Zulip replies after topic edits."""

import asyncio
import importlib.util
import json
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest
import zulip

from topic_edit import zulip_rename_topic, zulip_resolve_topic


def _load_adapter():
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location(
        "zulip_plugin_anchored_replies", root / "__init__.py"
    )
    assert spec is not None and spec.loader is not None
    package = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = package
    spec.loader.exec_module(package)
    return package.adapter


plugin = _load_adapter()
ANCHOR = {"id": 57, "type": "stream", "stream_id": 4, "subject": "new: name"}


@pytest.fixture
def client(monkeypatch):
    for key in ("ZULIP_SITE_URL", "ZULIP_BOT_EMAIL", "ZULIP_API_KEY"):
        monkeypatch.delenv(key, raising=False)
    sdk = Mock()
    sdk.get_stream_id.return_value = {"result": "success", "stream_id": 4}
    sdk.send_message.return_value = {"result": "success", "id": 58}
    factory = Mock(return_value=sdk)
    monkeypatch.setattr(zulip, "Client", factory)
    yield sdk
    assert factory.call_args.kwargs["email"] == "receiver@example.test"
    assert factory.call_args.kwargs["api_key"] == "receiver-key"


def _connected(**settings):
    config = plugin.PlatformConfig(
        token="receiver-key",
        extra={
            "site_url": "https://chat.example.test",
            "bot_email": "receiver@example.test",
            **settings,
        },
    )
    adapter = plugin.ZulipAdapter(config)
    adapter._client = object()  # The event-queue client must not handle the lookup.
    return adapter


@pytest.mark.parametrize(
    "tool, value, target, expected",
    [
        pytest.param(None, None, "4:old", "new: name", id="another-user"),
        pytest.param(zulip_rename_topic, "updated", "dev:old", "updated", id="rename"),
        pytest.param(zulip_resolve_topic, True, "4:old", "✔ old", id="resolve"),
    ],
)
def test_reply_follows_the_message_after_a_rename(
    client, tool, value, target, expected
):
    adapter = _connected(topic_resolution=True)
    message = ANCHOR.copy()
    if tool:
        client.call_endpoint.return_value = {
            "result": "success",
            "topics": [{"name": "old", "max_id": 57}],
        }
        client.update_message.return_value = {"result": "success"}
        result = tool(value, client=client, homes=[], conversation=("", "old", 4))
        assert json.loads(result)["success"]
        message["subject"] = client.update_message.call_args.args[0]["topic"]
        client.reset_mock()
    client.get_raw_message.return_value = {"result": "success", "message": message}

    result = asyncio.run(adapter.send(target, "answer", reply_to="57"))

    assert result.success and result.message_id == "58"
    client.send_message.assert_called_once_with(
        {"type": "stream", "to": "4", "topic": expected, "content": "answer"}
    )
    client.get_raw_message.assert_called_once_with(57)
    client.update_message.assert_not_called()


@pytest.mark.parametrize(
    "settings, reply_to, widget",
    [
        ({}, "57", None),
        ({"topic_resolution": False}, "57", None),
        ({"topic_resolution": "false"}, "57", None),
        ({"topic_resolution": True}, None, None),
        ({"topic_resolution": True}, "57", "{}"),
    ],
)
def test_other_stream_sends_keep_the_supplied_topic(client, settings, reply_to, widget):
    adapter = _connected(**settings)
    result = adapter._do_send_message("4:old", "answer", reply_to, widget)

    assert result.success
    client.get_raw_message.assert_not_called()
    assert client.send_message.call_args.args[0]["topic"] == "old"


@pytest.mark.parametrize(
    "recipients", [["a@example.test"], ["a@example.test", "b@example.test"]]
)
def test_dm_replies_do_not_look_up_topics(client, recipients):
    adapter = _connected(topic_resolution=True)
    prefix = "dm:" if len(recipients) == 1 else "group_dm:"
    result = asyncio.run(
        adapter.send(prefix + ",".join(recipients), "answer", reply_to="57")
    )

    assert result.success
    client.get_raw_message.assert_not_called()
    client.send_message.assert_called_once_with(
        {"type": "private", "to": recipients, "content": "answer"}
    )


@pytest.mark.parametrize(
    "lookup",
    [
        pytest.param({"result": "error", "message": ANCHOR}, id="lookup-error"),
        pytest.param({"result": "success"}, id="missing-message"),
        pytest.param({"result": "success", "message": {}}, id="empty-message"),
        pytest.param(
            {"result": "success", "message": ANCHOR | {"id": 58}}, id="other-message"
        ),
        pytest.param(
            {"result": "success", "message": ANCHOR | {"type": "private"}}, id="dm"
        ),
        pytest.param(
            {"result": "success", "message": ANCHOR | {"stream_id": 5}},
            id="other-stream",
        ),
        pytest.param(
            {"result": "success", "message": ANCHOR | {"subject": None}}, id="no-topic"
        ),
        pytest.param(TimeoutError("internal details"), id="timeout"),
    ],
)
def test_unverified_reply_topic_stops_delivery(client, lookup):
    adapter = _connected(topic_resolution=True)
    client.get_raw_message.side_effect = [lookup]

    result = asyncio.run(adapter.send("4:old", "answer", reply_to="57"))

    client.get_raw_message.assert_called_once_with(57)
    client.send_message.assert_not_called()
    assert not result.success
    assert "reply" in result.error.lower()
    assert "internal details" not in result.error
