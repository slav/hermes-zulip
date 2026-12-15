"""Each SDK client must keep its profile's TLS policy despite ambient SDK defaults."""

import asyncio
import importlib.util
import sys
from pathlib import Path
from shutil import copyfile

import pytest
import zulip
from requests.utils import DEFAULT_CA_BUNDLE_PATH

from agent.runtime_scope import bind_profile_scope
from gateway.config import GatewayConfig, Platform, PlatformConfig


@pytest.fixture(scope="module")
def plugin():
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location(
        "zulip_plugin_tls", root / "__init__.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    for name in ("search_tool", "topic_tool", "topic_edit"):
        importlib.import_module(f"{spec.name}.{name}")
    return module


@pytest.fixture(
    params=["environment", "ZULIP_CONFIG", ".zuliprc", "custom-ca", "insecure"]
)
def worker(request, tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    profile = home / "profiles" / "worker"
    profile.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.delenv("HERMES_SESSION_PLATFORM", raising=False)
    for key in ("CONFIG", "CERT", "CERT_KEY", "CERT_BUNDLE", "ALLOW_INSECURE"):
        monkeypatch.delenv(f"ZULIP_{key}", raising=False)

    launch_ca = copyfile(DEFAULT_CA_BUNDLE_PATH, home / "launch.pem")
    insecure = request.param == "insecure"
    if request.param in ("ZULIP_CONFIG", ".zuliprc"):
        config_file = tmp_path / request.param
        config_file.write_text(f"[api]\ncert_bundle = {launch_ca}\ninsecure = true\n")
        if request.param == "ZULIP_CONFIG":
            monkeypatch.setenv("ZULIP_CONFIG", str(config_file))
    else:
        monkeypatch.setenv("ZULIP_CERT_BUNDLE", str(launch_ca))
        monkeypatch.setenv("ZULIP_ALLOW_INSECURE", "false" if insecure else "true")

    config = PlatformConfig(
        enabled=True,
        token="worker-key",
        extra={
            "site_url": "https://worker.example.test",
            "bot_email": "worker@example.test",
        },
    )
    expected_ca = DEFAULT_CA_BUNDLE_PATH
    if request.param == "custom-ca":
        expected_ca = str(copyfile(DEFAULT_CA_BUNDLE_PATH, profile / "worker.pem"))
        config.extra.update(cert_bundle=expected_ca, allow_insecure=False)
    elif insecure:
        config.extra["allow_insecure"] = True

    # Supply only this checkout's test config, independent of installed gateway plugins.
    gateway = GatewayConfig(platforms={Platform("zulip"): config})
    monkeypatch.setattr("gateway.config.load_gateway_config", lambda: gateway)
    with bind_profile_scope(profile):
        yield config, expected_ca, insecure


@pytest.fixture
def clients(monkeypatch):
    calls = []

    class OfflineClient(zulip.Client):
        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            calls.append((kwargs, self.tls_verification))

        def call_endpoint(self, url=None, *args, **kwargs):
            # The constructor fetches server settings after resolving TLS. Stop all
            # subsequent calls before starting a poll thread or downloading bytes.
            if url == "server_settings":
                return {"zulip_version": "offline"}
            return {"result": "error", "msg": "offline"}

    monkeypatch.setattr(zulip, "Client", OfflineClient)
    return calls


@pytest.mark.parametrize(
    "operation",
    ["poll", "send", "upload", "search", "attachment", "topic-send", "topic-list"],
)
def test_sdk_uses_selected_profile_tls(plugin, worker, clients, operation, monkeypatch):
    config, expected_ca, insecure = worker
    if operation == "poll":
        adapter = plugin.adapter.ZulipAdapter(config)
        monkeypatch.setattr(adapter, "_acquire_platform_lock", lambda *args: True)
        asyncio.run(adapter.connect())
    elif operation in ("send", "upload"):
        adapter = plugin.adapter.ZulipAdapter(config)
        adapter._client = object()  # Same connected guard as standalone sends.
        if operation == "send":
            asyncio.run(adapter.send("1:tls", "test"))
        else:
            adapter._upload_file(b"test", "file.txt")
    elif operation == "search":
        plugin.search_tool.zulip_search_messages()
    elif operation == "attachment":
        asyncio.run(plugin.attachments.zulip_download_attachment(17))
    elif operation == "topic-send":
        asyncio.run(
            plugin.topic_tool.zulip_send_topic_message(
                "general", "tls", "test", session_user_email="user@example.test"
            )
        )
    else:
        plugin.topic_edit.zulip_list_topics(stream="general")

    assert len(clients) == 1
    kwargs, verification = clients[0]
    assert verification == (False if insecure else expected_ca)
    assert kwargs["cert_bundle"] == expected_ca
    assert kwargs["insecure"] is insecure
