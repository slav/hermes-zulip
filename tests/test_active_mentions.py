"""Exercise the stream mention gate through the queue callback, without network I/O."""

import asyncio
import importlib.util
import json
import os
import sys
import threading
from pathlib import Path
from unittest.mock import DEFAULT, AsyncMock, MagicMock

import pytest
import requests
from requests.utils import DEFAULT_CA_BUNDLE_PATH

from gateway.config import PlatformConfig


def _load_adapter():
    """Import the plugin as a package so adapter.py's relative imports work."""
    name = "zulip_plugin_active_mentions"
    if name not in sys.modules:
        root = Path(__file__).resolve().parents[1]
        spec = importlib.util.spec_from_file_location(
            name, root / "__init__.py", submodule_search_locations=[str(root)]
        )
        mod = importlib.util.module_from_spec(spec)
        sys.modules[name] = mod
        spec.loader.exec_module(mod)
    return sys.modules[f"{name}.adapter"]


adapter_mod = _load_adapter()
CASES = json.loads(
    (Path(__file__).parent / "fixtures" / "rendered_mentions.json").read_text()
)["cases"]
PERSONAL = '<span class="user-mention" data-user-id="42">@Hermes Bot</span>'


@pytest.fixture
def stream_message(monkeypatch):
    for key in ("BOT_EMAIL", "API_KEY", "SITE_URL", "ALLOW_INSECURE", "CERT_BUNDLE"):
        monkeypatch.delenv("ZULIP_" + key, raising=False)
    adapter = adapter_mod.ZulipAdapter(
        PlatformConfig(
            enabled=True,
            token="test-key",
            typing_indicator=False,
            extra={
                "site_url": "https://zulip.example.test",
                "bot_email": "bot@example.test",
            },
        )
    )
    adapter._bot_user_id = 42
    adapter._bot_full_name = "Hermes Bot"
    adapter._require_mention = True
    adapter._free_response_streams = set()
    adapter._context_depth = 0
    adapter._stream_name_cache = {8: "dev"}
    adapter.handle_message = AsyncMock()
    event = {
        "type": "message",
        "flags": ["mentioned"],
        "message": {
            "id": 1001,
            "type": "stream",
            "stream_id": 8,
            "subject": "test",
            "sender_id": 7,
            "sender_email": "alice@example.test",
            "sender_full_name": "Alice",
            "content": "@**Hermes Bot** ping",
        },
    }
    return adapter, event


@pytest.fixture
def inbound(stream_message, monkeypatch):
    adapter, event = stream_message
    factory = MagicMock()
    mentions = sys.modules["zulip_plugin_active_mentions.mentions"]
    monkeypatch.setattr(mentions, "_mention_client", factory)
    client = factory.return_value
    client.call_endpoint.return_value = {
        "result": "success",
        "rendered": f"<p>{PERSONAL} ping</p>",
    }
    return adapter, event, client, factory


def deliver(adapter, event):
    async def dispatch():
        adapter._loop = asyncio.get_running_loop()
        adapter._on_zulip_event(event)
        for future in list(adapter._event_futures):
            await asyncio.wrap_future(future)

    asyncio.run(dispatch())


@pytest.mark.parametrize("ca_env", ["REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE"])
@pytest.mark.parametrize("profile", ["default", "custom", "insecure"])
def test_settings_and_render_use_profile_tls_at_transport(
    stream_message, monkeypatch, tmp_path, ca_env, profile
):
    adapter, event = stream_message
    custom_ca = tmp_path / "profile.pem"
    custom_ca.touch()
    adapter._cert_bundle = str(custom_ca) if profile == "custom" else ""
    adapter._allow_insecure = profile == "insecure"
    expected_verify = {
        "default": DEFAULT_CA_BUNDLE_PATH,
        "custom": str(custom_ca),
        "insecure": False,
    }[profile]

    monkeypatch.delenv("REQUESTS_CA_BUNDLE", raising=False)
    monkeypatch.setenv(ca_env, "/other/ca.pem")
    monkeypatch.setenv("ZULIP_CONFIG", str(tmp_path / "absent"))
    monkeypatch.setenv("ZULIP_CERT", DEFAULT_CA_BUNDLE_PATH)
    monkeypatch.setenv("ZULIP_CERT_KEY", DEFAULT_CA_BUNDLE_PATH)
    monkeypatch.setenv("https_proxy", "http://proxy.example.test")
    monkeypatch.setenv("no_proxy", "localhost")
    sent = []

    def send(self, request, **kwargs):
        sent.append((request.method, request.url, kwargs))
        assert os.environ[ca_env] == "/other/ca.pem"
        payload = (
            {"zulip_version": "9.0"}
            if request.method == "GET"
            else {"rendered": PERSONAL}
        )
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps({"result": "success", **payload}).encode()
        return response

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", send)
    deliver(adapter, event)

    api = "https://zulip.example.test/api/v1/"
    assert [(method, url, opts["timeout"]) for method, url, opts in sent] == [
        ("GET", api + "server_settings", 15.0),
        ("POST", api + "messages/render", 5.0),
    ]
    for _, _, opts in sent:
        assert opts["verify"] == expected_verify
        assert opts["cert"] is None
        assert opts["proxies"]["https"] == "http://proxy.example.test"
    adapter.handle_message.assert_awaited_once()


@pytest.mark.parametrize(
    "bundle,insecure", [("", False), ("/profile/ca.pem", False), ("", True)]
)
def test_qualified_mention_verified_by_id_on_isolated_profile_client(
    inbound, monkeypatch, bundle, insecure
):
    adapter, event, client, factory = inbound
    adapter._bot_full_name = "Old name"
    adapter._cert_bundle = bundle
    adapter._allow_insecure = insecure
    monkeypatch.setenv("ZULIP_CERT_BUNDLE", "/other/profile.pem")
    content = event["message"]["content"] = "@**Hermes Bot|42** ping"
    loop_thread = threading.get_ident()
    threads = []

    def record_thread(**kwargs):
        threads.append(threading.get_ident())
        return DEFAULT

    parser = sys.modules["zulip_plugin_active_mentions.mentions"].RenderedMentions
    feed = parser.feed

    def record_parse(self, data):
        threads.append(threading.get_ident())
        return feed(self, data)

    monkeypatch.setattr(parser, "feed", record_parse)
    for operation in (factory, client.call_endpoint, client.session.close):
        operation.side_effect = record_thread
    deliver(adapter, event)

    adapter.handle_message.assert_awaited_once()
    assert len(threads) == 4 and loop_thread not in threads
    factory.assert_called_once_with(
        site="https://zulip.example.test",
        email="bot@example.test",
        api_key="test-key",
        retry_on_errors=False,
        cert_bundle=bundle or DEFAULT_CA_BUNDLE_PATH,
        insecure=insecure,
    )
    client.call_endpoint.assert_called_once_with(
        url="messages/render",
        method="POST",
        request={"content": content},
        timeout=5.0,
    )
    client.session.close.assert_called_once()


@pytest.mark.parametrize(
    "case",
    [c for c in CASES if not c["case"].startswith("legacy_")],
    ids=lambda c: c["case"],
)
def test_mentioned_flag_requires_active_personal_span(inbound, case):
    adapter, event, client, _ = inbound
    event["message"]["content"] = case["content"]
    client.call_endpoint.return_value = case["response"]
    deliver(adapter, event)
    assert adapter.handle_message.await_count == int(case["expected_personal"])


@pytest.mark.parametrize(
    "html",
    [
        f"<blockquote><p>{PERSONAL}</p></blockquote>",
        f"<pre><code>{PERSONAL}</code></pre>",
        '<span class="user-mention" data-user-id="123">@Hermes Bot</span>',
        '<span class="user-group-mention" data-user-group-id="42">@operators</span>',
    ],
)
def test_mentioned_flag_alone_does_not_prove_personal_address(inbound, html):
    adapter, event, client, _ = inbound
    event["message"]["content"] = "@*operators* @**Hermes Bot**"
    client.call_endpoint.return_value["rendered"] = html
    deliver(adapter, event)
    adapter.handle_message.assert_not_awaited()


@pytest.mark.parametrize(
    "live,history,accepted,render",
    [
        ([], ["mentioned"], False, False),
        (None, [], False, False),
        (["read"], None, False, False),
        (["topic_wildcard_mentioned"], None, False, False),
        (["stream_wildcard_mentioned"], None, False, True),
        (["wildcard_mentioned"], None, False, True),
        (None, None, True, True),
        (None, ["mentioned"], True, True),
        (["mentioned"], [], True, True),
    ],
)
def test_live_flags_take_precedence_for_personal_mentions(
    inbound, live, history, accepted, render
):
    adapter, event, _, factory = inbound
    event.pop("flags")
    if live is not None:
        event["flags"] = live
    if history is not None:
        event["message"]["flags"] = history
    deliver(adapter, event)
    assert adapter.handle_message.await_count == int(accepted)
    assert factory.call_count == int(render)


def test_unaddressed_message_skips_verification_and_context(inbound):
    adapter, event, _, factory = inbound
    event.pop("flags")
    event["message"]["content"] = "ordinary text"
    adapter._context_depth = 1
    adapter._fetch_context = AsyncMock(return_value=["Alice: @**Hermes Bot** ping"])
    deliver(adapter, event)
    factory.assert_not_called()
    adapter._fetch_context.assert_not_awaited()
    adapter.handle_message.assert_not_awaited()


@pytest.mark.parametrize(
    "case",
    [c for c in CASES if c["case"] in {"all", "everyone", "channel", "topic"}],
    ids=lambda c: c["case"],
)
@pytest.mark.parametrize(
    "flags", [["stream_wildcard_mentioned"], ["wildcard_mentioned"], None, []]
)
def test_native_wildcards_respect_live_flags(inbound, case, flags):
    adapter, event, client, factory = inbound
    event["message"]["content"] = case["content"]
    client.call_endpoint.return_value = case["response"]
    if flags is None:
        event.pop("flags")
    else:
        event["flags"] = flags
        event["message"]["flags"] = ["wildcard_mentioned"]
    deliver(adapter, event)
    assert adapter.handle_message.await_count == int(
        case["expected_trigger"] and flags != []
    )
    if flags == []:
        factory.assert_not_called()


@pytest.mark.parametrize(
    "label", ["all", "everyone", "ALL", "EVERYONE", "channel", "stream", "topic"]
)
def test_legacy_server_wildcard_spans_use_lowercase_allowlist(inbound, label):
    adapter, event, client, _ = inbound
    event["message"]["content"] = f"@**{label}** ping"
    event["flags"] = ["wildcard_mentioned"]
    client.call_endpoint.return_value["rendered"] = (
        f'<p><span class="user-mention" data-user-id="*">@{label}</span> ping</p>'
    )
    deliver(adapter, event)
    assert adapter.handle_message.await_count == int(label in {"all", "everyone"})


@pytest.mark.parametrize(
    "case",
    [c for c in CASES if c["case"].startswith("legacy_")],
    ids=lambda c: c["case"],
)
def test_legacy_email_does_not_require_a_native_flag(inbound, case):
    adapter, event, client, _ = inbound
    event["flags"] = []
    event["message"]["content"] = case["content"]
    client.call_endpoint.return_value = case["response"]
    deliver(adapter, event)
    assert adapter.handle_message.await_count == int(case["expected_trigger"])


@pytest.mark.parametrize(
    "prose,accepted",
    [
        ("(@BOT@EXAMPLE.TEST), thanks", True),
        ("Thanks @bot@example.test.", True),
        ("@bot@example.test.evil", False),
        ("@bot@example.test-extra", False),
        ("@bot@example.test_2", False),
        ("other@bot@example.test", False),
        ("@other@bot@example.test", False),
    ],
)
def test_legacy_address_must_be_whole_in_original_text(inbound, prose, accepted):
    adapter, event, client, factory = inbound
    event["flags"] = []
    event["message"]["content"] = prose
    client.call_endpoint.return_value["rendered"] = f"<p>{prose}</p>"
    deliver(adapter, event)
    assert factory.call_count == int(accepted)
    assert adapter.handle_message.await_count == int(accepted)


@pytest.mark.parametrize(
    "html",
    [
        '<span class="user-mention silent" data-user-id="42">@bot@example.test</span>',
        '<span class="user-mention" data-user-id="7">@bot@example.test</span>',
        '<span class="user-group-mention" data-user-group-id="42">@bot@example.test</span>',
        "<blockquote><p>@bot@example.test</p></blockquote>",
        "<pre><code><span>@bot@example.test</span></code></pre>",
        "<p>@bot@<strong>example.test</strong></p>",
        "<p>other@bot@example.test</p>",
        PERSONAL,
        '<span class="user-mention" data-user-id="*">@all</span>',
    ],
)
def test_legacy_candidate_needs_rendered_prose_and_cannot_override_native_veto(
    inbound, html
):
    adapter, event, client, _ = inbound
    event["flags"] = []
    event["message"]["content"] = "`@bot@example.test` @**Hermes Bot** @**all**"
    client.call_endpoint.return_value["rendered"] = (
        f"<code>@bot@example.test</code>{html}"
    )
    deliver(adapter, event)
    client.call_endpoint.assert_called_once()
    adapter.handle_message.assert_not_awaited()


@pytest.mark.parametrize(
    "response",
    [
        {"result": "error", "msg": "private-detail", "rendered": PERSONAL},
        {"result": "success"},
        {"result": "success", "rendered": None},
        {"result": "success", "rendered": {}},
        {"result": "success", "rendered": f"{PERSONAL}<p>"},
        {"result": "success", "rendered": f"<p>{PERSONAL}</div>"},
        None,
        [],
    ],
)
def test_invalid_render_skips_candidate_with_safe_warning(inbound, response, caplog):
    adapter, event, client, _ = inbound
    client.call_endpoint.return_value = response
    deliver(adapter, event)
    adapter.handle_message.assert_not_awaited()
    client.session.close.assert_called_once()
    assert "mention render" in caplog.text and "1001" in caplog.text
    assert "resend" in caplog.text
    assert "private-detail" not in caplog.text
    assert event["message"]["content"] not in caplog.text


@pytest.mark.parametrize("stage", ["settings", "render"])
def test_network_failure_drops_candidate_without_leaking_details(
    inbound, caplog, stage
):
    adapter, event, client, factory = inbound
    failing_call = factory if stage == "settings" else client.call_endpoint
    failing_call.side_effect = TimeoutError("private-detail")
    deliver(adapter, event)
    adapter.handle_message.assert_not_awaited()
    failing_call.assert_called_once()
    if stage == "render":
        client.session.close.assert_called_once()
    assert "TimeoutError" in caplog.text and "1001" in caplog.text
    assert "private-detail" not in caplog.text


def test_session_close_failure_does_not_leak_details_or_discard_verified_result(
    inbound, caplog
):
    adapter, event, client, _ = inbound
    client.session.close.side_effect = OSError("private-close-details")
    with caplog.at_level("DEBUG"):
        deliver(adapter, event)
    adapter.handle_message.assert_awaited_once()
    assert "OSError" in caplog.text
    assert "private-close-details" not in caplog.text


def test_deadline_drops_candidate_even_if_worker_finishes_later(
    inbound, monkeypatch, caplog
):
    adapter, event, client, _ = inbound
    mentions = sys.modules["zulip_plugin_active_mentions.mentions"]
    monkeypatch.setattr(mentions, "_RENDER_DEADLINE", 0.2)
    release = threading.Event()

    def stall(**kwargs):
        assert release.wait(4)
        return DEFAULT

    async def dispatch():
        try:
            await asyncio.wait_for(
                adapter._dispatch_inbound(event["message"], event), timeout=2
            )
            adapter.handle_message.assert_not_awaited()
            assert "TimeoutError" in caplog.text
        finally:
            release.set()

    client.call_endpoint.side_effect = stall
    asyncio.run(dispatch())
    client.session.close.assert_called_once()
    adapter.handle_message.assert_not_awaited()


@pytest.mark.parametrize(
    "policy", ["required", "disabled", "free-name", "free-id", "dm", "group-dm"]
)
def test_empty_render_only_affects_required_streams(inbound, policy, caplog):
    adapter, event, client, factory = inbound
    client.call_endpoint.return_value["rendered"] = ""
    if policy == "disabled":
        adapter._require_mention = False
    elif policy == "free-name":
        adapter._free_response_streams = {"dev"}
    elif policy == "free-id":
        adapter._free_response_streams = {"8"}
    elif policy in {"dm", "group-dm"}:
        event["message"]["type"] = "private"
        recipients = [{"email": "bot@example.test"}, {"email": "alice@example.test"}]
        if policy == "group-dm":
            recipients.append({"email": "bob@example.test"})
        event["message"]["display_recipient"] = recipients

    deliver(adapter, event)

    if policy == "required":
        adapter.handle_message.assert_not_awaited()
        assert "mention render" in caplog.text
    else:
        factory.assert_not_called()
        adapter.handle_message.assert_awaited_once()


def test_missing_authenticated_identity_cannot_match_a_personal_span(inbound):
    adapter, event, client, _ = inbound
    adapter._bot_user_id = -1
    client.call_endpoint.return_value["rendered"] = PERSONAL.replace("42", "-1")
    deliver(adapter, event)
    adapter.handle_message.assert_not_awaited()
