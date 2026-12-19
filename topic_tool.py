"""Agent tool for starting or continuing an isolated Zulip topic session."""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from dataclasses import replace
from typing import Any, Optional

logger = logging.getLogger(__name__)

_SESSION_SEED_PREFIX = "[Hermes to Zulip]"


def _zulip_platform():
    """Return the plugin's dynamically registered platform value."""
    from gateway.config import Platform

    return Platform("zulip")


def _current_zulip_session_user() -> tuple[Optional[str], Optional[str], Optional[str]]:
    """Return the active Zulip sender's email, name, and profile, if any."""
    try:
        from gateway.session_context import get_session_env
    except Exception:
        return None, None, None

    if get_session_env("HERMES_SESSION_PLATFORM", "").lower() != "zulip":
        return None, None, None
    email = get_session_env("HERMES_SESSION_USER_ID", "").strip()
    name = get_session_env("HERMES_SESSION_USER_NAME", "").strip()
    profile = get_session_env("HERMES_SESSION_PROFILE", "").strip()
    return email or None, name or email or None, profile or None


def _resolve_topic_stream(stream: str) -> tuple[int, Any, Any]:
    """Run in a worker: even constructing the SDK client fetches server settings."""
    from .search_tool import _zulip_client

    site_url, bot_email, api_key, config, send_config = _load_zulip_tool_config()
    client = _zulip_client(site_url, bot_email, api_key, send_config)
    result = client.get_stream_id(stream)
    if result.get("result") != "success" or result.get("stream_id") is None:
        raise ValueError(result.get("msg") or f"Zulip stream {stream!r} was not found")
    return int(result["stream_id"]), config, send_config


def _load_zulip_tool_config() -> tuple[str, str, str, Any, Any]:
    """Load credentials and the config needed to seed a gateway session."""
    from gateway.config import Platform, load_gateway_config
    from .search_tool import _get_zulip_credentials

    config = load_gateway_config()
    platform_config = config.platforms.get(Platform("zulip"))
    if not platform_config or not platform_config.enabled:
        raise ValueError("Zulip platform is not configured or enabled")

    site_url, bot_email, api_key = _get_zulip_credentials(platform_config)
    if not site_url or not bot_email or not api_key:
        raise ValueError(
            "Zulip credentials are incomplete; configure site_url, bot_email, and API key"
        )

    # Credential resolution gives explicit environment credentials precedence.
    # Give the standalone sender that exact resolved account as well, so stream
    # lookup and delivery can never accidentally target different realms.
    send_config = replace(
        platform_config,
        token=api_key,
        api_key=None,
        extra={
            **(platform_config.extra or {}),
            "site_url": site_url,
            "bot_email": bot_email,
        },
    )
    return site_url, bot_email, api_key, config, send_config


def _persistence_for_profile(profile: Optional[str]):
    """Open the store used by inbound recovery, never an ambient substitute."""
    from persistence_assembly import open_persistence, profile_scope

    if not profile:
        return open_persistence(profile_scope())
    from hermes_cli.profiles import get_profile_dir, profile_exists

    if not profile_exists(profile):
        raise RuntimeError("The receiving profile is unavailable")
    return open_persistence(profile_scope(home=get_profile_dir(profile)))


def _topic_sessions_per_user(config: Any, profile: Optional[str]) -> bool:
    """Zulip topics are stream chat IDs, not gateway threads."""
    from agent.secret_scope import is_multiplex_active

    if not profile or not is_multiplex_active():
        return config.group_sessions_per_user

    # SessionStore follows the runner, not the secondary bot's config or even
    # necessarily the launcher's. Importing gateway.run would reload .env.
    runner_ref = getattr(sys.modules.get("gateway.run"), "_gateway_runner_ref", None)
    runner = runner_ref() if runner_ref else None
    if runner is not None:
        return runner.config.group_sessions_per_user

    # No in-process runner: read the launch settings without switching profiles
    # or applying another profile's platform and environment overrides.
    from gateway import config_loader
    from gateway.config import GatewayConfig
    from hermes_constants import get_routing_process_hermes_home

    home = get_routing_process_hermes_home()
    settings = config_loader.load_legacy_gateway_json(home)
    layer = config_loader.read_yaml_layers(home)
    config_loader.bridge_toplevel_keys(layer, layer.get("gateway"), settings)
    # Match the gateway's session keys without depending on its private bool parser.
    return GatewayConfig.from_dict(
        {"group_sessions_per_user": settings.get("group_sessions_per_user")}
    ).group_sessions_per_user


def _seed_topic_session(
    *,
    config: Any,
    stream_id: int,
    stream_name: str,
    topic: str,
    user_email: str,
    user_name: str,
    profile: Optional[str],
    message: str,
    message_id: str,
) -> str:
    """Create/reuse the inbound topic session and record the sent seed text."""
    from gateway.session import SessionSource, build_session_key
    from gateway.session_context import bound_session_key
    from persistence import SessionId
    from persistence.conversation.messages import NewMessage
    from session_keys import profile_from_session_key
    from session_rules.session_ids import new_session_id

    source = SessionSource(
        platform=_zulip_platform(),
        chat_id=f"{stream_id}:{topic}",
        chat_name=stream_name,
        chat_type="stream",
        user_id=user_email,
        user_name=user_name,
        chat_topic=topic,
        profile=profile,
    )
    # Boot settles multiplexing; a secondary's config reload can omit that verdict.
    route_profile = profile_from_session_key(bound_session_key()) if profile else None
    if route_profile is None and getattr(config, "multiplex_profiles", False):
        route_profile = profile
    session_key = build_session_key(
        source,
        group_sessions_per_user=_topic_sessions_per_user(config, profile),
        profile=route_profile,
    )
    peer = dict(
        source=source.platform.value,
        user_id=user_email,
        session_key=session_key,
        chat_id=source.chat_id,
        chat_type=source.chat_type,
    )
    with _persistence_for_profile(profile) as store:
        existing = store.routing.latest_session_for_peer(**peer)
        # Reopen only the exact key: tuple fallback can cross profile namespaces.
        if existing and existing.session.session_key == session_key:
            session_id = existing.session.session_id
            store.sessions.reopen(session_id)
        else:
            session_id = SessionId(new_session_id(hex_len=8))
            # Registering a new peer inserts the session with its full routing identity.
            store.routing.record_session_peer(
                session_id,
                **peer,
                display_name=stream_name,
                origin_json=json.dumps(source.to_dict()),
            )
        store.messages.append(
            session_id,
            NewMessage(
                role="user",
                content=f"{_SESSION_SEED_PREFIX}\n{message}",
                platform_message_id=message_id,
            ),
        )
    return session_id


async def zulip_send_topic_message(
    stream: Optional[str] = None,
    topic: Optional[str] = None,
    message: Optional[str] = None,
    session_user_email: Optional[str] = None,
) -> str:
    """Send to a Zulip topic, creating it if needed, and seed its session.

    When invoked from a Zulip conversation the current sender owns the target
    session; an explicit ``session_user_email`` that disagrees is rejected
    before any send or database write. Other invocation surfaces must specify
    ``session_user_email`` so a later reply routes to the same per-user stream
    session.
    """
    stream = (stream or "").strip()
    topic = (topic or "").strip()
    message = message or ""
    if not stream or not topic or not message.strip():
        return json.dumps({"error": "'stream', 'topic', and 'message' are required"})

    current_email, current_name, profile = _current_zulip_session_user()
    requested_email = (session_user_email or "").strip()
    if current_email:
        if requested_email and requested_email.lower() != current_email.lower():
            return json.dumps(
                {
                    "error": (
                        "session_user_email does not match the current Zulip "
                        "sender; the live sender owns this topic session"
                    )
                }
            )
        owner_email = current_email
    else:
        owner_email = requested_email
        if not owner_email:
            return json.dumps(
                {
                    "error": (
                        "session_user_email is required outside a Zulip conversation "
                        "so Hermes can seed the correct user's topic session"
                    )
                }
            )
    owner_name = current_name if owner_email == current_email and current_name else owner_email

    try:
        from .adapter import _standalone_send_zulip

        stream_id, config, send_config = await asyncio.to_thread(_resolve_topic_stream, stream)

        result = await _standalone_send_zulip(send_config, f"{stream_id}:{topic}", message)
        if not isinstance(result, dict) or not result.get("success"):
            raise ValueError((result or {}).get("error") or "Zulip send failed")
    except Exception as exc:
        logger.warning("zulip_send_topic_message failed: %s", exc)
        return json.dumps({"error": str(exc)})

    response = {
        "success": True,
        "platform": "zulip",
        "stream": stream,
        "topic": topic,
        "chat_id": f"{stream_id}:{topic}",
        "session_user_email": owner_email,
        "message_id": str(result.get("message_id") or ""),
    }
    try:
        response["session_id"] = await asyncio.to_thread(
            _seed_topic_session,
            config=config,
            stream_id=stream_id,
            stream_name=stream,
            topic=topic,
            user_email=owner_email,
            user_name=owner_name,
            profile=profile,
            message=message,
            message_id=response["message_id"],
        )
        response["session_seeded"] = True
    except Exception as exc:
        # Storage exceptions can include private message text or profile paths.
        logger.warning(
            "Zulip topic message sent but session seed failed: %s", type(exc).__name__
        )
        response["session_seeded"] = False
        response["session_error"] = (
            "Message delivered, but topic context may be missing. "
            "Check the receiving profile's session storage. Do not resend."
        )
    return json.dumps(response)


_ZULIP_SEND_TOPIC_SCHEMA = {
    "name": "zulip_send_topic_message",
    "description": (
        "Send a message to a Zulip stream topic. Zulip creates a topic when its "
        "first message is sent. Hermes seeds the matching topic session so a "
        "future reply continues with this message in context."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "stream": {"type": "string", "description": "Zulip stream name."},
            "topic": {"type": "string", "description": "New or existing Zulip topic."},
            "message": {"type": "string", "description": "Text to post to the topic."},
            "session_user_email": {
                "type": "string",
                "description": (
                    "Zulip email whose session is seeded. Omit in a Zulip "
                    "conversation (the live sender owns the session). Required "
                    "from CLI or another platform. A different email than the "
                    "live Zulip sender is rejected."
                ),
            },
        },
        "required": ["stream", "topic", "message"],
    },
}


async def _handle_zulip_send_topic_message(args, **_kw):
    return await zulip_send_topic_message(
        stream=args.get("stream"),
        topic=args.get("topic"),
        message=args.get("message"),
        session_user_email=args.get("session_user_email"),
    )


def register_zulip_topic_message_tool(ctx) -> None:
    from .search_tool import _check_zulip_search_requirements

    ctx.register_tool(
        name="zulip_send_topic_message",
        toolset="zulip-history",
        schema=_ZULIP_SEND_TOPIC_SCHEMA,
        handler=_handle_zulip_send_topic_message,
        check_fn=_check_zulip_search_requirements,
        is_async=True,
        emoji="✉️",
    )
