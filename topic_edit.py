"""Rename, move, resolve, and list Zulip topics."""

from __future__ import annotations

import json
import logging
from typing import Any, Optional

logger = logging.getLogger(__name__)

# Zulip's resolved state is this prefix on the topic name. U+2714, one space.
RESOLVED_PREFIX = "✔ "
_EMPTY_TOPICS = frozenset({"", "(no topic)"})
_COUNT_PAGE = 5000

SESSION_NOTE = (
    "Hermes keeps session history under the original stream_id:topic. The new "
    "name uses a different session. With topic_resolution enabled, text replies "
    "to a specific stream message follow renames via one extra Zulip lookup "
    "per chunk. If the adapter cannot verify the message and topic in that "
    "stream, it stops sending. Earlier chunks stay delivered. Sends with the "
    "setting off or without reply_to can recreate the old topic. During "
    "ledger recovery, the gateway may retry without reply_to."
)


def topic_key(name: str) -> str:
    """Case-insensitive topic identity. Zulip matches topics with ``iexact``."""
    return name.casefold()


def same_topic(left: str, right: str) -> bool:
    return topic_key(left) == topic_key(right)


def is_empty_topic(name: str) -> bool:
    return name.strip() in _EMPTY_TOPICS


def derived_resolve_name(current: str, resolved: bool) -> str:
    """Name after adding or removing exactly one resolved prefix.

    Already in the requested state returns *current*. Does not invent a
    different description.
    """
    if resolved:
        if current.startswith(RESOLVED_PREFIX):
            return current
        return RESOLVED_PREFIX + current
    if current.startswith(RESOLVED_PREFIX):
        return current[len(RESOLVED_PREFIX):]
    return current


def colliding_topic(topics: list[dict], source: str, target: str) -> Optional[str]:
    """Display name of a *different* topic that ``target`` would merge into.

    A case-only change of *source* is not a collision. Match is
    case-insensitive, same as the server.
    """
    if same_topic(source, target):
        return None
    target_key = topic_key(target)
    for entry in topics:
        name = str(entry.get("name") or "")
        if name and topic_key(name) == target_key:
            return name
    return None


def find_topic(topics: list[dict], name: str) -> Optional[dict]:
    key = topic_key(name)
    for entry in topics:
        if topic_key(str(entry.get("name") or "")) == key:
            return entry
    return None


def is_home_topic(
    stream_id: int,
    stream_name: str,
    topic: str,
    home_chat_ids: list[str],
) -> bool:
    """True when *topic* in this stream is a configured home target.

    Home values are ``stream_id:topic`` or ``stream_name:topic``. A bare
    stream name has no topic to protect. Topic match is case-insensitive.
    """
    for raw in home_chat_ids:
        text = (raw or "").strip()
        colon = text.find(":")
        if colon < 1:
            continue
        stream_part = text[:colon].strip()
        home_topic = text[colon + 1:]
        if not home_topic or not same_topic(topic, home_topic):
            continue
        if stream_part.isdigit():
            if int(stream_part) == stream_id:
                return True
        elif stream_name and stream_part.casefold() == stream_name.casefold():
            return True
    return False


def patch_request(message_id: int, topic: str, *, propagate_mode: str) -> dict[str, Any]:
    """The only PATCH body these tools send.

    No ``stream_id`` (that would move channels) and no ``content``. Both
    notification flags are the string ``false``: the new-thread flag defaults
    to true, and the notice it posts cannot be deleted by a bot.
    """
    if propagate_mode not in {"change_all", "change_one"}:
        raise ValueError(f"unexpected propagate_mode {propagate_mode!r}")
    return {
        "message_id": message_id,
        "topic": topic,
        "propagate_mode": propagate_mode,
        "send_notification_to_old_thread": "false",
        "send_notification_to_new_thread": "false",
    }


def _error(message: str) -> str:
    return json.dumps({"error": message})


def _parse_resolved(value: Any) -> Optional[bool]:
    """Presence, not truthiness. The string ``false`` is a value."""
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        text = value.strip().lower()
        if text in {"true", "1", "yes"}:
            return True
        if text in {"false", "0", "no"}:
            return False
    return None


def _parse_message_id(value: Any) -> Optional[int]:
    if isinstance(value, bool):
        return None
    if isinstance(value, int) and value > 0:
        return value
    if isinstance(value, str) and value.strip().isdigit():
        parsed = int(value.strip())
        return parsed if parsed > 0 else None
    return None


def _current_conversation() -> tuple[str, str, Optional[int]]:
    """``(stream_name, topic, stream_id)`` from a Zulip stream session."""
    try:
        from gateway.session_context import get_session_env
    except Exception:
        return "", "", None
    if get_session_env("HERMES_SESSION_PLATFORM", "").lower() != "zulip":
        return "", "", None
    chat_id = get_session_env("HERMES_SESSION_CHAT_ID", "")
    if chat_id.startswith("dm:") or chat_id.startswith("group_dm:"):
        return "", "", None
    colon = chat_id.find(":")
    if colon < 1 or not chat_id[:colon].isdigit():
        return "", "", None
    topic = chat_id[colon + 1:] or "(no topic)"
    stream_name = get_session_env("HERMES_SESSION_CHAT_NAME", "").strip()
    return stream_name, topic, int(chat_id[:colon])


def _home_chat_ids() -> list[str]:
    """Configured home targets. Env and YAML both count; either is live."""
    found: list[str] = []
    try:
        from .credentials import zulip_secret
    except Exception:
        zulip_secret = None  # type: ignore[assignment]
    if zulip_secret is not None:
        home = zulip_secret("ZULIP_HOME_CHANNEL", "").strip()
        if home:
            found.append(home)
    try:
        from gateway.config import Platform, load_gateway_config

        config = load_gateway_config().platforms.get(Platform("zulip"))
        home_channel = getattr(config, "home_channel", None) if config else None
        chat_id = getattr(home_channel, "chat_id", None)
        if chat_id:
            found.append(str(chat_id).strip())
    except Exception:
        logger.debug("Zulip home channel config unavailable", exc_info=True)
    return found


def _make_client():
    import zulip

    from .search_tool import _get_zulip_credentials, _zulip_client

    site_url, bot_email, api_key = _get_zulip_credentials()
    if not site_url or not bot_email or not api_key:
        raise ValueError("Zulip credentials are incomplete; configure site_url, bot_email, and API key")
    return _zulip_client(site_url, bot_email, api_key)


def _api_error(result: dict, fallback: str) -> Optional[str]:
    if result.get("result") == "success":
        return None
    return str(result.get("msg") or fallback)


def _resolve_stream(client, stream: str, stream_id: Optional[int]) -> tuple[str, int]:
    if stream_id is not None and not stream:
        return "", stream_id
    found = client.get_stream_id(stream)
    err = _api_error(found, f"Zulip stream {stream!r} was not found")
    if err or found.get("stream_id") is None:
        raise ValueError(err or f"Zulip stream {stream!r} was not found")
    return stream, int(found["stream_id"])


def _list_topic_entries(client, stream_id: int) -> list[dict]:
    # allow_empty_topic_name so an empty topic is not rewritten to the realm's
    # display name. A rewritten name would miss the real collision.
    result = client.call_endpoint(
        url=f"users/me/{stream_id}/topics",
        method="GET",
        request={"allow_empty_topic_name": "true"},
    )
    err = _api_error(result, "cannot list topics")
    if err:
        raise ValueError(err)
    topics = result.get("topics") or []
    if not isinstance(topics, list):
        raise ValueError("Zulip topic list was not a list")
    return topics


def _count_topic(client, stream_name: str, topic: str) -> tuple[Optional[int], Optional[bool]]:
    """How many messages sit under *topic*. ``(None, None)`` if it cannot be read."""
    if not stream_name:
        return None, None
    result = client.get_messages({
        "anchor": "newest",
        "num_before": _COUNT_PAGE,
        "num_after": 0,
        "narrow": [["stream", stream_name], ["topic", topic]],
        "apply_markdown": False,
    })
    if _api_error(result, ""):
        return None, None
    messages = result.get("messages") or []
    complete = bool(result.get("found_oldest", False)) or len(messages) < _COUNT_PAGE
    return len(messages), complete


def _locate(
    stream: Optional[str],
    topic: Optional[str],
    *,
    conversation: Optional[tuple[str, str, Optional[int]]] = None,
) -> tuple[str, str, Optional[int]]:
    current_stream, current_topic, current_id = (
        conversation if conversation is not None else _current_conversation()
    )
    stream_name = (stream or "").strip() or current_stream
    topic_name = topic if topic is not None and str(topic).strip() else current_topic
    topic_name = str(topic_name or "").strip()
    stream_id = current_id if not (stream or "").strip() else None
    return stream_name, topic_name, stream_id


def zulip_list_topics(
    stream: Optional[str] = None,
    *,
    client=None,
    conversation: Optional[tuple[str, str, Optional[int]]] = None,
) -> str:
    """Topics in a channel: name and newest message id, nothing else."""
    stream_name, _topic, stream_id = _locate(stream, None, conversation=conversation)
    if not stream_name and stream_id is None:
        return _error("stream is required (no current Zulip stream conversation to infer it from)")
    try:
        client = client or _make_client()
        stream_name, stream_id = _resolve_stream(client, stream_name, stream_id)
        topics = _list_topic_entries(client, stream_id)
    except Exception as exc:
        logger.warning("zulip_list_topics failed: %s", exc)
        return _error(str(exc))
    listed = [
        {"name": str(entry.get("name") or ""), "max_id": entry.get("max_id")}
        for entry in topics
        if str(entry.get("name") or "")
    ]
    return json.dumps({
        "success": True,
        "stream": stream_name,
        "stream_id": stream_id,
        "topics": listed,
    })


def _refuse_home(
    stream_id: int,
    stream_name: str,
    topic: str,
    homes: Optional[list[str]],
) -> Optional[str]:
    chat_ids = homes if homes is not None else _home_chat_ids()
    if is_home_topic(stream_id, stream_name, topic, chat_ids):
        return _error(
            "refusing to change the home topic; cron and notifications address it by name"
        )
    return None


def _rename_in_place(
    client,
    *,
    stream_name: str,
    stream_id: int,
    source: str,
    target: str,
    homes: Optional[list[str]],
) -> str:
    refused = _refuse_home(stream_id, stream_name, source, homes)
    if refused:
        return refused
    if is_empty_topic(target):
        return _error("refusing an empty topic name")
    if source == target:
        return json.dumps({
            "success": True,
            "noop": True,
            "stream": stream_name,
            "stream_id": stream_id,
            "topic": source,
        })
    topics = _list_topic_entries(client, stream_id)
    clash = colliding_topic(topics, source, target)
    if clash:
        return _error(
            f"topic {target!r} already exists in #{stream_name or stream_id} as {clash!r}; "
            "renaming onto it would merge, and there is no un-merge"
        )
    current = find_topic(topics, source)
    if current is None or not current.get("max_id"):
        return _error(f"topic {source!r} has no messages — nothing to rename")
    message_id = int(current["max_id"])
    result = client.update_message(patch_request(message_id, target, propagate_mode="change_all"))
    err = _api_error(result, "rename failed")
    if err:
        return _error(err)
    count, complete = _count_topic(client, stream_name, target)
    payload: dict[str, Any] = {
        "success": True,
        "stream": stream_name,
        "stream_id": stream_id,
        "old_topic": source,
        "new_topic": target,
        "message_id": message_id,
        "session_note": SESSION_NOTE,
    }
    if count is not None:
        payload["count"] = count
        payload["count_complete"] = complete
    return json.dumps(payload)


def zulip_rename_topic(
    name: Optional[str] = None,
    stream: Optional[str] = None,
    topic: Optional[str] = None,
    *,
    client=None,
    homes: Optional[list[str]] = None,
    conversation: Optional[tuple[str, str, Optional[int]]] = None,
) -> str:
    """Rename a whole topic. Refuses if the new name is already in use."""
    target = (name or "").strip()
    if not target:
        return _error("'name' is required")
    stream_name, source, stream_id = _locate(stream, topic, conversation=conversation)
    if (not stream_name and stream_id is None) or not source:
        return _error(
            "stream and topic are required (no current Zulip stream conversation to infer them from)"
        )
    try:
        client = client or _make_client()
        stream_name, stream_id = _resolve_stream(client, stream_name, stream_id)
        return _rename_in_place(
            client,
            stream_name=stream_name,
            stream_id=stream_id,
            source=source,
            target=target,
            homes=homes,
        )
    except Exception as exc:
        logger.warning("zulip_rename_topic failed: %s", exc)
        return _error(str(exc))


def zulip_resolve_topic(
    resolved: Any = None,
    stream: Optional[str] = None,
    topic: Optional[str] = None,
    *,
    client=None,
    homes: Optional[list[str]] = None,
    conversation: Optional[tuple[str, str, Optional[int]]] = None,
) -> str:
    """Add or remove the ``✔ `` prefix. The rest of the name is unchanged."""
    flag = _parse_resolved(resolved)
    if flag is None:
        return _error("'resolved' is required (true or false)")
    stream_name, source, stream_id = _locate(stream, topic, conversation=conversation)
    if (not stream_name and stream_id is None) or not source:
        return _error(
            "stream and topic are required (no current Zulip stream conversation to infer them from)"
        )
    if is_empty_topic(source):
        return _error("an empty topic cannot be resolved")
    target = derived_resolve_name(source, flag)
    if is_empty_topic(target):
        return _error("removing the resolved prefix would leave an empty topic name")
    try:
        client = client or _make_client()
        stream_name, stream_id = _resolve_stream(client, stream_name, stream_id)
        if target == source:
            refused = _refuse_home(stream_id, stream_name, source, homes)
            if refused:
                return refused
            return json.dumps({
                "success": True,
                "noop": True,
                "stream": stream_name,
                "stream_id": stream_id,
                "topic": source,
                "resolved": source.startswith(RESOLVED_PREFIX),
            })
        return _rename_in_place(
            client,
            stream_name=stream_name,
            stream_id=stream_id,
            source=source,
            target=target,
            homes=homes,
        )
    except Exception as exc:
        logger.warning("zulip_resolve_topic failed: %s", exc)
        return _error(str(exc))


def _fetch_message(client, message_id: int) -> dict:
    # A history window with no narrow and num_before=0 does not return the
    # anchor on this server (found_anchor stays false). GET /messages/{id}
    # returns the message object, including subject and type.
    result = client.get_raw_message(message_id)
    err = _api_error(result, f"cannot read message {message_id}")
    if err:
        raise ValueError(err)
    message = result.get("message")
    if not isinstance(message, dict) or int(message.get("id") or 0) != message_id:
        raise ValueError(f"message {message_id} was not returned")
    return message


def _message_topic(message: dict) -> str:
    return str(message.get("subject") or message.get("topic") or "")


def zulip_move_message(
    message_id: Any = None,
    topic: Optional[str] = None,
    *,
    client=None,
) -> str:
    """Move one message. An existing destination topic is allowed.

    Does not move the rest of the topic, and does not change channel.
    """
    parsed_id = _parse_message_id(message_id)
    if parsed_id is None:
        return _error("'message_id' is required")
    target = (topic or "").strip()
    if not target or is_empty_topic(target):
        return _error("'topic' is required")
    try:
        client = client or _make_client()
        message = _fetch_message(client, parsed_id)
    except Exception as exc:
        logger.warning("zulip_move_message failed: %s", exc)
        return _error(str(exc))
    kind = str(message.get("type") or "")
    if kind not in {"stream", "channel"}:
        return _error(f"message {parsed_id} is not a channel message")
    source = _message_topic(message)
    if same_topic(source, target):
        return json.dumps({
            "success": True,
            "noop": True,
            "message_id": parsed_id,
            "topic": source,
        })
    try:
        result = client.update_message(
            patch_request(parsed_id, target, propagate_mode="change_one")
        )
    except Exception as exc:
        logger.warning("zulip_move_message failed: %s", exc)
        return _error(str(exc))
    err = _api_error(result, "move failed")
    if err:
        return _error(err)
    return json.dumps({
        "success": True,
        "message_id": parsed_id,
        "old_topic": source,
        "new_topic": target,
    })


_LIST_SCHEMA = {
    "name": "zulip_list_topics",
    "description": (
        "List topic names in a Zulip channel, and the id of each topic's "
        "newest message. Does not return message bodies. Stream defaults to "
        "the current conversation."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "stream": {
                "type": "string",
                "description": "Channel name. Omit to use the current Zulip conversation's channel.",
            },
        },
        "required": [],
    },
}

_RENAME_SCHEMA = {
    "name": "zulip_rename_topic",
    "description": (
        "Rename a whole Zulip topic. Stream and topic default to the current "
        "conversation. Refuses if the new name is already a topic in the "
        "channel, and refuses the home topic. Does not change this Hermes session."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "name": {"type": "string", "description": "New topic name."},
            "stream": {
                "type": "string",
                "description": "Channel name. Omit to use the current conversation.",
            },
            "topic": {
                "type": "string",
                "description": "Topic to rename. Omit to use the current conversation.",
            },
        },
        "required": ["name"],
    },
}

_MOVE_SCHEMA = {
    "name": "zulip_move_message",
    "description": (
        "Move one Zulip message to another topic. The rest of the topic stays. "
        "The destination may already exist. Does not change channel. To rename "
        "a whole topic, use zulip_rename_topic."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "message_id": {
                "type": "integer",
                "description": "Id of the single message to move.",
            },
            "topic": {"type": "string", "description": "Destination topic name."},
        },
        "required": ["message_id", "topic"],
    },
}

_RESOLVE_SCHEMA = {
    "name": "zulip_resolve_topic",
    "description": (
        "Mark a Zulip topic resolved or not. true adds Zulip's resolved mark; "
        "false removes it. The rest of the name stays. Stream and topic "
        "default to the current conversation. Refuses the home topic."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "resolved": {
                "type": "boolean",
                "description": "true marks the topic resolved; false clears it.",
            },
            "stream": {
                "type": "string",
                "description": "Channel name. Omit to use the current conversation.",
            },
            "topic": {
                "type": "string",
                "description": "Topic to resolve. Omit to use the current conversation.",
            },
        },
        "required": ["resolved"],
    },
}


def _handle_list(args, **_kw):
    return zulip_list_topics(stream=args.get("stream"))


def _handle_rename(args, **_kw):
    return zulip_rename_topic(
        name=args.get("name"),
        stream=args.get("stream"),
        topic=args.get("topic"),
    )


def _handle_move(args, **_kw):
    return zulip_move_message(
        message_id=args.get("message_id"),
        topic=args.get("topic"),
    )


def _handle_resolve(args, **_kw):
    return zulip_resolve_topic(
        resolved=args.get("resolved"),
        stream=args.get("stream"),
        topic=args.get("topic"),
    )


def register_zulip_topic_edit_tools(ctx) -> None:
    from .search_tool import _check_zulip_search_requirements

    specs = (
        ("zulip_list_topics", "📋", _LIST_SCHEMA, _handle_list),
        ("zulip_rename_topic", "✏️", _RENAME_SCHEMA, _handle_rename),
        ("zulip_move_message", "↗️", _MOVE_SCHEMA, _handle_move),
        ("zulip_resolve_topic", "✔", _RESOLVE_SCHEMA, _handle_resolve),
    )
    for name, emoji, schema, handler in specs:
        ctx.register_tool(
            name=name,
            toolset="zulip-history",
            schema=schema,
            handler=handler,
            check_fn=_check_zulip_search_requirements,
            emoji=emoji,
        )
