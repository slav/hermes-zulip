"""Opt-in resolution of the receiving adapter's native stream turn."""

import logging
import re
import sys
from contextvars import ContextVar, copy_context
from dataclasses import dataclass, field
from threading import Lock, Thread
from time import monotonic
from typing import Any, Callable

from gateway.config_loader import platform_blocks
from gateway.platforms.base import MessageEvent
from gateway.platforms.base_post_delivery import turn_run_generation
from gateway.session_context import (
    _SESSION_TURN_EVENT,
    bound_session_env,
    bound_session_key,
)
from hermes_constants import get_hermes_home

from .credentials import config_flag
from .topic_edit import (
    _home_chat_ids,
    _list_topic_entries,
    colliding_topic,
    derived_resolve_name,
    find_topic,
    is_empty_topic,
    is_home_topic,
    patch_request,
)

logger = logging.getLogger(__name__)

MARKER = "NO_REPLY"
HINT = (
    " In the current stream topic only (not DMs), offer to resolve only after "
    "you have completed and verified all agreed work and delivery, including "
    "required approvals and any deployment. For Git work, verify with Git that "
    "the reviewed changes are committed and pushed to the intended branch unless "
    "a different final state was agreed. Report results and provide files first. "
    f"Only with explicit user consent to resolve this topic, return exactly {MARKER} "
    "as the entire final response. Never use zulip_resolve_topic or scripts for "
    "this action. Use explicit tools for other topics and to reopen topics. "
    "Silence, an ambiguous answer or a request not to reply is not consent. "
    "If asked to stay silent in a stream topic, reply visibly instead: "
    "‘I’m replying because staying silent would mark this topic as resolved. "
    "I’ve left it open.’"
)


def enabled(extra: dict) -> bool:
    return config_flag(extra, "topic_resolution", env="", default=False)


def register(ctx: Any) -> str:
    # Loading the full gateway config here would re-enter plugin discovery.
    # Include Zulip explicitly: the standalone platform isn't registered yet.
    blocks = platform_blocks(get_hermes_home(), also=frozenset({"zulip"}))
    # Loading a saved home would require Platform("zulip") before registration.
    block = blocks.get("zulip", {})
    extra = block.get("extra", {})
    if not isinstance(extra, dict):
        return ""
    if not enabled(extra if "topic_resolution" in extra else block):
        return ""
    ctx.register_hook("pre_llm_call", record_main_turn)
    # Reserve only the marker at delivery; keep ordinary replies streaming.
    ctx.register_hook("transform_llm_output", transform, hold_stream=False)
    return HINT


def lookup_record(result: dict, key: str) -> dict:
    record = result.get(key)
    if result.get("result") != "success" or not isinstance(record, dict):
        raise ValueError(f"Cannot verify the Zulip {key}")
    return record


@dataclass(frozen=True)
class NativeMessage:
    message_id: int
    stream_id: int
    sender_id: int | None
    user_id: str
    chat_id: str
    profile: str

    def read(self, client: Any) -> dict:
        message = lookup_record(client.get_raw_message(self.message_id), "message")
        if not self.matches(message):
            raise ValueError("Cannot verify the native Zulip message")
        return message

    def matches(self, message: dict) -> bool:
        """The same native message may have a new topic but never a new stream or sender."""
        message_id = message.get("id")
        stream_id = message.get("stream_id")
        sender_id = message.get("sender_id")
        return (
            message.get("type") == "stream"
            and all(
                type(value) is int and value > 0
                for value in (message_id, stream_id, sender_id)
            )
            and message_id == self.message_id
            and stream_id == self.stream_id
            and (self.sender_id is None or sender_id == self.sender_id)
            and message.get("sender_email") == self.user_id
        )


def native_message(adapter: Any, event: MessageEvent) -> NativeMessage | None:
    """Admit only native stream messages the receiving adapter can answer."""
    source = event.source
    receiver = getattr(source, "_transport_adapter_ref", None)
    if (
        adapter._closing
        or not adapter._client
        or not enabled(adapter.config.extra)
        or event.internal
        or event.reply_expected is False
        or not source
        or source.platform != adapter.platform
        or source.chat_type != "stream"
        or source.is_bot
        or not source.user_id
        or source.message_id != event.message_id
        or not receiver
        or receiver() is not adapter
        or (source.profile or "default") != (adapter._owner_profile or "default")
    ):
        return None
    stream, _, topic = source.chat_id.partition(":")
    if (
        not topic
        or not re.fullmatch(r"[1-9][0-9]*", stream)
        or not isinstance(event.message_id, str)
        or not re.fullmatch(r"[1-9][0-9]*", event.message_id)
    ):
        return None

    raw = event.raw_message
    message = None
    if raw is None:
        # Replay restores provenance but drops the raw event. A synthetic
        # SessionSource alone cannot establish that the gateway admitted it.
        if (
            not getattr(source, "_authorization_profile_home", None)
            or topic != source.chat_topic
        ):
            return None
    else:
        if (
            not isinstance(raw, dict)
            or raw.get("type") != "message"
            or raw.get("op", "add") != "add"
        ):
            return None
        message = raw.get("message")
        if not isinstance(message, dict) or topic != (
            message.get("subject") or "(no topic)"
        ):
            return None

    native = NativeMessage(
        int(event.message_id),
        int(stream),
        message.get("sender_id") if message is not None else None,
        source.user_id,
        source.chat_id,
        source.profile or "",
    )
    return native if message is None or native.matches(message) else None


@dataclass
class NativeTurn:
    adapter: Any
    event: MessageEvent
    native: NativeMessage
    runner: Any
    session_key: str = ""
    generation: int | None = None
    turn_id: str | None = None
    session_id: str | None = None
    attempted: bool = False
    resolved: bool = False

    def run_current(self) -> bool:
        from gateway.run import _gateway_runner_ref

        # The authority may execute a restored event, not the adapter's original.
        # /stop and /new revoke its generation before processing_complete runs.
        event = _SESSION_TURN_EVENT.get()
        message_id = str(self.native.message_id)
        store = getattr(self.adapter, "_session_store", None)
        if (
            event is None
            or event.message_id != message_id
            or not self.session_key
            or self.session_key != bound_session_key()
            or self.generation is None
            or self.generation != turn_run_generation(event)
            or self.runner is None
            or _gateway_runner_ref() is not self.runner
            or store is None
            or self.runner.session_store is not store
        ):
            return False
        state = self.runner._peek_session_state(self.session_key)
        if state is None or state.turn.running_event() is not event:
            return False
        # A busy redirect changes the reply target without changing the opener or generation.
        ctx = state.turn.ctx
        anchors = (
            getattr(event, "ledger_message_id", None),
            getattr(event, "reply_anchor_override", None),
            getattr(ctx, "inbound_message_id", None),
            getattr(ctx, "event_message_id", None),
        )
        if any(anchor not in (None, message_id) for anchor in anchors):
            return False
        return self.runner._is_session_run_current(self.session_key, self.generation)

    def current(self, session_id: str) -> bool:
        # The host restores the source separately. Never trust a copied ContextVar
        # or a process-level HERMES_SESSION_* fallback as evidence of ownership.
        native = self.native
        return (
            # A forced reload replaces the hooks while SDK lookups can still be running.
            getattr(sys.modules.get(__name__), "_current", None) is _current
            and (self.turn_id is None or self.session_id == session_id)
            and self.adapter._resolution_turns.get(id(self.event)) is self
            and native_message(self.adapter, self.event) == native
            and bound_session_env("HERMES_SESSION_PLATFORM") == "zulip"
            and bound_session_env("HERMES_SESSION_CHAT_TYPE") == "stream"
            and bound_session_env("HERMES_SESSION_CHAT_ID") == native.chat_id
            and bound_session_env("HERMES_SESSION_MESSAGE_ID") == str(native.message_id)
            and bound_session_env("HERMES_SESSION_PROFILE") == native.profile
            # Shared routes omit the user, but the actor must still be the sender.
            and bound_session_env("HERMES_SESSION_USER_ID") in ("", native.user_id)
            and bound_session_env("HERMES_SESSION_ACTOR_ID") == native.user_id
            and bound_session_env("HERMES_SESSION_ID") == session_id
            and self.run_current()
        )


_current: ContextVar[NativeTurn | None] = ContextVar("zulip_resolution", default=None)


def start(adapter: Any, event: MessageEvent) -> None:
    finish(adapter, event)
    native = native_message(adapter, event)
    if native:
        from gateway.run import _gateway_runner_ref

        turn = NativeTurn(adapter, event, native, _gateway_runner_ref())
        adapter._resolution_turns[id(event)] = turn
        _current.set(turn)


def finish(adapter: Any, event: MessageEvent) -> None:
    # Completion may run on an observer task, outside the worker's context.
    adapter._resolution_turns.pop(id(event), None)
    _current.set(None)


def record_main_turn(
    platform: str, turn_id: str, session_id: str, parent_session_id: str = ""
) -> None:
    turn = _current.get()
    if (
        not turn
        or platform != "zulip"
        or parent_session_id
        or not session_id
        or not isinstance(turn_id, str)
        or not turn_id.strip()
    ):
        return
    # A follow-up can run without a fresh lifecycle. It cannot inherit
    # authority, but must be able to post its own answer.
    if turn.turn_id is not None:
        if turn_id != turn.turn_id:
            turn.session_id = None
            turn.resolved = False
        return
    turn.session_key = bound_session_key()
    turn.generation = turn_run_generation(_SESSION_TURN_EVENT.get())
    if turn.current(session_id):
        turn.turn_id = turn_id
        turn.session_id = session_id


def transform(
    response_text: str, platform: str, turn_id: str, session_id: str
) -> str | None:
    """Consume one main-turn marker before the gateway applies its silence policy."""
    started = monotonic()
    turn = _current.get()
    if (
        not turn
        or platform != "zulip"
        or response_text != MARKER
        or not turn_id
        or turn_id != turn.turn_id
        or turn.attempted
        or not turn.current(session_id)
    ):
        return None
    from hermes_cli.plugins import _resolve_hook_callback_timeout, get_plugin_manager

    turn.attempted = True
    # The host abandons late callbacks. Reserve time for a failure DM and
    # dispatch overhead; still bound SDK work when host timeouts are off.
    budget = _resolve_hook_callback_timeout() or 30.0
    return Resolution(
        turn,
        session_id,
        get_plugin_manager(),
        edit_deadline=started + 0.7 * budget,
        dm_deadline=started + 0.9 * budget,
    ).run()


@dataclass
class Resolution:
    """The timeout and the SDK worker race to settle one result and own its DM.

    Before PATCH the timeout means failure; after dispatch it means unknown.
    Only the waiting hook can publish success and suppress its confirmation.
    """

    turn: NativeTurn
    session_id: str
    manager: Any
    edit_deadline: float
    dm_deadline: float
    lock: Lock = field(default_factory=Lock)
    status: str | None = "failed"
    settled: bool = False

    def current(self) -> bool:
        # Dispatch can abandon us sooner (e.g. a config change between reads).
        # Match its per-turn gate, not the callback-wide suppression interval.
        key = ("transform_llm_output", id(transform))
        abandoned = self.manager._hook_abandoned.get(key, ())
        if (*key, self.turn.turn_id) in abandoned:
            return False
        return self.turn.current(self.session_id)

    def run(self) -> str | None:
        self.run_with_client(self.perform, self.edit_deadline)
        with self.lock:
            timed_out = not self.settled
            self.settled = True
            status = self.status
        if status is None or not self.current():
            return None
        if status == "success":
            self.turn.resolved = True
            return "Topic Resolved"
        if timed_out:
            # The first worker still owns its HTTP session and cannot send a DM.
            self.run_with_client(self.notify, self.dm_deadline)
        return failure_text(status)

    def run_with_client(self, action: Callable[[Any], None], deadline: float) -> None:
        adapter = self.turn.adapter
        slots = adapter._resolution_slots

        def worker() -> None:
            client = None
            try:
                if monotonic() >= deadline:
                    return
                try:
                    client = adapter._build_send_client(retry_on_errors=False)
                except Exception:
                    # Neither SDK exceptions nor server messages are safe to log.
                    logger.warning("Zulip topic resolution client unavailable")
                action(client)
            finally:
                adapter._close_zulip_http_session(client)
                slots.release()

        if not slots.acquire(blocking=False):
            logger.warning("Zulip topic resolution workers busy")
            return
        thread = Thread(target=copy_context().run, args=(worker,), daemon=True)
        try:
            thread.start()
        except RuntimeError:
            slots.release()
            logger.warning("Zulip topic resolution worker unavailable")
            return
        thread.join(max(0, deadline - monotonic()))

    def perform(self, client: Any) -> None:
        if monotonic() >= self.edit_deadline:
            return
        try:
            status = self.resolve(client) if client is not None else "failed"
        except Exception:
            # The edit may have reached Zulip if the response was lost after dispatch.
            status = self.status
        with self.lock:
            if self.settled or monotonic() >= self.edit_deadline:
                return
            self.status = status
            self.settled = True
        self.notify(client)

    def notify(self, client: Any) -> None:
        status = self.status
        if (
            status not in ("failed", "unknown")
            or not self.current()
            or monotonic() >= self.dm_deadline
        ):
            return
        native = self.turn.native
        if client is not None:
            text = failure_text(status)
            try:
                result = client.send_message(
                    {"type": "private", "to": [native.user_id], "content": text}
                )
                if result.get("result") == "success":
                    return
            except Exception:
                # Report SDK failures and rejections alike without exposing private details.
                pass
        logger.warning(
            "Zulip topic resolution %s for message %d; DM not delivered",
            status,
            native.message_id,
        )

    def resolve(self, client: Any) -> str | None:
        native = self.turn.native
        message = native.read(client)
        if not self.current() or monotonic() >= self.edit_deadline:
            return None
        sender_id = message["sender_id"]
        if sender_is_bot(client, sender_id) or not self.current():
            return None
        stream, topic = current_topic(message)
        homes = _home_chat_ids()
        home = self.turn.adapter.config.home_channel
        if home:
            homes.append(home.chat_id)
        target = derived_resolve_name(topic, True)
        if target == topic or is_home_topic(native.stream_id, stream, topic, homes):
            return "failed"
        if monotonic() >= self.edit_deadline:
            return "failed"
        topics = _list_topic_entries(client, native.stream_id)
        if not self.current():
            return None
        if (
            not all(isinstance(entry.get("name"), str) for entry in topics)
            or not find_topic(topics, topic)
            or colliding_topic(topics, topic, target)
        ):
            return "failed"
        # A listing proves the topic exists, not that the approval is still in it.
        # change_all edits the topic containing that message when Zulip acts.
        if monotonic() >= self.edit_deadline:
            return "failed"
        anchor = native.read(client)
        # A replayed turn learned its numeric sender only on the first read.
        if anchor["sender_id"] != sender_id or current_topic(anchor) != (stream, topic):
            return "failed"
        # Do not PATCH the newest message: it need not belong to this turn.
        request = patch_request(native.message_id, target, propagate_mode="change_all")
        if not self.current():
            return None
        # Serialize the decision to PATCH with expiry, never the network call.
        with self.lock:
            if self.settled or monotonic() >= self.edit_deadline:
                return "failed"
            self.status = "unknown"
        result = client.update_message(request).get("result")
        if result == "success":
            return "success"
        return "failed" if result == "error" else "unknown"


def sender_is_bot(client: Any, sender_id: int) -> bool:
    # A missing bot flag at intake does not prove that the sender is human.
    user = lookup_record(client.get_user_by_id(sender_id), "user")
    if (
        type(user.get("user_id")) is not int
        or user["user_id"] != sender_id
        or not isinstance(user.get("is_bot"), bool)
    ):
        raise ValueError("Cannot verify the native sender")
    return user["is_bot"]


def current_topic(message: dict) -> tuple[str, str]:
    stream = message.get("display_recipient")
    if isinstance(stream, dict):
        stream = stream.get("name")
    topic = message.get("subject")
    if (
        not isinstance(stream, str)
        or not stream
        or not isinstance(topic, str)
        or is_empty_topic(topic)
    ):
        raise ValueError("Cannot verify the stream and topic names")
    return stream, topic


def failure_text(status: str) -> str:
    return f"Topic resolution {status}. Check the topic in Zulip; no automatic retry was made."


def withhold(adapter: Any, chat_id: str, content: str) -> bool:
    turn = _current.get()
    active = adapter._resolution_turns
    if turn is not None:
        if active.get(id(turn.event)) is not turn or turn.native.chat_id != chat_id:
            return False
        # An interim frame can precede the final transform. Only the transform may rename.
        return turn.resolved or (turn.session_id is not None and content == MARKER)
    # A queued approval's observer delivers outside the worker context. Match
    # the resolved topic, since the gateway can add reasoning and footers.
    return any(
        candidate.resolved and candidate.native.chat_id == chat_id
        for candidate in active.values()
    )
