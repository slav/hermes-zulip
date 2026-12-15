"""Verify stream addresses against Zulip's rendering of the triggering message."""

import asyncio
import logging
import re
from dataclasses import dataclass
from functools import partial
from html.parser import HTMLParser

from .credentials import client_tls_kwargs


logger = logging.getLogger(__name__)

# Cancellation cannot stop a worker; the SDK also bounds settings (15s) and render (5s) I/O.
_RENDER_DEADLINE = 25.0
_VOID_TAGS = frozenset(
    "area base br col embed hr img input link meta param source track wbr".split()
)
_PROTECTED_TAGS = frozenset({"code", "pre", "blockquote", "script", "style"})
_MENTION_CLASSES = {"user-mention", "user-group-mention", "topic-mention"}
_WILDCARD_FLAGS = {"stream_wildcard_mentioned", "wildcard_mentioned"}


def legacy_email_pattern(email: str) -> re.Pattern:
    # A final sentence period is allowed; a longer domain or another email's suffix is not.
    return re.compile(
        r"(?<![\w@.+-])@" + re.escape(email) + r"(?![\w@+-]|\.[\w-])", re.IGNORECASE
    )


@dataclass
class _Element:
    tag: str
    blocked: bool
    wildcard_label: str | None = None


class RenderedMentions(HTMLParser):
    """Classify Zulip spans and prose without trying to parse Markdown locally."""

    def __init__(self, bot_user_id: int, email_pattern: re.Pattern | None):
        super().__init__()
        self.bot_user_id = str(bot_user_id) if bot_user_id > 0 else ""
        self.email_pattern = email_pattern
        self.legacy = False
        self.personal = False
        self.wildcard = False
        self._stack: list[_Element] = []

    @property
    def triggered(self) -> bool:
        return self.personal or self.wildcard or self.legacy

    def handle_starttag(self, tag, attrs):
        if tag in _VOID_TAGS:
            return
        attrs = dict(attrs)
        classes = (attrs.get("class") or "").split()
        blocked = (
            bool(self._stack and self._stack[-1].blocked)
            or tag in _PROTECTED_TAGS
            or "silent" in classes
        )
        element = _Element(tag, blocked)
        if not blocked and tag == "span" and "user-mention" in classes:
            if self.bot_user_id and attrs.get("data-user-id") == self.bot_user_id:
                self.personal = True
            elif attrs.get("data-user-id") == "*":
                # Older servers omit the channel-wildcard-mention class.
                element.wildcard_label = ""
        # Other users' and groups' labels are not prose, even if they look like email.
        if _MENTION_CLASSES.intersection(classes):
            element.blocked = True
        self._stack.append(element)

    def handle_data(self, data):
        if self._stack and self._stack[-1].wildcard_label is not None:
            self._stack[-1].wildcard_label += data
        # Joining nodes could invent an address across formatting boundaries.
        if self._stack and self._stack[-1].blocked:
            return
        if self.email_pattern and self.email_pattern.search(data):
            self.legacy = True

    def handle_endtag(self, tag):
        if tag in _VOID_TAGS:
            return
        if not self._stack or self._stack[-1].tag != tag:
            raise ValueError("unbalanced rendered HTML")
        element = self._stack.pop()
        if element.wildcard_label in {"@all", "@everyone"}:
            self.wildcard = True

    def close(self):
        super().close()
        if self._stack:
            raise ValueError("incomplete rendered HTML")


def _mention_client(**kwargs):
    import zulip

    class MentionClient(zulip.Client):
        def ensure_session(self) -> None:
            if self.session is not None:
                return
            super().ensure_session()
            # The SDK fetches settings during construction. Requests lets
            # environment CA bundles override session.verify, so bind verify
            # per request without disabling environment proxies.
            self.session.request = partial(
                self.session.request, verify=self.tls_verification
            )
            # This profile doesn't configure a client certificate. Never send
            # one picked up by the SDK from the environment or zuliprc.
            self.session.cert = None

    return MentionClient(**kwargs)


def _render_snapshot(adapter, content: str) -> dict:
    from requests.utils import DEFAULT_CA_BUNDLE_PATH

    client = _mention_client(
        site=adapter._site_url,
        email=adapter._bot_email,
        api_key=adapter._api_key,
        retry_on_errors=False,
        **client_tls_kwargs(
            adapter._cert_bundle or DEFAULT_CA_BUNDLE_PATH, adapter._allow_insecure
        ),
    )
    try:
        return client.call_endpoint(
            url="messages/render",
            method="POST",
            request={"content": content},
            timeout=5.0,
        )
    finally:
        adapter._close_zulip_http_session(client)


def _verify_snapshot(
    adapter, content: str, email_pattern: re.Pattern | None
) -> RenderedMentions:
    result = _render_snapshot(adapter, content)
    if not isinstance(result, dict) or result.get("result") != "success":
        raise ValueError("unsuccessful render response")
    if not isinstance(result.get("rendered"), str) or not result["rendered"].strip():
        raise ValueError("missing rendered HTML")
    mentions = RenderedMentions(adapter._bot_user_id, email_pattern)
    mentions.feed(result["rendered"])
    mentions.close()
    return mentions


async def render_mentions(
    adapter,
    content: str,
    message_id: str,
    flags: list[str] | None,
) -> RenderedMentions | None:
    """Verify this event snapshot, never a stored message that may have been edited."""
    if "@" not in content:
        return None
    # A recipient flag can veto a trigger, but a group notification can also
    # set "mentioned". Only the rendering identifies the actual address.
    personal_allowed = flags is None or "mentioned" in flags
    wildcard_allowed = flags is None or not _WILDCARD_FLAGS.isdisjoint(flags)
    email_pattern = (
        legacy_email_pattern(adapter._bot_email) if adapter._bot_email else None
    )
    if email_pattern and not email_pattern.search(content):
        email_pattern = None
    if not personal_allowed and not wildcard_allowed and not email_pattern:
        return None

    try:
        mentions = await asyncio.wait_for(
            asyncio.to_thread(_verify_snapshot, adapter, content, email_pattern),
            timeout=_RENDER_DEADLINE,
        )
    except Exception as exc:
        # SDK exceptions may contain credentials or the message itself.
        logger.warning(
            "Zulip: mention render failed (%s); skipping message_id=%s. "
            "Check connectivity and authentication, then resend the message.",
            type(exc).__name__,
            message_id,
        )
        return None

    if not personal_allowed:
        mentions.personal = False
    if not wildcard_allowed:
        mentions.wildcard = False
    return mentions
