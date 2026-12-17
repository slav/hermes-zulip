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
_PERSONAL_ADDRESS = re.compile(r"@\*\*(?P<name>[^*|\r\n]*)(?:\|(?P<id>[0-9]+))?\*\*")
# Match whole / and ! tokens so /tmp/build.log isn't mistaken for /tmp.
# Don't copy the host's registry: it resolves dynamic names and reports unknown
# commands. Accepting Unicode names and /plugin:skill here only checks syntax.
_COMMAND_NAME = r"[^\W_][\w-]*"
_COMMAND_TOKEN = re.compile(rf"(?:/{_COMMAND_NAME}:|[!/]){_COMMAND_NAME}(?=\s|$)")


def legacy_email_pattern(email: str) -> re.Pattern:
    # A final sentence period is allowed; a longer domain or another email's suffix is not.
    return re.compile(
        r"(?<![\w@.+-])@" + re.escape(email) + r"(?![\w@+-]|\.[\w-])", re.IGNORECASE
    )


@dataclass(frozen=True)
class AddressedCommand:
    address: re.Match[str]
    text: str


def addressed_command(content: str, bot_email: str) -> AddressedCommand | None:
    """Find a possible command prefix. Only Zulip can confirm the address."""
    leading = content.lstrip()
    if not leading.startswith("@"):
        return None
    address = _PERSONAL_ADDRESS.match(leading)
    if not address and bot_email:
        address = legacy_email_pattern(bot_email).match(leading)
    if address:
        command = leading[address.end() :].lstrip()
        if _COMMAND_TOKEN.match(command):
            return AddressedCommand(address, command)
    return None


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
        self._at_start = True
        self._leading_span: _Element | None = None
        self._leading_name = ""
        self._leading_email = ""
        self._awaiting_command = False
        self._command_marker = ""

    @property
    def triggered(self) -> bool:
        return self.personal or self.wildcard or self.legacy

    def verifies_command_address(self, command: AddressedCommand) -> bool:
        """A later trigger cannot verify the leading address or undo a flag veto."""
        # Stripping raw whitespace can expose an indented code example. Only
        # the first prose character after the address can confirm the marker.
        if self._command_marker != command.text[0]:
            return False
        address = command.address
        if address.re is not _PERSONAL_ADDRESS:
            return self.legacy and address.group().casefold() == self._leading_email
        if not self.personal or not self._leading_name:
            return False
        name, user_id = address.group("name", "id")
        if user_id is None:
            return name.casefold() == self._leading_name.casefold()
        # Zulip requires an exact name for ID-qualified mentions, or no name.
        return user_id == self.bot_user_id and (not name or name == self._leading_name)

    def handle_starttag(self, tag, attrs):
        if tag in _VOID_TAGS:
            if tag != "br":
                self._at_start = False
                self._awaiting_command = False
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
                if self._at_start:
                    self._leading_span = element
            elif attrs.get("data-user-id") == "*":
                # Older servers omit the channel-wildcard-mention class.
                element.wildcard_label = ""
        # Other users' and groups' labels are not prose, even if they look like email.
        if _MENTION_CLASSES.intersection(classes):
            element.blocked = True
        # Even an empty protected element or another mention occupies the prefix.
        if element.blocked:
            self._at_start = False
            self._awaiting_command = False
        self._stack.append(element)

    def handle_data(self, data):
        suffix = data
        if self._at_start and data.strip():
            self._at_start = False
            if self.email_pattern and (
                address := self.email_pattern.match(data.lstrip())
            ):
                self._leading_email = address.group().casefold()
                self._awaiting_command = True
                suffix = address.string[address.end() :]
        if self._awaiting_command and (text := suffix.lstrip()):
            self._command_marker = text[0]
            self._awaiting_command = False
        if self._leading_span is not None:
            self._leading_name += data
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
        if element is self._leading_span:
            self._leading_name = self._leading_name.removeprefix("@")
            self._leading_span = None
            self._awaiting_command = True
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
    *,
    required: bool = True,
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
        outcome = (
            "Skipping message. Check connectivity and authentication, then resend the message."
            if required
            else "Keeping the command address unchanged."
        )
        logger.warning(
            "Zulip: mention render failed (%s) for message_id=%s. %s",
            type(exc).__name__,
            message_id,
            outcome,
        )
        return None

    if not personal_allowed:
        mentions.personal = False
    if not wildcard_allowed:
        mentions.wildcard = False
    return mentions
