# Zulip gateway for Hermes Agent

Standalone platform plugin. Hermes chats in a Zulip organization (Cloud or
self-hosted) as a bot: DMs, group DMs, and stream topics, each as its own
session. Replies, uploads, typing, approval buttons, and clarify buttons go
back through the Zulip REST API. The bot holds a long-poll event queue while
the gateway is running.

Tools that register with the agent when the plugin is enabled:

- `zulip_search_messages` — search the organization the bot can see
- `zulip_send_topic_message` — post to a stream topic, creating it if needed
- `zulip_download_attachment` — download a file from a message in the current conversation
- `zulip_list_topics` — topic names in a channel, and each topic's newest message id
- `zulip_rename_topic` — rename a whole topic; refuses a name already in use
- `zulip_move_message` — move one message; an existing destination is allowed
- `zulip_resolve_topic` — add or remove the `✔ ` resolved prefix

The adapter was copied from [hermes-agent#3335](https://github.com/NousResearch/hermes-agent/pull/3335)
at `7ffc73576d`. See `NOTICE`. It is not an official Nous plugin.

## Replies after topic renames

Set `platforms.zulip.extra.topic_resolution` to `true` in `config.yaml` to
follow renames **and** enable silent resolution of the current stream topic
with your approval. Upgrading with this setting already on enables both.
Consent is a model instruction, not a separate check: an incorrect final
`NO_REPLY` can resolve the topic. Restart the gateway and start a fresh
session after changing the setting.

Text replies to a specific stream message cost one extra Zulip lookup per
chunk. If the adapter cannot verify the message and its current topic in
that stream, it stops sending without falling back to the old name. Earlier
chunks stay delivered.

With this setting off (the default) or without a `reply_to` message ID,
a send can recreate the old topic. During ledger recovery, the gateway may
retry without `reply_to`. Session history stays with the original name.
See [setup](docs/setup.md#replies-after-topic-renames) for upgrade notes.

## Install for development

The plugin directory is this repo. Point the profile that should run it at
this checkout. Do not also load `plugins/platforms/zulip/` from a hermes-agent
branch that still carries the PR — both would register the platform name
`zulip`.

```bash
# profile home the gateway actually uses, not necessarily ~/.hermes
ln -sfn "$PWD/hermes-zulip" "$HERMES_HOME/plugins/zulip"
hermes plugins enable zulip
```

Note that this is needed for each profile that is configured for zulip.

The Zulip SDK is a plugin dependency (`zulip>=0.9.1,<0.10`), not a
`hermes-agent` extra. `hermes plugins install` from a catalog pin installs it.
A symlink does not, so install it into the Hermes environment yourself:

```bash
# whatever python the gateway runs
python -m pip install 'zulip>=0.9.1,<0.10'
```

## Configuration

Secrets go in the profile `.env`. `get_scoped_secret` reads plugin settings
from the selected profile or, without a scope, from the process environment.
The plugin passes `cert_bundle` (the profile's CA bundle or the Requests
default) and `insecure` (default `False`) explicitly to the Zulip SDK.

This does not isolate SDK clients from the process environment. The SDK can
still read `ZULIP_CONFIG`, `ZULIP_CERT` and `ZULIP_CERT_KEY`. Requests can
override the session's CA bundle with `REQUESTS_CA_BUNDLE` or `CURL_CA_BUNDLE`.
Avoid these process-wide overrides on shared gateways.

```bash
ZULIP_SITE_URL=https://example.zulipchat.com
ZULIP_BOT_EMAIL=hermes-bot@example.zulipchat.com
ZULIP_API_KEY=...
ZULIP_ALLOWED_USERS=you@example.com
ZULIP_HOME_CHANNEL=hermes:general
```

`ZULIP_HOME_CHANNEL` is `stream` or `stream:topic`, used for cron delivery.
Math delimiters are rewritten to Zulip KaTeX before send unless
`ZULIP_CONVERT_MATH=false`.

### When does Hermes respond in a stream?

By default, use an active personal mention (`@**Hermes Bot**` or
`@**Hermes Bot|42**` for bot ID 42), lowercase `@all` or `@everyone`, or the
legacy address `@hermes-bot@example.zulipchat.com` as a whole address in prose.
Hermes keeps its existing broadcast policy: only `@all` and `@everyone` wake
it, so it won't start responding to `@channel`, `@stream` or `@topic`. Zulip's
native wildcards are lowercase, so `@ALL` doesn't count.

A group notification doesn't prove you addressed the bot personally. Silent
mentions, quotations and code don't count as active addresses.

For each candidate, Hermes requests server settings and asks Zulip to render
that message. If verification fails, Hermes logs a warning and skips the message.
Restore connectivity or authentication, then resend it. DMs and streams exempted
by `ZULIP_FREE_RESPONSE_STREAMS` or `ZULIP_REQUIRE_MENTION=false` bypass this gate.

In streams, Hermes removes a verified personal mention or legacy bot address
only when it comes first and exposes a `/` or `!` command. Even in exempt
streams, Hermes checks such prefixes. If verification fails there, it delivers
the original text.

The longer behavior notes copied from the PR's user guide are in
`docs/setup.md`. The install section there still describes the old in-tree
extra. Ignore that part.

### Approval prompts

Approval commands stay literal regardless of `ZULIP_CONVERT_MATH`. The adapter
may shorten the reason with `…` to keep the command and any owner-override
notice intact.

## Tests

**Approval compatibility.** Offline tests on unmodified Hermes `v0.23.6` and
`08f51a25` registered this checkout with `PluginManager` before running pytest.
Neither host re-exports `code_fence` from `gateway.platforms.base`. Both send
full commands ahead of truncated previews, except that they refuse to pre-send
commands containing three consecutive backticks. In that case, or if a chunk
fails, the adapter keeps the gateway's Deny-only notice without retrying.
The tests inspect Zulip SDK requests, not rendering in a live client.

Run from the plugin root in a fresh, credential-free environment for each
host. Point `HOME` and `HERMES_HOME` at empty temporary directories. Do not
inherit live `ZULIP_*` variables (including `ZULIP_CONFIG`) or load a live
`.env` or `~/.zuliprc`. Set `HERMES_AGENT_REPO` to the absolute path of the
Hermes checkout and put it first on `PYTHONPATH`. Use a Python environment
with the host dependencies, the Zulip SDK and pytest.

- **Host already registers `zulip`:** Run `python -m pytest -q tests`.
- **Unbundled host without `zulip` registration:** Plain pytest cannot
  construct `Platform("zulip")`. In one Python process, parse this checkout's
  `plugin.yaml` with `parse_manifest_file` as a user plugin. Load the manifest
  with `PluginManager()._load_plugin(manifest)`. Confirm that
  `platform_registry.is_registered("zulip")` is true, then call
  `pytest.main(["-q", "tests"])` in that same process.

The packaging test does not import Hermes. To run the scoped credential
test alone with the same environment, use `python tests/test_scoped_secret.py`.

