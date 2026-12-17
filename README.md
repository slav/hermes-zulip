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

Secrets go in the profile `.env`. Every `ZULIP_*` read goes through
`get_scoped_secret`, so a multiplexed secondary profile does not pick up
another profile's process env. With no scope installed, that helper reads
the process env, which is how a single-profile `.env` still works.

```bash
ZULIP_SITE_URL=https://example.zulipchat.com
ZULIP_BOT_EMAIL=hermes-bot@example.zulipchat.com
ZULIP_API_KEY=...
ZULIP_ALLOWED_USERS=you@example.com
ZULIP_HOME_CHANNEL=hermes:general
```

`ZULIP_HOME_CHANNEL` is `stream` or `stream:topic`, used for cron delivery.
Stream messages require an `@mention` unless the stream is listed in
`ZULIP_FREE_RESPONSE_STREAMS`. Math delimiters are rewritten to Zulip KaTeX
before send unless `ZULIP_CONVERT_MATH=false`.

The longer behavior notes copied from the PR's user guide are in
`docs/setup.md`. The install section there still describes the old in-tree
extra. Ignore that part.

## Tests

```bash
HERMES_AGENT_REPO=~/.hermes/hermes-agent PYTHONPATH=$HERMES_AGENT_REPO python -m pytest -q
```

The packaging test does not import Hermes. `tests/test_scoped_secret.py`
needs the current checkout on `PYTHONPATH` and a Python that has Hermes's
dependencies.

```bash
HERMES_AGENT_REPO=~/.hermes/hermes-agent \
  ~/.hermes/hermes-agent/venv/bin/python tests/test_scoped_secret.py
```

