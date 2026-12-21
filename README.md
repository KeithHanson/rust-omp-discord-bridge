# OMP Client Bridge

Rust Discord and Matrix gateway for persistent, client-scoped OMP conversations.

Discord maps one thread to one OMP conversation. Matrix supports room-scoped conversations and mention-started native threads. Both clients share durable SQLite state, bounded OMP concurrency, restart recovery, and the same process.

## Current behavior

- mention-to-thread session creation and joining existing threads by mention;
- explicit guild, parent-channel, and human-user allowlists;
- directly addressed bot-to-bot collaboration without a peer-bot allowlist, with a durable exchange limit;
- durable SQLite session and turn state;
- ordered, durable message admission with immediate interruption of active work and bounded global concurrency;
- real OMP resume through its native RPC protocol;
- Discord approval buttons and reply-based Matrix approvals for OMP writes and executable actions;
- Discord interactive prompts and reply-based Matrix prompts, with answers returned to the waiting call;
- one stationary activity card per active conversation run, including replacement turns, with assistant messages delivered as they complete;
- minute-based topic/status title review, rate-limit-aware refresh, and queue-idle completion;
- `status`, `models`, `model`, `stop`, `new`, `fork`, and targeted `@Bot kick` controls inside threads;
- duplicate client event rejection;
- restart recovery that marks interrupted turns uncertain instead of replaying them;
- one-shot nudge to the LLM when a durable turn ends without a terminal assistant message (completed or aborted), so the model is told it stopped short of a final response (see docs/omp-rpc.md);
- bounded attachment metadata and Discord-safe response chunking;
- on-demand OMP access to bounded parent-channel and thread message history, paged with `limit`/`before`, filterable with `query`.

Discord attachments are passed as bounded CDN metadata. Matrix media is downloaded through the authenticated media API into the protected OMP session state directory.

Activity cards show fixed, public labels for thinking, file inspection, tool
execution, response writing, approval waits, interruption, retries, and compaction.
A compact embed separates the current action from elapsed time, with a blue
edge and a prominent NOW heading. Terminal cards use STATUS with green for success,
red for failure, and yellow for other outcomes. Embed Links permission is required.
Tool arguments, tool output, and reasoning content are never included.
The embed stands alone, without a separate `OMP:` text line.

Updates are coalesced every five seconds, including elapsed-time refreshes during
quiet work. The bridge edits the original card in place, even when newer messages
appear below it. It never relocates the card to the bottom of the conversation.
Cards suppress notifications and mentions and can scroll out of view.
Completion, cancellation, failure, and uncertain outcomes finalize the same card.

Activity delivery is best-effort: a failed or timed-out create/edit is logged
and disables further card updates for that run without interrupting OMP or replaying
work. Each refresh has a ten-second deadline.
Assistant text is delivered in separate messages. After a process
crash, an old card can remain stale; use `status` to inspect durable turn state.
Activity message IDs are not persisted.

### Automatic table images

Assistant Markdown tables are rendered to dark-theme PNG attachments before
Discord message chunking. Surrounding prose stays in order; table hyperlinks
are posted separately as clickable URLs. Fenced Markdown examples stay text.
Wide tables repeat the first column across images, and long tables repeat their
headers. Images suppress mentions and obey the same thread-exclusion gate as
text delivery. The original Markdown remains in the saved conversation.

The same renderer applies to the post-to-channel tools available to
`--silent` sessions: `discord_send_message_channel` and
`discord_send_message_thread` render the Markdown in their `text` argument
the same way before anything is sent, sending prose as text parts and tables as
PNG attachments — images are mention-suppressed and carry no clickable links
(hyperlinks are posted as separate text URLs). A table that cannot be rendered
fails the tool with a clear error instead of posting an unrendered table;
parts sent before a delivery failure stay posted and are never retried.

The bridge embeds `scripts/markdown-table-image.py` and requires `uv`, system
`chromium`, and `/usr/bin/kill` on the Linux host. The first table render may
download the pinned Python dependencies into uv's cache. Grant the bot Attach
Files permission. The renderer disables raw HTML, JavaScript, and network
resource loading. Rendering failures produce an explicit notice rather than
silently substituting an unrendered table; failed HTTP sends are not retried.

For standalone use:
`uv run --script scripts/markdown-table-image.py input.md output.png --title 'Comparison'`.
`--manifest` emits an ordered JSON list of text and image paths for integration.
No Discord token or message content is sent to an external rendering service.


The bot's custom presence summarizes all managed conversations:

- `Idle · v2026-11-13-1 · abc1234` when no threads are engaged, using the running binary's release version and commit.
- `Working in 1 thread` or `Working in N threads` when work is underway.
- `N awaiting approval` when all engaged threads are waiting for authorization.
- `N working · M awaiting approval` when both states are present.

Each thread counts once. Runnable work waiting for an execution slot and final
message delivery count as working; stopped queues do not. Approval waits move a
thread out of the working count until they end. Cancellation and failures release
their counts. The presence dot stays online except when all engaged threads await
approval, when it shows idle.

Presence updates are deduplicated and coalesced to at most one every five seconds,
including reconnect refreshes. The latest aggregate state is sent after connection.
Only counts and the idle build identity are exposed: no thread names, prompts,
tool arguments, or task details.
This is bot-wide profile/member-list activity, not a thread footer or an instant
status guarantee. It does not rename threads or replace their activity cards.

The seven-character revision is embedded at compile time, also shown by
`omp-client-bridge --version`; moving the checkout to another commit cannot change
a running binary's identity. Native builds derive it from Git, marking modified
build inputs with `-dirty`. Source archives/container builds must supply
`BRIDGE_BUILD_REVISION` with the source commit hash (optionally `-dirty`).
Builds fail rather than inventing a revision when no metadata is available.

## Release versions

`VERSION` is the source of truth for the public release version: `YYYY-MM-DD-#`.
Use the Operator's local release date (America/Chicago) and start its counter at `1`; increment the counter for
each later release that day, resetting it to `1` on a new date. Update and commit
`VERSION` before building a release. Rebuilding the same release does not bump it.

The build validates and embeds this version alongside the Git revision. Idle
presence displays `Idle · v[VERSION] · [short commit]`; `--version` displays
`[VERSION] ([short commit])`. Neither value is read from the checkout at runtime.
Cargo's SemVer package field is internal Rust metadata, not the public release
version. Container builds copy the same tracked `VERSION` file.

### Release 2026-12-21-1

History tools are paginated. `discord_channel_history`, `discord_thread_history`, and `discord_search` now accept `limit` (default 100, max the configured per-page cap), `before` (a message ID snowflake string), and `query` (a case-insensitive substring filter on content or author name). Each call returns a page of up to `limit` matching messages in chronological order, bounded by the configured byte limit, with `page_has_more` and `next_before` (the oldest message ID in the page). Pass `before` = `next_before` to read the page strictly older than it; an empty page means the scope is exhausted. Filtering happens before the limit, so a query page contains the newest matching messages rather than the newest messages — pages more thoroughly by paging through `before` until `page_has_more` is false.

`discord_search` queries Discord's native server-wide guild search (GET `/guilds/{id}/messages/search`) for this session's parent channel or an explicit thread in the session's parent channel (`thread_id`), and returns chronological matching messages with `total_results` (may be inaccurate), `returned_count`, and `next_before`. Discord caps search pages at 25 messages; this tool does not bound days and does not return non-matching messages. If the guild index is not ready, search fails explicitly with the retry time; it never returns partial results.

### Release 2026-12-19-1

Threads can fork their OMP session into a new sibling thread. An idle thread with
a saved session can send `fork`; the whole session (no `entryId`) is forked into
a new session file, a sibling thread is created in the same channel with the
link to the origin thread as its first message, and the forked session resumes
from the forked file from then on. The origin thread and session are never
modified. Busy sessions and threads without a saved session are refused.

### Release 2026-12-15-1

`--silent` sessions' post-to-channel tools render Markdown tables as PNG
attachments. `discord_send_message_channel` and `discord_send_message_thread`
previously posted the `text` argument as raw Markdown, so tables stayed
unrendered in unattended runs. `text` is now rendered with the same renderer as
assistant replies before anything is sent: prose goes out as text messages,
tables as mention-suppressed PNG attachments (hyperlinks as clickable text
URLs, fenced Markdown examples untouched), and an unrenderable table fails the
tool instead of posting raw Markdown. A send failure part-way through a posted
message surfaces as the tool error instead of silently retrying.

### Release 2026-11-25-2

Waits only for idle turns, not title-status workers, before replacing the
daemon. The automatic update gate previously required the thread-title/status
reconciler workers to finish as well; those workers can run for minutes
(Discord rename rate-limit cooldowns plus a separate OMP semantic-review
subprocess), so a staged release could never reach a fully idle boundary and
never exec. `rollover_idle()` now requires only the runner drains to be
empty — actual turns and message/activity deliveries — and an exec may cut
off a title update in flight.

### Release 2026-11-25-1

Posts the full prompt in the trigger-created thread. The channel headline
deliberately keeps only a short preview, which left the rest of the prompt
invisible to humans reading the thread. The full prompt is now posted as the
first message(s) in the thread — chunked at `runtime.discord_message_limit`
and mention-suppressed — before the session is admitted. On post failure the
thread is deleted and the trigger fails, matching the duplicate-admission path.

### Release 2026-11-26-2

Gates the post-to-channel toolset to silent sessions. Normal sessions no longer
receive `discord_send_message_channel`, `discord_send_message_thread`, or
`discord_convert_message_to_thread`, and uploads are limited to the current
thread (no `target`/`thread_id` arguments) — the bridge coordinates the output
instead of letting the AI publish a result to the channel and write a response
that is automatically sent. `--silent` sessions keep the full toolset, which is
their only publishing path.

### Release 2026-11-26-1

Extends silent triggers with a full post-to-channel toolset: `discord_send_message_channel`
returns the posted message ID, `discord_convert_message_to_thread` turns a channel message
into a thread (returning the thread ID), and `discord_send_message_thread` takes an optional
`thread_id` to post into such a bot-created thread. `discord_upload_file` gains an optional
`target` (`"channel"` or `"thread"`) and `thread_id`; silent sessions default uploads to the
channel. Explicit threads must live in the session's parent channel.

### Release 2026-11-24-3

Adds a local control socket so local automations can start a new OMP session in
any allowlisted Discord channel — headline, thread, session, and turn — without
a Discord mention, with a synchronous wait for the turn to finish:

```bash
omp-client-bridge trigger --channel <id> [--prompt <text> | --prompt-file <path> | stdin] [--timeout <seconds>]
```

The socket is enabled by default at
`~/.local/state/omp-discord-bridge/control.sock`; `[control] socket = ""` disables it,
or give an absolute path. It lives in a mode-0700 directory with mode-0600
permissions, validates the channel against the same guild allowlist as gateway
messages, and is bounded (8 concurrent triggers, 16 KiB frames, 5 s request
deadline). `control` changes require a restart.

`--silent` turns the trigger into an unattended session: no thread is created,
no headline is posted, the prompt is not posted anywhere, and no activity card
or idle-presence is engaged. The session is admitted with the same checks and
allowlist rules as a normal trigger, and the AI posts results through its
send-message host tools instead. The session is identity-bearing only in the
durable store: it uses a synthetic snowflake (top bit set, never used against
the Discord API) as both its thread and message id. Silent sessions have no
Discord thread, so thread-based host tools report "silent session has no
thread access" — except the tools that target the parent channel or an explicit
bot-created thread. Approvals and prompts are auto-declined and cancelled, never
answered by an unattended session. The CLI prints the turn id (not a thread
id) on success and exits non-zero on failure.

### Release 2026-11-23-2

Makes Discord config optional. A bridge with neither `[discord]` nor `[matrix]`
boots idle with a startup warning instead of failing at config load, while
config/database/OMP startup remain validated. A `[matrix]`-only bridge skips
the Discord client, its token check, and Discord-derived Threadwatch
title/avatar lookups. Existing Discord and Matrix-only configurations are
unchanged; an empty `[discord]` section still fails validation.

### Release 2026-11-21-3

Reloads hot-reloadable configuration immediately: watching `config.toml`, validating
replacement snapshots, publishing last-known-good state atomically, and reloading
the live default after `model default provider/model`. Restart-required changes
are rejected without taking the running bridge down.

### Release 2026-11-19-2

Rebuilds the multi-client release with the second release counter for the day.
Behavior is unchanged from 2026-11-19-1.

### Release 2026-11-19-1

Refactors the Discord bridge around client-scoped conversations and adds an
optional Matrix adapter. Matrix supports allowlisted rooms and users,
mention-started native threads, durable per-thread OMP history, reply-based
prompts and approvals, authenticated media, restart-safe event delivery, and
thread-preserving output. Discord-only configurations remain supported.

### Release 2026-11-16-2

Adds bridge-backed Threadwatch chat control. The integrated reporter polls
operator commands, admits them through the existing durable per-thread turn
queue, acknowledges acceptance or rejection, and deduplicates retries.

### Release 2026-11-16-1

Moves Threadwatch collection into the bridge process with a durable queue,
checkpoint compatibility, heartbeats, Discord metadata lookup, and reporting
failure isolation. Existing standalone collector state directories and bot IDs
remain the migration boundary; stop the standalone collector before enabling
integrated reporting.

### Release 2026-11-14-4

Adds persistent per-thread provider/model selection through `models`,
`model provider/model`, and `model default`. Changes require an idle thread,
preserve conversation history, and leave other threads and title review unchanged.
Includes the table images, automatic updates, and targeted bot kicks from earlier releases.

### Release 2026-11-14-3

Adds automatic Markdown-table PNG delivery and verified GitHub binary updates
every seven minutes. Updates wait for idle turns, delivery, and title workers.
Table rendering requires `uv`, system Chromium, and Attach Files permission;
the Python renderer is embedded in the binary.

The first installation of this release needs a controlled idle-time replacement.
Subsequent clean release builds update themselves unless explicitly disabled.
Keep the previous executable for rollback; gateway reconnection is not message
backfill, and post-startup failures still require manual rollback.

### Build and publish a GitHub release

Run `scripts/release.sh` on **Linux x86-64** with Rust installed through rustup,
`musl-gcc`, GNU coreutils/tar/gzip, binutils (`readelf`), and Git. On Arch, install
`musl binutils github-cli`; on Debian/Ubuntu, install `musl-tools binutils gh`.
Publishing additionally requires GitHub CLI authentication with release-write
permission (`gh auth login --hostname github.com`).

Commit all release changes, including `VERSION`, and tag that exact commit:

```bash
rustup target add x86_64-unknown-linux-musl
version=$(cat VERSION)
git tag -a "v$version" -m "v$version"
scripts/release.sh --dry-run
git push origin HEAD "refs/tags/v$version"
scripts/release.sh
```

The checkout must be clean, including untracked files; the local tag must point
at `HEAD`. Publishing also checks that GitHub's tag resolves to the same commit.
`--dry-run` performs the local build, static-link/version checks, and packaging
without contacting GitHub. `--help` prints usage without building. Builds use a
snapshot of the committed tree, locked Cargo dependencies, and static musl linking;
neither local secrets nor ignored source files enter the package. The build cache is
persistent (`target/release-build/`), so released binaries are only relinked from the
tagged tree: dependency crates are not rebuilt unless their inputs change.
The final link uses the selected Rust toolchain's bundled `rust-lld`; `musl-gcc`
compiles C dependencies. This avoids host linker specs injecting an ELF interpreter
into an otherwise static executable.

Artifacts are retained in a fresh `target/releases/vVERSION.XXXXXX/` directory:

- `omp-client-bridge-VERSION-linux-x86_64.tar.gz`: a versioned directory with
  `omp-client-bridge`, `bridge-local`, `.env.example`, example TOML configs,
  `omp-client-bridge.service`, README, and license.
- `omp-client-bridge-linux-x86_64`: the raw static executable used for updates.
- `SHA256SUMS`: SHA-256 checksums of both assets, using those exact basenames.

The fixed repository is `KeithHanson/rust-omp-discord-bridge` and the tag is
`vVERSION`. The script creates a **draft**, uploads all three assets without
overwriting, and only then publishes it as the latest release. Any existing
release, including a draft, is refused. Failed uploads leave the draft for manual
inspection; remove an abandoned draft only after checking its state, then retry.
Never overwrite or retag a published release: commit a new `VERSION` instead.
No service is installed or restarted by the release script.

### Deploy a candidate build to the test bot

`scripts/test-candidate.sh` builds the current checkout and deploys it to
an experimental test bot, leaving the test bot running. It never touches the
running production service, never opens the live database, and never
rebinds the production control socket.

The test bot lives in its own dedicated setup, separate from the production
bot:

```
~/.config/omp-client-bridge-test/config.toml   (mode 600)
~/.config/omp-client-bridge-test/<token file>  (mode 600)
~/.local/state/omp-client-bridge-test/          (0700, persistent)
```

Create the config once (the script prints the exact minimal template if the
setup is missing), and keep the token file mode 600. The `[control] socket`,
`[runtime] database_path`, and `[omp] session_dir` in that config must all
live under the state directory: the script refuses to run otherwise, so a
candidate can never open the production database or bind the production
socket.

```bash
scripts/test-candidate.sh           # release build + deploy to the test bot
scripts/test-candidate.sh --debug   # faster debug build
scripts/test-candidate.sh --build-only
```

On a successful run the script:

1. builds the checkout into `target/candidate/<profile>/`
2. validates the test bot's config, token, and state layout
3. stops the running test bot (if any)
4. replaces the stable binary at `~/.local/state/omp-client-bridge-test/omp-client-bridge`
5. starts the test bot from that binary and leaves it running

The state directory is persistent: the test bot's database, sessions, and
`bridge.log` survive between deploys, so the test bot behaves like a small
production-like deployment of the candidate. Trigger the test bot by hand
for testing:

```bash
~/.local/state/omp-client-bridge-test/omp-client-bridge --config \
  ~/.config/omp-client-bridge-test/config.toml trigger \
  --channel <test channel id> [--silent] --prompt-file /path/to/prompt.md
```

To try the candidate against the real bot (which stops and restarts the
running service and can interrupt active turns), follow the deployment section
below instead: build into `target/release/` and install the binaries there.

### Automatic binary updates

Clean Linux x86-64 release builds check the latest GitHub release in
`KeithHanson/rust-omp-discord-bridge` every **60 seconds** by default.
Dirty builds never enable updates. Clean debug builds require
`OMP_CLIENT_BRIDGE_AUTO_UPDATE=true`. Set
`OMP_CLIENT_BRIDGE_AUTO_UPDATE=false` to opt out of release-build updates.
The optional dedicated `OMP_CLIENT_BRIDGE_UPDATE_TOKEN` authenticates GitHub requests; it is not a
client access token.

The updater requires a `vYYYY-MM-DD-N` tag, the raw
`omp-client-bridge-linux-x86_64` asset, and its matching entry in `SHA256SUMS`.
It verifies the checksum and candidate's `--version`, then runs a bounded
`check-update` preflight to validate the selected configuration, token, and OMP
probe **without migrating or otherwise modifying the live database**. Gateway
admission remains open throughout preflight. The updater then waits until turns and
message/activity deliveries are idle with gateway admission closed. Title OMP
workers are not part of the wait; an exec may cut off a title update in flight.
Continuous activity can defer an update indefinitely; updates never
interrupt a turn to meet a deadline.

New work admission is held exclusively only across the final idle recheck and
synchronous atomic executable replacement/`exec`. The replacement runs with the
same arguments, environment, and PID.
The previous binary is retained with a `.previous` suffix and restored if `exec`
fails. A later application/startup failure does **not** trigger automatic rollback;
stop the service and restore the previous executable manually in that case.

The executable's parent directory must be writable by the service account.
Containers should opt out and use image rollouts instead. Rollover briefly
disconnects both client adapters. Matrix resumes from its durable sync token;
Discord gateway events during that gap may be missed because Discord does not
backfill them. This is safe work draining, not guaranteed zero-downtime ingestion.

### Deploy release 2026-11-14-2

Use the same release tag on each bot; keep each bot's token, database, OMP
credentials, and session directory separate.

```bash
git fetch origin --tags
git checkout v2026-11-14-2
cargo test --locked --all-targets
cargo build --locked --release --bin omp-client-bridge --target-dir target/candidate
./target/candidate/release/omp-client-bridge --version
```

Existing TOML files remain compatible. OMP 18.20.0 or newer is required.
This release adds a persistent `excluded_threads` SQLite table. Keep the database
when upgrading: it contains the bot's thread exclusions as well as session history.
For containers, follow [the Docker upgrade instructions](docs/docker.md#upgrade-to-2026-11-14-2).

The GitHub release also includes a static **Linux x86-64** bundle containing
`omp-client-bridge`, `bridge-local`, example configs, and the systemd unit.
OMP must still be installed and authenticated separately. Other platforms should
build from the tag above; this bundle is not an ARM or macOS executable.

```bash
gh release download v2026-11-14-2 --repo KeithHanson/rust-omp-discord-bridge \
  --pattern 'omp-client-bridge-2026-11-14-2-linux-x86_64.tar.gz' --pattern SHA256SUMS
sha256sum --check --ignore-missing SHA256SUMS
tar -xzf omp-client-bridge-2026-11-14-2-linux-x86_64.tar.gz
cd omp-client-bridge-2026-11-14-2-linux-x86_64
./omp-client-bridge --version
```

For first installation, follow the configuration section below and adapt the
included service unit to your user, executable, configuration, and OMP paths.
For upgrades, wait for active conversations and delivery to finish, stop the
service, make a consistent database backup, and atomically replace the executable.
Do not overwrite a running executable or restart from inside an active OMP turn.
Run the candidate's `check` with the same selected config before starting the
service. Keep the previous executable/image for rollback, but older versions do
not enforce kicks; restoring an old binary weakens the exclusion policy.
Never restore an old database over newly admitted work.

Verify the running version. In a disposable authorized thread, send `@Bot kick`,
then mention it again and send `new`; neither should produce a reply or rejoin.
Repeat after a controlled restart. Do not kick a bot from a thread you want it
to keep using: there is deliberately no chat-based undo command.


## Prerequisites

Install Rust with `rustup`:

```bash
rustup toolchain install stable --profile minimal --component rustfmt,clippy
```

Install and authenticate OMP **18.20.0 or newer**, then verify `omp --version` succeeds. The bridge uses `omp --mode rpc-ui` and correlated `prompt_result` completion events; it does not use ACP.

Create a Discord application and bot with:

- Message Content Intent enabled;
- Server Members Intent enabled in Developer Portal → Bot → Privileged Gateway Intents for `discord_thread_participants` (the REST endpoint requires application-level approval even though the bridge does not subscribe to member gateway events);
- OAuth scopes `bot` and `applications.commands`;
- permissions to view channels, read message history, send messages, create public threads, send messages in threads, and use external emoji only if desired.

## Configuration

### Local `.env` setup (Linux/Unix)

For a single server, channel, and user, use the local launcher:

```bash
cp .env.example .env
chmod 600 .env
# Edit .env: token, server/channel/user IDs, and OMP working directory.
cargo build --release --bins
./target/release/bridge-local check
./target/release/bridge-local run
```

If `.env` already exists, edit it rather than copying over it. Enable Discord
Developer Mode under User Settings → Advanced, then right-click the server,
parent text channel, and your profile to copy their respective IDs. Obtain the
bot token from the application's Bot page in the Discord Developer Portal.

The launcher parses `.env` without executing shell commands or exporting its
token to OMP. It rejects group/world-readable environment files and writes
generated configuration and a mode-600 token file beneath
`~/.config/omp-client-bridge/local-env/`. Edit `.env`, not these generated files.
Use `--env-file /absolute/path/to/.env` when launching from another directory.
Blank required fields fail before starting the bridge. `OMP_MODEL` may remain
blank to retain OMP's configured default.

`check` performs a real OMP startup probe but does not authenticate to Discord.
Use `run` and mention the bot in the allowed channel to verify Discord access.
The working-directory allowlist is not a sandbox; OMP retains your user's access
and the project's approval policy. The launcher stays in the foreground.

### Direct TOML setup

```bash
mkdir -p ~/.config/omp-client-bridge
cp config.example.toml ~/.config/omp-client-bridge/config.toml
```

Edit every guild, channel, user, and path ID. Access lists may not be empty: configuration is default-deny. Each guild working directory must already exist and resolve beneath `omp.allowed_root`.

The Discord history tools require a per-call integer `days` value from 1 through `runtime.discord_history_max_days`, and may pass `limit` (1 through `runtime.discord_history_max_messages`, default 100), `before`, and `query` (see below). A request fails rather than returning partial history if it exceeds `runtime.discord_history_max_bytes` or `runtime.discord_history_timeout_seconds`, and `limit` is validated against `runtime.discord_history_max_messages`.

The running bridge watches the parent directory of `config.toml`, validates each
replacement, and atomically publishes a complete last-known-good snapshot.
`omp.model`, `omp.title_model`, `omp.thinking_level`,
`runtime.max_response_bytes`, `runtime.discord_history_max_days`, and
`runtime.turn_timeout_seconds` apply to subsequent operations without a restart.
Invalid files and changes to process-owned settings are rejected without changing
the active snapshot. Discord/Matrix identity and policy, executable and state
paths, concurrency, remaining runtime limits, and Threadwatch settings require a
controlled restart.

Store the Discord token in the dedicated file referenced by `discord.token_file`. Enter it interactively so it does not appear in shell history:

```bash
umask 077
cat > ~/.config/omp-client-bridge/discord-token
```

Paste the token, press Enter, then `Ctrl-D`. Enforce the required permissions:

```bash
chmod 600 ~/.config/omp-client-bridge/discord-token
```

The bridge rejects empty token files, files larger than 4096 bytes, tokens containing whitespace, and—on Unix—files that grant group or other access. Keep the token file outside the repository; never put the token itself in TOML or a command-line argument.

### Optional Discord adapter

Discord is optional. Omit the `[discord]` section (and its `[[discord.guilds]]`
policies) to run a Matrix-only bridge; the bridge then starts the Matrix
adapter and no Discord client. If neither `[discord]` nor `[matrix]` is
configured, the bridge boots idle with a startup warning and does not respond
to any client — configuration, database access, and OMP startup are still
validated. A bridge that omits `[discord]` also skips the Discord token check
and the Discord-derived Threadwatch title/avatar lookups.

### Matrix setup

Matrix is optional. Add `[matrix]` and one or more `[[matrix.rooms]]` policies as
shown in `config.example.toml`. Each room and user is explicitly allowlisted;
unlisted rooms, users, bot-authored events, and unsupported event types are
ignored. Rooms must already exist and the access-token user must be joined.
Set `require_mention = true` for a shared room: a room-level message then starts
an OMP conversation only when its `m.mentions` metadata names the bot. The bot's
reply and every subsequent event remain in a native Matrix thread rooted at that
mention. Each root has independent durable OMP history. Messages already inside
a native thread continue that thread without repeating the mention.

Store the Matrix access token in the protected file referenced by
`matrix.access_token_file` with mode `0600`. `matrix.session_store_path` holds the
durable `/sync` token and is created mode `0600`; preserve it across restarts to
avoid replaying room history. The first sync establishes the starting token and
does not admit old messages.

If the homeserver uses a private or self-signed CA, add `matrix.ca_file` pointing
at a PEM certificate bundle (one or more PEM-encoded certificates); the bridge
validates it at startup and adds those roots to its TLS connections. Omit
`matrix.ca_file` to trust the operating system's standard roots.

Matrix commands are `!status`, `!models`, `!model provider/model`, `!stop`, and
`!new`. Ordinary messages enqueue OMP turns. Approval and prompt requests must be
answered using a Matrix reply to the request event. Media is size-limited by
`runtime.max_attachment_bytes`; unencrypted rooms only are supported.

### Integrated Threadwatch reporting

The optional `[threadwatch]` table runs bidirectional reporting inside the bridge process. It reads the bridge's configured SQLite database and OMP session directory, sends sanitized records and heartbeats through a durable queue, and polls for operator chat commands addressed to this bridge:

```toml
[threadwatch]
server_url = "http://192.168.192.183:8787"
ingest_token_file = "~/.config/omp-client-bridge/threadwatch-ingest-token"
bot_id = "hephaestus"
bot_name = "Hephaestus"
data_dir = "~/.local/state/threadwatch-collector"
collect_interval_ms = 2000
heartbeat_interval_ms = 10000
```

`server_url` must be a plain HTTP origin. `bot_id` is a stable ASCII identifier; never reuse one for a different bridge. The ingestion token file follows the same protected-file rules as the Discord token and must contain at least 32 non-whitespace characters. It authenticates both reporting and command polling; browser operators use a separate Threadwatch control token. Accepted commands enter the same durable turn queue as authorized human Discord messages, including interruption and queue-limit semantics. `check` validates this configuration and credential without contacting Threadwatch. Reporting and command-polling outages are logged and retried without taking Discord offline.

For migration from a standalone Threadwatch collector:

1. Preserve its collector state directory, bot ID, and shared ingestion token.
2. Stop and disable `threadwatch-collector` before starting an integrated reporter; never let both own the same state.
3. Set `threadwatch.data_dir` to that existing state directory. This preserves checkpoints, pending batches, and stable delivery IDs.
4. Give the bridge's startup identity read access to the ingestion token. With Infisical, grant the bridge identity only the required Threadwatch token and render it as a mode-600 runtime file.
5. Start or roll over the bridge using the normal idle-safe procedure. Verify a fresh ready heartbeat and zero queued batches before deleting the retired collector unit/configuration.

Rollback reverses configuration, not data: stop the bridge reporter, restore the standalone collector against the same authoritative state directory, and never restore a stale queue snapshot. The bridge's existing Discord token supplies optional read-only title/avatar lookup; no separate collector Discord credential or bridge JSON file is used.

### Local control socket for external triggers

The optional `[control]` section enables a private Unix socket that lets a local
automation start a new OMP session in a configured channel — headline, thread,
session, turn, and a synchronous wait for the turn to finish — without a Discord
mention. The socket is enabled by default at
`~/.local/state/omp-discord-bridge/control.sock`; set `socket = ""` to disable it
or give an absolute path. The parent directory must exist and be mode `0700`, and
the socket is removed from the filesystem on clean shutdown.

```bash
# start a session (prompt from stdin) and wait up to 2h for the turn
omp-client-bridge --config ~/.config/omp-client-bridge/config.toml trigger \
  --channel 123456789012345678 <<< "Summarize the current state of the project"

# or from a file / a flag, with a shorter wait
omp-client-bridge trigger --channel 123456789012345678 --prompt-file /tmp/prompt.md --timeout 3600

# unattended session: no thread, headline, or prompt post
omp-client-bridge trigger --channel 123456789012345678 --prompt-file /tmp/prompt.md --silent
```

`--timeout` bounds the synchronous wait (default 7200s, max 7200s); a timed-out
turn keeps running and the command exits non-zero while printing the thread id.
`--silent` drops the thread, headline, prompt post, activity cards, and idle-presence
engagement; the AI posts results through its send-message host tools. The session is
identity-bearing only in the durable store (synthetic thread/message id), thread-based
host tools report "silent session has no thread access" except the tools that target the
parent channel or an explicit bot-created thread, and approvals/prompts are
auto-declined/cancelled — never answered by an unattended session. The CLI prints the
turn id (not a thread id) on success.
The CLI prints the turn's response to stdout and the thread id to stderr, exiting
non-zero on failure. The channel headline deliberately keeps only a short
preview of the prompt; the full prompt is posted as the first message(s) in the
thread — chunked at `runtime.discord_message_limit` — so humans reading the
thread see everything the session was asked to do. Concurrent triggers are
bounded and the trigger flow uses the same guild allowlist as gateway messages:
the `--channel` must be in an allowlisted `[[discord.guilds]]` policy. Triggers
never bypass admission, consent, or identity checks — they are just another
admitted client. Disabled, an unreachable or stale socket fails the CLI
immediately with a clear message; the daemon stays up with the socket unavailable
if the binding fails at startup.

## Validate and run
The bridge launches the configured OMP executable and uses its normal authentication sources, including `~/.omp/agent/agent.db`, OMP `.env` files, and environment variables inherited from the bridge process. Leave `omp.model` unset to use OMP's configured default. If set, use an exact provider/model ID shown by `omp models`; `openai-codex` subscription authentication is separate from the API-key-based `openai` provider.


The check command validates configuration and SQLite access, loads the protected token file, and performs a real OMP RPC startup/clean-shutdown probe without sending a model prompt:

```bash
cargo run -- --config ~/.config/omp-client-bridge/config.toml check
```

Start the gateway:

```bash
RUST_LOG=info cargo run --release -- \
  --config ~/.config/omp-client-bridge/config.toml run
```

`run` is the default subcommand and may be omitted. Use a service manager for unattended operation.

### Boot service on this workstation

`omp-client-bridge.service` is configured for user `hephaestus` and this checkout.
Its installed copy is `/etc/systemd/system/omp-client-bridge.service`, enabled
for boot without requiring a login. It runs as the regular user, reads
`~/.config/omp-client-bridge/config.toml`, and restarts after failures.
It uses the release binary in this checkout; keep that path in place.
The service does not read the repository's `.env` launcher configuration.

```bash
systemctl status omp-client-bridge
journalctl -u omp-client-bridge -f
sudo systemctl restart omp-client-bridge
sudo systemctl disable --now omp-client-bridge
```

After changing a restart-required TOML setting or rebuilding the binary, restart
the service. Hot-reloadable settings are listed in the configuration section
above. After editing the unit, reinstall it with `sudo install -m 644
omp-client-bridge.service /etc/systemd/system/omp-client-bridge.service`, run
`sudo systemctl daemon-reload`, then restart. Do not launch a second bridge
manually against the same database.

When this service carries your current conversation, build a candidate separately
so the running release stays untouched:

```bash
cargo build --locked --release --bins --target-dir target/activity-release
```

Wait for all activity messages to finalize and for all active turns to finish before
deploying from a local terminal. A streamed final answer can arrive before its turn
has settled. Stopping the service during a turn interrupts its OMP process;
recovery marks that turn uncertain rather than replaying it.

```bash
sudo systemctl stop omp-client-bridge
install -m 755 target/activity-release/release/omp-client-bridge target/release/
install -m 755 target/activity-release/release/bridge-local target/release/
sudo systemctl start omp-client-bridge
```

### Scheduled improvement reviews

The separate `omp-session-review.timer` runs a proposal-only session review every
eight hours, without connecting to Discord or restarting the bridge. Empty windows
exit without a model call. Reports and suggested instruction/documentation changes
remain local under `~/docs/session-reviews/`; nothing is applied automatically.
See [scheduled session review](docs/session-review.md) for installation, privacy
limits, coverage, and operating commands.

## Docker

`Dockerfile` builds the bridge with Rust 1.99.1 and installs the checksum-verified OMP 18.20.0 binary. `compose.yaml` runs it as a non-root host UID/GID with bind-mounted configuration, durable data, and workspace directories:

```bash
export HOST_UID="$(id -u)" HOST_GID="$(id -g)"
mkdir -p container/config container/data
cp config.container.example.toml container/config/config.toml
# Add container/config/discord-token with mode 600, then edit config.toml.
docker compose build bridge
docker compose run --rm bridge check
docker compose up -d bridge
```

The default mounts are `./container/config:/config:ro`, `./container/data:/data`, and the repository root at `/workspace`. Set `BRIDGE_CONFIG_DIR`, `BRIDGE_DATA_DIR`, and `OMP_WORKSPACE_DIR` to use other local paths. OMP authentication persists below `/data/.omp`. See [`docs/docker.md`](docs/docker.md) for permissions, authentication, validation, backup, and upgrade procedures.

## Discord workflow

1. In an allowed parent channel, mention the bot and include a prompt.
2. The bot creates a thread and starts the prompt when a concurrency slot is available.
3. Continue sending messages in that thread without mentioning the bot. A newer message immediately requests interruption with OMP's native `abort_and_prompt`, then runs in the same live process and conversation.
4. When the OMP project configuration requires approval for a write or executable action, an authorized user chooses **Approve once** or **Deny**. Requests expire after five minutes; interruption also expires the old request immediately.
5. OMP forms appear field by field in Discord. Answer using the prompt controls rather than a new chat message: ordinary messages still interrupt the current turn. Checkbox forms toggle choices one at a time until **Done selecting**. OMP validates the returned fields and assembles the final form data; tool-approval buttons retain their separate one-shot authorization policy.

Choices use paginated dropdowns (25 options per page). Text fields open a modal;
use **Submit** to send the draft, or append further chunks for long answers.
Long context, option text, and initial drafts are attached without truncation.
Only authorized non-bot users in the request's thread can answer. Cancelled,
answered, interrupted, and expired controls cannot be reused. Questions default
to a five-minute wait; OMP may supply its own timeout, subject to the bridge's
six-minute UI-service deadline. Secret-input requests are refused.

### Multiple bridge bots in one thread

Mention another bridge bot inside an existing thread to have it join and establish
its own OMP session there. A bare mention joins without starting a model turn.
The thread must belong to an allowed parent channel in a configured guild, and
Discord must grant the bot access. Joining does not bypass private-thread
membership or archived-thread restrictions; see Discord's
[Join Thread API](https://docs.discord.com/developers/resources/channel#join-thread).
Joining does not import the thread's previous conversation into OMP.

There is no peer-bot ID configuration. Real bot accounts can initiate work only
when their message directly addresses this bridge with an explicit `<@BOT_ID>`
mention. Self-messages, webhooks, implicit reply pings, and unmentioned bot chatter
are ignored. Peer prompts identify the sending bot by ID, display name (guild
nickname, then global display name, then username), and username, and explain how
to address it. Names are untrusted labels; use the explicit ID mention to reply.
Humans can also address one bot explicitly; other joined bridges ignore messages
directed solely at that other bot. Unaddressed authorized human messages are
handled by each joined bridge.
Assistant replies can mention other bot accounts, verified through Discord;
human, role, and everyone notifications remain suppressed. Activity messages,
acknowledgements, errors, and approval notices never activate another bot.

Each bridge accepts at most **eight bot turns per thread** between new authorized
human messages handled by that bridge. The counter survives daemon restarts and
is updated atomically with admission. Duplicate deliveries and replayed older
human messages do not replenish the budget. At the limit, an authorized human
must speak again before
bot exchanges can resume. Bot messages cannot invoke `status`, `models`, `model`, `stop`, `new`, `fork`, or `kick`,
or approve tool calls, even if a bot ID appears in the human-user allowlist.

Any bot with access to an allowed channel can request OMP work by mentioning this
bridge. Those requests use the same workspace access and tool approval policy as
other prompts: this is **not** a sandbox or a guarantee of human approval for every
action. Restrict channel access accordingly.

Run each bridge with its own Discord bot token, SQLite database, and OMP session
directory. Both bridges need this version; never point two instances at the same
database. Their OMP conversations remain separate and communicate through the
explicitly addressed Discord messages.

Verification includes paired bridge HTTP fixtures for exchange, deduplication,
the cutoff, and targeted human reset; a live Discord check exercised thread lookup,
join/adoption with a temporary database, and verified-bot mention delivery.
Discord's actual response excluded suppressed mentions and included enabled bot
mentions. A live conversation across two distinct bot accounts still needs checking
after deploying both instances; only one account was available for these checks.

### Turn delivery and interruption

Interruption is cooperative: a running tool may need time to stop, and completed
file changes or external actions are not rolled back. Rapid messages are retained
in admission order, not combined or silently replaced. The bridge allows one active
prompt plus one pending interrupt command; further messages are dispatched as soon
as an earlier prompt resolves, without waiting for natural turn completion.
There is a hard limit of 64 queued/running messages per thread; excess messages are
explicitly rejected, while duplicate Discord deliveries remain harmless.

Each completed assistant message is sent immediately, including commentary before
tool calls, rather than waiting for the whole turn to finish. This is message-level
delivery, not token-by-token editing. Long messages are split for Discord.
A bounded, ordered delivery worker keeps Discord requests off the RPC loop so
they do not block interruption. Failed or ambiguous sends are not automatically
retried; a failed message does not suppress later independent messages.

Already-posted messages remain visible if their turn is interrupted. Unfinished
assistant text stays in SQLite rather than being posted as a finished answer.
Full turn output is retained in SQLite but is not sent again at completion.
Interruption notices share the delivery queue with assistant messages. The live
activity message remains visible throughout. Messages arriving during final
delivery are picked up by the next run.
The `interrupted_by_turn_id` database column records which message requested each
interruption; the column is added automatically when opening an existing database.

The bridge does not override OMP's approval mode, remove tools, or sandbox an approved call. OMP loads the project configuration from the configured working directory, including `tools.approvalMode`. When that policy asks for approval, the bridge translates OMP's one-shot request into Discord buttons. Persistent session-wide approval is intentionally unavailable through Discord.

OMP can call `discord_channel_history` to read messages from the allowed parent channel that created the session. The tool accepts `days` (required), `limit` (default 100), `before` (a message snowflake string), and `query` (a non-empty string), and returns chronological JSON containing message text, author metadata, embeds, and attachment metadata, and never exposes the Discord token. Discord history is untrusted input. Requests outside the configured day window or resource limits fail explicitly; history is never silently truncated.

Each call returns a page of up to `limit` messages (chronological, oldest first) from the requested window, newest first as it is collected internally. The page is bounded by the byte limit, and the returned document declares `page_has_more` and a `next_before` cursor (the oldest message ID in the page). Pass `before` (the `next_before` value from a previous result) to read the page strictly older than it; pass `query` to filter to messages whose content or author name contains the string (case-insensitive). `query` is applied before `limit`, so the page contains the newest `limit` matching messages. To read all of the window, page with the cursor until `page_has_more` is false.

OMP can call `discord_thread_history` with `{"thread_id":"123456789012345678","days":7}` to read a particular thread. Both arguments are required: `thread_id` must be a nonzero decimal u64 **string**, not a JSON number, and `days` must be an integer within the configured window. Optional `limit`, `before`, and `query` arguments are accepted; extra arguments are rejected. Discord channel metadata must identify the target as a thread in the current session's guild in the session's parent channel; other guilds, other parents, and non-thread channels are rejected. The target does not need its own bridge session. Results use the same chronological JSON, pagination, and resource limits as parent-channel history; inaccessible threads and Discord API errors fail explicitly.

OMP can call `discord_search` with `{"query":"plan"}` (or `{"query":"plan","thread_id":"123456789012345678"}`) to search messages with Discord's native server-wide search across this session's parent channel (or an explicit thread). `query` is required (a non-empty string up to 1024 characters); `thread_id` is optional (a message-snowflake string, never a JSON number); `limit` is optional (default 25, max 25 — Discord's own page cap); `before` is optional (a message snowflake string). The thread target must be a thread in the current session's guild in the session's parent channel; the target does not need its own bridge session. The result is chronological JSON (oldest first) with `total_results` (may be inaccurate — Discord can return fewer matches than the requested limit), `returned_count`, and `next_before` (the oldest message ID in the page). Pass `before` = `next_before` to page strictly older; an empty page means the scope is exhausted. `discord_search` does not bound days and does not return non-matching messages — use the history tools for that. If the guild search index is not ready, the tool fails explicitly with the retry time; no partial results are returned.

OMP can call `discord_thread_participants` without arguments to list members of
the current managed thread, including display names, usernames, bot flags, IDs,
and explicit mentions. This is thread membership, not online presence or proof
that a member has read the conversation. Names are untrusted labels, not
authorization. The tool cannot inspect arbitrary threads and fails explicitly
on API or resource-limit errors rather than silently returning a partial roster.
Participant lookup shares `discord_history_timeout_seconds` and
`discord_history_max_bytes`; `discord_history_max_messages` also caps the member
count.
Discord's [List Thread Members endpoint](https://docs.discord.com/developers/resources/channel#list-thread-members)
requires the application's Server Members privileged intent. A `403 Missing Access`
can indicate that this toggle is disabled or that the bot lacks thread access.
The tool reports the underlying Discord error; it never substitutes message
authors for actual thread membership.

OMP can call `discord_upload_file` with `{"path":"report.pdf","caption":"Report"}`
to attach one local file to the current managed thread. `caption` is optional;
mentions are disabled. Relative paths resolve against the session working
directory, and resolved files must stay within `omp.allowed_root`. Only regular
files are accepted, with reads bounded by `runtime.max_attachment_bytes`
(25,000,000 bytes by default). Discord can impose a lower limit.
Uploads share `runtime.discord_history_timeout_seconds`. Opened-file containment
checks require Linux `/proc/self/fd`, including in containers.
The result contains the posted message and attachment URLs. Upload only files authorized for
sharing; the allowed root is a file-access boundary, not permission to disclose its contents.
Interrupted or timed-out uploads may already be visible: inspect the thread
before retrying rather than creating duplicate attachments.
The file can target the parent channel with `{"path":"report.pdf","target":"channel"}`,
or an explicit bot-created thread with `{"path":"report.pdf","target":"thread","thread_id":"12345"}`;
silent sessions default to the channel. The target thread must be in the session's
parent channel. These channel/thread target options are available to `--silent` sessions only;
in normal sessions the AI uploads to the session's current thread.

OMP can call `discord_send_message_channel` with `{"text":"..."}` to post a message
to the parent Discord channel that authorized the session. Mentions are disabled.
This is the primary "publish the result" tool for `--silent` sessions: a silent
trigger creates no thread, and the AI posts results here. It is available to silent
sessions only — normal sessions coordinate the output through the bridge, and the AI
has no channel-target posting tools. The result includes the posted message ID, which
`discord_convert_message_to_thread` takes as its input for single-message posts — a
rendered multi-part post returns the part counts instead. Posting only authorized content: the tool never
bypasses the fact that the channel is public to the session's guild.
`text` supports the same Markdown-with-tables rendering as any assistant reply:
prose as text parts, tables as mention-suppressed PNG attachments. A table that
cannot be rendered fails the tool instead of posting an unrendered table.

OMP can call `discord_convert_message_to_thread` with
`{"message_id":"123456789012345678","name":"Screenshot report"}` to turn a message in the
parent channel into a thread and get back the new thread ID. `name` is optional
(default "Bot thread", ≤100 characters). The message must be one the bot posted
in this channel — the tools do not validate sender identity, so only thread your own
messages. The new thread is created in the parent channel where the message lives.
Silent sessions only — normal sessions do not get this tool.

OMP can call `discord_send_message_thread` with `{"text":"..."}` to post a message
to the current managed thread. Mentions are disabled. `text` supports Markdown
with tables rendered to PNG attachments like any assistant reply. It also accepts an optional
`thread_id` (the ID returned by `discord_convert_message_to_thread`) for bot-created
threads — the only thread-targeted send available to silent sessions. Both
arguments are validated (nonzero decimal string); an explicit thread must be in
the session's parent channel. Silent sessions only — normal sessions do not get this tool.

Thread titles are reviewed approximately once a minute while the queue is not
completed. A separate, tool-free OMP call reads bounded recent conversation
context and infers a concise topic and status: `🛠️` working, `🧠` thinking,
`⏳` waiting, or `⚠️` blocked. New threads begin with `🛠️` and the opening
message's topic. There is no model-callable rename tool.

Thread-title change notices are ignored on input, even when attributed to an
allowed user or mentioning the bot. Renaming a thread does not start or interrupt
a model turn; ordinary messages and replies retain their existing routing.

Completion requires no active run and no running or queued turn. A stopped thread
with queued work is not idle; failed or aborted turns with no remaining work are
idle. Thus `✅` means the queue is idle, not that every task succeeded.
Discord permissions and rename rate limits apply. Update failures are logged
without blocking turns. The bot must own the thread or have Manage Threads permission.

Titles use only the status emoji and topic; detailed activity stays in the stationary
card. Completion sets `✅` on the latest topic and stops periodic inference.
A new turn reopens review. The reviewer cannot override the queue-idle completion
rule. The earlier `[OMP: <phase>]` prefix is removed on the next title update.

Review and Discord requests run independently of message delivery. Discord
rate-limit deadlines are honored before rereading the session and generating
another title; an old generated title is never replayed after a rate-limit wait.
Unchanged names do not trigger a rename. New work supersedes a pending idle
update. The visible title can lag while Discord limits renames.

Set optional `omp.title_model` to choose a separate authenticated model for title
review. Otherwise it uses `omp.model`, or OMP's configured default. Reviews consume
model quota; they are serialized and bounded. Review calls are ephemeral, have
no tools, do not resume or write the working session, and do not receive the
Discord token. Only recent visible user/assistant context is summarized, not
private thinking or tool payloads. Titles are public Discord metadata: do not
treat inferred summaries as a secret-storage boundary.

Thread controls must be the complete message:

- `status` — show session, working directory, queue, uncertain-turn state, and OpenAI/Codex provider quota usage with reset times;
- `models` (or `model`) — list available provider/model pairs and this thread's model override;
- `model provider/model` — select an exact entry from that list for this thread;
- `model default` — clear this thread's override;
- `model default provider/model` — set and immediately publish the bridge-wide
  default model in the loaded `config.toml` (operates on the shared config, so
  changes also affect other threads' future turns and new sessions; this command
  does not change the session's own override). Requires an idle session;
- `stop` — stop the thread and cancel its active turn;
- `new` — after the active turn stops, discard queued turns and start a fresh OMP session;
- `fork` — fork this thread's OMP session into a new session file and wire it up
  in a new sibling thread in the same channel: the new thread is created with
  the link to this thread as its first message, and the forked session resumes
  from the forked file from then on. The origin thread is left untouched.
  Requires an idle thread with a saved session; otherwise the fork is refused;
- `@Bot kick` — an authorized human mentions the specific bot and sends `kick`
  (or `/kick`) as the rest of the message. The bridge permanently excludes itself
  from this thread, cancels active work, discards queued work, and leaves without
  posting a farewell. This also works before the bot has adopted the thread.

Exclusions survive restarts. Human/peer mentions, `new`, and re-adding the bot to
the Discord thread do not clear them. There is no chat command to undo a kick.
Other bots and other threads are unaffected; each bot must run this bridge version
to honor its own exclusion. Messages, uploads, approvals, forms, activity edits,
and title updates are blocked after exclusion commits. HTTP requests already in
flight finish before that commit; a kick cannot retract something Discord already
received. A failed Discord leave does not undo local exclusion.

Discord's native member-removal event also persists exclusion when the bridge
receives an event removing its own user. Removal while offline may not deliver
that event: use the explicit command while connected for durable enforcement.
Native removal is not a Discord-level ban; persistence belongs to this bridge's
SQLite database. Keep that database when restarting or migrating the bot.

Model changes require an idle thread with no queued or running turns. They retain
conversation history and apply on the next turn; they never interrupt active work.
The override survives bridge restarts and `new`, and does not change other threads,
the global OMP configuration, or the title-review model. Clearing the override
restores normal bridge/OMP model selection, including saved-session selection when
no bridge model is configured. Commands also accept a leading `/` as ordinary text;
these are not registered Discord slash commands. Only authorized humans may use them.

`status` queries the configured OMP executable's `usage --json --provider openai-codex`
interface without interrupting the conversation or making a model call. It shows
weekly and any other reported quota windows for each authenticated Codex account,
not this thread's token spending. Accounts are numbered without exposing emails,
account IDs, or organization metadata. Discord renders reset timestamps in your
local timezone, with a relative countdown and the snapshot's reported update age.
Missing usage/reset data is explicitly unavailable, never estimated as zero.
The query has a 20-second deadline and a 1 MiB output limit; failures leave the
ordinary session/queue status available. Provider caching may affect freshness.

An unexpected process or protocol loss after prompt dispatch is recorded as uncertain, even if its acknowledgement was lost. Neither the original prompt nor a replacement with an unresolved outcome is automatically replayed. Inspect the working tree and OMP session before manually retrying it.

## Development checks

```bash
cargo fmt -- --check
cargo test --all-targets
cargo clippy --all-targets --all-features -- -D warnings
cargo build --locked
cargo run -- --version
cargo run -- --help
```

`Cargo.lock` belongs in version control because this repository builds an application. Runtime secrets, SQLite state, logs, and Rust build output are ignored by Git.

See `AGENTS.md` for engineering invariants and `docs/omp-rpc.md` for the transport contract.
