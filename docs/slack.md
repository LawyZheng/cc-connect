# Slack Setup Guide

This guide walks you through connecting **cc-connect** to Slack, so you can chat with your local Claude Code via a Slack bot.

## Prerequisites

- A Slack workspace account (with permission to create apps)
- A machine that can run cc-connect (no public IP needed)
- Claude Code installed and configured

> 💡 **Advantage**: Uses Socket Mode (WebSocket) — no public IP, no domain, no reverse proxy needed.

---

## Step 1: Create a Slack App

### 1.1 Open the Slack API Console

Go to [Slack API](https://api.slack.com/apps) and sign in with your Slack account.

### 1.2 Create a New App

1. Click "Create New App"
2. Select "From scratch"
3. Fill in the app details:

| Field | Suggested Value |
|-------|----------------|
| App Name | `cc-connect` |
| Development Slack Workspace | Select your workspace |

4. Click "Create App"

---

## Step 2: Configure Bot User

### 2.1 Go to App Home

In the left sidebar, click "App Home".

### 2.2 Set Bot Info

1. Click "Edit" to configure the bot display name
2. Fill in:

| Field | Suggested Value |
|-------|----------------|
| Display Name (Bot Name) | `cc-connect` |
| Default Username | `cc_connect` |

### 2.3 Always Show Bot Online

Toggle on "Always Show My Bot as Online".

---

## Step 3: Configure Permissions (OAuth Scopes)

### 3.1 Go to OAuth & Permissions

In the left sidebar, click "OAuth & Permissions".

### 3.2 Add Bot Token Scopes

Under "Scopes" → "Bot Token Scopes", add:

| Scope | Purpose |
|-------|---------|
| `app_mentions:read` | Read @mention messages |
| `chat:write` | Send messages |
| `im:history` | Read DM history |
| `im:read` | Read DM list |
| `im:write` | Send DMs |
| `channels:history` | Read channel messages (optional) |
| `groups:history` | Read private channel messages (optional) |
| `users:read` | Get user info |

---

## Step 4: Enable Socket Mode

### 4.1 Go to Socket Mode Settings

In the left sidebar, click "Socket Mode".

### 4.2 Enable Socket Mode

1. Toggle on "Enable Socket Mode"
2. Click "Generate Token and Enter Socket Mode"

### 4.3 Generate App-Level Token

1. Enter a token name (e.g. `cc-connect-socket-token`)
2. Add the following scope:
   - `connections:write` — establish WebSocket connections
3. Click "Generate"

### 4.4 Save the Token

The system will generate an App-Level Token (format: `xapp-xxxxxxx...`). Save it immediately.

> ⚠️ The token is only shown once — copy it now!

---

## Step 5: Configure Event Subscriptions

### 5.1 Go to Event Subscriptions

In the left sidebar, click "Event Subscriptions".

### 5.2 Enable Events

1. Toggle on "Enable Events"
2. Since we're using Socket Mode, no Request URL is needed

### 5.3 Subscribe to Bot Events

Under "Subscribe to bot events", add:

| Event | Purpose |
|-------|---------|
| `app_mention` | Triggered when the bot is @mentioned |
| `message.im` | Triggered when a DM is received |

### 5.4 Save Changes

Click "Save Changes".

---

## Step 6: Install App to Workspace

### 6.1 Install the App

In the left sidebar, click "Install App" → "Install to Workspace".

### 6.2 Authorize

Review the permissions and click "Allow".

### 6.3 Get the Bot Token

After installation, you'll see:

```
Bot User OAuth Token: xoxb-xxxxxxx...
```

> ⚠️ Save this token — you'll need it for configuration.

---

## Step 7: Configure cc-connect

Add both tokens to your `config.toml`:

```toml
[[projects]]
name = "my-project"

[projects.agent]
type = "claudecode"

[projects.agent.options]
work_dir = "/path/to/your/project"
mode = "default"

[[projects.platforms]]
type = "slack"

[projects.platforms.options]
bot_token = "xoxb-xxxxxxx..."
app_token = "xapp-xxxxxxx..."
```

### Token Reference

| Token | Prefix | Purpose |
|-------|--------|---------|
| Bot Token | `xoxb-` | Bot API authentication |
| App Token | `xapp-` | Socket Mode connection |

---

## Step 8: Start cc-connect

### 8.1 Launch

```bash
cc-connect
# Or specify a config file
cc-connect -config /path/to/config.toml
```

### 8.2 Verify Connection

You should see logs like:

```
level=INFO msg="slack: connected"
level=INFO msg="platform started" project=my-project platform=slack
level=INFO msg="cc-connect is running" projects=1
```

---

## Step 9: Start Chatting

### 9.1 Direct Message

1. Search for your bot name in Slack
2. Open a DM conversation
3. Send a message

### 9.2 Channel Usage

1. Add the bot to a channel (`/invite @cc_connect`)
2. @mention the bot: `@cc_connect help me analyze the code`
3. The bot will respond

---

## Usage Example

```
User: @cc_connect Help me analyze the current project structure

cc-connect: 🤔 Thinking...
cc-connect: 🔧 Tool: Bash(ls -la)
cc-connect: Here's the project structure...
```

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                       Slack Cloud                            │
│                                                              │
│   User Message ──→ Slack API ──→ Socket Mode Gateway         │
│                                       │                      │
└───────────────────────────────────────┼──────────────────────┘
                                        │
                                        │ WebSocket (no public IP needed)
                                        ▼
┌─────────────────────────────────────────────────────────────┐
│                    Your Local Machine                         │
│                                                              │
│   cc-connect ◄──► Claude Code CLI ◄──► Your Project Code    │
│                                                              │
└─────────────────────────────────────────────────────────────┘
```

---

## Socket Mode vs Webhook

| Feature | Socket Mode | Webhook |
|---------|-------------|---------|
| Public IP | ❌ Not needed | ✅ Required |
| Domain | ❌ Not needed | ✅ Required |
| HTTPS cert | ❌ Not needed | ✅ Required |
| Reverse proxy | ❌ Not needed | ✅ Required |
| Connection | WebSocket | HTTP callback |
| Complexity | Simple | More complex |
| Best for | Local dev, private network | Production |

---

## FAQ

### Q: Socket Mode connection fails?

Check the following:
1. Is the App Token correct? (starts with `xapp-`)
2. Does the App Token have `connections:write` scope?
3. Is Socket Mode enabled in the app settings?

### Q: Bot doesn't respond to messages?

Check the following:
1. Is the Bot Token correct? (starts with `xoxb-`)
2. Are event subscriptions configured correctly?
3. Are the required scopes added?

### Q: Changes to permissions don't take effect?

**⚠️ Important**: After modifying scopes or events, you must reinstall the app!

1. Go to "Install App"
2. Click "Reinstall to Workspace"

### Q: Bot doesn't respond in DMs?

Make sure you've subscribed to the `message.im` event.

### Q: Bot doesn't respond in channels?

Make sure:
1. You've subscribed to the `app_mention` event
2. The bot has been added to the channel
3. You @mentioned the bot in your message

---

## References

- [Slack API Documentation](https://api.slack.com/)
- [Slack App Building Guide](https://api.slack.com/start/building)
- [Socket Mode Documentation](https://api.slack.com/apis/connections/socket)
- [Bot Token Scopes](https://api.slack.com/scopes)
- [Event Types](https://api.slack.com/events)

---

## See Also

- [Feishu Setup](./feishu.md)
- [DingTalk Setup](./dingtalk.md)
- [Weibo Setup](./weibo.md)
- [Telegram Setup](./telegram.md)
- [Discord Setup](./discord.md)
- [Back to README](../README.md)

## Delegate strict channel mentions

In strict mode, optionally set `strict_bot_user` to pin the bot user ID
returned by Slack authentication. `mention_guest_senders` lists exact
non-owner Slack user IDs. `mention_sender_app` names one distinct Slack
app ID. The existing channel policy still applies. Include guest user IDs
and the sending app ID in `allow_from` when that list is restrictive.

Delegated senders can explicitly mention the bot in an eligible channel
or thread. These mentions use the text-only responder below, even with
`thread_follow = false`. Configure its database, exact model, and one
inference transport. Without a configured responder, delegated mentions
receive no reply. The owner keeps the existing strict DM and mention
routes. Delegated mentions carry verified sender attribution, use no
conversation retrieval or owner tools, and accept no attachments or
commands. Ordinary composer rich-text blocks can accompany the plain-text
event, but the responder uses only the event's text. Interactive blocks are
rejected. Delegated mentions do not follow or unfollow threads. For the opt-in OrcaBot responder described below, delegated mentions use the dedicated shared Bot chat pool and its existing tools. App mentions are
limited to one accepted mention per thread in two hours, including
across restart.

The receiving installation needs access to Slack user, conversation,
and bot identity metadata for the configured senders. App callbacks
must identify both the sending app and bot, and Slack's metadata must
bind those IDs to the same-team bot user on the callback. Confirm that
the installed app can perform the required lookups before enabling
delegated app mentions.


## Follow Slack threads in strict mode

Thread follow is off by default. Enable it only for a strict Slack app with the
owner as the sole entry in `mention_senders`. Merge the
[thread follow manifest overlay](slack-thread-follow-manifest-overlay.json)
into that app's manifest to receive `message.channels` and `message.groups`.
The base manifest remains suitable for legacy ingress.

Add the options below to the Slack platform options alongside the strict app,
team, DM, owner and mention policy. The database must be in a pre-existing
private directory. Use a separate file per platform instance.

```toml
thread_follow = true
thread_follow_database = "/absolute/private/path/slack-follow.db"
thread_follow_model = "local-text-model"
thread_follow_model_url = "http://127.0.0.1:12345/v1"
```

The responder calls a numeric loopback OpenAI-compatible chat-completion URL
with text messages, an output budget, and no tools. It expects one completed
assistant choice containing a JSON object with `action` and `text`. No API
credential is forwarded to this endpoint.

An installation with a pinned Hermes workspace can instead use an explicitly
selected named provider. Omit `thread_follow_model_url` and set all the
following options. Use the interpreter belonging to the selected workspace and
profile, and pin the provider's exact completion base URL and model.

```toml
thread_follow_model = "exact-model-id"
thread_follow_hermes_provider = "custom:approved-provider"
thread_follow_hermes_python = "/absolute/path/to/python"
thread_follow_hermes_workspace = "/absolute/path/to/pinned/hermes/workspace"
thread_follow_hermes_profile = "/absolute/path/to/approved/profile"
thread_follow_hermes_base_url = "http://127.0.0.1:12345/v1"
```

The helper verifies the resolved URL and model before making a request and
requires the response to identify that model. It takes a minimal subprocess environment and disables environment proxies,
redirects, retries and dotenv access. The two transports are mutually
exclusive. Verify the intended profile, provider, and model before activating
a real workspace.

### Existing Orca Bot tools for shared replies

For standard-mode OrcaBot, configure a shared chat pool with the existing
strict policy and private follow database. To evaluate ordinary automated
replies, pair the pool with a text responder. Set `thread_follow_model` and
choose either `thread_follow_model_url` for a numeric loopback completion
endpoint or the pinned `thread_follow_hermes_*` provider options above.
The text responder handles ordinary automated replies only when paired
with a pool. Human shared requests and authorized delegated mentions
continue to use the pool.

```toml
thread_follow = true
thread_follow_database = "/absolute/private/path/slack-follow.db"
thread_follow_bot_chats = [
    "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
    "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
]
```

Provide 1 to 32 distinct existing open non-Home chats of the configured Bot.
Dedicate them to the shared internal Slack audience and verify their effective
runtime, model and tools before use. The pool covers all eligible internal
channels under the existing policy, including newly eligible channels. Slack
Connect channels and channels with unverified sharing metadata are excluded.

Each usable chat runs one native request at a time. Independent roots can use
any free chat, even within one channel. Requests wait when all usable slots
are busy. A slot with an uncertain prior turn stays fenced until its own
execution can be reconciled. Later work for the same root cannot bypass that
guard on another chat. Other roots can use free slots. Slack keeps FIFO order
within each root, and owner mentions and Home DMs follow their existing
routes outside the pool.

A pooled chat retains native conversation history across eligible channels.
Use this mode only when the readers of all eligible channels can share that
context. Keep private owner conversations in Home or other chats outside
the pool.

Shared requests can include up to three confirmed question-and-answer pairs
from the same Slack thread, including the visibly posted seed. Current text
gets priority within the 24 KiB encoded prompt budget. An oversized encoded
request gets a notice in the originating thread. Transient final-read failures
get bounded retries. After an uncertain send or cancelled wait, later requests
on that chat reconcile the original request before another submission. A
proven refusal before native submission clears the guard. Missing receipts
and fences that leave prior execution unproved keep the chat held. This
pending-request guard lives in the running process.

The Bot receives the verified requester and source separately from the quoted
message. The adapter uses the selected chat's existing Bot tools and soft
rules. It asks the Bot to open a native Needs you Item before sensitive reads
or writes and return a waiting notice for the original thread. Ordinary
permitted actions can complete in the same turn. The adapter publishes only
the journal-proved initial answer. Owner approval, actual tool execution and
continued operation of the configured chat require live qualification.
Deferred Slack delivery after approval is separate from the initial answer.
Unfollow suppresses a pending reply and stops future admissions.

An owner mention in an eligible internal channel keeps its tool-capable agent
route. The platform captures the verified terminal text, posts it once in the
original root, and activates follow only after Slack returns a matching
receipt. Strict owner input attachments retain their existing verification.
Channel turns suppress agent progress and interactive permission prompts.
Tools already authorized by the agent remain available. Use the owner DM for
interactive approvals and media output.

Within an active, eligible internal root, ordinary replies enter a durable
FIFO. This includes guests and automated senders, even when a bot event has
only Slack app or bot IDs. Replies can mention other users or omit mentions
entirely. The responder uses the message text and can receive an inert
indication of a file-only or rich-content-only message. It does not receive
attachment IDs, private URLs, attachment contents, or block actions.
Direct mentions of the bot, including rendered mentions in blocks and
attachments, still require the existing owner, guest, or app authorization.

The text responder receives the originating Slack app, bot, or user
identity for automated replies. The bridge supplies no tools or owner
history to these requests. The native OrcaBot chat API uses the chat's
existing tool authority, so the bridge keeps ordinary automated replies
out of the shared pool. Pool-only installations settle those turns silently
until a text responder is configured.

Automated text repeated within one minute of a visible response attempt
settles silently. Within each thread, a run of automated interaction can
produce up to three text replies, including attempts with uncertain
delivery. Further messages are evaluated and can still receive reactions.
An intervening verified human turn or a five-minute gap between processed
automated messages starts a new run. The guard persists across restarts. The bot's own message echoes only register follow state. Different roots run independently, and owner DMs
use the existing engine. An explicit owner mention
continues to use the owner agent, so that agent's own concurrency and Home
session constraints still apply. OrcaBot serializes turns within one verified
Home, including overlapping owner mentions and DMs to that Home. Use `@bot /unfollow` in the thread to revoke
it. Revocation cancels queued work and suppresses an inference result that has
not started delivery. A Slack request already in flight settles before the
revocation is acknowledged.

Coworker turns use a text reply, an informational checkmark, a thumbs-up for
thanks, or no visible action. Seed turns use a temporary eyes reaction on the
exact mention. A missing or mismatched post receipt holds the outcome without
reposting it. Follow state and deduplication survive restart.

Verified owner mentions receive up to three prior confirmed owner exchanges
from the same thread as quoted context. The private follow database retains
the exact answer confirmed by Slack, and each quoted question and answer is
limited to 512 characters. OrcaBot includes only the newest complete exchanges
that fit its remaining prompt byte budget after the current message, source,
and adapter instructions. Quoted at signs are escaped to keep historical
text from acting as an attachment reference. Collection starts with new
confirmed posts. Unfollowing retires earlier exchanges for that root.

Automatic retrieval reads confirmed exchanges from the same app, team, and
channel, excluding revoked history and owner-agent output. It includes
relevant related threads. With OrcaBot, a bounded read-only query to the
verified owner Home can reorder these already-shareable candidates. The
responder receives only the candidates. Other engines can use the verified
owner DM session's local history for ranking.
