# Orca Bot on macOS

## Standard Agent mode

Configure `agent.type = "orcabot"` with `orca_profile`, `bot_id` and `chat_id`. Configure the platform separately. The standard Engine session attaches to the configured independent Bot's own Home and retains the caller's reply route. Multiple local sessions can attach to that Home, with independent result streams and serialized Orca requests. Creating or clearing a CC-Connect session does not reset the Bot's Home.

This mode supports bounded text, PNG/JPEG and UTF-8 TXT, Markdown or CSV input, and proved text or inline image finals. An inline final can carry text and up to two PNG or JPEG images. Each image is limited to 256 KiB and 2048 pixels per axis. The provider must emit typed inline image bytes on the verified turn, and the platform must support image sending. Image URLs, filesystem paths and unsupported final blocks are held. Up to four attachments and 2 MiB total are accepted per message. Native media transfers use bounded uploads and references to committed bytes. An uncertain structured send is reconciled using its original operation and journal, without resubmitting it. Optional `export_workspace = "folder:<id>"` enables one UTF-8 text file of up to 16 KiB per turn for a Bot-owned workspace. CC-Connect preassigns a fresh name and sends the file only when the verified turn has a completed `write_file` call for that name and the scoped bytes match its input. Assistant path text does not grant file access. The Bot workspace and its tools must be appropriate for all enabled audiences. Export files remain in the workspace. Ordinary transport acknowledgement and dedupe are managed by the platform and Engine. The normal adapter does not recover its own in-memory request after a process restart. Do not resend a prompt blindly after losing local state.

### Strict Slack DMs and channel mentions

In the **Slack platform** options set all four exact IDs `strict_app`, `strict_team`, `strict_owner` and `strict_dm`. To enable channels, set both `mention_channels` and `mention_senders` as lists of exact IDs. Set `mention_channels = ["*"]` to admit mentions from every channel the bot is already a member of; this requires `mention_senders` to list only `strict_owner`. Mentions from Slack Connect channels, or channels whose sharing status cannot be verified via `conversations.info` (needs `channels:read`/`groups:read`), are delivered with a safety notice telling the agent not to disclose internal information there. Slack's existing `allow_from` also applies and must include any intended senders. Configure the app for Socket Mode and subscribe to `message.im` and `app_mention`, with the corresponding history, mention and posting scopes. Add the app to each enabled channel. Legacy agent-side owner-DM settings cannot be combined with this policy.

An authorized channel message must explicitly mention this app, including every follow-up. A top-level mention receives its reply in that message's thread; a threaded mention uses the original thread root. Text replies use literal Slack text in channels, without mention expansion or unfurls. Owner top-level DMs and DM threads retain their original routes; the owner can send text commands `/stop` and `/cancel` in the bound DM. For attachments add the Slack `files:read` scope. Image replies use Slack file upload and require `files:write`. The adapter requires a Slack-hosted file with metadata linking its uploader and share to the admitted message. External links, unsupported formats and incomplete files reject the whole turn, including its caption. Strict ingress rejects pre-start messages and messages at least one minute old. Up to 30 seconds of future timestamp skew is allowed, with duplicate protection across that entire acceptance window. ACK precedes Engine dispatch and does not confirm that Orca started a turn.

The independent Bot's Home is shared by these surfaces. Responses may draw on its previous conversations and use its configured resources. Choose history, tools and credentials appropriate for everyone who can see the enabled Slack channels, including readers who cannot invoke the Bot. Channel sender identity supplies context and does not change Orca tool permissions.

The Bot owns its tools and memory. Configure only resources safe for all enabled audiences. Orca handles permission prompts. Local session closure leaves the Orca service running. An interrupt asks Orca to cancel only when the adapter can prove which running turn belongs to the requesting session.

## Legacy owner-DM mode

The optional `orcabot` agent uses CC-Connect's existing Slack Socket Mode connection and an existing Orca Bot owner Home chat. One project uses one Slack platform and one configured Bot chat. An owner top-level DM gets a top-level response. Replies to incoming DM thread messages go to their original threads, while the configured chat provides continuity across threads.

Existing configurations with `slack_app`, `slack_team`, `slack_owner` and `slack_dm` select legacy owner-DM mode. Supply all four exact IDs and keep Slack credentials in the service environment. Point `orca_profile` at the running local Orca profile available to the service user. In either mode use an existing Bot Home chat whose current Orca session ID matches `chat_id`. The configured Bot's roster must confirm the chat before use. Clearing or replacing the chat can invalidate the binding.

Install Orca at `/Applications/Orca.app` and keep its runtime reachable by the same macOS login user. CC-Connect runs its embedded helper using Orca's packaged Electron executable in Node mode, one bounded process per operation. Orca's installed client handles authentication. Helper failures stop or hold work for reconciliation. An Orca update can change the internal client, roster or journal schema. Repeat isolated compatibility verification before activation. Build with `no_orcabot` to exclude the agent from a macOS binary.

## Delivery and recovery

Legacy mode admits plain text from the configured owner DM, including threads. Slack commands, other principals, channel input, edited messages and files are rejected. Use standard Agent mode with the strict Slack policy above for configured channel mentions.

The private per-project state directory stores intake, request IDs, proof, destinations and outbound receipts. Requests are tied to the canonical local profile directory identity. Restoring a different profile leaves old requests inactive until their original binding is restored. Keep state on local storage with directory mode 0700 and file mode 0600. Forwarding uses only a uniquely attributable completed successful turn. Output over 3000 bytes, unsupported final blocks and incomplete journal proof are held, and subsequent messages can still proceed. The installed API currently requires evidence across a stable chat window through its oldest visible items. When proof cannot be collected within 12 pages, 4 MiB of retained evidence or the proof time budget, even a short answer is held. Long-lived Home chats can reach this limit. The historical and fabricated latest-assistant paths are unsuitable for reply selection.

Transport uncertainty uses replay-only recovery with the originally persisted request ID. Request recovery may remain pending if the host has lost the receipt. A Slack post with an unconfirmed response is held without reposting. Review held rows privately and retain the state across restarts. The current state store preserves dedupe records indefinitely and fails closed at 16 MiB. Plan explicit offline archival with an approved replay horizon before running at that limit. State contains protected user text during recovery windows.

## Later reports

`owner_reports` defaults to false. When explicitly enabled for an isolated owner-private deployment, the backend creates a bounded possession capability for a later report. The existing local Unix API accepts `POST /bound/report` with JSON fields `project`, `handle`, `report_id` and `text`. Use an opaque unique report ID for each report and reuse it with exactly the same text on transport retry. CC-Connect retains a SHA-256 digest when it clears report text. A conflicting retry, or a retry of a legacy report without a digest, returns 403. A 202 means durable acceptance, with forwarding gated on the original request proof, the original final delivery and current authorization. Handles expire after 24 hours and allow up to four report IDs. Disabling reports suspends acceptance and delivery. Re-enabling can restore an unexpired handle with remaining allowance. The setting does not permanently revoke handles or change an already admitted request. The destination is looked up by the server. The callback carries caller-provided report text.

Only expose this capability to the configured owner-private Bot tool boundary. A handle grants possession-based access and does not attest a Bot, chat or current caller. Keep handles out of logs and outputs. The isolated-tested `cc-connect report-mcp` mode exposes only `submit_report` over stdio MCP. The tool takes the handle from the original request, an immutable report ID, and caller-provided text. The tool reports durable acceptance with delivery unconfirmed. The process fixes its project and Unix socket at startup and exits on EOF or termination. The command uses a three-second HTTP deadline. Tool registration, production activation and live independent reports need separate qualification. Shared-domain invocations require trusted source attestation or an independently verified execution boundary.

For operator review only, an example registration after separate approval is:

```sh
orca bot tools add '/absolute/path/cc-connect report-mcp --project private-bot --socket /absolute/path/run/api.sock' --name cc-report --bot OWNER_PRIVATE_BOT
```

## Verification and cutover

Build and test with the default tags after generating web assets. On macOS, isolated Socket Mode and Orca transport smoke use a special build whose Slack endpoint must be loopback. Use a temporary directory for the executable.

```sh
go build -tags 'no_web slack_smoke' -o "$smoke_dir/cc-connect" ./cmd/cc-connect
CC_ORCABOT_SMOKE_BINARY="$smoke_dir/cc-connect" go test -tags 'no_web slack_smoke' ./cmd/cc-connect -run TestOrcaBotCompiledSocketSmoke -v
```

Keep the normal binary separate from the smoke binary. Before an authorized cutover freeze the verified artifact, config and existing service recovery instructions. Record both existing projects' readiness and the previous executable, service definition and configuration identities. The shared LaunchAgent must continue serving both existing projects. Avoid competing Slack sockets. A separately authorized operator can stop the old listener during the scoped window, start the verified normal binary and check both original projects plus the single approved owner DM. Restore the verified prior executable/configuration and service on routing drift, duplicate delivery, proof failures or protected project regression, then verify both original projects. Preserve the private state for reconciliation and leave uncertain posts held.
