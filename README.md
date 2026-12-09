# dsh-mcp-events

Persistent **MCP event subscriptions** for DeepSeek Harness.

The plugin is a client for the MCP *events* extension
([SEP-3415](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/3415)):
a server advertises event types, clients subscribe to them, and events arrive
over a long-lived stream, a poll cursor, or a webhook. This plugin turns that
into three things harness agents can use:

1. **A persistent subscriptions list** — every subscription is stored in
   `$DSH_HOME/mcp-events/state.json` (atomic writes, `0600`) and is restored on
   every restart.
2. **Maintained connections** — one supervised loop per subscription: a clean
   poll cadence with backoff, a resumable push stream with heartbeat watchdog,
   or a webhook registration refreshed before its TTL expires.
3. **Agent nudges** — each new event becomes a user-role message delivered to
   the target session with `agent.followup`, so events wake idle agents and
   arrive as the next turn. Undelivered nudges wait in a durable outbox until
   the session is live again.

## Install

From a checkout of this directory:

```text
plugin_manager install_bundle { "target": "/path/to/dsh-mcp-events" }
```

Then configure at least one MCP server in the plugin settings. The bundle row
is `mcp-events`; its configuration is plain JSON:

```json
{
  "servers": [
    { "id": "wiki", "transport": "streamable-http", "url": "https://wiki.example.com/mcp" },
    { "id": "deploy", "command": "deploy-mcp", "args": ["--stdio"] }
  ],
  "delivery": { "mode": "auto", "batchWindowMs": 1200 },
  "nudges": { "maxCharsPerMessage": 8000 },
  "webhook": { "enabled": true, "publicUrl": "https://dsh.example.com" }
}
```

`servers` accepts Streamable HTTP (`url`, optional `headers`) and stdio
(`command`, `args`, `env`, `cwd`) rows. `webhook.publicUrl` is required for
webhook delivery behind a reverse proxy, because the server must be able to
reach this harness.

## Tools

| Tool | Purpose |
| --- | --- |
| `mcp_events_servers` | List configured servers, their connection state and advertised events (`probe: true` connects and refreshes discovery). |
| `mcp_events_import` | Bulk-create subscriptions from a pi-style `subscriptions.json` (`{server, name, arguments}` entries), skipping live duplicates. |
| `mcp_events_subscribe` | Persist a subscription and start its connection. Defaults the nudge target to the calling session. |
| `mcp_events_list` | Show subscriptions with delivery mode, status, cursor, and counters. |
| `mcp_events_update` | Rename, pause/resume, retarget the nudge session, switch delivery mode, or replace the event/arguments (which resets the cursor). |
| `mcp_events_poll_now` | Force one cycles: poll immediately, or restart the stream / refresh the webhook registration. |
| `mcp_events_history` | Read the most recent event payloads kept for a subscription. |
| `mcp_events_unsubscribe` | Remove a subscription and release its server-side webhook registration. |

## Delivery modes

`auto` prefers what the server offers and the harness can maintain:

- **push** — one long-lived `events/subscribe` request whose SSE response
  carries `notifications/events/*`. Reconnects resume from the persisted cursor
  and restart when no heartbeat arrives for `heartbeatMs × 3`.
- **poll** — repeated `events/poll` with the cursor returned by the server,
  following `nextPollMs` (clamped) and reporting `truncated` when the server
  dropped a gap.
- **webhook** — `events/subscribe` with `delivery.mode = "webhook"`; the
  registration is renewed before `refreshBefore`. Inbound calls are verified
  with Standard Webhooks signatures (`webhook-id`, `webhook-timestamp`,
  `webhook-signature`) inside a ±`webhook.maxSkewSeconds` window.

## Chat controls

The plugin ships a client half (`client.js`) that adds one **MCP events** chip to
the composer footer, next to the access selector. It is a single, compact
control per chat:

- the chip shows a power dot and `active/total` for the current chat; every
  chat sees the full subscription list, but a chat only receives events from
  the subscriptions enabled in its own chip ("off in this chat" meanwhile);
- a subscription is global: the same `server · event` can nudge several chats
  at once, and each chat opts in independently;
- clicking it opens a popover listing this chat's subscriptions grouped by
  `server · event` with a count;
- the switch in the popover header turns **all events of this chat** on or off;
- a group row's switch toggles that whole `server · event` group, and expanding
  the row shows each subscription (topic/id, status, received count) with its own
  switch.

States are persisted with the subscriptions, so a paused event stays paused
across restarts, and disconnecting a subscription stops its loop or stream
instead of leaving it idle.

The client talks only to the host-side control API mounted under
`/mcp-events/api`:

| Route | Purpose |
| --- | --- |
| `GET /mcp-events/api/state?sessionId=…` | Subscriptions for a chat, with topic, status, counters and recent payloads. |
| `POST /mcp-events/api/session` | Enable/disable every subscription of a chat. |
| `POST /mcp-events/api/subscription` | Enable/disable one subscription. |
| `POST /mcp-events/api/subscriptions` | Enable/disable a batch. |
| `POST /mcp-events/api/unsubscribe` | Remove a batch of subscriptions (releases loops and webhook registrations). |

Cross-origin POSTs are refused by comparing the request `Origin` host with the
request `Host`, so the routes only answer the harness UI.

## Notes and limits

- The events extension is a protocol draft (SEP-3415, revision 2026-07-28);
  the plugin degrades gracefully when a server does not advertise it.
- This client implements the base MCP lifecycle plus the events methods only;
  sampling, roots, and elicitation are not required by the extension and are
  not implemented.
- Nudges are batched per target session; keep `nudges.maxCharsPerMessage`
  small enough for your model budget and use `mcp_events_history` for full
  payloads.
- A `notifications/events/terminated` result disables the subscription and
  sends a final notice instead of reconnecting.

MIT licensed.
