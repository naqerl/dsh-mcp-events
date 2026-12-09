# How MCP events works here

## Upstream compatibility

The plugin targets the events extension from
[SEP-3415](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/3415):
`events/list`, `events/poll`, `events/subscribe`, and
`events/unsubscribe` on protocol version `2026-07-28`. A server participates
when its `initialize` result advertises
`capabilities.extensions["io.modelcontextprotocol/events"]`.

Older servers that shipped the early draft (for example `ntfy-mcp` and
`scribe`) are still handled: the client falls back to the `events/stream`
method when `events/subscribe` is not implemented, and negotiation retries
`initialize` with `2025-11-25` / `2025-06-18` when a server rejects
`2026-07-28` with a `-32022` protocol-version error.

Early-draft servers also name the event selector differently: `ntfy-mcp` and
`scribe` accept `event` + `filter` instead of `name` + `arguments`. The client
probes with the final shape and switches to the draft shape after a matching
`-32023` / `-32602` error, so compliant servers never see the legacy fields.

A server may also refuse to resume from a cursor with `-32025` ("replay cache
overrun"); the client then continues without a cursor and deduplicates by
`eventId`. Streams that emit the JSON-RPC result frame before their
notifications stay open and keep dispatching events (ntfy does this).

## Importing existing subscriptions

`mcp_events_import` reads the subscription file used by pi
(`{"version": 1, "subscriptions": [{"server", "name", "arguments", "title"}]}`)
and creates one subscription per entry, defaulting the nudge target to the
calling session. Duplicates of live subscriptions are skipped, so the import is
safe to re-run; `dryRun: true` previews the result.

## Subscription lifecycle

A subscription is created by `mcp_events_subscribe`. The plugin asks the
server for `events/list`, resolves the event definition (delivery modes,
heartbeat, TTL), picks a delivery mode, and persists the subscription before
connecting. From then on a supervised loop owns the connection:

- The loop reconnects with exponential backoff (capped at 60 s).
- Push streams resume from the stored cursor; a missing heartbeat for three
  heartbeat intervals restarts the stream.
- Webhook registrations are renewed shortly before the server's
  `refreshBefore`; a failed renewal is retried.
- A watchdog restarts any loop that exits unexpectedly, and the loops are
  rebuilt from `state.json` on every plugin start.

Pausing (`enabled: false`) stops the loop but keeps the cursor and the list
entry. Removing a webhook subscription calls `events/unsubscribe` upstream so
the server stops sending.

## Events to nudges

Each event occurrence is deduplicated by `eventId`, appended to a 200-entry
ring buffer, and queued in a durable outbox. The outbox is flushed every
500 ms; items are grouped per target session, formatted into one message, and
delivered with `agent.followup`. If the target session is not live, items stay
queued (up to 24 hours) and are delivered when the session returns.

The nudge text carries a short JSON view of each event plus the subscription
id, so the agent can call `mcp_events_history` when it needs the full payload.

## Webhook security

The receiver route is `webhook.path` (`/mcp-events/webhook` by default) on the
harness web server, addressed per subscription as `…?sid=<subscription id>`.
Each subscription gets its own `whsec_` secret, generated once and stored with
the subscription, so a registration renewed after a restart keeps working.

Inbound requests are rejected unless the Standard Webhooks signature verifies
against the raw body and the timestamp is inside the skew window. Unknown
subscription ids get 404, non-POST methods get 405, and bodies above 1 MB are
rejected.

## Chat controls

`client.js` is the browser half: it registers the `conversation.input.right`
slot (the composer footer, right of the access selector) and renders a single
chip. The slot receives the chat's `sessionId` through its inject.

Subscriptions are global: each one stores a `targets` map of chat ids
(`{ "session-…": true }`) and events are fanned out to every targeted chat.
State files from the single-target era are migrated on load by turning
`targetSessionId` into a one-entry `targets` map. The chip popover lists every
subscription in the profile with its state *for this chat*: a chat can enable
the same `server · event` that another chat already receives, and "off in this
chat" does not stop delivery elsewhere.

Subscriptions carry an `enabled` flag persisted in `state.json`; the control
state reports disabled subscriptions with status `paused`:

- disabling one subscription stops its loop, releases its server-side webhook
  registration, and keeps history; re-enabling restarts the loop from the
  persisted cursor;
- disabling or enabling all subscriptions of a chat goes through
  `POST /mcp-events/api/session`;
- `POST /mcp-events/api/subscription` and `…/subscriptions` do the same for one
  or a batch of ids;
- `POST /mcp-events/api/unsubscribe` removes subscriptions entirely and is what
  the chat popover (or a script) uses to clean up noisy sources.

The control routes reuse the webhook receiver's prefix router. Their origin
guard compares the request `Origin` with the request `Host`, which keeps
same-origin UI calls working behind a reverse proxy while still refusing other
sites.
