/**
 * Agent-facing tools.
 *
 * Tool definitions use the registry's plain JSON-Schema form (the same subset
 * the harness enforces for every tool), so the plugin needs no schema library.
 */

import { stringify } from './util.js'

function text(value, label) {
  return [{ type: 'text', text: `${label !== undefined ? `${label}\n` : ''}${stringify(value, 60_000)}` }]
}

function sessionOf(exec) {
  return exec?.agent?.session?.id
}

const TOOLS = [
  {
    name: 'mcp_events_subscribe',
    description:
      'Subscribe this session to a server-sent event published by an MCP server (MCP events extension SEP-3415). '
      + 'The subscription is persisted, its connection kept alive (webhook registrations refreshed before TTL), and each new event '
      + 'nudges this session with a message. Use mcp_events_servers first to discover events. '
      + 'The target defaults to the calling session so events wake this agent.',
    parameters: {
      type: 'object',
      properties: {
        serverId: { type: 'string', description: 'Configured MCP server id (see mcp_events_servers).' },
        event: { type: 'string', description: 'Event name as listed by events/list on that server.' },
        arguments: { type: 'object', additionalProperties: true, description: 'Server-defined filter arguments, when the event definition declares arguments.' },
        mode: { type: 'string', enum: ['auto', 'poll', 'push', 'webhook'], description: 'Delivery mode. Defaults to auto: the server preference, then webhook, then push, then poll.' },
        label: { type: 'string', description: 'Human-readable label for this subscription.' },
        sessionId: { type: 'string', description: 'Session to nudge. Defaults to the calling session.' },
      },
      required: ['serverId', 'event'],
    },
    render(args, value) {
      return text(value, 'Subscription created.')
    },
    async execute(args, exec) {
      const sessionId = args.sessionId ?? sessionOf(exec) ?? null
      const result = await this.runtime.subscribe({ ...args, sessionId })
      const live = sessionId === null || this.runtime.notifier.isLive(sessionId)
      return {
        ...result.subscription,
        targetSessionIdLive: live,
        hint: live
          ? 'New events will nudge the target session automatically.'
          : 'The target session is not live; the subscription persists and will nudge it once it is.',
      }
    },
  },
  {
    name: 'mcp_events_list',
    description: 'List persisted MCP event subscriptions with their delivery mode, connection status, cursor, and counters.',
    parameters: { type: 'object', properties: {} },
    render(args, value) {
      return text(value, `${value.subscriptions.length} subscription(s).`)
    },
    async execute() {
      return { subscriptions: this.runtime.list() }
    },
  },
  {
    name: 'mcp_events_update',
    description:
      'Change a persisted subscription: pause/resume it, relabel it, retarget nudges to another session, switch delivery mode, '
      + 'or replace its event/arguments (which resets the cursor).',
    parameters: {
      type: 'object',
      properties: {
        id: { type: 'string', description: 'Subscription id.' },
        label: { type: 'string' },
        enabled: { type: 'boolean', description: 'false pauses the subscription and stops its connection; true resumes it.' },
        mode: { type: 'string', enum: ['poll', 'push', 'webhook'] },
        event: { type: 'string' },
        arguments: { type: 'object', additionalProperties: true },
        targetSessionId: { type: 'string', description: 'Session to nudge; empty string clears the target.' },
        maxAgeMs: { type: 'number', description: 'How far back the server may replay events (delivery.maxAgeMs default).' },
        ttlMs: { type: 'number', description: 'Requested webhook registration TTL in milliseconds.' },
      },
      required: ['id'],
    },
    render(args, value) {
      return text(value, 'Subscription updated.')
    },
    async execute(args) {
      const { id, ...patch } = args
      return this.runtime.update(id, patch)
    },
  },
  {
    name: 'mcp_events_unsubscribe',
    description: 'Remove a persisted subscription permanently and release its server-side webhook registration, if any.',
    parameters: {
      type: 'object',
      properties: { id: { type: 'string', description: 'Subscription id.' } },
      required: ['id'],
    },
    render(args, value) {
      return text(value, 'Subscription removed.')
    },
    async execute(args) {
      await this.runtime.unsubscribe(args.id)
      return { id: args.id, removed: true }
    },
  },
  {
    name: 'mcp_events_poll_now',
    description:
      'Force one delivery cycle now: poll immediately (poll mode), or restart the stream / refresh the webhook registration '
      + '(push and webhook modes).',
    parameters: {
      type: 'object',
      properties: { id: { type: 'string', description: 'Subscription id.' } },
      required: ['id'],
    },
    render(args, value) {
      return text(value, 'Delivery cycle triggered.')
    },
    async execute(args) {
      return this.runtime.pollNow(args.id)
    },
  },
  {
    name: 'mcp_events_history',
    description: 'Read the most recent events received by a subscription (newest first), including payloads not fully shown in nudges.',
    parameters: {
      type: 'object',
      properties: {
        id: { type: 'string', description: 'Subscription id.' },
        limit: { type: 'number', description: 'How many events to return (1-200, default 20).' },
      },
      required: ['id'],
    },
    render(args, value) {
      return text(value, `${value.events.length} recent event(s).`)
    },
    async execute(args) {
      return this.runtime.history(args.id, args.limit ?? 20)
    },
  },
  {
    name: 'mcp_events_import',
    description:
      'Bulk-create subscriptions from a pi-style subscriptions.json file (an array of {server, name, arguments}). '
      + 'Server ids must match the configured servers. Duplicate live subscriptions are skipped; failures are reported '
      + 'per entry. Useful for mirroring an existing MCP-events subscription list.',
    parameters: {
      type: 'object',
      properties: {
        path: { type: 'string', description: 'Absolute path of the subscriptions.json file.' },
        sessionId: { type: 'string', description: 'Session to nudge; defaults to the calling session.' },
        mode: { type: 'string', enum: ['auto', 'poll', 'push', 'webhook'], description: 'Delivery mode for created subscriptions; defaults to auto.' },
        dryRun: { type: 'boolean', description: 'Validate and plan without creating anything.' },
        concurrency: { type: 'number', description: 'Parallel subscriptions to open, 1-12 (default 6).' },
      },
      required: ['path'],
    },
    render(args, value) {
      return text(value, `${value.created.length} created, ${value.skipped.length} skipped, ${value.failed.length} failed of ${value.total}.`)
    },
    async execute(args, exec) {
      return this.runtime.importSubscriptions({
        path: args.path,
        sessionId: args.sessionId ?? sessionOf(exec),
        mode: args.mode ?? 'auto',
        dryRun: args.dryRun === true,
        concurrency: args.concurrency ?? 6,
      })
    },
  },
  {
    name: 'mcp_events_servers',
    description:
      'List the MCP servers configured for this plugin, their connection state, and the events each advertises '
      + '(probe=true connects and refreshes the discovery cache).',
    parameters: {
      type: 'object',
      properties: { probe: { type: 'boolean', description: 'Connect to every enabled server and refresh its events list.' } },
    },
    render(args, value) {
      return text(value, `${value.servers.length} configured server(s).`)
    },
    async execute(args) {
      const servers = await this.runtime.describeServers()
      if (args.probe === true) {
        for (const server of servers) {
          if (!server.enabled) continue
          const probe = await this.runtime.probeServer(server.id)
          server.connected = probe.connected
          server.lastError = probe.error ?? null
          if (probe.eventNames !== null && probe.eventNames !== undefined) {
            server.events = probe.eventNames.map(name => ({ name, description: null }))
          }
        }
      }
      return { servers }
    },
  },
]

/** Register every tool; the caller owns the returned disposers. */
export function registerTools(ctx, runtime) {
  const disposers = []
  for (const spec of TOOLS) {
    const definition = {
      name: spec.name,
      description: spec.description,
      parameters: spec.parameters,
      output: {
        schema: { type: 'object', additionalProperties: true },
        render: spec.render,
      },
      execute: spec.execute.bind({ runtime }),
    }
    disposers.push(ctx.tools.register(definition))
  }
  return disposers
}
