/**
 * Event delivery to agents.
 *
 * Every delivered occurrence is appended to the subscription's bounded ring
 * buffer and queued in a durable outbox. A flush groups due items per target
 * session, formats one nudge message, and wakes the agent with `followup`.
 * A target that is not live keeps its items until the agent appears, so events
 * survive restarts and idle sessions.
 */

import { randomUUID } from 'node:crypto'
import { clip, nowIso, stringify } from './util.js'

const RECENT_LIMIT = 200
const DEDUPE_LIMIT = 500

function formatOne(subscription, event, maxChars) {
  const data = stringify(event.data ?? null, maxChars)
  return `- ${event.timestamp ?? event.receivedAt} [${event.eventId ?? 'no-id'}] ${data}`
}

export class Notifier {
  constructor({ ctx, store, config, logger }) {
    this.ctx = ctx
    this.store = store
    this.config = config
    this.logger = logger
    this.flushing = false
    this.missingWarned = new Set()
  }

  agents() {
    return this.ctx.get('agents')
  }

  /** Whether a live agent currently owns this session. */
  isLive(sessionId) {
    if (typeof sessionId !== 'string' || sessionId === '') return false
    return this.agents()?.get(sessionId) !== undefined
  }

  /**
   * Record one occurrence: dedupe, extend the ring, and queue a nudge.
   * @returns {Promise<boolean>} whether the occurrence was new.
   */
  async record(subscription, occurrence) {
    const eventId = occurrence?.eventId ?? occurrence?.id
    if (eventId !== undefined && eventId !== null) {
      const seen = subscription.recentEventIds ?? []
      if (seen.includes(eventId)) return false
      seen.push(eventId)
      if (seen.length > DEDUPE_LIMIT) seen.splice(0, seen.length - DEDUPE_LIMIT)
      subscription.recentEventIds = seen
    }
    const event = {
      eventId: eventId ?? null,
      name: occurrence?.name ?? subscription.event,
      timestamp: occurrence?.timestamp ?? nowIso(),
      data: occurrence?.data ?? null,
      cursor: occurrence?.cursor ?? null,
      receivedAt: nowIso(),
    }
    const recent = subscription.recent ?? []
    recent.push(event)
    if (recent.length > RECENT_LIMIT) recent.splice(0, recent.length - RECENT_LIMIT)
    subscription.recent = recent
    subscription.receivedCount = (subscription.receivedCount ?? 0) + 1
    subscription.lastEventAt = event.receivedAt

    if (typeof subscription.targetSessionId === 'string' && subscription.targetSessionId !== '' && !this.store.sessionEnabled(subscription.targetSessionId)) {
      this.logger.info?.(`mcp-events: event ${eventId ?? '?'} recorded for "${subscription.id}" but session ${subscription.targetSessionId} has event delivery off`)
    } else if (typeof subscription.targetSessionId === 'string' && subscription.targetSessionId !== '') {
      this.store.state.outbox.push({
        id: `out-${randomUUID()}`,
        subscriptionId: subscription.id,
        serverId: subscription.serverId,
        eventName: subscription.event,
        label: subscription.label,
        sessionId: subscription.targetSessionId,
        events: [event],
        dueAt: Date.now() + this.config.delivery.batchWindowMs,
        createdAt: Date.now(),
        attempts: 0,
      })
    } else {
      this.logger.warn(`mcp-events: subscription "${subscription.id}" has no target session; event ${eventId ?? '?'} was not delivered`)
    }
    await this.store.upsert(subscription)
    return true
  }

  /** Queue a one-off notice (for example a server termination) for the target session. */
  async notify(subscription, text) {
    if (typeof subscription.targetSessionId !== 'string' || subscription.targetSessionId === '') return
    this.store.state.outbox.push({
      id: `out-${randomUUID()}`,
      subscriptionId: subscription.id,
      serverId: subscription.serverId,
      eventName: subscription.event,
      label: subscription.label,
      sessionId: subscription.targetSessionId,
      events: [],
      notice: text,
      dueAt: Date.now(),
      createdAt: Date.now(),
      attempts: 0,
    })
    await this.store.save()
  }

  /** Deliver every due outbox item whose target agent is live. */
  async flush() {
    if (this.flushing) return
    this.flushing = true
    try {
      const now = Date.now()
      const outbox = this.store.outbox()
      const expired = outbox.filter(item => now - item.createdAt > this.config.nudges.maxOutboxAgeMs)
      if (expired.length > 0) {
        this.logger.warn(`mcp-events: dropping ${expired.length} undelivered event batch(es) older than the outbox retention`)
        await this.store.outboxRemove(expired.map(item => item.id))
      }
      const pending = this.store.outbox().filter(item => item.dueAt <= now)
      if (pending.length === 0) return
      const groups = new Map()
      for (const item of pending) {
        const list = groups.get(item.sessionId) ?? []
        list.push(item)
        groups.set(item.sessionId, list)
      }
      for (const [sessionId, items] of groups) {
        if (!this.store.sessionEnabled(sessionId)) {
          await this.store.outboxRemove(items.map(item => item.id))
          continue
        }
        if (!this.isLive(sessionId)) {
          for (const item of items) item.attempts = (item.attempts ?? 0) + 1
          if (!this.missingWarned.has(sessionId)) {
            this.missingWarned.add(sessionId)
            this.logger.info?.(`mcp-events: holding ${items.length} event batch(es) until session ${sessionId} is live`)
          }
          continue
        }
        this.missingWarned.delete(sessionId)
        let index = 0
        while (index < items.length) {
          const chunk = []
          let chars = 0
          while (index < items.length) {
            const item = items[index]
            const perItem = (item.notice === undefined ? 0 : item.notice.length + 1) + item.events.reduce((total, event) => total + formatOne(item, event, this.config.nudges.maxCharsPerEvent).length + 1, 0)
            if (chunk.length > 0 && chars + perItem > this.config.nudges.maxCharsPerMessage) break
            chunk.push(item)
            chars += perItem
            index += 1
          }
          const text = clip(this.format(chunk), this.config.nudges.maxCharsPerMessage)
          const delivered = await this.deliver(sessionId, text)
          if (!delivered) break
          await this.store.outboxRemove(chunk.map(item => item.id))
        }
      }
    } catch (error) {
      this.logger.warn(`mcp-events: nudge flush failed: ${String(error)}`)
    } finally {
      this.flushing = false
    }
  }

  format(items) {
    const total = items.reduce((count, item) => count + item.events.length + (typeof item.notice === 'string' ? 1 : 0), 0)
    const lines = [
      `[MCP events] ${total} new event${total === 1 ? '' : 's'} from ${items.length} subscription${items.length === 1 ? '' : 's'}.`,
      'This message was produced by the MCP events plugin; the user did not send it.',
      '',
    ]
    for (const item of items) {
      lines.push(`Subscription "${item.label}" (server "${item.serverId}", event "${item.eventName}"):`)
      if (typeof item.notice === 'string') lines.push(item.notice)
      for (const event of item.events) {
        lines.push(formatOne(item, event, this.config.nudges.maxCharsPerEvent))
      }
      if (item.events.length > 0) lines.push(`Full payloads: call mcp_events_history with {"id":"${item.subscriptionId}"}.`)
      lines.push('')
    }
    return lines.join('\n').trimEnd()
  }

  async deliver(sessionId, text) {
    const agent = this.agents()?.get(sessionId)
    if (agent === undefined) return false
    const message = {
      role: 'user',
      id: randomUUID(),
      content: [{ type: 'text', text }],
      // A non-user source keeps this out of the human bubble stream: the chat
      // renders it as an expandable "external event" card the user can open.
      source: { kind: 'webhook', provider: 'mcp-events' },
    }
    try {
      agent.followup(message)
    } catch (error) {
      this.logger.warn(`mcp-events: followup to session ${sessionId} failed: ${String(error)}`)
      return false
    }
    try {
      await this.ctx.get('sessions')?.flush?.(agent.session)
    } catch (error) {
      this.logger.warn(`mcp-events: session flush after nudge failed: ${String(error)}`)
    }
    return true
  }
}
