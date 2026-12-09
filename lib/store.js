/**
 * Small durable JSON store for subscriptions, the delivery outbox, and the
 * per-subscription event ring.
 *
 * Writes are serialized and atomic (temp file + rename) so an interrupted
 * process never leaves a truncated state file behind.
 */

import { mkdir, readFile, rename, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { clone } from './util.js'

const STATE_VERSION = 1

function emptyState() {
  return {
    version: STATE_VERSION,
    subscriptions: {},
    outbox: [],
    sessions: {},
  }
}

export class Store {
  /**
   * @param {{file: string, logger: {warn: Function}}} options
   */
  constructor({ file, logger }) {
    this.file = file
    this.logger = logger
    this.state = emptyState()
    this.writeChain = Promise.resolve()
    this.loaded = false
  }

  /** Load the state file; a missing or unreadable file starts empty. */
  async load() {
    try {
      const raw = await readFile(this.file, 'utf8')
      const parsed = JSON.parse(raw)
      if (parsed === null || typeof parsed !== 'object') throw new Error('state file is not an object')
      this.state = {
        version: STATE_VERSION,
        subscriptions: parsed.subscriptions !== null && typeof parsed.subscriptions === 'object' ? parsed.subscriptions : {},
        outbox: Array.isArray(parsed.outbox) ? parsed.outbox : [],
        sessions: parsed.sessions !== null && typeof parsed.sessions === 'object' ? parsed.sessions : {},
      }
      for (const subscription of Object.values(this.state.subscriptions)) {
        if (!Array.isArray(subscription.recent)) subscription.recent = []
        if (!Array.isArray(subscription.recentEventIds)) subscription.recentEventIds = []
        // Migrate the old single-target shape to the per-chat targets map.
        this.targetsOf(subscription)
      }
    } catch (error) {
      if (error?.code !== 'ENOENT') this.logger.warn(`mcp-events: could not read ${this.file}: ${String(error)}`)
      this.state = emptyState()
    }
    this.loaded = true
    return this.state
  }

  /** Persist a snapshot of the current state; resolves after the rename. */
  save() {
    const snapshot = clone(this.state)
    this.writeChain = this.writeChain.then(() => this.write(snapshot)).catch(error => {
      this.logger.warn(`mcp-events: could not persist ${this.file}: ${String(error)}`)
    })
    return this.writeChain
  }

  async write(snapshot) {
    await mkdir(path.dirname(this.file), { recursive: true, mode: 0o700 })
    const temp = `${this.file}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`
    await writeFile(temp, `${JSON.stringify(snapshot, null, 2)}\n`, { mode: 0o600 })
    await rename(temp, this.file)
  }

  subscriptions() {
    return Object.values(this.state.subscriptions)
  }

  get(id) {
    return this.state.subscriptions[id]
  }

  async upsert(subscription) {
    this.state.subscriptions[subscription.id] = subscription
    await this.save()
    return subscription
  }

  async remove(id) {
    delete this.state.subscriptions[id]
    this.state.outbox = this.state.outbox.filter(item => item.subscriptionId !== id)
    await this.save()
  }

  /**
   * Chats this subscription currently delivers to. Presence of a chat id in
   * the map means the chat is subscribed; older state files used a single
   * `targetSessionId` and are migrated in place.
   */
  targetsOf(subscription) {
    if (subscription.targets !== null && typeof subscription.targets === 'object' && !Array.isArray(subscription.targets)) {
      return subscription.targets
    }
    subscription.targets = {}
    if (typeof subscription.targetSessionId === 'string' && subscription.targetSessionId !== '') {
      subscription.targets[subscription.targetSessionId] = true
    }
    return subscription.targets
  }

  /** Add or remove one chat from a subscription's target list. */
  async setTarget(subscriptionId, sessionId, enabled) {
    const subscription = this.get(subscriptionId)
    if (subscription === undefined) throw new Error(`Unknown subscription "${subscriptionId}"`)
    const targets = this.targetsOf(subscription)
    if (enabled === true) targets[sessionId] = true
    else delete targets[sessionId]
    subscription.updatedAt = new Date().toISOString()
    await this.upsert(subscription)
    return subscription
  }

  /** Whether event delivery to a chat is enabled (default on). */
  sessionEnabled(sessionId) {
    if (typeof sessionId !== 'string' || sessionId === '') return true
    return this.state.sessions[sessionId]?.enabled !== false
  }

  async setSessionEnabled(sessionId, enabled) {
    this.state.sessions[sessionId] = { enabled, updatedAt: new Date().toISOString() }
    let removed = []
    if (enabled === false) {
      removed = this.state.outbox.filter(item => item.sessionId === sessionId).map(item => item.id)
      this.state.outbox = this.state.outbox.filter(item => item.sessionId !== sessionId)
    }
    await this.save()
    return { enabled, discarded: removed.length }
  }

  outbox() {
    return this.state.outbox
  }

  async outboxPush(item) {
    this.state.outbox.push(item)
    await this.save()
  }

  async outboxRemove(ids) {
    const remove = new Set(ids)
    this.state.outbox = this.state.outbox.filter(item => !remove.has(item.id))
    await this.save()
  }
}
