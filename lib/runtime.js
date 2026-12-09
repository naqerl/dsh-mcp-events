/**
 * Subscription runtime: connection lifecycle, cursors, webhook refresh, and
 * inbound webhook handling.
 *
 * One long-lived loop per subscription, dispatched on its delivery mode:
 *   - poll     → repeated events/poll requests with cursor + backoff
 *   - push     → one long-lived events/subscribe request stream (SSE),
 *                resumed from the persisted cursor after reconnects
 *   - webhook  → events/subscribe with delivery.mode "webhook", refreshed
 *                before its TTL expires; events arrive on the HTTP route
 *
 * The loops are restarted from the persisted subscription list on every
 * plugin start, and a watchdog restarts any loop that dies unexpectedly.
 */

import { readFile } from 'node:fs/promises'
import { randomBytes } from 'node:crypto'
import { HttpTransport, StdioTransport } from './transport.js'
import { McpClient, advertisesEvents } from './mcp-client.js'
import { chooseDeliveryMode, abortError, clamp, isAbort, jitter, nowIso, newId, sleep } from './util.js'
import { verifyWebhook } from './webhook.js'

const HEAL_INTERVAL_MS = 15_000
const FLUSH_INTERVAL_MS = 500
const EVENT_CACHE_MS = 60_000

function toEpoch(value) {
  if (value === undefined || value === null) return null
  const number = typeof value === 'number' ? value : Date.parse(String(value))
  if (!Number.isFinite(number)) return null
  // Unix seconds vs milliseconds: anything below ~10^11 is seconds.
  return number < 100_000_000_000 ? number * 1000 : number
}

function errorMessage(error) {
  if (error instanceof Error) return error.message
  return String(error)
}

export class Runtime {
  constructor({ ctx, store, config, notifier, logger }) {
    this.ctx = ctx
    this.store = store
    this.config = config
    this.notifier = notifier
    this.logger = logger
    this.loops = new Map()
    this.clients = new Map()
    this.eventCache = new Map()
    this.serverErrors = new Map()
    this.timer = null
    this.ticks = 0
    this.stopped = false
    this.unmountWebhook = undefined
  }

  async start() {
    await this.store.load()
    for (const subscription of this.store.subscriptions()) {
      if (subscription.enabled !== false && this.hasTargets(subscription)) this.ensureLoop(subscription.id)
    }
    this.timer = setInterval(() => { void this.tick() }, FLUSH_INTERVAL_MS)
    this.timer.unref?.()
    if (this.config.servers.length === 0) {
      this.logger.info?.('mcp-events: no MCP servers configured; set servers in the plugin settings')
    } else {
      this.logger.info?.(`mcp-events: ${this.config.servers.length} server(s), ${this.store.subscriptions().filter(sub => sub.enabled !== false && this.hasTargets(sub)).length} active subscription(s)`)
    }
  }

  async tick() {
    if (this.stopped) return
    await this.notifier.flush().catch(() => {})
    this.ticks += 1
    if (this.ticks * FLUSH_INTERVAL_MS >= HEAL_INTERVAL_MS) {
      this.ticks = 0
      this.heal()
    }
  }

  heal() {
    for (const subscription of this.store.subscriptions()) {
      if (subscription.enabled === false || !this.hasTargets(subscription)) continue
      const entry = this.loops.get(subscription.id)
      if (entry === undefined || entry.controller.signal.aborted) this.ensureLoop(subscription.id)
    }
  }

  /** Whether at least one chat still targets this subscription. */
  hasTargets(subscription) {
    return Object.keys(this.store.targetsOf(subscription)).length > 0
  }

  ensureLoop(id) {
    const subscription = this.store.get(id)
    if (subscription === undefined || subscription.enabled === false || !this.hasTargets(subscription)) {
      this.stopLoop(id)
      return
    }
    const existing = this.loops.get(id)
    if (existing !== undefined && !existing.controller.signal.aborted) return
    const controller = new AbortController()
    const entry = { controller }
    entry.promise = this.runLoop(subscription, controller.signal)
      .catch((error) => {
        if (!isAbort(error)) this.logger.warn(`mcp-events: subscription "${id}" stopped: ${errorMessage(error)}`)
      })
      .finally(() => {
        if (this.loops.get(id) === entry) this.loops.delete(id)
      })
    this.loops.set(id, entry)
  }

  stopLoop(id) {
    const entry = this.loops.get(id)
    if (entry === undefined) return
    this.loops.delete(id)
    entry.controller.abort(abortError('microtask shutdown'))
  }

  async runLoop(subscription, signal) {
    const sub = subscription
    if (sub.mode === 'push') return this.pushLoop(sub, signal)
    if (sub.mode === 'webhook') return this.webhookLoop(sub, signal)
    return this.pollLoop(sub, signal)
  }

  current(id) {
    return this.store.get(id)
  }

  async connect(serverId, signal) {
    const server = this.config.servers.find(item => item.id === serverId)
    if (server === undefined) throw new Error(`Unknown MCP server "${serverId}"`)
    if (server.enabled === false) throw new Error(`MCP server "${serverId}" is disabled in the plugin configuration`)
    const cached = this.clients.get(serverId)
    if (cached?.client !== undefined && cached.client.connected) return cached.client
    if (cached?.promise !== undefined) return cached.promise
    const client = new McpClient({
      id: server.id,
      transport: this.createTransport(server),
      logger: this.logger,
      requestTimeoutMs: this.config.requestTimeoutMs,
    })
    const promise = client.start()
      .then(() => {
        this.serverErrors.delete(serverId)
        this.clients.set(serverId, { client })
        return client
      })
      .catch(async (error) => {
        this.clients.delete(serverId)
        this.serverErrors.set(serverId, errorMessage(error))
        try { await client.stop() } catch {}
        throw new Error(`Could not connect to MCP server "${serverId}": ${errorMessage(error)}`)
      })
    this.clients.set(serverId, { promise })
    return promise
  }

  createTransport(server) {
    if (server.transport === 'stdio') {
      return new StdioTransport({ id: server.id, command: server.command, args: server.args, env: server.env, cwd: server.cwd, logger: this.logger })
    }
    return new HttpTransport({ id: server.id, url: server.url, headers: server.headers, logger: this.logger })
  }

  // ── poll ──────────────────────────────────────────────────────────────────

  async pollLoop(sub, signal) {
    let backoff = 1000
    while (!signal.aborted) {
      const current = this.current(sub.id)
      if (current === undefined || current.enabled === false) return
      Object.assign(sub, { label: current.label, event: current.event, arguments: current.arguments })
      try {
        const client = await this.connect(sub.serverId, signal)
        if (sub.status !== 'active') this.setStatus(sub, 'active')
        const result = await client.pollEvents({
          name: sub.event,
          arguments: sub.arguments,
          cursor: sub.cursor ?? null,
          maxAgeMs: sub.maxAgeMs,
          maxEvents: this.config.nudges.maxEventsPerMessage,
        }, { signal })
        backoff = 1000
        sub.lastPollAt = nowIso()
        sub.lastError = null
        sub.lastTruncated = result?.truncated === true
        if (typeof result?.cursor === 'string') sub.cursor = result.cursor
        if (Array.isArray(result?.events)) {
          for (const occurrence of result.events) await this.notifier.record(sub, occurrence)
        }
        await this.store.upsert(sub)
        const delay = result?.hasMore === true
          ? 0
          : clamp(Number(result?.nextPollMs) || this.config.delivery.pollFloorMs, this.config.delivery.pollFloorMs, this.config.delivery.pollMaxIntervalMs)
        if (delay > 0) await sleep(delay, signal)
      } catch (error) {
        if (isAbort(error)) return
        await this.markError(sub, error).catch(() => {})
        await sleep(jitter(Math.min(backoff, 30_000)), signal).catch(() => {})
        backoff = Math.min(backoff * 2, 60_000)
      }
    }
  }

  // ── push ──────────────────────────────────────────────────────────────────

  async pushLoop(sub, signal) {
    let backoff = 1000
    while (!signal.aborted) {
      const current = this.current(sub.id)
      if (current === undefined || current.enabled === false) return
      const controller = new AbortController()
      const combined = AbortSignal.any([signal, controller.signal])
      let watchdog = null
      const resetWatchdog = (heartbeatMs) => {
        if (watchdog !== null) clearTimeout(watchdog)
        const window = Math.max(1000, (heartbeatMs ?? sub.heartbeatMs ?? 30_000) * this.config.delivery.streamHeartbeatFactor)
        watchdog = setTimeout(() => controller.abort(abortError('stream heartbeat timeout')), window)
        watchdog.unref?.()
      }
      let active = false
      try {
        const client = await this.connect(sub.serverId, combined)
        this.setStatus(sub, 'connecting')
        resetWatchdog()
        await client.openEventStream({
          name: sub.event,
          arguments: sub.arguments,
          cursor: sub.cursor ?? null,
          maxAgeMs: sub.maxAgeMs,
        }, {
          onActive: (params) => {
            active = true
            backoff = 1000
            if (typeof params?.cursor === 'string') sub.cursor = params.cursor
            if (typeof params?.heartbeatMs === 'number' && params.heartbeatMs > 0) sub.heartbeatMs = params.heartbeatMs
            resetWatchdog(params?.heartbeatMs)
            this.setStatus(sub, 'active')
            void this.store.save()
          },
          onEvent: (params) => {
            if (typeof params?.cursor === 'string') sub.cursor = params.cursor
            resetWatchdog()
            void this.notifier.record(sub, {
              eventId: params?.eventId,
              name: params?.eventName ?? params?.name,
              timestamp: params?.timestamp,
              data: params?.data,
              cursor: params?.cursor,
            })
          },
          onHeartbeat: (params) => {
            if (typeof params?.cursor === 'string') sub.cursor = params.cursor
            resetWatchdog()
          },
          onError: (params) => {
            sub.lastError = `${params?.code ?? 'notification'}: ${params?.message ?? 'stream error'}`
            this.logger.info?.(`mcp-events: stream error on "${sub.id}": ${sub.lastError}`)
          },
          onTerminated: (params) => {
            this.terminate(sub, params)
          },
        }, { signal: combined })
        if (sub.enabled !== false && !signal.aborted) await sleep(200, signal).catch(() => {})
      } catch (error) {
        if (isAbort(error) && signal.aborted) return
        if (sub.enabled === false) return
        await this.markError(sub, error).catch(() => {})
        const delay = active ? 200 : jitter(Math.min(backoff, 30_000))
        active = false
        await sleep(delay, signal).catch(() => {})
        if (!isAbort(error)) backoff = Math.min(backoff * 2, 60_000)
      } finally {
        if (watchdog !== null) clearTimeout(watchdog)
      }
    }
  }

  // ── webhook ───────────────────────────────────────────────────────────────

  async webhookLoop(sub, signal) {
    let backoff = 1000
    while (!signal.aborted) {
      const current = this.current(sub.id)
      if (current === undefined || current.enabled === false) return
      try {
        const client = await this.connect(sub.serverId, signal)
        const refreshAt = await this.ensureWebhook(sub, client, signal)
        backoff = 1000
        this.setStatus(sub, 'active')
        const wait = clamp(refreshAt - Date.now(), 5_000, 3_600_000)
        await sleep(wait, signal)
      } catch (error) {
        if (isAbort(error)) return
        await this.markError(sub, error).catch(() => {})
        await sleep(jitter(Math.min(backoff, 30_000)), signal).catch(() => {})
        backoff = Math.min(backoff * 2, 60_000)
      }
    }
  }

  webhookUrl(sub) {
    const base = this.config.webhook.publicUrl || this.ctx.get('webServer')?.getOrigin?.() || ''
    if (base === '') {
      throw new Error('webhook delivery needs webhook.publicUrl because the web server origin is unknown')
    }
    const url = new URL(this.config.webhook.path, base.endsWith('/') ? base : `${base}/`)
    url.searchParams.set('sid', sub.id)
    return url.toString()
  }

  async ensureWebhook(sub, client, signal) {
    const url = this.webhookUrl(sub)
    if (typeof sub.webhookSecret !== 'string' || !sub.webhookSecret.startsWith('whsec_')) {
      sub.webhookSecret = `whsec_${randomBytes(32).toString('base64')}`
    }
    if (sub.webhookUrl !== url) {
      // The address changed (new public URL); the old registration is left to expire.
      sub.webhookUrl = url
      sub.upstreamId = null
      sub.refreshBefore = null
      sub.cursor = null
    }
    const known = toEpoch(sub.refreshBefore)
    if (known !== null && known - Date.now() > 30_000 && sub.upstreamId !== null) return known
    const result = await client.subscribeEvents({
      name: sub.event,
      arguments: sub.arguments,
      delivery: { mode: 'webhook', url, secret: sub.webhookSecret },
      cursor: sub.cursor ?? null,
      maxAgeMs: sub.maxAgeMs,
      ttlMs: sub.ttlMs,
    }, { signal })
    if (typeof result?.id === 'string') sub.upstreamId = result.id
    if (typeof result?.cursor === 'string' && sub.cursor === null) sub.cursor = result.cursor
    sub.lastSubscribedAt = nowIso()
    sub.lastError = null
    const refresh = toEpoch(result?.refreshBefore) ?? (typeof result?.ttlSeconds === 'number' ? Date.now() + result.ttlSeconds * 1000 : Date.now() + 600_000)
    sub.refreshBefore = new Date(refresh).toISOString()
    await this.store.upsert(sub)
    return refresh
  }

  async cleanupWebhook(sub) {
    if (sub.mode !== 'webhook' || sub.upstreamId === null || sub.upstreamId === undefined) return
    try {
      const client = await this.connect(sub.serverId, new AbortController().signal)
      await client.unsubscribeEvents({ name: sub.event, arguments: sub.arguments, url: sub.webhookUrl ?? undefined })
      this.logger.info?.(`mcp-events: released upstream webhook "${sub.upstreamId}" for "${sub.id}"`)
    } catch (error) {
      this.logger.info?.(`mcp-events: could not release upstream webhook for "${sub.id}": ${errorMessage(error)}`)
    }
    sub.upstreamId = null
    sub.refreshBefore = null
  }

  // ── inbound webhook ───────────────────────────────────────────────────────

  mountWebhook() {
    this.ctx.inject(['webServer'], (webCtx) => {
      const webServer = webCtx.get('webServer')
      if (webServer === undefined) {
        this.logger.warn('mcp-events: webServer service is unavailable; webhook delivery and chat controls will fail')
        return
      }
      webCtx.effect(
        () => webServer.register({
          kind: 'prefix',
          path: '/mcp-events/api',
          handler: (req, res) => this.handleControlRequest(req, res),
        }),
        'mcp-events: control route',
      )
      if (!this.config.webhook.enabled) return
      webCtx.effect(
        () => webServer.register({
          kind: 'prefix',
          path: this.config.webhook.path,
          handler: (req, res) => this.handleWebhookRequest(req, res),
        }),
        'mcp-events: webhook route',
      )
      const origin = webServer.getOrigin?.() ?? 'unknown origin'
      this.logger.info?.(`mcp-events: webhook receiver at ${this.config.webhook.publicUrl || origin}${this.config.webhook.path}`)
    })
  }

  // ── chat controls ─────────────────────────────────────────────────────────

  /** State of the chat chip row: per-chat switch plus this chat's subscriptions. */
  controlState(sessionId) {
    const subscriptions = this.list()
      .map(item => {
        const full = this.store.get(item.id)
        const targeted = this.store.targetsOf(full ?? item)[sessionId] === true
        const enabled = item.enabled !== false && targeted
        return {
          id: item.id,
          label: item.label,
          serverId: item.serverId,
          event: item.event,
          mode: item.mode,
          status: item.enabled === false ? 'paused' : targeted ? item.status : 'off',
          enabled,
          receivedCount: item.receivedCount,
          lastEventAt: item.lastEventAt,
          topic: Object.values(full?.arguments ?? {}).find(value => typeof value === 'string') ?? '',
          recent: (full?.recent ?? []).slice(-3).reverse().map(event => ({
            eventId: event.eventId,
            timestamp: event.timestamp,
            data: event.data,
          })),
        }
      })
    return {
      sessionId,
      enabled: this.store.sessionEnabled(sessionId),
      subscriptions,
    }
  }

  async handleControlRequest(req, res) {
    const send = (status, body) => {
      res.statusCode = status
      res.setHeader('content-type', 'application/json')
      res.setHeader('cache-control', 'no-store')
      res.end(JSON.stringify(body))
    }
    try {
      const host = typeof req.headers.host === 'string' ? req.headers.host : ''
      const requestOrigin = req.headers.origin
      if (typeof requestOrigin === 'string' && requestOrigin !== '' && host !== '') {
        let originHost = ''
        try {
          originHost = new URL(requestOrigin).host
        } catch {}
        if (originHost !== '' && originHost !== host) {
          return send(403, { error: 'cross-origin request refused' })
        }
      }
      const url = new URL(String(req.url), 'http://localhost')
      const path = url.pathname.replace(/\/+$/, '')
      if (req.method === 'GET' && path === '/mcp-events/api/state') {
        return send(200, this.controlState(url.searchParams.get('sessionId') ?? ''))
      }
      if (req.method !== 'POST') return send(405, { error: 'method not allowed' })
      if (path !== '/mcp-events/api/session' && path !== '/mcp-events/api/subscription' && path !== '/mcp-events/api/subscriptions' && path !== '/mcp-events/api/unsubscribe') {
        return send(404, { error: 'unknown route' })
      }
      const chunks = []
      let size = 0
      for await (const chunk of req) {
        size += chunk.length
        if (size > 32_768) return send(413, { error: 'payload too large' })
        chunks.push(chunk)
      }
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}')
      if (path === '/mcp-events/api/session') {
        if (typeof body.sessionId !== 'string' || body.sessionId === '' || typeof body.enabled !== 'boolean') {
          return send(400, { error: 'sessionId and enabled are required' })
        }
        const result = await this.store.setSessionEnabled(body.sessionId, body.enabled)
        this.logger.info?.(`mcp-events: event delivery for session ${body.sessionId} is now ${body.enabled ? 'on' : 'off'}`)
        return send(200, { sessionId: body.sessionId, ...result })
      }
      if (path === '/mcp-events/api/subscriptions') {
        if (!Array.isArray(body.ids) || body.ids.some(id => typeof id !== 'string') || typeof body.enabled !== 'boolean') {
          return send(400, { error: 'ids and enabled are required' })
        }
        if (typeof body.sessionId === 'string' && body.sessionId !== '') {
          let updated = 0
          for (const id of body.ids) {
            try {
              await this.setTarget(id, body.sessionId, body.enabled)
              updated += 1
            } catch {}
          }
          return send(200, { updated, sessionId: body.sessionId })
        }
        let updated = 0
        for (const id of body.ids) {
          try {
            await this.update(id, { enabled: body.enabled })
            updated += 1
          } catch {}
        }
        return send(200, { updated })
      }
      if (path === '/mcp-events/api/unsubscribe') {
        if (!Array.isArray(body.ids) || body.ids.some(id => typeof id !== 'string')) {
          return send(400, { error: 'ids are required' })
        }
        let removed = 0
        for (const id of body.ids) {
          try {
            await this.unsubscribe(id)
            removed += 1
          } catch {}
        }
        this.logger.info?.(`mcp-events: removed ${removed} subscription(s)`)
        return send(200, { removed })
      }
      if (typeof body.id !== 'string' || typeof body.enabled !== 'boolean') {
        return send(400, { error: 'id and enabled are required' })
      }
      const updated = typeof body.sessionId === 'string' && body.sessionId !== ''
        ? await this.setTarget(body.id, body.sessionId, body.enabled)
        : await this.update(body.id, { enabled: body.enabled })
      return send(200, updated)
    } catch (error) {
      return send(500, { error: errorMessage(error) })
    }
  }

  async handleWebhookRequest(req, res) {
    const send = (status, body) => {
      res.statusCode = status
      res.setHeader('content-type', 'application/json')
      res.end(JSON.stringify(body))
    }
    try {
      if (req.method !== 'POST') return send(405, { error: 'method not allowed' })
      const url = new URL(String(req.url), 'http://localhost')
      const id = url.searchParams.get('sid')
      if (id === null || id === '') return send(400, { error: 'missing sid parameter' })
      const subscription = this.store.get(id)
      if (subscription === undefined || subscription.mode !== 'webhook') return send(404, { error: 'unknown subscription' })
      const chunks = []
      let size = 0
      for await (const chunk of req) {
        size += chunk.length
        if (size > 1_000_000) return send(413, { error: 'payload too large' })
        chunks.push(chunk)
      }
      const raw = Buffer.concat(chunks)
      const check = verifyWebhook({
        secret: subscription.webhookSecret,
        headers: req.headers,
        rawBody: raw,
        maxSkewSeconds: this.config.webhook.maxSkewSeconds,
      })
      if (!check.ok) {
        this.logger.warn(`mcp-events: rejected webhook for "${id}": ${check.reason}`)
        return send(401, { error: check.reason })
      }
      const payload = JSON.parse(raw.toString('utf8'))
      await this.acceptWebhookEvent(subscription, payload)
      return send(200, { ok: true })
    } catch (error) {
      this.logger.warn(`mcp-events: webhook handling failed: ${errorMessage(error)}`)
      return send(500, { error: 'internal error' })
    }
  }

  async acceptWebhookEvent(subscription, payload) {
    subscription.webhookLastAt = nowIso()
    if (payload?.kind === 'terminated' || payload?.type === 'terminated') {
      this.terminate(subscription, payload)
      return
    }
    const occurrence = payload?.event ?? payload
    if (typeof payload?.cursor === 'string') subscription.cursor = payload.cursor
    if (occurrence === undefined || occurrence === null || typeof occurrence !== 'object') {
      await this.store.upsert(subscription)
      return
    }
    await this.notifier.record(subscription, {
      eventId: occurrence.eventId ?? occurrence.id ?? subscription.webhookLastEventId,
      name: occurrence.name ?? occurrence.eventName ?? subscription.event,
      timestamp: occurrence.timestamp,
      data: occurrence.data ?? occurrence,
      cursor: payload?.cursor,
    })
  }

  // ── subscription management ───────────────────────────────────────────────

  async listEvents(serverId, { refresh = false } = {}) {
    const cached = this.eventCache.get(serverId)
    if (!refresh && cached !== undefined && Date.now() - cached.at < EVENT_CACHE_MS) return cached.events
    const client = await this.connect(serverId, new AbortController().signal)
    const { events } = await client.listEvents()
    this.eventCache.set(serverId, { at: Date.now(), events })
    return events
  }

  async subscribe({ serverId, event, args, mode, label, sessionId }) {
    if (typeof serverId !== 'string' || serverId === '') throw new Error('serverId is required')
    if (typeof event !== 'string' || event === '') throw new Error('event is required')
    const events = await this.listEvents(serverId)
    const definition = events.find(item => item?.name === event)
    if (definition === undefined) {
      const known = events.map(item => item?.name).filter(name => typeof name === 'string')
      throw new Error(`Server "${serverId}" has no event "${event}"${known.length > 0 ? ` (known events: ${known.join(', ')})` : ''}`)
    }
    const webhookAvailable = this.config.webhook.enabled && (this.config.webhook.publicUrl !== '' || this.ctx.get('webServer')?.getOrigin?.() !== undefined)
    const deliveryMode = chooseDeliveryMode(definition.delivery, mode ?? this.config.delivery.mode, webhookAvailable)
    const id = newId('sub')
    const subscription = {
      id,
      serverId,
      event,
      arguments: args ?? {},
      label: label ?? `${serverId}:${event}`,
      mode: deliveryMode,
      enabled: true,
      targets: typeof sessionId === 'string' && sessionId !== '' ? { [sessionId]: true } : {},
      targetSessionId: sessionId ?? null,
      cursor: null,
      maxAgeMs: this.config.delivery.maxAgeMs,
      heartbeatMs: definition.delivery?.heartbeatMs ?? 30_000,
      status: 'connecting',
      truncated: false,
      lastPollAt: null,
      lastEventAt: null,
      lastError: null,
      createdAt: nowIso(),
      updatedAt: nowIso(),
      receivedCount: 0,
      recent: [],
      recentEventIds: [],
      delivery: definition.delivery,
    }
    await this.store.upsert(subscription)
    this.ensureLoop(id)
    this.logger.info?.(`mcp-events: subscribed "${id}" to ${serverId}/${event} via ${deliveryMode}`)
    return { subscription: this.view(subscription), definition }
  }

  /** Add or remove one chat from a subscription and reconcile its loop. */
  async setTarget(id, sessionId, enabled) {
    const subscription = await this.store.setTarget(id, sessionId, enabled)
    if (!this.hasTargets(subscription) || subscription.enabled === false) this.stopLoop(id)
    else this.ensureLoop(id)
    return this.view(subscription)
  }

  async update(id, patch) {
    const current = this.store.get(id)
    if (current === undefined) throw new Error(`Unknown subscription "${id}"`)
    const next = { ...current }
    if (patch.label !== undefined) next.label = String(patch.label)
    if (patch.enabled !== undefined) next.enabled = Boolean(patch.enabled)
    if (patch.targetSessionId !== undefined) {
      const target = patch.targetSessionId === null || patch.targetSessionId === '' ? null : String(patch.targetSessionId)
      next.targetSessionId = target
      next.targets = target === null ? {} : { [target]: true }
    }
    const eventChanged = patch.event !== undefined && patch.event !== current.event
    const argsChanged = patch.arguments !== undefined && JSON.stringify(patch.arguments) !== JSON.stringify(current.arguments)
    if (eventChanged) next.event = String(patch.event)
    if (argsChanged) next.arguments = patch.arguments ?? {}
    if (patch.maxAgeMs !== undefined) next.maxAgeMs = Number(patch.maxAgeMs)
    if (patch.ttlMs !== undefined) next.ttlMs = Number(patch.ttlMs)
    if (patch.mode !== undefined && patch.mode !== 'auto' && patch.mode !== current.mode) {
      this.stopLoop(id)
      await this.cleanupWebhook(next)
      next.mode = patch.mode
      next.cursor = null
      next.upstreamId = null
      next.refreshBefore = null
      next.status = 'connecting'
    }
    if (eventChanged || argsChanged) {
      this.stopLoop(id)
      await this.cleanupWebhook(next)
      next.cursor = null
      next.upstreamId = null
      next.refreshBefore = null
      next.truncated = false
      next.status = 'connecting'
    }
    next.updatedAt = nowIso()
    if (next.enabled === false) this.stopLoop(id)
    await this.store.upsert(next)
    if (next.enabled !== false) this.ensureLoop(id)
    return this.view(next)
  }

  async unsubscribe(id) {
    const subscription = this.store.get(id)
    if (subscription === undefined) throw new Error(`Unknown subscription "${id}"`)
    this.stopLoop(id)
    await this.cleanupWebhook(subscription)
    await this.store.remove(id)
    this.logger.info?.(`mcp-events: unsubscribed "${id}"`)
  }

  async pollNow(id) {
    const subscription = this.store.get(id)
    if (subscription === undefined) throw new Error(`Unknown subscription "${id}"`)
    if (subscription.mode === 'poll') {
      const client = await this.connect(subscription.serverId, new AbortController().signal)
      const result = await client.pollEvents({
        name: subscription.event,
        arguments: subscription.arguments,
        cursor: subscription.cursor ?? null,
        maxAgeMs: subscription.maxAgeMs,
        maxEvents: this.config.nudges.maxEventsPerMessage,
      }, { signal: AbortSignal.timeout(this.config.requestTimeoutMs) })
      if (typeof result?.cursor === 'string') subscription.cursor = result.cursor
      let delivered = 0
      for (const occurrence of result?.events ?? []) {
        if (await this.notifier.record(subscription, occurrence)) delivered += 1
      }
      await this.store.upsert(subscription)
      return { mode: 'poll', delivered, hasMore: result?.hasMore === true, cursor: subscription.cursor }
    }
    // push and webhook: restart the connection and report the new state.
    this.stopLoop(id)
    if (subscription.mode === 'webhook') await this.cleanupWebhook(subscription)
    this.ensureLoop(id)
    return { mode: subscription.mode, restarted: true }
  }

  history(id, limit = 20) {
    const subscription = this.store.get(id)
    if (subscription === undefined) throw new Error(`Unknown subscription "${id}"`)
    const events = [...(subscription.recent ?? [])].reverse().slice(0, Math.max(1, Math.min(200, limit)))
    return {
      id: subscription.id,
      label: subscription.label,
      serverId: subscription.serverId,
      event: subscription.event,
      mode: subscription.mode,
      cursor: subscription.cursor ?? null,
      receivedCount: subscription.receivedCount ?? 0,
      lastEventAt: subscription.lastEventAt ?? null,
      events,
    }
  }

  view(subscription) {
    const view = {
      id: subscription.id,
      label: subscription.label,
      serverId: subscription.serverId,
      event: subscription.event,
      arguments: subscription.arguments,
      mode: subscription.mode,
      enabled: subscription.enabled !== false,
      status: subscription.status,
      targetSessionId: subscription.targetSessionId ?? null,
      targets: Object.keys(this.store.targetsOf(subscription)),
      cursor: subscription.cursor ?? null,
      maxAgeMs: subscription.maxAgeMs ?? null,
      receivedCount: subscription.receivedCount ?? 0,
      lastEventAt: subscription.lastEventAt ?? null,
      lastPollAt: subscription.lastPollAt ?? null,
      lastError: subscription.lastError ?? null,
      truncated: subscription.lastTruncated === true,
      refreshBefore: subscription.refreshBefore ?? null,
      createdAt: subscription.createdAt,
      updatedAt: subscription.updatedAt,
    }
    if (subscription.mode === 'webhook') view.hasSecret = typeof subscription.webhookSecret === 'string'
    return view
  }

  list() {
    return this.store.subscriptions().map(item => this.view(item))
  }

  async probeServer(serverId) {
    try {
      const client = await this.connect(serverId, new AbortController().signal)
      let events = this.eventCache.get(serverId)?.events
      if (events === undefined) {
        try {
          events = await this.listEvents(serverId, { refresh: true })
        } catch {
          events = undefined
        }
      }
      return {
        id: serverId,
        connected: true,
        eventsExtension: advertisesEvents(client.capabilities),
        protocolVersion: client.protocolVersion ?? null,
        serverName: client.serverInfo?.name ?? null,
        eventsSupported: events !== undefined,
        eventNames: events?.map(item => item?.name).filter(name => typeof name === 'string') ?? null,
      }
    } catch (error) {
      return { id: serverId, connected: false, error: errorMessage(error) }
    }
  }

  async describeServers() {
    const rows = []
    for (const server of this.config.servers) {
      const cached = this.eventCache.get(server.id)
      rows.push({
        id: server.id,
        transport: server.transport,
        target: server.transport === 'stdio' ? [server.command, ...(server.args ?? [])].join(' ') : server.url,
        enabled: server.enabled !== false,
        connected: this.clients.get(server.id)?.client?.connected === true,
        lastError: this.serverErrors.get(server.id) ?? null,
        events: cached?.events?.map(item => ({ name: item?.name, description: item?.description ?? null })) ?? null,
        eventsCachedAt: cached === undefined ? null : new Date(cached.at).toISOString(),
      })
    }
    return rows
  }

  setStatus(subscription, status) {
    if (subscription.status === status) return
    subscription.status = status
    subscription.updatedAt = nowIso()
    void this.store.save().catch(() => {})
  }

  async markError(subscription, error) {
    subscription.status = 'retrying'
    subscription.lastError = errorMessage(error)
    subscription.updatedAt = nowIso()
    this.logger.info?.(`mcp-events: "${subscription.id}" retrying after: ${subscription.lastError}`)
    await this.store.upsert(subscription)
  }

  terminate(subscription, params) {
    subscription.status = 'terminated'
    subscription.enabled = false
    subscription.terminatedReason = params?.reason ?? params?.message ?? 'terminated by server'
    subscription.updatedAt = nowIso()
    this.stopLoop(subscription.id)
    void this.store.upsert(subscription).catch(() => {})
    this.logger.info?.(`mcp-events: subscription "${subscription.id}" terminated: ${subscription.terminatedReason}`)
    void this.notifier.notify(
      subscription,
      `The MCP server terminated this subscription (${subscription.terminatedReason}); it is now disabled. Call mcp_events_subscribe again to keep receiving events.`,
    ).catch(() => {})
  }

  /**
   * Create many subscriptions from a pi-style `subscriptions.json` file.
   * Entries look like `{ server, name, arguments }`; server ids must match the
   * configured servers. Runs with bounded concurrency and skips duplicates.
   */
  async importSubscriptions({ path: file, sessionId, mode = 'auto', dryRun = false, concurrency = 6 }) {
    const parsed = JSON.parse(await readFile(file, 'utf8'))
    const entries = Array.isArray(parsed) ? parsed : parsed?.subscriptions
    if (Array.isArray(entries) === false) throw new Error(`No subscriptions array in ${JSON.stringify(file)}`)
    const existing = this.store.subscriptions()
    const results = { file, total: entries.length, created: [], skipped: [], failed: [] }
    const queue = [...entries]
    const workers = Math.max(1, Math.min(Number(concurrency) || 6, 12, queue.length))
    await Promise.all(Array.from({ length: workers }, async () => {
      for (;;) {
        const entry = queue.shift()
        if (entry === undefined) return
        const serverId = entry?.server
        const event = entry?.name
        if (typeof serverId !== 'string' || typeof event !== 'string') {
          results.failed.push({ server: serverId ?? null, event: event ?? null, error: 'entry needs "server" and "name"' })
          continue
        }
        const args = entry.arguments ?? {}
        const fingerprint = JSON.stringify(args)
        const duplicate = existing.find(sub =>
          sub.enabled
          && sub.serverId === serverId
          && sub.eventName === event
          && JSON.stringify(sub.arguments) === fingerprint)
        if (duplicate !== undefined) {
          results.skipped.push({ server: serverId, event, id: duplicate.id })
          continue
        }
        if (dryRun) {
          results.created.push({ server: serverId, event, dryRun: true, args })
          continue
        }
        try {
          const created = await this.subscribe({ serverId, event, args, mode, label: entry.title, sessionId })
          results.created.push({ server: serverId, event, id: created.subscription.id })
        } catch (error) {
          results.failed.push({ server: serverId, event, error: errorMessage(error) })
        }
      }
    }))
    return results
  }

  async stop() {
    this.stopped = true
    if (this.timer !== null) clearInterval(this.timer)
    this.timer = null
    for (const id of [...this.loops.keys()]) this.stopLoop(id)
    for (const { client } of this.clients.values()) {
      try { await client?.stop?.() } catch {}
    }
    this.clients.clear()
    await this.store.save().catch(() => {})
  }
}
