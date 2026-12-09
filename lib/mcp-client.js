/**
 * Minimal MCP client with the events extension.
 *
 * Lifecycle: transport start → `initialize` → `notifications/initialized` →
 * `server/discover` (optional, refines capabilities). The events extension is
 * spoken when the server advertises it or when an `events/*` call succeeds.
 */

import { EVENTS_EXTENSION, CLIENT_INFO, PROTOCOL_VERSION, isAbort } from './util.js'

/** Whether a capabilities object advertises the events extension. */
export function advertisesEvents(capabilities) {
  return capabilities?.extensions?.[EVENTS_EXTENSION] !== undefined
}

export class McpClient {
  constructor({ id, transport, logger, requestTimeoutMs = 30_000, clientInfo = CLIENT_INFO }) {
    this.id = id
    this.transport = transport
    this.logger = logger
    this.requestTimeoutMs = requestTimeoutMs
    this.clientInfo = clientInfo
    this.nextRequestId = 0
    this.protocolVersion = PROTOCOL_VERSION
    this.serverInfo = null
    this.capabilities = {}
    this.discovered = null
    this.eventsSupported = false
    this.started = false
  }

  get connected() {
    return this.started
  }

  /** Establish the session and negotiate capabilities. */
  async start() {
    if (this.started) return
    await this.transport.start()
    this.transport.protocolVersion = PROTOCOL_VERSION
    const result = await this.request('initialize', {
      protocolVersion: PROTOCOL_VERSION,
      capabilities: { extensions: { [EVENTS_EXTENSION]: {} } },
      clientInfo: this.clientInfo,
    })
    this.protocolVersion = typeof result?.protocolVersion === 'string' ? result.protocolVersion : PROTOCOL_VERSION
    this.transport.protocolVersion = this.protocolVersion
    this.serverInfo = result?.serverInfo ?? null
    this.capabilities = result?.capabilities ?? {}
    this.transport.notify({ jsonrpc: '2.0', method: 'notifications/initialized', params: {} })
    try {
      const discover = await this.request('server/discover', {}, { timeoutMs: Math.min(this.requestTimeoutMs, 10_000) })
      this.discovered = discover
      if (discover?.capabilities !== undefined) this.capabilities = discover.capabilities
      if (Array.isArray(discover?.supportedVersions)) this.supportedVersions = discover.supportedVersions
    } catch (error) {
      if (error?.code !== -32601) this.logger.info?.(`mcp-events: server/discover failed on "${this.id}": ${String(error)}`)
      this.discovered = null
    }
    this.eventsSupported = advertisesEvents(this.capabilities)
    this.started = true
  }

  async stop() {
    this.started = false
    await this.transport.stop()
  }

  allocateId() {
    this.nextRequestId += 1
    return this.nextRequestId
  }

  async request(method, params, { signal, timeoutMs } = {}) {
    const message = { jsonrpc: '2.0', id: this.allocateId(), method, params }
    const response = await this.transport.request(message, {
      signal,
      timeoutMs: timeoutMs ?? this.requestTimeoutMs,
    })
    if (response?.error !== undefined) throw rpcErrorFrom(response.error)
    return response?.result
  }

  notify(method, params) {
    this.transport.notify({ jsonrpc: '2.0', method, params })
  }

  /** List available event types. */
  async listEvents({ signal } = {}) {
    const result = await this.request('events/list', {}, { signal })
    this.eventsSupported = true
    return {
      events: Array.isArray(result?.events) ? result.events : [],
      nextCursor: result?.nextCursor ?? null,
    }
  }

  /** Poll one subscription page. */
  async pollEvents({ name, arguments: args, cursor, maxAgeMs, maxEvents }, { signal } = {}) {
    const params = { name, arguments: args ?? {} }
    if (cursor !== undefined && cursor !== null) params.cursor = cursor
    if (maxAgeMs !== undefined) params.maxAgeMs = maxAgeMs
    if (maxEvents !== undefined) params.maxEvents = maxEvents
    const result = await this.request('events/poll', params, { signal })
    this.eventsSupported = true
    return result
  }

  /** Create or refresh a webhook subscription. */
  async subscribeEvents({ name, arguments: args, delivery, cursor, maxAgeMs, ttlMs }, { signal } = {}) {
    const params = { name, arguments: args ?? {}, delivery }
    if (cursor !== undefined && cursor !== null) params.cursor = cursor
    if (maxAgeMs !== undefined) params.maxAgeMs = maxAgeMs
    if (ttlMs !== undefined) params.ttlMs = ttlMs
    const result = await this.request('events/subscribe', params, { signal })
    this.eventsSupported = true
    return result
  }

  /** Remove a webhook subscription. */
  async unsubscribeEvents({ name, arguments: args, url }, { signal } = {}) {
    await this.request('events/unsubscribe', { name, arguments: args ?? {}, delivery: { url } }, { signal })
  }

  /**
   * Open a push stream and dispatch its notifications.
   *
   * The extension's push delivery is an `events/subscribe` request whose HTTP
   * response is the SSE stream (`delivery.mode = "push"`). Older servers expose
   * the same stream through a dedicated `events/stream` method; that alias is
   * tried when the server rejects the subscribe form with a method/param error.
   *
   * Resolves with the terminal result frame, or null when the stream ended
   * without one.
   */
  async openEventStream({ name, arguments: args, cursor, maxAgeMs, heartbeatMs }, handlers, { signal } = {}) {
    const onNotification = envelope => {
      const notification = envelope.params ?? {}
      switch (envelope.method) {
        case 'notifications/events/active':
          handlers.onActive?.(notification)
          break
        case 'notifications/events/event':
          handlers.onEvent?.(notification)
          break
        case 'notifications/events/heartbeat':
          handlers.onHeartbeat?.(notification)
          break
        case 'notifications/events/error':
          handlers.onError?.(notification)
          break
        case 'notifications/events/terminated':
          handlers.onTerminated?.(notification)
          break
        default:
          handlers.onOther?.(envelope)
      }
    }
    const base = { name, arguments: args ?? {} }
    if (cursor !== undefined && cursor !== null) base.cursor = cursor
    if (maxAgeMs !== undefined) base.maxAgeMs = maxAgeMs
    if (heartbeatMs !== undefined) base.heartbeatMs = heartbeatMs
    const attempt = async (method, params) => {
      const id = this.allocateId()
      const response = await this.transport.openStream(
        { jsonrpc: '2.0', id, method, params },
        { signal, onNotification },
      )
      if (response?.error !== undefined) throw rpcErrorFrom(response.error)
      return { id, result: response?.result ?? null }
    }
    try {
      return await attempt('events/subscribe', { ...base, delivery: { mode: 'push' } })
    } catch (error) {
      if (error?.code !== -32601 && error?.code !== -32602) throw error
      return attempt('events/stream', base)
    }
  }
}

function rpcErrorFrom(error) {
  const failure = new Error(error?.message ?? 'MCP request failed')
  failure.name = 'McpError'
  failure.code = error?.code
  failure.data = error?.data
  return failure
}

export { isAbort }
