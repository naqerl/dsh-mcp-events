/**
 * Minimal MCP client with the events extension.
 *
 * Lifecycle: transport start → `initialize` → `notifications/initialized` →
 * `server/discover` (optional, refines capabilities). The events extension is
 * spoken when the server advertises it or when an `events/*` call succeeds.
 */

import { EVENTS_EXTENSION, CLIENT_INFO, KNOWN_VERSIONS, PROTOCOL_VERSION, isAbort } from './util.js'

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
    // Early drafts use `event`/`filter`; final drafts use `name`/`arguments`.
    this.draftEventParams = false
    // Some bridges cannot resume from a cursor and answer -32025 instead.
    this.cursorless = false
  }

  get connected() {
    return this.started
  }

  /** Establish the session and negotiate capabilities. */
  async start() {
    if (this.started) return
    await this.transport.start()
    const result = await this.negotiate()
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

  /** Initialize, stepping down to an older protocol revision when the server refuses the newest. */
  async negotiate() {
    const attempts = [...new Set([PROTOCOL_VERSION, ...KNOWN_VERSIONS])]
    let lastError
    for (const version of attempts) {
      this.transport.protocolVersion = version
      try {
        const result = await this.request('initialize', {
          protocolVersion: version,
          capabilities: { extensions: { [EVENTS_EXTENSION]: {} } },
          clientInfo: this.clientInfo,
        })
        this.protocolVersion = typeof result?.protocolVersion === 'string' ? result.protocolVersion : version
        this.transport.protocolVersion = this.protocolVersion
        return result
      } catch (error) {
        lastError = error
        const protocolProblem = error?.code === -32022 || /protocol version/i.test(String(error?.message ?? ''))
        if (protocolProblem === false) throw error
        const supported = Array.isArray(error?.data?.supported)
          ? error.data.supported.filter(value => typeof value === 'string')
          : []
        const next = supported
          .map(value => attempts.indexOf(value))
          .filter(index => index > attempts.indexOf(version))
          .sort((left, right) => left - right)[0]
        if (next === undefined) throw error
        this.logger.info?.(`mcp-events: "${this.id}" rejected protocol ${version}; retrying with ${attempts[next]}`)
      }
    }
    throw lastError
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
    const extra = {}
    if (cursor !== undefined && cursor !== null && !this.cursorless) extra.cursor = cursor
    if (maxAgeMs !== undefined) extra.maxAgeMs = maxAgeMs
    if (maxEvents !== undefined) extra.maxEvents = maxEvents
    let result
    try {
      try {
        result = await this.request('events/poll', this.eventParams(name, args, extra), { signal })
      } catch (error) {
        if (this.draftEventParams || !isEventParamMismatch(error)) throw error
        this.draftEventParams = true
        result = await this.request('events/poll', this.eventParams(name, args, extra), { signal })
      }
    } catch (error) {
      if (!isCursorMismatch(error) || extra.cursor === undefined) throw error
      this.cursorless = true
      this.logger.info?.(`MCP server "${this.id}" cannot resume from a cursor, polling without one`)
      const { cursor: _dropped, ...fresh } = extra
      result = await this.request('events/poll', this.eventParams(name, args, fresh), { signal })
    }
    this.eventsSupported = true
    return result
  }

  /**
   * Build the event-selector parameters for this server.
   *
   * SEP-3415 finalised `name` + `arguments`; the early draft that some servers
   * (ntfy-mcp, scribe) still ship uses `event` + `filter`. The final shape is
   * sent first; once a server rejects it the draft shape is remembered.
   */
  eventParams(name, args, extra = {}) {
    return this.draftEventParams
      ? { event: name, filter: args ?? {}, ...extra }
      : { name, arguments: args ?? {}, ...extra }
  }

  /** Create or refresh a webhook subscription. */
  async subscribeEvents({ name, arguments: args, delivery, cursor, maxAgeMs, ttlMs }, { signal } = {}) {
    const extra = { delivery }
    if (cursor !== undefined && cursor !== null) extra.cursor = cursor
    if (maxAgeMs !== undefined) extra.maxAgeMs = maxAgeMs
    if (ttlMs !== undefined) extra.ttlMs = ttlMs
    let result
    try {
      result = await this.request('events/subscribe', this.eventParams(name, args, extra), { signal })
    } catch (error) {
      if (this.draftEventParams || !isEventParamMismatch(error)) throw error
      this.draftEventParams = true
      result = await this.request('events/subscribe', this.eventParams(name, args, extra), { signal })
    }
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
    const extra = {}
    if (cursor !== undefined && cursor !== null && !this.cursorless) extra.cursor = cursor
    if (maxAgeMs !== undefined) extra.maxAgeMs = maxAgeMs
    if (heartbeatMs !== undefined) extra.heartbeatMs = heartbeatMs
    const base = this.eventParams(name, args, extra)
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
      try {
        return await attempt('events/subscribe', { ...base, delivery: { mode: 'push' } })
      } catch (error) {
        if (this.draftEventParams || !isEventParamMismatch(error)) throw error
        this.draftEventParams = true
        return await attempt('events/subscribe', {
          ...this.eventParams(name, args, extra),
          delivery: { mode: 'push' },
        })
      }
    } catch (error) {
      if (isCursorMismatch(error) && extra.cursor !== undefined) {
        this.cursorless = true
        this.logger.info?.(`MCP server "${this.id}" cannot resume from a cursor, streaming without one`)
        const { cursor: _dropped, ...fresh } = extra
        return attempt('events/stream', this.eventParams(name, args, fresh))
      }
      if (error?.code !== -32601 && error?.code !== -32602) throw error
      return attempt('events/stream', this.eventParams(name, args, extra))
    }
  }
}

function isCursorMismatch(error) {
  return error?.code === -32025 || /rate limit|replay cache/i.test(String(error?.message ?? ''))
}

function isEventParamMismatch(error) {
  const message = String(error?.message ?? '')
  return error?.code === -32023
    || (error?.code === -32602 && /filter\.|unknown event/i.test(message))
}

function rpcErrorFrom(error) {
  const failure = new Error(error?.message ?? 'MCP request failed')
  failure.name = 'McpError'
  failure.code = error?.code
  failure.data = error?.data
  return failure
}

export { isAbort }
